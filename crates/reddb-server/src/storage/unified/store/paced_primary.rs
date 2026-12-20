use super::super::checkpoint_cold_append::{classified_row, key_posting, posting, PostingPlan};
use super::super::secondary_index::{
    PublishedSecondaryIndex, SecondaryIndexIdentity, SecondaryIndexSpec, POSTING_RUNS_BYTES_MAX,
    SECONDARY_KEY_BYTES_MAX,
};
use super::*;
use reddb_engine::storage::collection_read::{
    CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
};
use reddb_engine::storage::segment_key_lookup::SegmentKeyLookup;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

type Source = Arc<dyn CollectionRead + Send + Sync>;

/// Rows buffered per paced primary staging batch.
/// Large enough to amortize ownership-epoch + catalog sync overhead across
/// thousands of rows while keeping each `vault_publication_lock` hold brief.
const STAGED_PRIMARY_BATCH_ROWS: usize = 4_096;
const STAGED_PRIMARY_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Postings buffered per paced index staging batch.
const STAGED_INDEX_BATCH_POSTINGS: usize = 8_192;
const STAGED_INDEX_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Matches `CheckpointVersion::remember_deferred_row`.
const STAGED_DEFERRED_ROWS_MAX: usize = 1_024;
/// Maximum bounded off-lock catch-up passes executed after initial staging
/// before entering the final `vault_publication_lock` cut (`M-14` Stage 1).
const MAX_OFF_LOCK_CATCHUP_PASSES: usize = 4;
/// Changed-ID tail size considered small enough to finish directly inside the
/// final publication cut without another off-lock pass.
const OFF_LOCK_CONVERGED_ROWS: usize = 2_048;
/// Mid-stage primary catch-up threshold between Phase 2a (primary copy) and
/// Phase 2b (index build) to reset the 16,384-ID change-history budget before
/// indexing begins.
const MID_STAGE_PRIMARY_CATCHUP_MIN_ROWS: usize = 1_024;
/// Cumulative wall-clock ceiling for off-lock multi-pass catch-up per
/// collection so sustained write overload aborts promptly to safe fallback.
const OFF_LOCK_CATCHUP_TIME_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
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
static CATCHUP_PASS_HOOK: parking_lot::Mutex<Option<CatchupPassHook>> =
    parking_lot::Mutex::new(None);

#[cfg(test)]
fn fire_catchup_pass_hook(collection: &str, pass: usize) {
    let mut hook = CATCHUP_PASS_HOOK.lock().take();
    if let Some(mut f) = hook.take() {
        f(collection, pass);
        let mut slot = CATCHUP_PASS_HOOK.lock();
        if slot.is_none() {
            *slot = Some(f);
        }
    }
}

#[cfg(test)]
pub(super) struct CatchupPassHookGuard;

#[cfg(test)]
impl Drop for CatchupPassHookGuard {
    fn drop(&mut self) {
        *CATCHUP_PASS_HOOK.lock() = None;
    }
}

#[cfg(test)]
pub(super) fn set_catchup_pass_hook(
    hook: impl FnMut(&str, usize) + Send + 'static,
) -> CatchupPassHookGuard {
    *CATCHUP_PASS_HOOK.lock() = Some(Box::new(hook));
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

    fn spill(&mut self, store: &UnifiedStore, pager: &Arc<Pager>) -> Result<(), StoreError> {
        if self.spans.is_empty() {
            return Ok(());
        }
        let temp = UnifiedStore::new_derived_btree(pager)?;
        let batches = self.take_sorted_batches();
        for batch in batches {
            store.write_staged_trees_batch(&[(&temp, &batch)])?;
        }
        self.spilled.push(temp);
        Ok(())
    }

    fn take_sorted_batches(&mut self) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        let bytes = &self.bytes;
        let posting = |&(start, length): &(u32, u16)| {
            &bytes[start as usize..start as usize + usize::from(length)]
        };
        self.spans
            .sort_unstable_by(|a, b| posting(a).cmp(posting(b)));
        let mut batches = Vec::new();
        let mut current = Vec::new();
        let mut current_bytes = 0usize;
        for span in &self.spans {
            let key = posting(span);
            if !current.is_empty()
                && (current.len() >= STAGED_INDEX_BATCH_POSTINGS
                    || current_bytes.saturating_add(key.len() + 8) > STAGED_INDEX_BATCH_BYTES)
            {
                batches.push(std::mem::take(&mut current));
                current_bytes = 0;
            }
            current_bytes = current_bytes.saturating_add(key.len() + 8);
            current.push((key.to_vec(), Vec::new()));
        }
        if !current.is_empty() {
            batches.push(current);
        }
        self.spans.clear();
        self.bytes.clear();
        batches
    }

    fn finish_into(
        mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        target: &Arc<BTree>,
    ) -> Result<(), StoreError> {
        if self.spilled.is_empty() {
            let batches = self.take_sorted_batches();
            for batch in batches {
                store.write_staged_trees_batch(&[(target, &batch)])?;
            }
            return Ok(());
        }
        self.spill(store, pager)?;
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
                && (batch.len() >= STAGED_INDEX_BATCH_POSTINGS
                    || batch_bytes.saturating_add(entry_bytes) > STAGED_INDEX_BATCH_BYTES)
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

impl PreparedCollection {
    /// Catch up this off-lock staged collection to the authoritative state
    /// under `vault_publication_lock` and the active checkpoint ownership epoch.
    ///
    /// Returns `Ok(None)` (fail closed to full synchronous rebuild) only if
    /// segment consolidation/overflow invalidated mutation tracking, the
    /// backing changed concurrently, hidden graph IDs are present, or more than
    /// `CHECKPOINT_MUTATIONS_MAX` rows changed during staging.
    pub(super) fn catch_up_in_checkpoint(
        &self,
        store: &UnifiedStore,
        manager: &Arc<SegmentManager>,
        excluded: &HashSet<u64>,
        pending_vault_versions: &HashSet<EntityId>,
        untracked_visibility_revision: u64,
        hidden_graph_ids: &HashSet<EntityId>,
        version: &mut CheckpointVersion,
    ) -> Result<Option<PreparedCatchUp>, StoreError> {
        let cut_started = std::time::Instant::now();
        let record_cut_hold = || {
            let hold_us = cut_started.elapsed().as_micros() as u64;
            let mut t = store.paced_primary_telemetry.lock();
            t.final_cut_lock_hold_us_max = t.final_cut_lock_hold_us_max.max(hold_us);
        };
        if !hidden_graph_ids.is_empty()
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

        let Some(mutated_ids) = manager.checkpoint_mutations_since(&self.snapshot_revisions) else {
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
        let mut postings = PostingPlan::default();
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
                let _ = postings.apply(false)?;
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
            fire_catchup_pass_hook(&self.collection, pass + 1);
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
                if !hidden_graph_ids.is_empty()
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
                let Some(mutated_ids) =
                    manager.checkpoint_mutations_since(&self.snapshot_revisions)
                else {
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
                if delta_len > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_delta_limit += 1;
                    t.last_fallback_reason =
                        Some("off-lock catch-up exceeded CHECKPOINT_MUTATIONS_MAX");
                    return Ok(false);
                }
                if work_elapsed >= OFF_LOCK_CATCHUP_TIME_BUDGET
                    || cumulative_bytes >= OFF_LOCK_CATCHUP_BYTES_BUDGET
                    || (pass >= 2 && delta_len >= prev_delta_len)
                {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_pass_budget += 1;
                    t.last_fallback_reason =
                        Some("off-lock catch-up exceeded time/byte/convergence budget");
                    return Ok(false);
                }
                let next_revisions = manager.checkpoint_revisions();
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
            let mut postings = PostingPlan::default();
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

            // Apply primary delta in paced crash-safe ownership epochs.
            store.apply_staged_primary_catchup(&self.tree, &upserts, &deletes, batch_byte_limit)?;

            // Apply staged index postings in lockstep (or drop stale staged
            // indexes so final checkpoint rebuilds them cleanly if mismatch).
            if can_reuse_key_index {
                if !postings.is_empty() {
                    store.apply_staged_postings_catchup(postings)?;
                }
            } else {
                drop(postings);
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
        let Some(mutated_ids) = manager.checkpoint_mutations_since(&self.snapshot_revisions) else {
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
        let batch_byte_limit = (budget / 4).clamp(256 * 1024, STAGED_PRIMARY_BATCH_BYTES);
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
            if !hidden_graph_ids.is_empty() {
                return Ok(None);
            }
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
                    Some(ids) => match self.delta_not_ready(&name, &manager, &ids) {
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
                let staging_first_pub_guard = (manager.backing_root_page().unwrap_or(0) == 0)
                    .then(|| self.claim_staging_first_publication(&name));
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
            if let Some(staged) = self.stage_candidate_off_lock(
                pager,
                candidate,
                &t0_excluded,
                &t0_pending_vault,
                t0_untracked_visibility_revision,
                batch_byte_limit,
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
        batch_byte_limit: usize,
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

        let dense_rows = self.dense_checkpoint_rows(&candidate.collection);
        let format_version = candidate.format_version;
        let mut snapshot_deferred_rows: Vec<EntityId> = Vec::new();
        let mut deferred_overflow = false;
        let mut staged_entity_count: u64 = 0;

        let mut records: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut batch_bytes = 0usize;
        let mut flush_record = |id: EntityId, value: Vec<u8>| -> Result<(), StoreError> {
            let entry_bytes = value.len() + 8;
            if !records.is_empty()
                && (records.len() >= STAGED_PRIMARY_BATCH_ROWS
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
                               deferred_rows: &mut Vec<EntityId>,
                               overflow: &mut bool|
         -> Option<Vec<u8>> {
            let metadata = candidate.manager.get_metadata(id);
            candidate.manager.get_with(id, |entity| {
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
                    return None;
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
                Some(serialize_paged_entity_record_with_compression(
                    &normalized,
                    metadata.as_ref(),
                    format_version,
                    dense_rows.as_ref().and_then(|select| select(&normalized)),
                ))
            })?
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
                        if let Some(bytes) =
                            encode_resident(r, &mut snapshot_deferred_rows, &mut deferred_overflow)
                        {
                            flush_record(r, bytes)?;
                        }
                    }
                    (None, Some(r)) => {
                        resident_iter.next();
                        if let Some(bytes) =
                            encode_resident(r, &mut snapshot_deferred_rows, &mut deferred_overflow)
                        {
                            flush_record(r, bytes)?;
                        }
                    }
                    (Some(b), _) => {
                        if candidate.snapshot_removed.contains(&b) {
                            cursor.skip_record()?;
                            continue;
                        }
                        match cursor.next_record(read_limit) {
                            Ok(Some(record)) => flush_record(record.id, record.bytes)?,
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
                if let Some(bytes) =
                    encode_resident(r, &mut snapshot_deferred_rows, &mut deferred_overflow)
                {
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

        // Mid-stage primary catch-up (`M-14` Stage 1): if significant writes
        // arrived while Phase 2a streamed primary rows, absorb them into the
        // unpublished primary tree and advance `snapshot_revisions` BEFORE
        // Phase 2b builds indexes. This both indexes the fresher cut directly
        // and resets the 16,384-ID change-history budget for Phase 2b.
        let mut cut_excluded = t0_excluded.clone();
        let mut cut_pending_vault = t0_pending_vault.clone();
        let mut cut_untracked_vis = t0_untracked_visibility_revision;
        {
            #[cfg(test)]
            fire_catchup_pass_hook(&candidate.collection, 0);

            let mid_snapshot = {
                let _publication = self.vault_publication_lock.lock();
                let (_, excluded, untracked_vis) = self.snapshot_manager.get().map_or_else(
                    || (0, HashSet::new(), 0),
                    |s| s.checkpoint_projection_state(),
                );
                let pending = self.pending_vault_versions.read().clone();
                let hidden_graph_ids = self
                    .resident
                    .snapshot_excluded_graph_ids(&pending, &excluded);
                if !hidden_graph_ids.is_empty()
                    || candidate.format_version != self.format_version()
                    || candidate.snapshot_backing_revision != candidate.manager.backing_revision()
                {
                    let mut t = self.paced_primary_telemetry.lock();
                    t.cut_aborted_identity_or_state += 1;
                    t.last_fallback_reason =
                        Some("identity or state changed before mid-stage primary catch-up");
                    return Ok(None);
                }
                let Some(mutated_ids) = candidate
                    .manager
                    .checkpoint_mutations_since(&candidate.snapshot_revisions)
                else {
                    let mut t = self.paced_primary_telemetry.lock();
                    t.cut_aborted_journal_lost += 1;
                    t.last_fallback_reason =
                        Some("mutation journal lost coverage before mid-stage primary catch-up");
                    return Ok(None);
                };
                let next_removed_vec = candidate.manager.backing_removed_rows();
                let mut delta_ids: BTreeSet<EntityId> = mutated_ids.into_iter().collect();
                for &id in &next_removed_vec {
                    if !candidate.snapshot_removed.contains(&id) {
                        delta_ids.insert(id);
                    }
                }
                delta_ids.extend(snapshot_deferred_rows.iter().copied());
                delta_ids.extend(cut_pending_vault.symmetric_difference(&pending).copied());
                {
                    let mut t = self.paced_primary_telemetry.lock();
                    t.max_changed_ids = t.max_changed_ids.max(delta_ids.len() as u64);
                }
                if delta_ids.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
                    let mut t = self.paced_primary_telemetry.lock();
                    t.cut_aborted_delta_limit += 1;
                    t.last_fallback_reason =
                        Some("mid-stage primary catch-up exceeded CHECKPOINT_MUTATIONS_MAX");
                    return Ok(None);
                }
                if delta_ids.len() >= MID_STAGE_PRIMARY_CATCHUP_MIN_ROWS {
                    Some((
                        delta_ids,
                        candidate.manager.checkpoint_revisions(),
                        next_removed_vec,
                        excluded,
                        pending,
                        untracked_vis,
                    ))
                } else {
                    None
                }
            };

            if let Some((
                delta_ids,
                next_revisions,
                next_removed_vec,
                next_excluded,
                next_pending_vault,
                next_untracked_vis,
            )) = mid_snapshot
            {
                let delta_len = delta_ids.len();
                let next_removed_set: HashSet<EntityId> = next_removed_vec.into_iter().collect();
                let mut upserts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                let mut deletes: Vec<EntityId> = Vec::new();
                let mut next_deferred_rows: Vec<EntityId> = Vec::new();
                let mut entity_count_delta: i128 = 0;
                let mut probe = candidate.tree.sorted_probe();

                for id in delta_ids {
                    let key_bytes = id.raw().to_be_bytes();
                    let old_bytes = probe
                        .get(&key_bytes, read_limit)
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;

                    let mut current_entity =
                        candidate.manager.get_with(id, |entity| entity.clone());
                    let mut current_metadata = if current_entity.is_some() {
                        candidate.manager.get_metadata(id)
                    } else {
                        None
                    };
                    if current_entity.is_none()
                        && old_bytes.is_some()
                        && candidate.manager.has_backing()
                        && !next_removed_set.contains(&id)
                    {
                        current_entity = candidate.manager.try_get(id, read_limit)?;
                        if current_entity.is_some() {
                            current_metadata =
                                candidate.manager.try_get_metadata(id, read_limit)?;
                        }
                    }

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
                                let mut t = self.paced_primary_telemetry.lock();
                                t.cut_aborted_delta_limit += 1;
                                t.last_fallback_reason = Some(
                                    "deferred row budget exceeded during mid-stage primary catch-up",
                                );
                                return Ok(None);
                            }
                            next_deferred_rows.push(entity.id);
                        }
                        if hidden {
                            if let Some(bytes) = old_bytes.as_ref() {
                                let rec = EncodedRecord {
                                    id,
                                    bytes: bytes.clone(),
                                };
                                let (old_ent, _) =
                                    rec.decode_with_budget(format_version, read_limit)?;
                                if old_ent.xmin != entity.xmin {
                                    let mut t = self.paced_primary_telemetry.lock();
                                    t.cut_aborted_uncommitted_xmin += 1;
                                    t.last_fallback_reason = Some(
                                        "uncommitted xmin mismatch during mid-stage primary catch-up",
                                    );
                                    return Ok(None);
                                }
                            }
                        } else {
                            if normalize_xmax {
                                entity.xmax = 0;
                            }
                            if normalize_branch {
                                entity.retain_branch_deletions(|xid| !next_excluded.contains(&xid));
                            }
                            new_bytes = Some(serialize_paged_entity_record_with_compression(
                                &entity,
                                current_metadata.as_ref(),
                                format_version,
                                dense_rows.as_ref().and_then(|select| select(&entity)),
                            ));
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
                            upserts.push((key_bytes.to_vec(), new.clone()));
                            entity_count_delta += 1;
                        }
                        (Some(_), Some(new)) => {
                            upserts.push((key_bytes.to_vec(), new.clone()));
                        }
                    }
                }
                drop(probe);

                self.apply_staged_primary_catchup(
                    &candidate.tree,
                    &upserts,
                    &deletes,
                    batch_byte_limit,
                )?;

                staged_entity_count = (staged_entity_count as i128)
                    .checked_add(entity_count_delta)
                    .and_then(|v| u64::try_from(v).ok())
                    .ok_or_else(|| {
                        StoreError::Serialization(
                            "staged entity count underflow during mid-stage primary catch-up"
                                .into(),
                        )
                    })?;
                candidate.snapshot_revisions = next_revisions;
                candidate.snapshot_removed = next_removed_set;
                snapshot_deferred_rows = next_deferred_rows;
                cut_excluded = next_excluded;
                cut_pending_vault = next_pending_vault;
                cut_untracked_vis = next_untracked_vis;

                let mut t = self.paced_primary_telemetry.lock();
                t.catchup_passes += 1;
                t.catchup_rows_applied = t.catchup_rows_applied.saturating_add(delta_len as u64);
            }
        }
        let _ = cut_excluded;

        // Phase 2b: build key index + declared secondary indexes completely
        // off-lock in a single scan of the unpublished `candidate.tree`.
        let key_index = self.stage_collection_indexes_off_lock(
            pager,
            &candidate.tree,
            &candidate.secondary_specs,
            format_version,
            index_run_budget,
            read_limit,
        )?;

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
            snapshot_pending_vault: cut_pending_vault,
            snapshot_deferred_rows,
            snapshot_untracked_visibility_revision: cut_untracked_vis,
            staged_entity_count,
            _staging_first_pub_guard: candidate._staging_first_pub_guard,
        };

        // Phase 2c (`M-14` Stage 1): bounded off-lock multi-pass catch-up so
        // sustained concurrent writes during Phase 2b converge below
        // `OFF_LOCK_CONVERGED_ROWS` before entering the final publication lock.
        if !prepared.catch_up_off_lock_bounded(
            self,
            &candidate.manager,
            batch_byte_limit,
            read_limit,
        )? {
            return Ok(None);
        }

        Ok(Some(prepared))
    }

    fn stage_collection_indexes_off_lock(
        &self,
        pager: &Arc<Pager>,
        data_tree: &Arc<BTree>,
        secondary_specs: &BTreeMap<String, SecondaryIndexSpec>,
        format_version: u32,
        index_run_budget: usize,
        read_limit: usize,
    ) -> Result<Option<PreparedKeyIndex>, StoreError> {
        if self.config.resident_memory_bytes_max.is_none() {
            return Ok(None);
        }
        let num_runs = 1 + secondary_specs.len();
        let per_run_bytes = (index_run_budget / num_runs).max(128 * 1024);

        let mut indexed = true;
        let mut key_run = StagedPostingRun::default();
        let mut sec_builds: Vec<(String, SecondaryIndexSpec, StagedPostingRun)> = secondary_specs
            .iter()
            .map(|(name, spec)| (name.clone(), spec.clone(), StagedPostingRun::default()))
            .collect();

        let source = PagedCollection::new(Arc::clone(data_tree));
        let mut cursor = source.scan()?;
        let mut key_buf = [0u8; SECONDARY_KEY_BYTES_MAX];

        while let Some(record) = cursor.next_record(read_limit)? {
            let (entity, _) = match record.decode_with_budget(format_version, read_limit) {
                Ok(decoded) => decoded,
                Err(StoreError::ReadLimitExceeded { .. }) => return Ok(None),
                Err(error) => return Err(error),
            };
            if indexed {
                if matches!(&entity.data, EntityData::Row(row) if row.named.is_none()
                    && row.schema.is_none() && !row.columns.is_empty())
                {
                    indexed = false;
                    key_run = StagedPostingRun::default();
                } else if let Some(key) = SegmentKeyLookup::key(&entity) {
                    let fingerprint = reddb_file::native_key_index::fingerprint(key);
                    let candidate = reddb_file::native_key_index::encode_candidate(
                        &fingerprint,
                        entity.id.raw(),
                    );
                    key_run.push(&candidate);
                    if key_run.bytes() >= per_run_bytes {
                        key_run.spill(self, pager)?;
                    }
                }
            }
            for (_, spec, run) in &mut sec_builds {
                let Some(length) = spec.projector.project(&entity, &mut key_buf)? else {
                    continue;
                };
                if length > key_buf.len() {
                    return Err(StoreError::Serialization(
                        "secondary key exceeds its bounded buffer".into(),
                    ));
                }
                let mut posting = [0u8; SECONDARY_KEY_BYTES_MAX + 8];
                posting[..length].copy_from_slice(&key_buf[..length]);
                posting[length..length + 8].copy_from_slice(&entity.id.raw().to_be_bytes());
                run.push(&posting[..length + 8]);
                if run.bytes() >= per_run_bytes {
                    run.spill(self, pager)?;
                }
            }
        }
        drop(cursor);

        let key_tree = Self::new_derived_btree(pager)?;
        let mut sec_trees: Vec<(String, SecondaryIndexSpec, Arc<BTree>, StagedPostingRun)> =
            Vec::with_capacity(sec_builds.len());
        for (name, spec, run) in sec_builds {
            sec_trees.push((name, spec, Self::new_derived_btree(pager)?, run));
        }

        // Fast coalesce path: if no run spilled and the combined postings across
        // key + secondary indexes fit in a single paced batch, sort off-lock and
        // flush every index tree in one catalog publication.
        let total_small_spans: usize = (if indexed { key_run.spans.len() } else { 0 })
            + sec_trees
                .iter()
                .map(|(_, _, _, r)| r.spans.len())
                .sum::<usize>();
        let total_small_bytes: usize = (if indexed { key_run.bytes() } else { 0 })
            + sec_trees
                .iter()
                .map(|(_, _, _, r)| r.bytes())
                .sum::<usize>();
        let any_spilled = (indexed && !key_run.spilled.is_empty())
            || sec_trees.iter().any(|(_, _, _, r)| !r.spilled.is_empty());

        if !any_spilled
            && total_small_spans <= STAGED_INDEX_BATCH_POSTINGS
            && total_small_bytes <= STAGED_INDEX_BATCH_BYTES
        {
            let mut owned_batches: Vec<(Arc<BTree>, Vec<(Vec<u8>, Vec<u8>)>)> = Vec::new();
            if indexed && !key_run.is_empty() {
                for batch in key_run.take_sorted_batches() {
                    owned_batches.push((Arc::clone(&key_tree), batch));
                }
            }
            for (_, _, tree, run) in &mut sec_trees {
                if !run.is_empty() {
                    for batch in run.take_sorted_batches() {
                        owned_batches.push((Arc::clone(tree), batch));
                    }
                }
            }
            if !owned_batches.is_empty() {
                let refs: Vec<(&Arc<BTree>, &[(Vec<u8>, Vec<u8>)])> = owned_batches
                    .iter()
                    .map(|(tree, batch)| (tree, batch.as_slice()))
                    .collect();
                self.write_staged_trees_batch(&refs)?;
            }
        } else {
            if indexed && !key_run.is_empty() {
                key_run.finish_into(self, pager, &key_tree)?;
            }
            for (_, _, tree, run) in &mut sec_trees {
                let run = std::mem::take(run);
                if !run.is_empty() {
                    run.finish_into(self, pager, tree)?;
                }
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

        Ok(Some(PreparedKeyIndex {
            indexed,
            tree: key_tree,
            secondary,
        }))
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
        let _publication = self.vault_publication_lock.lock();
        let pager = self.pager.as_ref().expect("paged checkpoint");
        let _ownership = pager.lock_ownership_mutations();
        let commit = self.commit.as_ref().expect("logged checkpoint");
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
        for &(tree, records) in batches {
            if !records.is_empty() {
                tree.bulk_insert_sorted(records)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                self.retire_btree(Arc::clone(tree));
            }
        }
        self.flush_paged_registry()?;
        commit
            .finish_count_batch_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        fence.1 = false;
        Ok(())
    }

    fn apply_staged_primary_catchup(
        &self,
        tree: &Arc<BTree>,
        upserts: &[(Vec<u8>, Vec<u8>)],
        deletes: &[EntityId],
        batch_byte_limit: usize,
    ) -> Result<(), StoreError> {
        if upserts.is_empty() && deletes.is_empty() {
            return Ok(());
        }
        // Apply upserts in bounded ownership-epoch chunks so foreground writers
        // never experience a long lock hold during catch-up passes.
        let mut idx = 0usize;
        while idx < upserts.len() {
            let mut end = idx;
            let mut bytes = 0usize;
            while end < upserts.len() && (end - idx) < STAGED_PRIMARY_BATCH_ROWS {
                let entry_bytes = upserts[end].0.len() + upserts[end].1.len();
                if end > idx && bytes.saturating_add(entry_bytes) > batch_byte_limit {
                    break;
                }
                bytes = bytes.saturating_add(entry_bytes);
                end += 1;
            }
            let chunk = &upserts[idx..end];
            let chunk_deletes: &[EntityId] = if end == upserts.len() { deletes } else { &[] };
            self.apply_staged_primary_catchup_epoch(tree, chunk, chunk_deletes)?;
            idx = end;
        }
        if upserts.is_empty() && !deletes.is_empty() {
            self.apply_staged_primary_catchup_epoch(tree, &[], deletes)?;
        }
        Ok(())
    }

    fn apply_staged_primary_catchup_epoch(
        &self,
        tree: &Arc<BTree>,
        upserts: &[(Vec<u8>, Vec<u8>)],
        deletes: &[EntityId],
    ) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let pager = self.pager.as_ref().expect("paged checkpoint");
        let _ownership = pager.lock_ownership_mutations();
        let commit = self.commit.as_ref().expect("logged checkpoint");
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
        if !upserts.is_empty() {
            tree.upsert_batch_sorted(upserts)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        for id in deletes {
            let _ = tree
                .delete(&id.raw().to_be_bytes())
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        self.retire_btree(Arc::clone(tree));
        self.flush_paged_registry()?;
        commit
            .finish_count_batch_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        fence.1 = false;
        Ok(())
    }

    fn apply_staged_postings_catchup(&self, postings: PostingPlan<'_>) -> Result<(), StoreError> {
        if postings.is_empty() {
            return Ok(());
        }
        let touched: Vec<Arc<BTree>> = postings.trees().into_iter().map(Arc::clone).collect();
        let _publication = self.vault_publication_lock.lock();
        let pager = self.pager.as_ref().expect("paged checkpoint");
        let _ownership = pager.lock_ownership_mutations();
        let commit = self.commit.as_ref().expect("logged checkpoint");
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
        let _ = postings.apply(false)?;
        for tree in touched {
            self.retire_btree(tree);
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
        let mut rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(path.to_owned())
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(DurabilityMode::Strict)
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
}
