//! WAL-proven, bounded checkpoint changes to rows in a published disk generation.
use super::*;
use reddb_engine::storage::segment_key_lookup::SegmentKeyLookup;

use super::secondary_index::{SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX};
use reddb_engine::storage::collection_read::{EncodedRecord, PagedCollection};

pub(super) fn posting(
    projector: &dyn SecondaryIndexProjector,
    entity: &UnifiedEntity,
) -> Result<Option<Vec<u8>>, StoreError> {
    let mut key = [0; SECONDARY_KEY_BYTES_MAX];
    let Some(length) = projector.project(entity, &mut key)? else {
        return Ok(None);
    };
    let bytes = key.get(..length).ok_or_else(|| {
        StoreError::Serialization("secondary key exceeds its bounded buffer".into())
    })?;
    let mut posting = Vec::with_capacity(length + 8);
    posting.extend_from_slice(bytes);
    posting.extend_from_slice(&entity.id.raw().to_be_bytes());
    Ok(Some(posting))
}

/// Whether the published indexes of this entity can be kept up to date from
/// the entity alone. A row without column names could hide a `key`, and a
/// queue message has entries of its own. Vectors, nodes and edges have no key.
pub(super) fn classified_row(entity: &UnifiedEntity) -> bool {
    let classified = match &entity.data {
        EntityData::Row(row) => {
            row.named.is_some() || row.schema.is_some() || row.columns.is_empty()
        }
        EntityData::Vector(_) | EntityData::Node(_) | EntityData::Edge(_) => true,
        EntityData::TimeSeries(_) | EntityData::QueueMessage(_) => false,
    };
    classified && entity.branch_version().is_none()
}

/// What a checkpoint publishes for a changed row, as
/// `apply_sparse_checkpoint_tree` decides it. The postings of the row must be
/// those of that image.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PublishedImage {
    /// The row as it is.
    Row,
    /// The row without the mark of a delete whose transaction is still open.
    WithoutPendingDelete,
    /// Nothing new: the version is written by a transaction still open, and
    /// is revisited by the next checkpoint.
    Deferred,
}

pub(super) fn key_posting(row: &UnifiedEntity) -> Option<Vec<u8>> {
    let key = SegmentKeyLookup::key(row)?;
    let fingerprint = reddb_file::native_key_index::fingerprint(key);
    Some(reddb_file::native_key_index::encode_candidate(&fingerprint, row.id.raw()).to_vec())
}

struct TreePostingBucket<'a> {
    tree: &'a Arc<BTree>,
    added: Vec<(Vec<u8>, Vec<u8>)>,
    removed: Vec<Vec<u8>>,
    sorted: bool,
}

pub(super) struct PostingPlan<'a> {
    buckets: Vec<TreePostingBucket<'a>>,
    change_count: usize,
    payload_bytes: usize,
    limits: super::checkpoint_delta::PostingLimits,
}

#[derive(Default)]
pub(super) struct PostingApplyTiming {
    pub(super) inserted: usize,
    pub(super) removed: usize,
    pub(super) bulk_trees: u64,
    pub(super) sorted_trees: u64,
}

/// True iff `sorted_keys` is strictly increasing (no duplicates) AND its first
/// key is strictly greater than every existing key in `tree`.
///
/// Proves in ONE `cursor_seek` descent (`~3` page reads) both that every key in
/// `sorted_keys` is absent from `tree` and that `BTree::bulk_insert_sorted` can
/// append every key along the rightmost leaf chain without binary searches,
/// slot-array shifting, or root re-descents (`M-14` `c3`).
fn is_strictly_past_tree_tail<T>(
    tree: &BTree,
    sorted_keys: &[(Vec<u8>, T)],
) -> Result<bool, StoreError> {
    let Some((first_key, _)) = sorted_keys.first() else {
        return Ok(false);
    };
    if !sorted_keys.windows(2).all(|w| w[0].0 < w[1].0) {
        return Ok(false);
    }
    let mut cursor = tree
        .cursor_seek(first_key)
        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
    let next = cursor
        .next()
        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
    Ok(next.is_none())
}

impl<'a> PostingPlan<'a> {
    pub(super) fn new(limits: super::checkpoint_delta::PostingLimits) -> Self {
        Self {
            buckets: Vec::new(),
            change_count: 0,
            payload_bytes: 0,
            limits,
        }
    }

    fn retained_bytes(&self) -> usize {
        self.change_count
            .saturating_mul(std::mem::size_of::<(Vec<u8>, Vec<u8>)>())
            .saturating_add(self.payload_bytes)
    }

    /// What one entry of this plan takes, on average.
    pub(super) fn entry_bytes(&self) -> Option<usize> {
        self.retained_bytes().checked_div(self.change_count)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.change_count == 0
    }

    pub(super) fn len(&self) -> usize {
        self.change_count
    }

    fn bucket_mut(&mut self, tree: &'a Arc<BTree>) -> &mut TreePostingBucket<'a> {
        if let Some(pos) = self
            .buckets
            .iter()
            .position(|bucket| Arc::ptr_eq(bucket.tree, tree))
        {
            return &mut self.buckets[pos];
        }
        self.buckets.push(TreePostingBucket {
            tree,
            added: Vec::new(),
            removed: Vec::new(),
            sorted: true,
        });
        self.buckets.last_mut().expect("pushed bucket")
    }

    pub(super) fn add(
        &mut self,
        tree: &'a Arc<BTree>,
        before: Option<Vec<u8>>,
        after: Option<Vec<u8>>,
    ) -> Result<bool, StoreError> {
        if before == after {
            return Ok(true);
        }
        if self.change_count >= self.limits.entries {
            return Ok(super::checkpoint_delta::refused(
                "more index entries changed than a delta takes",
            ));
        }
        self.payload_bytes = self
            .payload_bytes
            .saturating_add(before.as_ref().map_or(0, Vec::capacity))
            .saturating_add(after.as_ref().map_or(0, Vec::capacity));
        self.change_count += 1;
        if self.retained_bytes() > self.limits.bytes {
            return Ok(super::checkpoint_delta::refused(
                "the changed index entries take more memory than a delta may",
            ));
        }
        let bucket = self.bucket_mut(tree);
        if let Some(key) = before {
            bucket.removed.push(key);
            bucket.sorted = false;
        }
        if let Some(key) = after {
            bucket.added.push((key, Vec::new()));
            bucket.sorted = false;
        }
        Ok(true)
    }

    /// Whether every entry to remove is in its tree and every entry to add is
    /// not. Asked per tree in key order, so a leaf answers for its
    /// neighbours: one descent per entry was a quarter of a delta's time.
    /// Sorts each bucket once and retains that order for [`Self::apply`].
    pub(super) fn matches_its_trees(&mut self) -> Result<bool, StoreError> {
        for bucket in &mut self.buckets {
            if !bucket.sorted {
                bucket.added.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                bucket.removed.sort_unstable();
                bucket.sorted = true;
            }
            if !bucket.removed.is_empty() {
                let mut probe = bucket.tree.sorted_probe();
                for key in &bucket.removed {
                    let found = probe
                        .contains(key)
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                    if !found {
                        return Ok(super::checkpoint_delta::refused(
                            "an index entry does not match its row",
                        ));
                    }
                }
            }
            if !bucket.added.is_empty() && !is_strictly_past_tree_tail(bucket.tree, &bucket.added)?
            {
                let mut probe = bucket.tree.sorted_probe();
                for (key, _) in &bucket.added {
                    let found = probe
                        .contains(key)
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                    if found {
                        return Ok(super::checkpoint_delta::refused(
                            "an index entry does not match its row",
                        ));
                    }
                }
            }
        }
        Ok(true)
    }

    /// Merge pre-validated, already-sorted posting additions from an off-lock
    /// [`PreparedSparseDelta`] into `tree`'s bucket in linear time with zero
    /// key clones, skipping any entity superseded by a post-prep mutation.
    fn merge_preverified_added(
        &mut self,
        tree: &'a Arc<BTree>,
        preverified: Vec<(Vec<u8>, EntityId)>,
        superseded: &std::collections::HashSet<EntityId>,
    ) {
        if preverified.is_empty() {
            return;
        }
        let bucket = self.bucket_mut(tree);
        if !bucket.sorted {
            bucket.added.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            bucket.removed.sort_unstable();
            bucket.sorted = true;
        }
        if bucket.added.is_empty() {
            if superseded.is_empty() {
                let count = preverified.len();
                bucket.added = preverified
                    .into_iter()
                    .map(|(key, _)| (key, Vec::new()))
                    .collect();
                self.change_count += count;
            } else {
                bucket.added.reserve(preverified.len());
                let mut count = 0usize;
                for (key, id) in preverified {
                    if !superseded.contains(&id) {
                        bucket.added.push((key, Vec::new()));
                        count += 1;
                    }
                }
                self.change_count += count;
            }
            return;
        }
        let existing = std::mem::take(&mut bucket.added);
        let mut merged = Vec::with_capacity(existing.len() + preverified.len());
        let mut pre_iter = preverified
            .into_iter()
            .filter(|(_, id)| !superseded.contains(id))
            .peekable();
        let mut ex_iter = existing.into_iter().peekable();
        let mut added_count = 0usize;
        while let (Some((pre_key, _)), Some((ex_key, _))) = (pre_iter.peek(), ex_iter.peek()) {
            if pre_key.as_slice() <= ex_key.as_slice() {
                let (key, _) = pre_iter.next().expect("peeked");
                merged.push((key, Vec::new()));
                added_count += 1;
            } else {
                merged.push(ex_iter.next().expect("peeked"));
            }
        }
        for (key, _) in pre_iter {
            merged.push((key, Vec::new()));
            added_count += 1;
        }
        merged.extend(ex_iter);
        bucket.added = merged;
        self.change_count += added_count;
    }

    pub(super) fn trees(&self) -> Vec<&'a Arc<BTree>> {
        self.buckets.iter().map(|bucket| bucket.tree).collect()
    }

    /// Add and remove the planned entries, each tree in one sorted pass
    /// instead of a descent and a leaf write for every entry.
    pub(super) fn apply(self) -> Result<PostingApplyTiming, StoreError> {
        let failed = |e: BTreeError| StoreError::Io(std::io::Error::other(e.to_string()));
        let mut timing = PostingApplyTiming::default();
        for mut bucket in self.buckets {
            if !bucket.sorted {
                bucket.added.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                bucket.removed.sort_unstable();
            }
            timing.inserted += bucket.added.len();
            timing.removed += bucket.removed.len();
            if bucket.added.len() > 1 && is_strictly_past_tree_tail(bucket.tree, &bucket.added)? {
                bucket
                    .tree
                    .bulk_insert_sorted(&bucket.added)
                    .map_err(failed)?;
                bucket.added.clear();
                timing.bulk_trees += 1;
            } else if !bucket.added.is_empty() {
                timing.sorted_trees += 1;
            }
            let removed: Vec<&[u8]> = bucket.removed.iter().map(Vec::as_slice).collect();
            if !bucket
                .tree
                .change_sorted(&removed, &bucket.added)
                .map_err(failed)?
            {
                return Err(StoreError::Serialization(
                    "validated index posting disappeared".into(),
                ));
            }
        }
        Ok(timing)
    }
}

/// Off-lock pre-verified, pre-projected sparse delta for one already-published
/// collection (`M-14` `c3`).
///
/// Holds ZERO `Arc<BTree>` references so published trees retain their exact
/// reader reference counts (`Arc::strong_count == 2` / `1`) when the final
/// publication cut runs under `vault_publication_lock`. Every tree identity
/// and sealed generation digest is re-checked under the fence before reuse,
/// and any row mutated after `snapshot_revisions` supersedes its pre-verified
/// entry and is validated authoritatively under lock.
struct PreparedSparsePayload {
    rows: HashMap<EntityId, super::checkpoint_delta::PreverifiedSparseRow>,
    /// Pre-sorted posting additions proven absent from their immutable trees
    /// off-lock. Slot 0 corresponds to `keys.tree`; slots `1..` correspond to
    /// `secondary_trees` in `BTreeMap` name order.
    pre_verified_postings: Vec<Vec<(Vec<u8>, EntityId)>>,
}

pub(crate) struct PreparedSparseDelta {
    collection: String,
    manager: std::sync::Weak<SegmentManager>,
    format_version: u32,
    previous_segments: Vec<(u64, u64)>,
    snapshot_revisions: Vec<(u64, u64)>,
    untracked_visibility_revision: u64,
    /// The transactions that created and deleted each prepared row. One of
    /// them may be open or rolled back when the fence is taken.
    transactions: Vec<(EntityId, u64, u64)>,
    pending_vault: std::collections::HashSet<EntityId>,
    base_max_id: Option<u64>,
    data_tree_ptr: usize,
    data_root: u32,
    data_sealed: (u32, [u8; 32]),
    keys_tree_ptr: usize,
    keys_indexed: bool,
    keys_sealed: Option<(u32, [u8; 32])>,
    secondary_trees: Vec<PreparedSecondaryTree>,
    payload: parking_lot::Mutex<Option<PreparedSparsePayload>>,
    changed_xid_high_water_mark: u64,
    /// Ownership epoch opened during off-lock overflow prewrite (`B-114b-2`),
    /// if overflow pages were streamed directly to disk before lock acquisition.
    prewrite_epoch: Option<u64>,
}

struct PreparedSecondaryTree {
    name: String,
    identity: super::secondary_index::SecondaryIndexIdentity,
    tree_ptr: usize,
    sealed: (u32, [u8; 32]),
}

/// From how many changed rows on a checkpoint has its page images kept ahead.
/// Below it they are a few syncs' worth, inside the checkpoint or before it.
const IMAGES_AHEAD_FROM_ROWS: usize = 64;

/// Images per log flush. A commit that arrives meanwhile waits for one flush
/// at most: 1 MiB.
const IMAGES_AHEAD_BATCH_PAGES: usize = 64;

/// An ownership epoch opened before the checkpoint that takes it over.
struct PrewriteStreamGuard<'a> {
    store: &'a UnifiedStore,
    pager: &'a Pager,
    epoch: Option<u64>,
    page_ids: Vec<u32>,
    io_failed: bool,
}
impl Drop for PrewriteStreamGuard<'_> {
    fn drop(&mut self) {
        if let Some(epoch) = self.epoch.take() {
            if self.io_failed {
                self.pager.fence_interrupted_ownership();
                self.store.volume_deltas.fail_prewrite_streaming(epoch);
            } else {
                self.store
                    .volume_deltas
                    .finish_prewrite_streaming(epoch, std::mem::take(&mut self.page_ids));
            }
        }
    }
}

impl UnifiedStore {
    fn sparse_delta_trees(&self) -> parking_lot::RwLockReadGuard<'_, HashMap<String, Arc<BTree>>> {
        #[cfg(test)]
        if let Some(ready) = lock_order_tests::AT_TREES.take() {
            assert!(
                self.btree_indices.try_read().is_none(),
                "publisher must own the tree map"
            );
            ready.send(()).unwrap();
            // Bound the real lock wait so a regression releases the versions
            // guard on unwind and lets the publishing thread finish.
            return self
                .btree_indices
                .try_read_for(lock_order_tests::LIMIT)
                .expect("sparse preparation blocked publication while waiting for the tree map");
        }
        self.btree_indices.read()
    }

    /// Open the ownership epoch of the next checkpoint ahead of it, only when
    /// no other pager mutator or background count build is active. The lock is
    /// held for the one record that begins the epoch.
    fn open_prewrite_epoch(
        &self,
        pager: &Pager,
        commit: &StoreCommitCoordinator,
    ) -> Result<Option<u64>, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let _ownership = pager.lock_ownership_mutations();
        if self.ownership_active_epoch.load(Ordering::Acquire) != 0
            || !self.volume_deltas.is_prewrite_idle()
            || !self.count_builds.read().is_empty()
        {
            return Ok(None);
        }
        let epoch = commit
            .next_page_ownership_epoch(self)
            .map_err(StoreError::Io)?;
        commit
            .begin_page_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        let started = self.volume_deltas.begin_prewrite_streaming(epoch);
        debug_assert!(started);
        Ok(Some(epoch))
    }

    /// Keep the old images of the row pages the next checkpoint will change,
    /// and take its block of free pages, while writers still run.
    ///
    /// A checkpoint overwrites the leaves of its changed rows in place, and
    /// the old image of each has to be durable before. With many tables and
    /// rows spread over them that is a page per changed row: writing those
    /// images was the longest part of the time the checkpoint held writers.
    ///
    /// Writers never change a published page, only a checkpoint does, so an
    /// image kept now is the one the checkpoint would keep. The checkpoint
    /// takes the epoch over and keeps the images that are still missing: of
    /// rows changed since, and of index pages.
    pub(crate) fn keep_page_images_ahead(&self) -> Result<(), StoreError> {
        let (Some(pager), Some(commit)) = (self.pager.as_ref(), self.commit.as_ref()) else {
            return Ok(());
        };
        if self.is_read_only()
            || self.config.resident_memory_bytes_max.is_none()
            || self.vault_publication_lock.is_owned_by_current_thread()
        {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let managers: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .filter(|(_, manager)| manager.has_backing())
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        let mut changed = Vec::new();
        let mut changed_rows = 0usize;
        for (name, manager) in managers {
            let (ids, deferred) = {
                let versions = self.checkpoint_versions.read();
                let version = versions
                    .get(&name)
                    .filter(|version| version.manager.ptr_eq(&Arc::downgrade(&manager)));
                (
                    version
                        .and_then(|version| manager.checkpoint_mutations_since(&version.segments)),
                    version.and_then(|version| version.deferred_rows.clone()),
                )
            };
            // A table that is copied whole goes to new pages.
            let Some(mut ids) = ids.filter(|ids| {
                !ids.is_empty() && self.delta_not_ready(&name, &manager, ids).is_none()
            }) else {
                continue;
            };
            // The checkpoint deletes these from the same leaves. The replaced
            // versions of rows are among them, and the journal has none.
            ids.extend(manager.backing_removed_rows());
            ids.extend(deferred.iter().flat_map(|rows| rows.iter().copied()));
            ids.sort_unstable();
            ids.dedup();
            changed_rows += ids.len();
            changed.push((name, ids));
        }
        if changed_rows < IMAGES_AHEAD_FROM_ROWS {
            return Ok(());
        }

        let mut guard = PrewriteStreamGuard {
            store: self,
            pager,
            epoch: None,
            page_ids: Vec::new(),
            io_failed: false,
        };
        // Declared after the guard: the handles are gone when the epoch is
        // handed over, and the checkpoint finds the trees to itself. No other
        // checkpoint can change a tree while the epoch is being prepared.
        let trees: Vec<(Arc<BTree>, Vec<EntityId>)> = {
            let _publication = self.vault_publication_lock.lock();
            let Some(epoch) = self.open_prewrite_epoch(pager, commit)? else {
                return Ok(());
            };
            guard.epoch = Some(epoch);
            let published = self.btree_indices.read();
            changed
                .into_iter()
                .filter_map(|(name, ids)| Some((Arc::clone(published.get(&name)?), ids)))
                .collect()
        };
        let epoch = guard.epoch.expect("epoch opened above");
        let mut kept = 0usize;
        let mut keep = |guard: &mut PrewriteStreamGuard<'_>, pages: &mut Vec<u32>| {
            guard.io_failed = true;
            let allocated = pager
                .prepare_page_writes(pages)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            guard.io_failed = false;
            guard.page_ids.extend(allocated);
            kept += pages.len();
            pages.clear();
            Ok::<_, StoreError>(())
        };
        let mut pages = Vec::with_capacity(IMAGES_AHEAD_BATCH_PAGES);
        'trees: for (tree, ids) in &trees {
            let mut probe = tree.sorted_probe();
            let mut last = None;
            for id in ids {
                let leaf = probe
                    .leaf_of(&id.raw().to_be_bytes())
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                if leaf == last {
                    continue;
                }
                last = leaf;
                pages.extend(leaf);
                if pages.len() == IMAGES_AHEAD_BATCH_PAGES {
                    keep(&mut guard, &mut pages)?;
                    if self.volume_deltas.is_prewrite_cancel_requested(epoch) {
                        break 'trees;
                    }
                }
            }
        }
        if !self.volume_deltas.is_prewrite_cancel_requested(epoch) {
            keep(&mut guard, &mut pages)?;
        }
        tracing::debug!(
            pages = kept,
            rows = changed_rows,
            took_ms = started.elapsed().as_millis() as u64,
            "kept old page images ahead of a checkpoint"
        );
        Ok(())
    }

    /// Prepare off-lock pre-verified WAL images and pre-sorted, tree-checked
    /// index postings for an already-published collection whose sparse delta
    /// fits within `CHECKPOINT_MUTATIONS_MAX`.
    ///
    /// Runs completely outside `admit_checkpoint()` and `vault_publication_lock`
    /// so concurrent foreground writers keep running across all cores while
    /// entity serialization, sequential WAL proof reads, posting projection,
    /// posting sorting, and immutable-tree existence checks execute.
    pub(super) fn prepare_sparse_cold_delta(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        budget: usize,
    ) -> Result<Option<PreparedSparseDelta>, StoreError> {
        let (Some(pager), Some(commit)) = (self.pager.as_ref(), self.commit.as_ref()) else {
            return Ok(None);
        };
        if !manager.has_backing() {
            return Ok(None);
        }
        let max_bytes = budget.min(16 * 1024 * 1024);
        if max_bytes < 256 * 1024 {
            return Ok(None);
        }

        // Brief read-only snapshot of published tree handles & visibility state.
        // All `Arc<BTree>` handles are dropped BEFORE returning so `strong_count`
        // returns to baseline before `sparse_cold_row_tree` runs under lock.
        let (
            format_version,
            previous_segments,
            snapshot_revisions,
            untracked_visibility_revision,
            excluded_xids,
            pending_vault,
            base_max_id,
            data_tree,
            data_sealed,
            keys_tree,
            keys_indexed,
            keys_sealed,
            secondary_handles,
            ids,
        ) = {
            let (_, excluded, untracked_vis) = self.snapshot_manager.get().map_or_else(
                || (0, std::collections::HashSet::new(), 0),
                |s| s.checkpoint_projection_state(),
            );
            let pending = self.pending_vault_versions.read().clone();
            let hidden_graph_ids = self
                .resident
                .snapshot_excluded_graph_ids(&pending, &excluded);
            if self
                .resident
                .collections_referencing_excluded(&hidden_graph_ids, &pending, &excluded)
                .contains(collection)
            {
                return Ok(None);
            }
            // Match publication's lock order. It holds the tree map for writing
            // while it replaces checkpoint versions.
            let trees = self.sparse_delta_trees();
            let versions = self.checkpoint_versions.read();
            let Some(previous) = versions.get(collection) else {
                return Ok(None);
            };
            if !previous.manager.ptr_eq(&Arc::downgrade(manager))
                || previous.format_version != self.format_version()
                || previous.untracked_visibility_revision != untracked_vis
                || *previous.pending_vault != pending
                || previous.deferred_rows.is_none()
            {
                return Ok(None);
            }
            let Some(data_tree) = trees
                .get(collection)
                .filter(|t| t.has_page_proofs() && t.root_page_id() != 0)
                .cloned()
            else {
                return Ok(None);
            };
            let Some(data_sealed) = data_tree.sealed_primary_image() else {
                return Ok(None);
            };
            let generations = self.key_indices.read();
            let Some(keys) = generations.get(collection) else {
                return Ok(None);
            };
            if !keys.source.ptr_eq(&Arc::downgrade(&data_tree)) {
                return Ok(None);
            }
            let declared = self.secondary_index_specs.read();
            let specs = declared.get(collection);
            if keys.secondary.len() != specs.map_or(0, |s| s.len())
                || keys.secondary.iter().any(|(name, index)| {
                    specs.and_then(|s| s.get(name)).is_none_or(|spec| {
                        spec.identity != index.identity
                            && !spec.predecessors.contains(&index.identity)
                    })
                })
            {
                return Ok(None);
            }
            let mut sec_handles = Vec::with_capacity(keys.secondary.len());
            if let Some(specs) = specs {
                for (name, index) in &keys.secondary {
                    let Some(sealed) = index.tree.sealed_primary_image() else {
                        return Ok(None);
                    };
                    sec_handles.push((
                        name.clone(),
                        index.identity.clone(),
                        Arc::clone(&index.tree),
                        sealed,
                        Arc::clone(&specs[name].projector),
                    ));
                }
            }
            let Some(base_max_id) = manager
                .backing_source()
                .and_then(|src| src.max_entity_id())
                .map(|id| id.raw())
            else {
                return Ok(None);
            };
            let snapshot_revisions = manager.checkpoint_revisions();
            let Some(mutated) = manager.checkpoint_mutations_since(&previous.segments) else {
                return Ok(None);
            };
            if mutated.len() < super::impl_pages::CHECKPOINT_BATCH_ROWS
                || mutated.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
            {
                return Ok(None);
            }
            let mut ids: Vec<EntityId> = mutated;
            ids.sort_unstable();
            ids.dedup();
            (
                self.format_version(),
                previous.segments.clone(),
                snapshot_revisions,
                untracked_vis,
                excluded,
                pending,
                Some(base_max_id),
                data_tree,
                data_sealed,
                Arc::clone(&keys.tree),
                keys.indexed,
                keys.tree.sealed_primary_image(),
                sec_handles,
                ids,
            )
        };

        let prep_started = std::time::Instant::now();
        let dense_rows = self.dense_checkpoint_rows(collection);
        let mut snapshot_revisions = snapshot_revisions;
        // Off-lock WAL reads re-verify generation after reading so a concurrent
        // checkpoint truncation cleanly aborts preparation instead of erroring.
        let mut wal_reader = super::checkpoint_wal::CheckpointWalReader::new(self, true);

        let mut rows = HashMap::with_capacity(ids.len());
        let mut transactions = Vec::with_capacity(ids.len());
        let slot_count = 1 + secondary_handles.len();
        let mut pre_verified_postings: Vec<Vec<(Vec<u8>, EntityId)>> = (0..slot_count)
            .map(|slot| {
                if slot == 0 && !keys_indexed {
                    Vec::new()
                } else {
                    Vec::with_capacity(ids.len())
                }
            })
            .collect();
        let mut used_bytes = 0usize;
        let mut changed_xid_high_water_mark = 0u64;
        let mut secondary_after: Vec<Option<Vec<u8>>> = Vec::with_capacity(secondary_handles.len());
        let mut superseded_during_prep: std::collections::HashSet<EntityId> =
            std::collections::HashSet::new();

        const MAX_SPARSE_OFF_LOCK_CATCHUP_PASSES: usize = 2;
        const SPARSE_CATCHUP_MIN_ROWS: usize = 64;
        const PREWRITE_CHUNK_ROWS: usize = 256;
        const PREWRITE_CHUNK_BYTES: usize = 4 * 1024 * 1024;
        const PREWRITE_MIN_TOTAL_BYTES: usize = 128 * 1024;
        const PREENCODED_ROW_META_COST: usize = 96;

        let mut prewrite_guard = PrewriteStreamGuard {
            store: self,
            pager,
            epoch: None,
            page_ids: Vec::new(),
            io_failed: false,
        };
        let mut prewrite_disabled = false;
        let mut overflow_chunk: Vec<(EntityId, Vec<u8>)> = Vec::new();
        let mut overflow_chunk_bytes = 0usize;
        let mut prewrite_ms = 0u64;

        let flush_overflow_chunk = |chunk: &mut Vec<(EntityId, Vec<u8>)>,
                                    chunk_bytes: &mut usize,
                                    rows: &mut HashMap<
            EntityId,
            super::checkpoint_delta::PreverifiedSparseRow,
        >,
                                    used_bytes: &mut usize,
                                    guard: &mut PrewriteStreamGuard<'_>,
                                    disabled: &mut bool,
                                    prewrite_ms: &mut u64,
                                    force_if_small: bool|
         -> Result<(), StoreError> {
            if chunk.is_empty() {
                return Ok(());
            }
            if *disabled
                || (guard.epoch.is_none()
                    && !force_if_small
                    && *chunk_bytes < PREWRITE_MIN_TOTAL_BYTES)
            {
                for (id, bytes) in chunk.drain(..) {
                    let extra = bytes.capacity().saturating_sub(PREENCODED_ROW_META_COST);
                    if used_bytes.saturating_add(extra) <= max_bytes {
                        *used_bytes = used_bytes.saturating_add(extra);
                        rows.insert(
                            id,
                            super::checkpoint_delta::PreverifiedSparseRow {
                                key: id.raw().to_be_bytes().to_vec(),
                                payload: super::checkpoint_delta::PreverifiedRowPayload::Raw(bytes),
                                is_insert: true,
                            },
                        );
                    }
                }
                *chunk_bytes = 0;
                return Ok(());
            }
            if guard.epoch.is_none() {
                match self.open_prewrite_epoch(pager, commit)? {
                    Some(epoch) => guard.epoch = Some(epoch),
                    None => {
                        *disabled = true;
                        for (id, bytes) in chunk.drain(..) {
                            let extra = bytes.capacity().saturating_sub(PREENCODED_ROW_META_COST);
                            if used_bytes.saturating_add(extra) <= max_bytes {
                                *used_bytes = used_bytes.saturating_add(extra);
                                rows.insert(
                                    id,
                                    super::checkpoint_delta::PreverifiedSparseRow {
                                        key: id.raw().to_be_bytes().to_vec(),
                                        payload:
                                            super::checkpoint_delta::PreverifiedRowPayload::Raw(
                                                bytes,
                                            ),
                                        is_insert: true,
                                    },
                                );
                            }
                        }
                        *chunk_bytes = 0;
                        return Ok(());
                    }
                }
            }
            let epoch = guard.epoch.expect("prewrite epoch active");
            if self.volume_deltas.is_prewrite_cancel_requested(epoch) {
                *disabled = true;
                for (id, bytes) in chunk.drain(..) {
                    let extra = bytes.capacity().saturating_sub(PREENCODED_ROW_META_COST);
                    if used_bytes.saturating_add(extra) <= max_bytes {
                        *used_bytes = used_bytes.saturating_add(extra);
                        rows.insert(
                            id,
                            super::checkpoint_delta::PreverifiedSparseRow {
                                key: id.raw().to_be_bytes().to_vec(),
                                payload: super::checkpoint_delta::PreverifiedRowPayload::Raw(bytes),
                                is_insert: true,
                            },
                        );
                    }
                }
                *chunk_bytes = 0;
                return Ok(());
            }
            #[cfg(test)]
            if let Some(hook) = BEFORE_OVERFLOW_PAGES.take() {
                hook();
            }
            let started = std::time::Instant::now();
            let val_refs: Vec<&[u8]> = chunk.iter().map(|(_, b)| b.as_slice()).collect();
            guard.io_failed = true;
            let batch = reddb_engine::storage::btree::value_layout::prewrite_overflow_batch(
                pager.as_ref(),
                &val_refs,
            )
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            guard.io_failed = false;
            *prewrite_ms = prewrite_ms.saturating_add(started.elapsed().as_millis() as u64);

            if batch.first_oversize.is_some() || batch.cells.len() != chunk.len() {
                for &(pid, _) in &batch.overflow_proofs {
                    guard.page_ids.push(pid);
                }
                *disabled = true;
                chunk.clear();
                *chunk_bytes = 0;
                return Ok(());
            }

            let mut proof_cursor = 0usize;
            let mut batch_pages = 0usize;
            for ((id, _raw_bytes), (idx, cell)) in chunk.drain(..).zip(batch.cells) {
                let _ = idx;
                let overflow_proofs = match reddb_file::decode_btree_value_cell(&cell) {
                    Ok(reddb_file::BTreeValueCell::Pointer {
                        head_page_id,
                        total_len,
                        ..
                    }) => {
                        let n_pages =
                            reddb_engine::storage::overflow::pages_needed(total_len as usize);
                        let end = proof_cursor + n_pages;
                        let slice = &batch.overflow_proofs[proof_cursor..end];
                        debug_assert_eq!(slice[0].0, head_page_id);
                        proof_cursor = end;
                        for &(pid, _) in slice {
                            guard.page_ids.push(pid);
                        }
                        batch_pages += n_pages;
                        slice.to_vec()
                    }
                    Ok(reddb_file::BTreeValueCell::Inline { .. }) => Vec::new(),
                    Err(e) => {
                        return Err(StoreError::Serialization(e.to_string()));
                    }
                };
                rows.insert(
                    id,
                    super::checkpoint_delta::PreverifiedSparseRow {
                        key: id.raw().to_be_bytes().to_vec(),
                        payload: super::checkpoint_delta::PreverifiedRowPayload::Preencoded(
                            super::checkpoint_delta::PreencodedSparseCell {
                                cell,
                                overflow_proofs,
                            },
                        ),
                        is_insert: true,
                    },
                );
            }
            debug_assert_eq!(proof_cursor, batch.overflow_proofs.len());
            if batch_pages > 0 {
                self.volume_deltas
                    .note_off_lock_overflow_prewritten(batch_pages);
            }
            *chunk_bytes = 0;
            Ok(())
        };

        let mut pending_ids = ids;

        for pass in 0..=MAX_SPARSE_OFF_LOCK_CATCHUP_PASSES {
            // Snapshot only lightweight WAL references under a brief read lock and
            // drop `checkpoint_durable_rows` IMMEDIATELY so concurrent writers
            // calling `remember_precomputed_checkpoint_rows` (`write()`) never
            // block behind off-lock delta preparation!
            let mut row_work: Vec<(
                EntityId,
                Option<super::checkpoint_wal::WalRowReference>,
                Option<Vec<u8>>,
            )> = {
                let retained = self.checkpoint_durable_rows.read();
                let has_cached_rows = retained.has_cached_rows();
                let mut work = Vec::with_capacity(pending_ids.len());
                for id in pending_ids {
                    // Only pre-verify strictly append-only rows above `base_max_id`
                    // so updates/deletes/deferred rows pass through authoritative
                    // under-lock handling without extra base B-tree reads off-lock.
                    if base_max_id.is_none_or(|max_id| id.raw() <= max_id)
                        || pending_vault.contains(&id)
                        || superseded_during_prep.contains(&id)
                    {
                        continue;
                    }
                    let reference = retained.get_reference(collection, id);
                    let cached = if has_cached_rows {
                        retained.get_cached_row(collection, id).cloned()
                    } else {
                        None
                    };
                    if reference.is_some() || cached.is_some() {
                        work.push((id, reference, cached));
                    }
                }
                work
            };
            // Sort by `(lane, offset)` so `CheckpointWalReader` reads the WAL file
            // in one sequential forward sweep even when concurrent writer threads
            // enqueued batches out of EntityId order.
            row_work.sort_unstable_by_key(|(id, reference, _)| match reference {
                Some(r) => (0u8, r.lane, r.offset, id.raw()),
                None => (1u8, 0u8, 0u64, id.raw()),
            });

            let mut pass_added = 0usize;
            for (id, reference, cached) in row_work {
                let metadata = manager.get_metadata(id);
                let plain_record = reference.map_or_else(
                    || {
                        cached.as_ref().is_some_and(|bytes| {
                            reddb_file::NativeEntityRecordFrame::has_plain_header(bytes)
                        })
                    },
                    |proof| proof.plain_record,
                );
                secondary_after.clear();
                let mut secondary_err = None;
                let row_info = manager.get_with(id, |entity| {
                    if !classified_row(entity)
                        || excluded_xids.contains(&entity.xmin)
                        || (entity.xmax != 0 && excluded_xids.contains(&entity.xmax))
                        || entity.branch_version().is_some()
                    {
                        return None;
                    }
                    let raw = if plain_record {
                        reddb_engine::storage::metadata_codec::serialize_entity_record(
                            entity,
                            metadata.as_ref(),
                            format_version,
                        )
                    } else {
                        Self::serialize_entity_record(entity, metadata.as_ref(), format_version)
                    };
                    let compression = dense_rows.as_ref().and_then(|select| select(entity));
                    let projected = if plain_record || compression.is_some() {
                        let encoded = serialize_paged_entity_record_with_compression(
                            entity,
                            metadata.as_ref(),
                            format_version,
                            compression,
                        );
                        (encoded != raw).then_some(encoded)
                    } else {
                        None
                    };
                    let paged_proof = plain_record && compression.is_none();
                    let key_p = if keys_indexed {
                        key_posting(entity)
                    } else {
                        None
                    };
                    for (_, _, _, _, projector) in &secondary_handles {
                        match posting(projector.as_ref(), entity) {
                            Ok(p) => secondary_after.push(p),
                            Err(err) => {
                                secondary_err = Some(err);
                                return None;
                            }
                        }
                    }
                    Some((
                        raw,
                        projected,
                        paged_proof,
                        key_p,
                        entity.max_transaction_id(),
                        (id, entity.xmin, entity.xmax),
                    ))
                });
                if let Some(err) = secondary_err {
                    return Err(err);
                }
                let Some(Some((raw, projected, paged_proof, key_p, max_xid, writers))) = row_info
                else {
                    continue;
                };
                let alternative = projected.as_ref().filter(|_| paged_proof);
                let verified = if cached.as_ref() == Some(&raw)
                    || alternative.is_some_and(|bytes| cached.as_ref() == Some(bytes))
                {
                    true
                } else if let Some(reference) = reference {
                    match wal_reader.checkpoint_row_matches(reference, &raw) {
                        Ok(true) => true,
                        Ok(false) => match alternative {
                            Some(bytes) => wal_reader.checkpoint_row_matches(reference, bytes)?,
                            None => false,
                        },
                        Err(_) => {
                            // A concurrent WAL truncation or transient mismatch aborts
                            // speculative off-lock prep cleanly; in-lock validation
                            // remains authoritative.
                            return Ok(None);
                        }
                    }
                } else {
                    false
                };
                if !verified {
                    continue;
                }
                let final_bytes = projected.unwrap_or(raw);
                let postings_cost = key_p.as_ref().map_or(0, Vec::capacity)
                    + secondary_after
                        .iter()
                        .map(|p| p.as_ref().map_or(0, Vec::capacity))
                        .sum::<usize>();
                let overflow_eligible = !prewrite_disabled
                    && final_bytes.len()
                        > reddb_engine::storage::btree::value_layout::OVERFLOW_THRESHOLD
                    && final_bytes.len()
                        <= reddb_engine::storage::btree::value_layout::MAX_VALUE_SIZE;
                let row_cost = if overflow_eligible {
                    PREENCODED_ROW_META_COST + postings_cost
                } else {
                    final_bytes.capacity() + postings_cost + 72
                };
                if used_bytes.saturating_add(row_cost) > max_bytes {
                    break;
                }
                used_bytes = used_bytes.saturating_add(row_cost);
                changed_xid_high_water_mark = changed_xid_high_water_mark.max(max_xid);
                transactions.push(writers);
                if overflow_eligible {
                    overflow_chunk_bytes = overflow_chunk_bytes.saturating_add(final_bytes.len());
                    overflow_chunk.push((id, final_bytes));
                    if overflow_chunk.len() >= PREWRITE_CHUNK_ROWS
                        || overflow_chunk_bytes >= PREWRITE_CHUNK_BYTES
                    {
                        flush_overflow_chunk(
                            &mut overflow_chunk,
                            &mut overflow_chunk_bytes,
                            &mut rows,
                            &mut used_bytes,
                            &mut prewrite_guard,
                            &mut prewrite_disabled,
                            &mut prewrite_ms,
                            false,
                        )?;
                    }
                } else {
                    rows.insert(
                        id,
                        super::checkpoint_delta::PreverifiedSparseRow {
                            key: id.raw().to_be_bytes().to_vec(),
                            payload: super::checkpoint_delta::PreverifiedRowPayload::Raw(
                                final_bytes,
                            ),
                            is_insert: true,
                        },
                    );
                }
                if let Some(kp) = key_p {
                    pre_verified_postings[0].push((kp, id));
                }
                for (idx, p) in secondary_after.iter_mut().enumerate() {
                    if let Some(pk) = p.take() {
                        pre_verified_postings[idx + 1].push((pk, id));
                    }
                }
                pass_added += 1;
            }
            if !overflow_chunk.is_empty()
                && (prewrite_guard.epoch.is_some()
                    || overflow_chunk_bytes >= PREWRITE_MIN_TOTAL_BYTES)
            {
                let force_if_small = prewrite_guard.epoch.is_some();
                flush_overflow_chunk(
                    &mut overflow_chunk,
                    &mut overflow_chunk_bytes,
                    &mut rows,
                    &mut used_bytes,
                    &mut prewrite_guard,
                    &mut prewrite_disabled,
                    &mut prewrite_ms,
                    force_if_small,
                )?;
            }
            if pass > 0 && pass_added > 0 {
                self.volume_deltas.note_off_lock_catchup(pass_added);
            }
            if pass == MAX_SPARSE_OFF_LOCK_CATCHUP_PASSES || used_bytes >= max_bytes {
                break;
            }
            // Linearizable bounded off-lock catch-up: capture `next_revisions`
            // BEFORE reading `checkpoint_mutations_since(&snapshot_revisions)`
            // so `tail_ids` is a superset of `(snapshot_revisions, next_revisions]`.
            // Any ID already pre-verified in an earlier pass is stripped from
            // `rows` + `pre_verified_postings` and left for authoritative
            // under-lock validation; new append-only tail rows are pre-verified
            // right here off-lock so `off_lock_tail_rows` shrinks near zero.
            let next_revisions = manager.checkpoint_revisions();
            if next_revisions == snapshot_revisions {
                break;
            }
            let Some(mut tail_ids) = manager.checkpoint_mutations_since(&snapshot_revisions) else {
                break;
            };
            tail_ids.sort_unstable();
            tail_ids.dedup();
            if tail_ids.len() < SPARSE_CATCHUP_MIN_ROWS
                || rows.len().saturating_add(tail_ids.len())
                    > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
            {
                break;
            }
            let mut next_batch = Vec::with_capacity(tail_ids.len());
            for id in tail_ids {
                if rows.remove(&id).is_some() {
                    superseded_during_prep.insert(id);
                } else {
                    next_batch.push(id);
                }
            }
            snapshot_revisions = next_revisions;
            if next_batch.is_empty() {
                break;
            }
            pending_ids = next_batch;
        }
        drop(wal_reader);
        if !overflow_chunk.is_empty() {
            let force_if_small = prewrite_guard.epoch.is_some();
            flush_overflow_chunk(
                &mut overflow_chunk,
                &mut overflow_chunk_bytes,
                &mut rows,
                &mut used_bytes,
                &mut prewrite_guard,
                &mut prewrite_disabled,
                &mut prewrite_ms,
                force_if_small,
            )?;
        }
        if !superseded_during_prep.is_empty() {
            for id in &superseded_during_prep {
                rows.remove(id);
            }
            for postings in &mut pre_verified_postings {
                postings.retain(|(_, id)| !superseded_during_prep.contains(id));
            }
        }
        let verify_ms = prep_started.elapsed().as_millis() as u64;

        if rows.is_empty() {
            return Ok(None);
        }

        // Sort each index tree's posting additions AND verify absence against
        // the immutable published index trees COMPLETELY OFF-LOCK.
        let probe_started = std::time::Instant::now();
        for postings in &mut pre_verified_postings {
            postings.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
        if keys_indexed
            && !pre_verified_postings[0].is_empty()
            && !is_strictly_past_tree_tail(&keys_tree, &pre_verified_postings[0])?
        {
            let mut probe = keys_tree.sorted_probe();
            for (key, _) in &pre_verified_postings[0] {
                if probe
                    .contains(key)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                {
                    return Ok(None);
                }
            }
        }
        for (idx, (_, _, sec_tree, _, _)) in secondary_handles.iter().enumerate() {
            let postings = &pre_verified_postings[idx + 1];
            if postings.is_empty() || is_strictly_past_tree_tail(sec_tree, postings)? {
                continue;
            }
            let mut probe = sec_tree.sorted_probe();
            for (key, _) in postings {
                if probe
                    .contains(key)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                {
                    return Ok(None);
                }
            }
        }
        let probe_ms = probe_started.elapsed().as_millis() as u64;

        // If we prewrote overflow pages off-lock, issue a reader-safe
        // `sync_file_data()` completely OUTSIDE `vault_publication_lock` so
        // the subsequent under-lock `pager.sync()` only flushes the small set
        // of modified B-tree leaf/proof/catalog pages (`B-114b-2`).
        let mut presync_ms = 0u64;
        let prewritten_pages = prewrite_guard.page_ids.len();
        let prewrite_epoch = if let Some(epoch) = prewrite_guard.epoch.take() {
            if !prewrite_guard.page_ids.is_empty()
                && !self.volume_deltas.is_prewrite_cancel_requested(epoch)
            {
                let sync_started = std::time::Instant::now();
                if let Err(err) = pager.sync_file_data() {
                    pager.fence_interrupted_ownership();
                    self.volume_deltas.fail_prewrite_streaming(epoch);
                    return Err(StoreError::Io(std::io::Error::other(err.to_string())));
                }
                presync_ms = sync_started.elapsed().as_millis() as u64;
            }
            let page_ids = std::mem::take(&mut prewrite_guard.page_ids);
            self.volume_deltas
                .finish_prewrite_streaming(epoch, page_ids);
            Some(epoch)
        } else {
            None
        };

        if verify_ms + probe_ms + presync_ms
            >= super::impl_pages::CHECKPOINT_PHASES_REPORTED_FROM_MS
        {
            tracing::info!(
                collection,
                rows = rows.len(),
                verify_ms,
                prewrite_ms,
                probe_ms,
                presync_ms,
                prewritten_pages,
                "prepared off-lock sparse cold delta"
            );
        }

        let data_tree_ptr = Arc::as_ptr(&data_tree) as usize;
        let data_root = data_tree.root_page_id();
        let keys_tree_ptr = Arc::as_ptr(&keys_tree) as usize;
        let secondary_trees = secondary_handles
            .into_iter()
            .map(|(name, identity, sec_tree, sealed, _)| {
                let tree_ptr = Arc::as_ptr(&sec_tree) as usize;
                drop(sec_tree);
                PreparedSecondaryTree {
                    name,
                    identity,
                    tree_ptr,
                    sealed,
                }
            })
            .collect();
        // Explicitly release temporary tree handles before returning.
        drop(keys_tree);
        drop(data_tree);

        self.volume_deltas.note_off_lock_prepared();
        Ok(Some(PreparedSparseDelta {
            collection: collection.to_owned(),
            manager: Arc::downgrade(manager),
            format_version,
            previous_segments,
            snapshot_revisions,
            untracked_visibility_revision,
            transactions,
            pending_vault,
            base_max_id,
            data_tree_ptr,
            data_root,
            data_sealed,
            keys_tree_ptr,
            keys_indexed,
            keys_sealed,
            secondary_trees,
            payload: parking_lot::Mutex::new(Some(PreparedSparsePayload {
                rows,
                pre_verified_postings,
            })),
            changed_xid_high_water_mark,
            prewrite_epoch,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn sparse_cold_row_tree(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        backing_wait: Option<std::time::Duration>,
        prepared_delta: Option<&PreparedSparseDelta>,
        mut adopted_prewrite: Option<(u64, &mut std::collections::HashSet<u32>)>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        let started = std::time::Instant::now();
        // Postings are reconciled against the image this checkpoint publishes
        // for each row: a version of a transaction still open is deferred and
        // a delete it has not committed is left out, as the data tree does.
        // The rows the previous checkpoint deferred are revisited here; only an
        // unknown set of them (more than the bounded list) needs the copy.
        let Some(deferred) = previous.deferred_rows.as_ref() else {
            return super::checkpoint_delta::declined(
                "the previous checkpoint deferred more rows than it lists",
            );
        };
        if self.commit.is_none() || self.ownership_active_epoch.load(Ordering::Acquire) == 0 {
            return super::checkpoint_delta::declined("no ownership epoch");
        }
        // A checkpoint that deferred rows leaves the changed rows resident
        // (its base is not installed again until nothing is deferred). The
        // delta then covers what changed since that checkpoint's segments
        // and the rows it deferred: every row whose image can differ.
        if previous.pending_vault != current.pending_vault {
            return super::checkpoint_delta::declined("the vault rows changed");
        }
        let generations = self.key_indices.read();
        let Some(keys) = generations.get(collection) else {
            return super::checkpoint_delta::declined("the collection has no published key index");
        };
        if !keys.source.ptr_eq(&Arc::downgrade(tree)) {
            return super::checkpoint_delta::declined(
                "the key index was built from another data tree",
            );
        }
        let declared = self.secondary_index_specs.read();
        let specs = declared.get(collection);
        // Include internal visibility/count projections, not just declared SQL
        // indexes. Every published tree needs its exact deterministic projector.
        // Missing/new definitions and pinned generations retain replacement.
        // An index published before columns were appended to the schema has
        // the same key for every row under its current identity: the delta
        // applies to it, and it is published under that identity.
        if keys.secondary.len() != specs.map_or(0, |s| s.len())
            || keys.secondary.iter().any(|(name, index)| {
                specs.and_then(|s| s.get(name)).is_none_or(|spec| {
                    spec.identity != index.identity && !spec.predecessors.contains(&index.identity)
                })
            })
        {
            // A projection built in the background is declared before it is
            // published, and its build reads the data tree a delta would change.
            let building = specs.is_some_and(|specs| {
                specs
                    .iter()
                    .any(|(name, spec)| spec.deferred && !keys.secondary.contains_key(name))
            });
            return super::checkpoint_delta::declined(if building {
                "an index of the collection is still being built"
            } else {
                "the published indexes are not the declared ones"
            });
        }
        let relabeled: Vec<(String, super::secondary_index::SecondaryIndexIdentity)> = keys
            .secondary
            .iter()
            .filter_map(|(name, index)| {
                let spec = specs?.get(name)?;
                (spec.identity != index.identity).then(|| (name.clone(), spec.identity.clone()))
            })
            .collect();
        if !super::checkpoint_delta::readers_leave(|| {
            keys.secondary.iter().any(|(_, index)| {
                Arc::strong_count(&index.tree) != 1 || index.tree.has_retirement_readers()
            })
        }) {
            return super::checkpoint_delta::declined_by_reader("a reader holds an index tree");
        }
        let Some(ids) = manager.checkpoint_mutations_since(&previous.segments) else {
            return super::checkpoint_delta::declined(
                "the mutation journal no longer reaches the previous checkpoint",
            );
        };
        let root_before = tree.root_page_id();
        // A checkpoint that can defer this collection waits for a reader of
        // its base no longer than it chose; one that cannot waits as long as
        // a copy of the collection would be worth.
        let wait = backing_wait.unwrap_or(std::time::Duration::MAX);
        let outcome = manager
            .try_with_unshared_backing_source_delta_within(
                root_before,
                crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX,
                wait,
                |source, removed| {
                    let mut changed_xid_high_water_mark = 0;
                    // The live manager includes inserts omitted from the durable image.
                    // The sorted union below visits each changed or deferred ID once.
                    let mut published_count = manager.count() as u64;
                    let result = (|| {
                        // The store and the sole backing source are the only tree owners.
                        // Owned cursors can outlive their source: check their separate pin.
                        if Arc::strong_count(tree) != 2 || tree.has_retirement_readers() {
                            return super::checkpoint_delta::declined_by_reader(
                                "a reader holds the data tree",
                            );
                        }
                        // Why the key index cannot take this delta's changes,
                        // if it cannot: a reader of it can leave, a collection
                        // whose rows it does not index stays that way.
                        let keys_refusal = if !keys.indexed {
                            Some(super::checkpoint_delta::Declined {
                                reason: "the collection has rows its key index does not cover",
                                reader: false,
                            })
                        } else if Arc::strong_count(&keys.tree) != 2
                            || keys.tree.has_retirement_readers()
                        {
                            Some(super::checkpoint_delta::Declined {
                                reason: "the key index is shared with a reader",
                                reader: true,
                            })
                        } else if !PagedCollection::with_key_index(
                            Arc::clone(tree),
                            Arc::clone(&keys.tree),
                        )
                        .shares_trees_with(source)
                        {
                            Some(super::checkpoint_delta::Declined {
                                reason: "the base was not built from the published key index",
                                reader: false,
                            })
                        } else {
                            None
                        };
                        let ids: std::collections::BTreeSet<_> = ids
                            .iter()
                            .chain(removed)
                            .chain(deferred.iter())
                            .copied()
                            .collect();
                        // Bound projection work separately from retained memory. Visibility
                        // and equality keys are usually much shorter than the codec maximum.
                        let limits = self.posting_limits();
                        let posting_count = ids.len().saturating_mul(keys.secondary.len());
                        let max_changes =
                            crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
                        if ids.len() > max_changes || posting_count > limits.entries {
                            return super::checkpoint_delta::declined(
                                "too many changed rows or index entries for a delta",
                            );
                        }
                        let mut data_deletes = Vec::new();
                        let mut postings = PostingPlan::new(limits);
                        // `ids` ascend, and so do their keys: one leaf answers
                        // for the rows that follow it. Any append-only insert
                        // strictly above `base_max_id` has no published predecessor.
                        let base_max_id = source.max_entity_id().map(|id| id.raw());

                        // Validate whether our off-lock `PreparedSparseDelta`
                        // matches the exact immutable tree generation & state.
                        let usable_prep = prepared_delta.and_then(|prep| {
                            let valid = prep.collection == collection
                                && prep.manager.ptr_eq(&Arc::downgrade(manager))
                                && prep.format_version == self.format_version()
                                && prep.previous_segments == previous.segments
                                && prep.untracked_visibility_revision
                                    == current.untracked_visibility_revision
                                && prep.pending_vault == *current.pending_vault
                                && prep.base_max_id == base_max_id
                                && prep.prewrite_epoch.is_none_or(|epoch| {
                                    adopted_prewrite
                                        .as_ref()
                                        .is_some_and(|(adopted, _)| *adopted == epoch)
                                })
                                && Arc::as_ptr(tree) as usize == prep.data_tree_ptr
                                && tree.root_page_id() == prep.data_root
                                && tree.sealed_primary_image() == Some(prep.data_sealed)
                                && Arc::as_ptr(&keys.tree) as usize == prep.keys_tree_ptr
                                && keys.indexed == prep.keys_indexed
                                && keys.tree.sealed_primary_image() == prep.keys_sealed
                                && keys.secondary.len() == prep.secondary_trees.len()
                                && keys.secondary.iter().zip(prep.secondary_trees.iter()).all(
                                    |((name, index), st)| {
                                        name == &st.name
                                            && index.identity == st.identity
                                            && Arc::as_ptr(&index.tree) as usize == st.tree_ptr
                                            && index.tree.sealed_primary_image() == Some(st.sealed)
                                    },
                                );
                            if !valid {
                                self.volume_deltas.note_off_lock_aborted();
                                return None;
                            }
                            let Some(tail_mutated) =
                                manager.checkpoint_mutations_since(&prep.snapshot_revisions)
                            else {
                                self.volume_deltas.note_off_lock_aborted();
                                return None;
                            };
                            let mut superseded: std::collections::HashSet<EntityId> =
                                tail_mutated.into_iter().collect();
                            superseded.extend(removed.iter().copied());
                            superseded.extend(deferred.iter().copied());
                            // Other transactions are open now than during the
                            // preparation. Only their rows are done again.
                            let excluded = |xid: &u64| current.excluded_xids.contains(xid);
                            superseded.extend(
                                prep.transactions
                                    .iter()
                                    .filter(|(_, xmin, xmax)| excluded(xmin) || excluded(xmax))
                                    .map(|(id, _, _)| *id),
                            );
                            Some((prep, superseded))
                        });

                        let mut preverified_rows: Option<
                            HashMap<EntityId, super::checkpoint_delta::PreverifiedSparseRow>,
                        > = None;
                        let mut preverified_postings: Option<(
                            Vec<Vec<(Vec<u8>, EntityId)>>,
                            std::collections::HashSet<EntityId>,
                        )> = None;
                        if let Some((prep, superseded)) = usable_prep {
                            if let Some(mut payload) = prep.payload.lock().take() {
                                changed_xid_high_water_mark = changed_xid_high_water_mark
                                    .max(prep.changed_xid_high_water_mark);
                                for id in &superseded {
                                    payload.rows.remove(id);
                                }
                                self.volume_deltas.note_off_lock_consumed(
                                    ids.len().saturating_sub(payload.rows.len()),
                                );
                                preverified_rows = Some(payload.rows);
                                preverified_postings =
                                    Some((payload.pre_verified_postings, superseded));
                            }
                        }

                        let mut published = tree.sorted_probe();
                        let mut secondary_after: Vec<Option<Vec<u8>>> =
                            Vec::with_capacity(keys.secondary.len());
                        for id in &ids {
                            if preverified_rows
                                .as_ref()
                                .is_some_and(|map| map.contains_key(id))
                            {
                                continue;
                            }
                            let mut after_key = None;
                            let mut image = PublishedImage::Row;
                            secondary_after.clear();
                            let mut secondary_error: Option<StoreError> = None;
                            let eligible = manager.get_with(*id, |entity| {
                                changed_xid_high_water_mark =
                                    changed_xid_high_water_mark.max(entity.max_transaction_id());
                                if !classified_row(entity) || current.pending_vault.contains(id) {
                                    return false;
                                }
                                if current.excluded_xids.contains(&entity.xmin) {
                                    image = PublishedImage::Deferred;
                                } else if entity.xmax != 0
                                    && current.excluded_xids.contains(&entity.xmax)
                                {
                                    image = PublishedImage::WithoutPendingDelete;
                                    let mut normalized = entity.clone();
                                    normalized.xmax = 0;
                                    after_key = key_posting(&normalized);
                                    if let Some(specs) = specs {
                                        for name in keys.secondary.keys() {
                                            match posting(
                                                specs[name].projector.as_ref(),
                                                &normalized,
                                            ) {
                                                Ok(p) => secondary_after.push(p),
                                                Err(err) => {
                                                    secondary_error = Some(err);
                                                    return false;
                                                }
                                            }
                                        }
                                    }
                                } else {
                                    after_key = key_posting(entity);
                                    if let Some(specs) = specs {
                                        for name in keys.secondary.keys() {
                                            match posting(specs[name].projector.as_ref(), entity) {
                                                Ok(p) => secondary_after.push(p),
                                                Err(err) => {
                                                    secondary_error = Some(err);
                                                    return false;
                                                }
                                            }
                                        }
                                    }
                                }
                                true
                            });
                            if let Some(err) = secondary_error {
                                return Err(err);
                            }
                            let deleting = removed.contains(id);
                            if eligible != (if deleting { None } else { Some(true) }) {
                                return super::checkpoint_delta::declined(
                                    "a changed row is in the vault or not classified",
                                );
                            }
                            // Keep the old image only while comparing this row's projections.
                            let limit = 1024 * 1024;
                            let old = if base_max_id.is_some_and(|max_id| id.raw() > max_id) {
                                None
                            } else {
                                match published.get(&id.raw().to_be_bytes(), limit) {
                                    Ok(Some(bytes)) => {
                                        let record = EncodedRecord { id: *id, bytes };
                                        match record
                                            .decode_with_budget(self.format_version(), limit)
                                        {
                                            Ok((entity, _)) if classified_row(&entity) => {
                                                Some(entity)
                                            }
                                            Ok(_) | Err(StoreError::ReadLimitExceeded { .. }) => {
                                                return super::checkpoint_delta::declined(
                                                    "a published row is unclassified or over 1 MiB",
                                                )
                                            }
                                            Err(error) => return Err(error),
                                        }
                                    }
                                    Ok(None) => None,
                                    Err(BTreeError::ReadLimitExceeded { .. }) => {
                                        return super::checkpoint_delta::declined(
                                            "a published row is over 1 MiB",
                                        )
                                    }
                                    Err(error) => {
                                        return Err(StoreError::Io(std::io::Error::other(
                                            error.to_string(),
                                        )))
                                    }
                                }
                            };
                            if deleting && old.is_some() {
                                data_deletes.push(*id);
                            }
                            let before_key = old.as_ref().and_then(key_posting);
                            if image == PublishedImage::Deferred {
                                // Subtract only an omitted insert. An existing key, including
                                // a row with a pending delete, still occupies the tree.
                                if old.is_none() {
                                    let Some(count) = published_count.checked_sub(1) else {
                                        return super::checkpoint_delta::declined(
                                            "deferred inserts exceed the live collection count",
                                        );
                                    };
                                    published_count = count;
                                }
                                after_key = before_key.clone();
                            }
                            if before_key != after_key {
                                if let Some(refusal) = keys_refusal {
                                    super::checkpoint_delta::refuse(refusal);
                                    return Ok(None);
                                }
                                if !postings.add(&keys.tree, before_key, after_key)? {
                                    return super::checkpoint_delta::declined(
                                        "the key index refused the change",
                                    );
                                }
                            }
                            if let Some(specs) = specs {
                                for (idx_pos, (name, index)) in keys.secondary.iter().enumerate() {
                                    let projector = specs[name].projector.as_ref();
                                    let before = old
                                        .as_ref()
                                        .map(|row| posting(projector, row))
                                        .transpose()?
                                        .flatten();
                                    let after = match image {
                                        _ if deleting => None,
                                        PublishedImage::Deferred => before.clone(),
                                        PublishedImage::WithoutPendingDelete
                                        | PublishedImage::Row => secondary_after[idx_pos].take(),
                                    };
                                    if !postings.add(&index.tree, before, after)? {
                                        self.volume_deltas
                                            .note_entry_bytes(collection, postings.entry_bytes());
                                        return super::checkpoint_delta::declined(
                                            "an index refused the change",
                                        );
                                    }
                                }
                            }
                        }
                        drop(published);
                        if !postings.matches_its_trees()? {
                            return super::checkpoint_delta::declined(
                                "an index entry does not match its row",
                            );
                        }
                        // The entries merged below were not measured.
                        self.volume_deltas
                            .note_entry_bytes(collection, postings.entry_bytes());
                        if let Some((mut pre_postings, superseded)) = preverified_postings {
                            let mut slots = pre_postings.drain(..);
                            if let Some(key_slot) = slots.next() {
                                if keys.indexed && !key_slot.is_empty() {
                                    if let Some(refusal) = keys_refusal {
                                        super::checkpoint_delta::refuse(refusal);
                                        return Ok(None);
                                    }
                                    postings.merge_preverified_added(
                                        &keys.tree,
                                        key_slot,
                                        &superseded,
                                    );
                                }
                            }
                            for ((_, index), sec_slot) in keys.secondary.iter().zip(slots) {
                                postings.merge_preverified_added(
                                    &index.tree,
                                    sec_slot,
                                    &superseded,
                                );
                            }
                        }
                        let projecting = std::time::Instant::now();
                        let applied = self.apply_sparse_checkpoint_tree_with(
                            collection,
                            manager,
                            tree,
                            previous,
                            current,
                            removed,
                            base_max_id,
                            Some(&ids),
                            preverified_rows.as_mut(),
                            adopted_prewrite.as_mut().map(|(_, pages)| &mut **pages),
                        )?;
                        if applied.is_some() {
                            // Data and projections share the active page-undo epoch;
                            // their roots publish together in the existing catalog fence.
                            let removed: Vec<_> = data_deletes
                                .iter()
                                .map(|id| id.raw().to_be_bytes())
                                .collect();
                            let removed: Vec<&[u8]> =
                                removed.iter().map(|key| key.as_slice()).collect();
                            if !tree
                                .change_sorted(&removed, &[])
                                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                            {
                                return Err(StoreError::Serialization(
                                    "validated physical row disappeared".into(),
                                ));
                            }
                            let updating_indexes = std::time::Instant::now();
                            let posting_changes = postings.len();
                            let posting_timing = postings.apply()?;
                            let finished = std::time::Instant::now();
                            let held_ms = finished.duration_since(started).as_millis() as u64;
                            let validate_ms = projecting.duration_since(started).as_millis() as u64;
                            let data_ms =
                                updating_indexes.duration_since(projecting).as_millis() as u64;
                            let postings_ms =
                                finished.duration_since(updating_indexes).as_millis() as u64;
                            self.volume_deltas.record_sparse_delta_phases(
                                validate_ms,
                                data_ms,
                                postings_ms,
                                posting_timing.bulk_trees,
                                posting_timing.sorted_trees,
                            );
                            if held_ms >= super::impl_pages::CHECKPOINT_PHASES_REPORTED_FROM_MS {
                                tracing::info!(
                                    collection,
                                    held_ms,
                                    validate_ms,
                                    data_ms,
                                    postings_ms,
                                    posting_changes,
                                    posting_inserts = posting_timing.inserted,
                                    posting_removes = posting_timing.removed,
                                    bulk_trees = posting_timing.bulk_trees,
                                    sorted_trees = posting_timing.sorted_trees,
                                    "checkpoint applied cold delta"
                                );
                            } else {
                                tracing::debug!(
                                    collection,
                                    held_ms,
                                    validate_ms,
                                    data_ms,
                                    postings_ms,
                                    posting_changes,
                                    posting_inserts = posting_timing.inserted,
                                    posting_removes = posting_timing.removed,
                                    bulk_trees = posting_timing.bulk_trees,
                                    sorted_trees = posting_timing.sorted_trees,
                                    "checkpoint applied cold delta"
                                );
                            }
                        }
                        Ok(applied)
                    })();
                    let published = if result.as_ref().is_ok_and(Option::is_some) {
                        let root = tree.root_page_id();
                        // Carry the changed headers into the existing upper bound
                        // even when an in-place update retains the same root page.
                        // Publish the exact count without recounting old payloads.
                        if let Some(summary) = self.recovery_xid_summary.write().as_mut() {
                            if summary.roots.get(collection) == Some(&root_before) {
                                summary.high_water_mark =
                                    summary.high_water_mark.max(changed_xid_high_water_mark);
                                summary.roots.insert(collection.to_owned(), root);
                            }
                        }
                        Some((root, published_count))
                    } else {
                        None
                    };
                    (result, published)
                },
            )
            .unwrap_or_else(|| {
                let refusal = manager.backing_delta_refusal(
                    root_before,
                    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX,
                );
                super::checkpoint_delta::refuse(super::checkpoint_delta::Declined {
                    reason: refusal.reason(),
                    reader: refusal.is_reader(),
                });
                Ok(None)
            });
        drop(declared);
        drop(generations);
        if matches!(outcome, Ok(Some(_))) && !relabeled.is_empty() {
            // The trees now hold this checkpoint's postings, computed by the
            // current projectors; the catalog this checkpoint writes names them
            // by their current identity.
            if let Some(generation) = self.key_indices.write().get_mut(collection) {
                for (name, identity) in relabeled {
                    if let Some(index) = generation.secondary.get_mut(&name) {
                        index.identity = identity;
                    }
                }
            }
        }
        outcome
    }
}

#[cfg(test)]
mod lock_order_tests {
    use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
    use std::cell::Cell;
    use std::sync::mpsc;
    use std::time::Duration;

    pub(super) const LIMIT: Duration = Duration::from_secs(10);
    thread_local! {
        pub(super) static AT_TREES: Cell<Option<mpsc::Sender<()>>> = const { Cell::new(None) };
    }

    #[test]
    fn sparse_preparation_does_not_block_publication_while_waiting_for_trees() {
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("overlap.rdb"))
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_auto_checkpoint(0)
                .with_durability_mode(DurabilityMode::Strict),
        )
        .unwrap();
        runtime.stop_background_tasks_for_test();
        runtime.execute_query("CREATE DOCUMENT docs").unwrap();
        let insert = |start| {
            let docs = (start..start + 500)
                .map(|id| format!(r#"({{"id":{id}}})"#))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("INSERT INTO docs DOCUMENT VALUES {docs}");
            assert_eq!(runtime.execute_query(&sql).unwrap().affected_rows, 500);
        };
        for start in (0..3000).step_by(500) {
            insert(start);
        }
        runtime.checkpoint().unwrap();
        insert(3000);

        let store = runtime.db().store();
        let docs = store.get_collection("docs").unwrap();
        assert!(docs.has_backing());
        let (start, go) = mpsc::channel();
        let (at_trees, waiting) = mpsc::channel();
        std::thread::scope(|scope| {
            let reader = scope.spawn(move || {
                go.recv_timeout(LIMIT).expect("publication did not start");
                AT_TREES.set(Some(at_trees));
                let _ = store
                    .prepare_sparse_cold_delta("docs", &docs, 8 << 20)
                    .unwrap();
                assert!(
                    AT_TREES.take().is_none(),
                    "preparation skipped the tree map"
                );
            });
            // Publication owns the tree map. Let it replace the versions only
            // once the reader has reached the same map.
            super::super::set_checkpoint_hook(move || {
                start.send(()).unwrap();
                waiting
                    .recv_timeout(LIMIT)
                    .expect("reader never reached the tree map");
            });
            runtime.checkpoint().unwrap();
            reader.join().unwrap();
        });
    }
}

#[cfg(test)]
thread_local! {
    /// Runs before this thread's next preparation writes its first pages.
    pub(super) static BEFORE_OVERFLOW_PAGES: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
mod catalog_count_tests {
    use crate::api::DurabilityMode;
    use crate::runtime::mvcc::set_current_connection_id;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::path::Path;

    fn open(path: &Path) -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_auto_checkpoint(0)
                .with_durability_mode(DurabilityMode::Strict),
        )
        .unwrap();
        rt.stop_background_tasks_for_test();
        rt
    }

    fn run(rt: &RedDBRuntime, connection: u64, sql: &str) {
        set_current_connection_id(connection);
        rt.execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
    }

    fn assert_count(rt: &RedDBRuntime, visible: usize) {
        set_current_connection_id(1);
        let rows = rt
            .execute_query("SELECT id FROM c ORDER BY id")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), visible);
        // Count physical keys independently: a committed MVCC delete can keep a
        // key until vacuum, while an excluded insert must have no key at all.
        rt.db()
            .store()
            .get_collection("c")
            .unwrap()
            .try_with_pinned_backing(|view| {
                let mut cursor = view.source().cursor()?;
                let mut physical = 0;
                while cursor.next_record(1024 * 1024)?.is_some() {
                    physical += 1;
                }
                assert_eq!(
                    view.total_entities(),
                    physical,
                    "wrong count at root {}",
                    view.root_page()
                );
                Ok(())
            })
            .unwrap()
            .expect("expected a disk base");
    }

    #[derive(Clone, Copy)]
    enum Outcome {
        Open,
        Rollback,
        Commit,
        CommitAfterCut,
    }

    fn exercise(first_cut_open: bool, finish: Outcome, delete: bool, extra_insert: bool) {
        let original = crate::runtime::execution_context::current_connection_id();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("count.rdb");
        let rt = open(&path);
        run(&rt, 1, "SET CONFIG runtime.result_cache.enabled = false");
        run(&rt, 1, "CREATE TABLE c (id INTEGER, grp INTEGER)");
        run(&rt, 1, "CREATE INDEX by_grp ON c (grp) USING BTREE");
        let insert = |connection, start: usize, count: usize| {
            let values = (start..start + count)
                .map(|id| format!("({id},{id})"))
                .collect::<Vec<_>>()
                .join(",");
            run(
                &rt,
                connection,
                &format!("INSERT INTO c (id, grp) VALUES {values}"),
            );
        };
        let base: usize = if first_cut_open { 256 } else { 2048 };
        for start in (1..=base).step_by(256) {
            insert(1, start, 256);
        }
        if !first_cut_open {
            rt.checkpoint().unwrap();
            assert_count(&rt, base);
        }
        run(&rt, 2, "BEGIN");
        insert(2, 900_000, 16);
        if delete {
            run(&rt, 2, "DELETE FROM c WHERE id = 1");
        }
        if first_cut_open || matches!(finish, Outcome::CommitAfterCut) {
            set_current_connection_id(1);
            rt.checkpoint().unwrap();
            assert_count(&rt, base);
        }
        match finish {
            Outcome::Open => {}
            Outcome::Commit | Outcome::CommitAfterCut => run(&rt, 2, "COMMIT"),
            Outcome::Rollback => run(&rt, 2, "ROLLBACK"),
        }
        set_current_connection_id(1);
        if extra_insert {
            insert(1, base + 1, 8);
        }
        rt.checkpoint().unwrap();
        let committed = matches!(finish, Outcome::Commit | Outcome::CommitAfterCut);
        let expected = base
            + 8 * usize::from(extra_insert)
            + if committed {
                16 - usize::from(delete)
            } else {
                0
            };
        assert_count(&rt, expected);
        if matches!(finish, Outcome::Open) {
            run(&rt, 2, "ROLLBACK");
            set_current_connection_id(1);
        }
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        let report = crate::storage::compact::scrub_paged(&path).unwrap();
        assert!(
            report.trees.findings.is_empty(),
            "{:?}",
            report.trees.findings
        );
        assert!(report.assets_verified);
        assert_eq!(report.unclassified_pages, 0);
        let reopened = open(&path);
        assert_count(&reopened, expected);
        let ids = reopened
            .execute_query("SELECT id FROM c WHERE grp = 900000")
            .unwrap()
            .result
            .records;
        assert_eq!(ids.len(), usize::from(committed));
        set_current_connection_id(original);
    }

    #[test]
    fn b145b_committed_inserts_are_counted() {
        exercise(false, Outcome::Commit, false, true);
    }

    #[test]
    fn b145b_open_inserts_stay_out_of_the_catalog() {
        exercise(false, Outcome::Open, false, true);
    }

    #[test]
    fn b145b_rolled_back_inserts_stay_out_of_the_catalog() {
        exercise(false, Outcome::Rollback, false, true);
    }

    #[test]
    fn b145b_sparse_delta_after_first_base_with_pending_inserts() {
        for outcome in [Outcome::Open, Outcome::Rollback, Outcome::CommitAfterCut] {
            for extra_insert in [false, true] {
                exercise(true, outcome, false, extra_insert);
            }
        }
    }

    #[test]
    fn b145b_insert_committed_after_a_cut_enters_the_next_count() {
        exercise(false, Outcome::CommitAfterCut, false, true);
    }

    #[test]
    fn b145b_pending_delete_keeps_its_physical_key() {
        exercise(false, Outcome::CommitAfterCut, true, true);
    }
}
