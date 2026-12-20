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

pub(super) fn classified_row(entity: &UnifiedEntity) -> bool {
    matches!(&entity.data, EntityData::Row(row)
        if row.named.is_some() || row.schema.is_some() || row.columns.is_empty())
        && entity.branch_version().is_none()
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

#[derive(Default)]
pub(super) struct PostingPlan<'a> {
    buckets: Vec<TreePostingBucket<'a>>,
    change_count: usize,
    payload_bytes: usize,
}

#[derive(Default)]
pub(super) struct PostingApplyTiming {
    pub(super) inserted: usize,
    pub(super) removed: usize,
    pub(super) insert: std::time::Duration,
    pub(super) remove: std::time::Duration,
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
        if self.change_count >= super::checkpoint_delta::POSTING_CHANGES_MAX {
            return Ok(super::checkpoint_delta::refused(
                "more than 131072 index entries changed",
            ));
        }
        self.payload_bytes = self
            .payload_bytes
            .saturating_add(before.as_ref().map_or(0, Vec::capacity))
            .saturating_add(after.as_ref().map_or(0, Vec::capacity));
        let next_changes = self.change_count + 1;
        let retained = next_changes
            .saturating_mul(std::mem::size_of::<(Vec<u8>, Vec<u8>)>())
            .saturating_add(self.payload_bytes);
        if retained > 16 * 1024 * 1024 {
            return Ok(super::checkpoint_delta::refused(
                "the changed index entries exceed 16 MiB",
            ));
        }
        self.change_count = next_changes;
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

    /// Add and remove the planned entries, each tree's additions in one
    /// sorted pass instead of a descent and a leaf write for every entry.
    pub(super) fn trees(&self) -> Vec<&'a Arc<BTree>> {
        self.buckets.iter().map(|bucket| bucket.tree).collect()
    }

    pub(super) fn apply(self, batch_removals: bool) -> Result<PostingApplyTiming, StoreError> {
        let failed = |e: BTreeError| StoreError::Io(std::io::Error::other(e.to_string()));
        let missing = || StoreError::Serialization("validated index posting disappeared".into());
        let mut timing = PostingApplyTiming::default();
        for mut bucket in self.buckets {
            if !bucket.sorted {
                bucket.added.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                bucket.removed.sort_unstable();
            }
            if !bucket.added.is_empty() {
                let started = std::time::Instant::now();
                if bucket.added.len() > 1 && is_strictly_past_tree_tail(bucket.tree, &bucket.added)?
                {
                    bucket
                        .tree
                        .bulk_insert_sorted(&bucket.added)
                        .map_err(failed)?;
                    timing.bulk_trees += 1;
                } else {
                    bucket.tree.insert_sorted(&bucket.added).map_err(failed)?;
                    timing.sorted_trees += 1;
                }
                timing.insert += started.elapsed();
                timing.inserted += bucket.added.len();
            }
            if !bucket.removed.is_empty() {
                let removed_refs: Vec<&[u8]> = bucket.removed.iter().map(Vec::as_slice).collect();
                let started = std::time::Instant::now();
                if batch_removals {
                    if !bucket
                        .tree
                        .delete_sorted_postings(&removed_refs)
                        .map_err(failed)?
                    {
                        return Err(missing());
                    }
                } else {
                    for key in &removed_refs {
                        if !bucket.tree.delete(key).map_err(failed)? {
                            return Err(missing());
                        }
                    }
                }
                timing.remove += started.elapsed();
                timing.removed += bucket.removed.len();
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
    excluded_xids: std::collections::HashSet<u64>,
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
}

struct PreparedSecondaryTree {
    name: String,
    identity: super::secondary_index::SecondaryIndexIdentity,
    tree_ptr: usize,
    sealed: (u32, [u8; 32]),
}

impl UnifiedStore {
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
        if self.commit.is_none() || self.pager.is_none() || !manager.has_backing() {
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
            if !self
                .resident
                .snapshot_excluded_graph_ids(&pending, &excluded)
                .is_empty()
            {
                return Ok(None);
            }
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
            let trees = self.btree_indices.read();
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
                    if !base_max_id.is_some_and(|max_id| id.raw() > max_id)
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
                    ))
                });
                if let Some(err) = secondary_err {
                    return Err(err);
                }
                let Some(Some((raw, projected, paged_proof, key_p, max_xid))) = row_info else {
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
                let row_cost = final_bytes.capacity()
                    + key_p.as_ref().map_or(0, Vec::capacity)
                    + secondary_after
                        .iter()
                        .map(|p| p.as_ref().map_or(0, Vec::capacity))
                        .sum::<usize>()
                    + 72;
                if used_bytes.saturating_add(row_cost) > max_bytes {
                    break;
                }
                used_bytes = used_bytes.saturating_add(row_cost);
                changed_xid_high_water_mark = changed_xid_high_water_mark.max(max_xid);
                rows.insert(
                    id,
                    super::checkpoint_delta::PreverifiedSparseRow {
                        key: id.raw().to_be_bytes().to_vec(),
                        bytes: final_bytes,
                        is_insert: true,
                    },
                );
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
        if !superseded_during_prep.is_empty() {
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
        if verify_ms + probe_ms >= super::impl_pages::CHECKPOINT_PHASES_REPORTED_FROM_MS {
            tracing::info!(
                collection,
                rows = rows.len(),
                verify_ms,
                probe_ms,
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
            excluded_xids,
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
                        let posting_count = ids.len().saturating_mul(keys.secondary.len());
                        let max_changes =
                            crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
                        if ids.len() > max_changes
                            || posting_count > super::checkpoint_delta::POSTING_CHANGES_MAX
                        {
                            return super::checkpoint_delta::declined(
                                "too many changed rows or index entries for a delta",
                            );
                        }
                        let mut data_deletes = Vec::new();
                        let mut postings = PostingPlan::default();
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
                                && prep.excluded_xids == *current.excluded_xids
                                && prep.pending_vault == *current.pending_vault
                                && prep.base_max_id == base_max_id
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
                                        for (name, _) in &keys.secondary {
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
                                        for (name, _) in &keys.secondary {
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
                                    "a changed row is in the vault or not a classified table row",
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
                                // The published image of the row stays as it is.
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
                        )?;
                        if applied.is_some() {
                            // Data and projections share the active page-undo epoch;
                            // their roots publish together in the existing catalog fence.
                            for id in data_deletes {
                                if !tree.delete(&id.raw().to_be_bytes()).map_err(|e| {
                                    StoreError::Io(std::io::Error::other(e.to_string()))
                                })? {
                                    return Err(StoreError::Serialization(
                                        "validated physical row disappeared".into(),
                                    ));
                                }
                            }
                            let updating_indexes = std::time::Instant::now();
                            let posting_changes = postings.len();
                            let batch_removals = std::env::var_os(
                                "REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES",
                            )
                            .is_some_and(|value| value == "1");
                            let posting_timing = postings.apply(batch_removals)?;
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
                                    posting_insert_us = posting_timing.insert.as_micros() as u64,
                                    posting_remove_us = posting_timing.remove.as_micros() as u64,
                                    bulk_trees = posting_timing.bulk_trees,
                                    sorted_trees = posting_timing.sorted_trees,
                                    batch_removals,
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
                                    posting_insert_us = posting_timing.insert.as_micros() as u64,
                                    posting_remove_us = posting_timing.remove.as_micros() as u64,
                                    bulk_trees = posting_timing.bulk_trees,
                                    sorted_trees = posting_timing.sorted_trees,
                                    batch_removals,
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
                        Some((root, manager.count() as u64))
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
