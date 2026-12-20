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

type PostingChange<'a> = (&'a Arc<BTree>, Option<Vec<u8>>, Option<Vec<u8>>);

#[derive(Default)]
pub(super) struct PostingPlan<'a> {
    pub(super) changes: Vec<PostingChange<'a>>,
    payload_bytes: usize,
}

#[derive(Default)]
pub(super) struct PostingApplyTiming {
    pub(super) inserted: usize,
    pub(super) removed: usize,
    pub(super) insert: std::time::Duration,
    pub(super) remove: std::time::Duration,
}

impl<'a> PostingPlan<'a> {
    pub(super) fn add(
        &mut self,
        tree: &'a Arc<BTree>,
        before: Option<Vec<u8>>,
        after: Option<Vec<u8>>,
    ) -> Result<bool, StoreError> {
        if before == after {
            return Ok(true);
        }
        if self.changes.len() >= super::checkpoint_delta::POSTING_CHANGES_MAX {
            return Ok(super::checkpoint_delta::refused(
                "more than 131072 index entries changed",
            ));
        }
        self.payload_bytes = self
            .payload_bytes
            .saturating_add(before.as_ref().map_or(0, Vec::capacity))
            .saturating_add(after.as_ref().map_or(0, Vec::capacity));
        self.changes.reserve(1);
        let retained = self
            .changes
            .capacity()
            .saturating_mul(std::mem::size_of::<PostingChange>())
            .saturating_add(self.payload_bytes);
        if retained > 16 * 1024 * 1024 {
            return Ok(super::checkpoint_delta::refused(
                "the changed index entries exceed 16 MiB",
            ));
        }
        self.changes.push((tree, before, after));
        Ok(true)
    }

    /// The trees the plan changes, each once.
    fn trees(&self) -> Vec<&'a Arc<BTree>> {
        let mut trees: Vec<&'a Arc<BTree>> = Vec::new();
        for (tree, _, _) in &self.changes {
            if !trees.iter().any(|known| Arc::ptr_eq(known, tree)) {
                trees.push(tree);
            }
        }
        trees
    }

    /// Whether every entry to remove is in its tree and every entry to add is
    /// not. Asked per tree in key order, so a leaf answers for its
    /// neighbours: one descent per entry was a quarter of a delta's time.
    pub(super) fn matches_its_trees(&self) -> Result<bool, StoreError> {
        for tree in self.trees() {
            let mut expected: Vec<(&[u8], bool)> = Vec::new();
            for (owner, before, after) in &self.changes {
                if Arc::ptr_eq(owner, tree) {
                    expected.extend(before.as_deref().map(|key| (key, true)));
                    expected.extend(after.as_deref().map(|key| (key, false)));
                }
            }
            expected.sort_unstable();
            let mut probe = tree.sorted_probe();
            for (key, present) in expected {
                let found = probe
                    .contains(key)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                if found != present {
                    return Ok(super::checkpoint_delta::refused(
                        "an index entry does not match its row",
                    ));
                }
            }
        }
        Ok(true)
    }

    /// Add and remove the planned entries, each tree's additions in one
    /// sorted pass instead of a descent and a leaf write for every entry.
    pub(super) fn apply(self, batch_removals: bool) -> Result<PostingApplyTiming, StoreError> {
        let failed = |e: BTreeError| StoreError::Io(std::io::Error::other(e.to_string()));
        let missing = || StoreError::Serialization("validated index posting disappeared".into());
        let mut timing = PostingApplyTiming::default();
        for tree in self.trees() {
            let mut added: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
            let mut removed: Vec<&[u8]> = Vec::new();
            for (owner, before, after) in &self.changes {
                if Arc::ptr_eq(owner, tree) {
                    added.extend(after.iter().map(|key| (key.clone(), Vec::new())));
                    removed.extend(before.as_deref());
                }
            }
            added.sort_unstable();
            let started = std::time::Instant::now();
            tree.insert_sorted(&added).map_err(failed)?;
            timing.insert += started.elapsed();
            timing.inserted += added.len();
            removed.sort_unstable();
            let started = std::time::Instant::now();
            if batch_removals {
                if !tree.delete_sorted_postings(&removed).map_err(failed)? {
                    return Err(missing());
                }
            } else {
                for key in &removed {
                    if !tree.delete(key).map_err(failed)? {
                        return Err(missing());
                    }
                }
            }
            timing.remove += started.elapsed();
            timing.removed += removed.len();
        }
        Ok(timing)
    }
}

impl UnifiedStore {
    pub(super) fn sparse_cold_row_tree(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        backing_wait: Option<std::time::Duration>,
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
                        let mut published = tree.sorted_probe();
                        let mut secondary_after: Vec<Option<Vec<u8>>> =
                            Vec::with_capacity(keys.secondary.len());
                        for id in &ids {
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
                        let projecting = std::time::Instant::now();
                        let applied = self.apply_sparse_checkpoint_tree(
                            collection, manager, tree, previous, current, removed,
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
                            let posting_changes = postings.changes.len();
                            let batch_removals = std::env::var_os(
                                "REDDB_EXPERIMENTAL_CHECKPOINT_BATCH_POSTING_DELETES",
                            )
                            .is_some_and(|value| value == "1");
                            let posting_timing = postings.apply(batch_removals)?;
                            let finished = std::time::Instant::now();
                            let held_ms = finished.duration_since(started).as_millis() as u64;
                            if held_ms >= super::impl_pages::CHECKPOINT_PHASES_REPORTED_FROM_MS {
                                tracing::info!(
                                    collection,
                                    held_ms,
                                    validate_ms =
                                        projecting.duration_since(started).as_millis() as u64,
                                    data_ms =
                                        updating_indexes.duration_since(projecting).as_millis()
                                            as u64,
                                    postings_ms =
                                        finished.duration_since(updating_indexes).as_millis()
                                            as u64,
                                    posting_changes,
                                    posting_inserts = posting_timing.inserted,
                                    posting_removes = posting_timing.removed,
                                    posting_insert_us = posting_timing.insert.as_micros() as u64,
                                    posting_remove_us = posting_timing.remove.as_micros() as u64,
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
