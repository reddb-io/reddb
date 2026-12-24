//! Earlier rows of a key that somebody still reads (B-698).
//!
//! A key write outside of a transaction stores a new row and removes the one
//! before it. A reader whose snapshot is older than the write does not see the
//! new row: without the earlier one the key is missing for it.
//!
//! Such a write therefore has a number of its own, as an UPDATE of a table
//! has. The new row carries it as `xmin` and the earlier row as `xmax`, so all
//! readers change from one to the other when the number commits. Only then the
//! store asks whether a registered snapshot still reads the earlier row. If
//! not, the row is deleted in the same log record as before. Otherwise it
//! stays until the last of those snapshots is gone.
//!
//! Everything here runs under the publication lock. No checkpoint and no other
//! writer comes between the number, the rows and their log records.

use super::commit::{StoreWalAction, StoreWalCaptureGuard};
use super::keyed_write::KeyedPreimage;
use super::row_publication::AnnouncedKeys;
use super::*;
use crate::storage::transaction::snapshot::{SnapshotManager, Xid};
use std::collections::VecDeque;

/// Kept rows that one key write looks at. It keeps one at most: the queue
/// holds no more rows without a reader than rows with one.
const EXAMINED_PER_WRITE: usize = 2;
/// Kept rows that the background worker looks at under one hold of the
/// publication lock, and how often it takes the lock in a row.
const EXAMINED_PER_TURN: usize = 256;
const TURNS_MAX: usize = 16;

#[derive(Clone)]
struct ReplacedRow {
    collection: Arc<str>,
    id: EntityId,
    created: Xid,
    replaced: Xid,
}

/// The rows that were kept, oldest first. A restart forgets them. Nobody reads
/// the rows on disk after it, and they go as other old versions do.
#[derive(Default)]
pub(super) struct ReplacedRows(parking_lot::Mutex<VecDeque<ReplacedRow>>);

/// One write that replaces or deletes rows of keys.
pub(super) struct KeyReplacement<'a> {
    store: &'a UnifiedStore,
    /// A store without a runtime has no snapshots, and deletes at once.
    snapshots: Option<&'a Arc<SnapshotManager>>,
    /// The number of this write in each collection, not yet committed.
    writers: Vec<(String, Xid)>,
    /// The earlier rows, and whether they carry the number of this write.
    rows: Vec<(String, UnifiedEntity, bool)>,
    /// For lookups of these keys that take no lock.
    announced: Option<AnnouncedKeys<'a>>,
}

impl<'a> KeyReplacement<'a> {
    /// `announces` is false when the caller has announced the keys.
    pub(super) fn begin(store: &'a UnifiedStore, announces: bool) -> Self {
        debug_assert!(store.vault_publication_lock.is_owned_by_current_thread());
        Self {
            store,
            snapshots: store.snapshot_manager.get(),
            writers: Vec::new(),
            rows: Vec::new(),
            announced: announces.then(|| AnnouncedKeys::none(store)),
        }
    }

    fn number(&mut self, collection: &str) -> Option<Xid> {
        let snapshots = self.snapshots?;
        if let Some((_, xid)) = self.writers.iter().find(|(name, _)| name == collection) {
            return Some(*xid);
        }
        let xid = snapshots.begin_in(collection);
        self.writers.push((collection.to_string(), xid));
        Some(xid)
    }

    /// Gives a row that this write is about to store its number.
    pub(super) fn stamp(&mut self, collection: &str, row: &mut UnifiedEntity) {
        if let Some(xid) = self.number(collection) {
            row.set_xmin(xid);
        }
    }

    /// `row` ends with this write. For every reader it stays as it is until
    /// [`take_effect`](Self::take_effect).
    pub(super) fn supersede(
        &mut self,
        collection: &str,
        mut row: UnifiedEntity,
    ) -> Result<(), StoreError> {
        if let Some(announced) = &mut self.announced {
            announced.add_row(collection, &row);
        }
        // An open transaction can have ended the row too. It has its own row
        // of the key and must not see this one again: the row goes at once.
        let live = row.xmax == 0
            || self
                .snapshots
                .is_some_and(|snapshots| snapshots.is_aborted(row.xmax));
        let number = if live { self.number(collection) } else { None };
        if let Some(xid) = number {
            row.set_xmax(xid);
            let manager = self
                .store
                .get_collection(collection)
                .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
            self.store.resident.entity_cache.remove(row.id.raw());
            if !manager
                .set_xmax_batch_growing_in_place(&[row.id], xid, None)
                .is_empty()
            {
                manager.update(row.clone())?;
            }
        }
        self.rows
            .push((collection.to_string(), row, number.is_some()));
        Ok(())
    }

    /// Readers change to the new rows here, and the earlier rows go unless
    /// somebody still reads them.
    pub(super) fn take_effect(&mut self) -> Result<(), StoreError> {
        if let Some(snapshots) = self.snapshots {
            for (_, xid) in self.writers.drain(..) {
                snapshots.commit(xid);
            }
        }
        for (collection, row, stamped) in std::mem::take(&mut self.rows) {
            let id = row.id;
            // The number has committed: a snapshot that is not registered yet
            // will see it.
            if self
                .snapshots
                .is_some_and(|snapshots| stamped && snapshots.reads_replaced(row.xmin, row.xmax))
            {
                self.store.keep_replaced_row(&collection, row)?;
            } else {
                self.store.delete(&collection, id)?;
            }
            self.store.resident.context_index.remove_entity(id);
        }
        // Rows of earlier writes, in the same log batch. They are no part of
        // this write, which does not fail with them.
        if let Err(error) = self.store.remove_unread_rows(EXAMINED_PER_WRITE) {
            tracing::warn!(%error, "earlier rows of a key stay for the clean-up");
        }
        // Not until the end of the disk write: lookups would wait for it.
        self.announced = None;
        Ok(())
    }
}

impl Drop for KeyReplacement<'_> {
    /// A write that failed before it took effect. Every reader has the earlier
    /// rows again, and the caller restores them.
    fn drop(&mut self) {
        if let Some(snapshots) = self.snapshots {
            for (_, xid) in self.writers.drain(..) {
                snapshots.rollback(xid);
            }
        }
    }
}

impl UnifiedStore {
    fn keep_replaced_row(&self, collection: &str, row: UnifiedEntity) -> Result<(), StoreError> {
        self.persist_entities_to_pager_wal_only(collection, std::slice::from_ref(&row))?;
        if let Some(manager) = self.get_collection(collection) {
            // The key's value did not expire, somebody replaced it.
            manager.remove_metadata_expiry(row.id);
        }
        self.replaced_rows.0.lock().push_back(ReplacedRow {
            collection: Arc::from(collection),
            id: row.id,
            created: row.xmin,
            replaced: row.xmax,
        });
        Ok(())
    }

    /// Looks at the next `examined` kept rows and deletes those that nobody
    /// reads any more. The caller holds the publication lock.
    fn remove_unread_rows(&self, examined: usize) -> Result<usize, StoreError> {
        let Some(snapshots) = self.snapshot_manager.get() else {
            return Ok(0);
        };
        let mut unread = Vec::new();
        {
            let mut kept = self.replaced_rows.0.lock();
            for _ in 0..examined.min(kept.len()) {
                let row = kept.pop_front().expect("counted above");
                if snapshots.reads_replaced(row.created, row.replaced) {
                    kept.push_back(row);
                } else {
                    unread.push(row);
                }
            }
        }
        let mut removed = 0;
        for rows in unread.chunk_by(|a, b| a.collection == b.collection) {
            let collection = &rows[0].collection;
            let Some(manager) = self.get_collection(collection) else {
                continue;
            };
            let deleted = self.remove_ended_rows(collection, &manager, rows);
            let gone = deleted.as_deref().unwrap_or_default();
            removed += gone.len();
            // Another reader walks the disk pages, or the removal failed.
            let mut kept = self.replaced_rows.0.lock();
            for row in rows.iter().filter(|row| !gone.contains(&row.id)) {
                kept.push_back(row.clone());
            }
            drop(kept);
            deleted?;
        }
        Ok(removed)
    }

    /// Returns the ids of `rows` that are not stored any more.
    fn remove_ended_rows(
        &self,
        collection: &str,
        manager: &SegmentManager,
        rows: &[ReplacedRow],
    ) -> Result<Vec<EntityId>, StoreError> {
        let mut gone = Vec::with_capacity(rows.len());
        let mut ended = Vec::with_capacity(rows.len());
        for row in rows {
            // The clean-up may have been here, or a rollback of the write.
            if manager
                .try_get(row.id, usize::MAX)?
                .is_some_and(|now| now.xmin == row.created && now.xmax == row.replaced)
            {
                ended.push(row.id);
            } else {
                gone.push(row.id);
            }
        }
        gone.extend(self.delete_batch_between_walks(collection, &ended)?);
        Ok(gone)
    }

    /// For the background worker: the kept rows that no reader needs any more
    /// go, also when nobody writes keys.
    pub(crate) fn remove_unread_replaced_rows(&self) -> Result<usize, StoreError> {
        let kept = self.replaced_rows.0.lock().len();
        let mut removed = 0;
        for _ in 0..kept.div_ceil(EXAMINED_PER_TURN).min(TURNS_MAX) {
            let Some(publication) = self.maintenance_fence() else {
                break;
            };
            removed += self.remove_unread_rows(EXAMINED_PER_TURN)?;
            publication.unlock_fair();
        }
        Ok(removed)
    }

    /// Kept rows, with a reader or not yet removed.
    #[cfg(test)]
    pub(crate) fn replaced_rows_kept(&self) -> usize {
        self.replaced_rows.0.lock().len()
    }

    /// The rows of `ids` that are stored, with their metadata.
    pub(crate) fn stored_key_rows(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<KeyedPreimage>, StoreError> {
        ids.iter()
            .filter_map(|&id| {
                self.try_get_with_metadata(collection, id, usize::MAX)
                    .transpose()
            })
            .collect()
    }

    /// Deletes rows of keys in memory. A capture of the caller takes the log
    /// records. The caller holds the publication lock.
    pub(crate) fn stage_key_deletion(
        &self,
        collection: &str,
        rows: &[KeyedPreimage],
    ) -> Result<(), StoreError> {
        let mut deletion = KeyReplacement::begin(self, true);
        for (row, _) in rows {
            deletion.supersede(collection, row.clone())?;
        }
        deletion.take_effect()
    }

    /// Deletes rows of keys outside of a transaction. Returns those that were
    /// there. With an open capture the caller writes the log records, and then
    /// it restores the rows if that fails.
    pub(crate) fn delete_key_rows(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<EntityId>, StoreError> {
        let mut publication = Some(self.vault_publication_lock.lock());
        let before = self.stored_key_rows(collection, ids)?;
        let deleted: Vec<EntityId> = before.iter().map(|(row, _)| row.id).collect();
        if deleted.is_empty() {
            return Ok(deleted);
        }
        if Self::deferred_store_wal_capture_active() {
            self.stage_key_deletion(collection, &before)?;
            return Ok(deleted);
        }
        let capture = StoreWalCaptureGuard::begin(self.keyed_write_session()?);
        let staged = self.stage_key_deletion(collection, &before);
        let actions = capture.finish();
        // As in `write_keyed_row`: a failed ticket lives through the rollback.
        let mut pending = None;
        let committed = staged.and_then(|()| {
            pending = self.enqueue_grouped_actions(&actions.actions)?;
            if let Some(pending) = &mut pending {
                drop(publication.take());
                self.complete_grouped_actions(pending, &actions.actions)
            } else {
                self.finish_paged_write(actions.actions)
            }
        });
        if let Err(error) = committed {
            let _publication = self.vault_publication_lock.lock();
            self.restore_key_rows(collection, &before)?;
            return Err(error);
        }
        Ok(deleted)
    }

    /// Puts back rows that a write ended and could not log. They may still be
    /// there, with its number. The caller holds the publication lock.
    pub(crate) fn restore_key_rows(
        &self,
        collection: &str,
        rows: &[KeyedPreimage],
    ) -> Result<(), StoreError> {
        let _announced = self.announce_keys(rows.iter().map(|(row, _)| (collection, row)));
        for (row, _) in rows {
            self.apply_replayed_action(
                &StoreWalAction::DeleteEntityRecord {
                    collection: collection.to_string(),
                    entity_id: row.id.raw(),
                },
                true,
            )?;
        }
        // A deleted slot keeps its tombstone, which would hide the restored
        // row: the rows go to a new segment.
        if let Some(manager) = self.get_collection(collection) {
            manager.force_seal()?;
        }
        for (row, metadata) in rows {
            self.apply_replayed_action(
                &StoreWalAction::upsert_entity(
                    collection,
                    row,
                    metadata.as_ref(),
                    self.format_version(),
                ),
                true,
            )?;
        }
        Ok(())
    }
}
