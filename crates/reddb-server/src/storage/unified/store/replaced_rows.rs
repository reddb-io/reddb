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

struct ReplacedRow {
    collection: Arc<str>,
    id: EntityId,
    created: Xid,
    replaced: Xid,
}

/// The rows that were kept, oldest first. A restart forgets them: the rows on
/// disk are invisible then, and the ordinary clean-up removes them.
#[derive(Default)]
pub(super) struct ReplacedRows(parking_lot::Mutex<VecDeque<ReplacedRow>>);

/// One write that replaces or deletes rows of keys.
pub(super) struct KeyReplacement<'a> {
    store: &'a UnifiedStore,
    /// A store without a runtime has no snapshots, and deletes at once.
    snapshots: Option<&'a Arc<SnapshotManager>>,
    /// The number of this write in each collection, not yet committed.
    writers: Vec<(String, Xid)>,
    rows: Vec<(String, UnifiedEntity)>,
    /// Whether lookups of these keys that take no lock have to be told, and
    /// the stripes of [`UnifiedStore::read_keyed`] that are told now.
    announces: bool,
    announced: u32,
}

impl<'a> KeyReplacement<'a> {
    /// `announces` is false when the caller does it for the whole write.
    pub(super) fn begin(store: &'a UnifiedStore, announces: bool) -> Self {
        debug_assert!(store.vault_publication_lock.is_owned_by_current_thread());
        Self {
            store,
            snapshots: store.snapshot_manager.get(),
            writers: Vec::new(),
            rows: Vec::new(),
            announces,
            announced: 0,
        }
    }

    /// The `xmin` of the rows that this write stores in `collection`.
    pub(super) fn number(&mut self, collection: &str) -> Option<Xid> {
        let snapshots = self.snapshots?;
        if let Some((_, xid)) = self.writers.iter().find(|(name, _)| name == collection) {
            return Some(*xid);
        }
        let xid = snapshots.begin_in(collection);
        self.writers.push((collection.to_string(), xid));
        Some(xid)
    }

    /// `row` ends with this write. For every reader it stays as it is until
    /// [`take_effect`](Self::take_effect).
    pub(super) fn supersede(
        &mut self,
        collection: &str,
        mut row: UnifiedEntity,
    ) -> Result<(), StoreError> {
        if self.announces {
            self.announce(collection, &row);
        }
        if let Some(xid) = self.number(collection) {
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
        self.rows.push((collection.to_string(), row));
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
        for (collection, row) in std::mem::take(&mut self.rows) {
            let id = row.id;
            // The number has committed: a snapshot that is not registered yet
            // will see it.
            if self
                .snapshots
                .is_some_and(|snapshots| snapshots.reads_replaced(row.xmin, row.xmax))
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
        self.end_announcement();
        Ok(())
    }

    fn announce(&mut self, collection: &str, row: &UnifiedEntity) {
        let Some(Value::Text(key)) = row
            .data
            .as_row()
            .and_then(|fields| fields.get_field("key"))
        else {
            return;
        };
        let stripe = self.store.key_stripe(collection, key);
        if self.announced & (1 << stripe) == 0 {
            self.announced |= 1 << stripe;
            self.store.stripe_generation(stripe).fetch_add(1, Ordering::AcqRel);
        }
    }

    fn end_announcement(&mut self) {
        let mut announced = std::mem::take(&mut self.announced);
        while announced != 0 {
            let stripe = announced.trailing_zeros() as usize;
            self.store.stripe_generation(stripe).fetch_add(1, Ordering::Release);
            announced &= announced - 1;
        }
    }
}

impl Drop for KeyReplacement<'_> {
    /// A write that failed: its caller has restored the rows.
    fn drop(&mut self) {
        if let Some(snapshots) = self.snapshots {
            for (_, xid) in self.writers.drain(..) {
                snapshots.rollback(xid);
            }
        }
        self.end_announcement();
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
            let mut ids = Vec::with_capacity(rows.len());
            for row in rows {
                // The clean-up may have been here, or a rollback of the write.
                if manager
                    .try_get(row.id, usize::MAX)?
                    .is_some_and(|now| now.xmin == row.created && now.xmax == row.replaced)
                {
                    ids.push(row.id);
                }
            }
            removed += self.delete_batch(collection, &ids)?.len();
        }
        Ok(removed)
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

    /// Deletes rows of keys outside of a transaction. Returns those that were
    /// there. An open capture of the caller takes the log records, and then
    /// the caller restores the rows if it cannot write them.
    pub(crate) fn delete_key_rows(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<EntityId>, StoreError> {
        let mut publication = Some(self.vault_publication_lock.lock());
        let mut before = Vec::with_capacity(ids.len());
        for &id in ids {
            if let Some((row, metadata)) = self.try_get_with_metadata(collection, id, usize::MAX)? {
                before.push((row, metadata));
            }
        }
        let deleted: Vec<EntityId> = before.iter().map(|(row, _)| row.id).collect();
        if deleted.is_empty() {
            return Ok(deleted);
        }
        let mut replacement = KeyReplacement::begin(self, true);
        let mut stage = || {
            for (row, _) in &before {
                replacement.supersede(collection, row.clone())?;
            }
            replacement.take_effect()
        };
        if Self::deferred_store_wal_capture_active() {
            stage()?;
            return Ok(deleted);
        }
        let capture = super::commit::StoreWalCaptureGuard::begin(self.keyed_write_session()?);
        let staged = stage();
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

    /// Puts back rows that a write took away and could not log. The caller
    /// holds the publication lock.
    pub(crate) fn restore_key_rows(
        &self,
        collection: &str,
        rows: &[(UnifiedEntity, Option<Metadata>)],
    ) -> Result<(), StoreError> {
        for (row, _) in rows {
            self.apply_replayed_action(
                &super::commit::StoreWalAction::DeleteEntityRecord {
                    collection: collection.to_string(),
                    entity_id: row.id.raw(),
                },
                true,
            )?;
        }
        // A deleted slot keeps its tombstone: the rows go to a new segment.
        if let Some(manager) = self.get_collection(collection) {
            manager.force_seal()?;
        }
        for (row, metadata) in rows {
            self.apply_replayed_action(
                &super::commit::StoreWalAction::upsert_entity(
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
