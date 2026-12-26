//! Deliveries, attempts and retry delays of a queue inside a transaction.
//! COMMIT keeps the changes. ROLLBACK puts every row back as it was before.
//! VERSIONED queues keep old rows instead, see `vcs_queue`.
use super::execution_context::current_connection_id;
use super::RedDBRuntime;
use crate::storage::transaction::snapshot::{SnapshotManager, Xid};
use crate::storage::unified::{Metadata, SegmentManager};
use crate::storage::{EntityId, UnifiedEntity, UnifiedStore};
use crate::{RedDBError, RedDBResult};
use std::cell::RefCell;
use std::collections::HashSet;
use std::sync::Arc;

const META: &str = super::queue_storage_index::META_COLLECTION;

pub(crate) enum QueueChange {
    Added(EntityId),
    Removed(EntityId),
    /// The retry delay of a message is part of its metadata.
    Metadata {
        queue: String,
        id: EntityId,
        previous: Option<Metadata>,
    },
}

thread_local! {
    static RUNTIME: RefCell<Option<RedDBRuntime>> = const { RefCell::new(None) };
}

/// A command on a queue that is not VERSIONED, until dropped.
pub(super) struct Operation(Option<RedDBRuntime>);

impl Operation {
    pub(super) fn begin(runtime: &RedDBRuntime) -> Self {
        Self(RUNTIME.with(|slot| slot.replace(Some(runtime.clone()))))
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        RUNTIME.with(|slot| *slot.borrow_mut() = self.0.take());
    }
}

fn runtime(store: &UnifiedStore) -> Option<RedDBRuntime> {
    if super::vcs_queue::runtime(store).is_some() {
        return None;
    }
    RUNTIME.with(|slot| {
        slot.borrow()
            .as_ref()
            .filter(|runtime| std::ptr::eq(runtime.db().store().as_ref(), store))
            .cloned()
    })
}

/// The open transaction, which changes `collection` now.
fn open_transaction(store: &UnifiedStore, collection: &str) -> Option<(RedDBRuntime, Xid)> {
    let runtime = runtime(store)?;
    let xid = runtime.write_xid(collection)?;
    Some((runtime, xid))
}

/// Which deliveries count for the running command.
pub(super) struct Deliveries(Option<(Arc<SnapshotManager>, HashSet<Xid>)>);

impl Deliveries {
    pub(super) fn current(store: &UnifiedStore) -> Self {
        Self(
            runtime(store)
                .map(|runtime| (runtime.snapshot_manager(), runtime.own_transaction_xids())),
        )
    }

    /// A transaction can end a delivery that another consumer must still find:
    /// until COMMIT the message is in work, and ROLLBACK keeps it there.
    pub(super) fn count(&self, row: &UnifiedEntity) -> bool {
        let Some((transactions, own)) = &self.0 else {
            return SegmentManager::scan_entity_visible(None, row);
        };
        !transactions.is_aborted(row.xmin)
            && (row.xmax == 0
                || (!own.contains(&row.xmax)
                    && (transactions.is_active(row.xmax) || transactions.is_aborted(row.xmax))))
    }

    /// Rows without a transaction follow the rules of every other row.
    pub(super) fn decide(&self, row: &UnifiedEntity) -> bool {
        self.0.is_some() && (row.xmin != 0 || row.xmax != 0)
    }
}

/// Stamp a new row of [`META`], so that a checkpoint leaves it out until COMMIT.
pub(super) fn stamp(store: &UnifiedStore, row: &mut UnifiedEntity) {
    if let Some((_, xid)) = open_transaction(store, META) {
        row.set_xmin(xid);
    }
}

pub(super) fn added(store: &UnifiedStore, id: EntityId) {
    if let Some((runtime, xid)) = open_transaction(store, META) {
        runtime.record_queue_change(xid, QueueChange::Added(id));
    }
}

/// Keep what the retry delay of a message replaces.
pub(super) fn before_delay(store: &UnifiedStore, queue: &str, id: EntityId) {
    if let Some((runtime, xid)) = open_transaction(store, queue) {
        let change = QueueChange::Metadata {
            queue: queue.to_string(),
            id,
            previous: store.get_metadata(queue, id),
        };
        runtime.record_queue_change(xid, change);
    }
}

/// Returns false outside a transaction: the caller deletes the row at once.
pub(super) fn remove(store: &UnifiedStore, id: EntityId) -> RedDBResult<bool> {
    let Some((runtime, xid)) = open_transaction(store, META) else {
        return Ok(false);
    };
    let _publication = store.vault_publication_lock.lock();
    let Some(mut row) = store.try_get(META, id, usize::MAX)? else {
        return Ok(true);
    };
    if row.xmax != 0 {
        if !Deliveries::current(store).count(&row) {
            return Ok(true);
        }
        return Err(RedDBError::Query(format!(
            "serialization conflict: transaction {} is changing this delivery; retry after it ends",
            row.xmax
        )));
    }
    row.set_xmax(xid);
    // COMMIT writes this removal to the log and takes the row out of memory.
    store.log_row_removal(META, id)?;
    store
        .get_collection(META)
        .ok_or_else(|| RedDBError::NotFound(META.to_string()))?
        .update(row)
        .map_err(|error| RedDBError::Internal(error.to_string()))?;
    runtime.record_queue_change(xid, QueueChange::Removed(id));
    Ok(true)
}

impl RedDBRuntime {
    fn record_queue_change(&self, xid: Xid, change: QueueChange) {
        self.inner
            .pending_queue_changes
            .write()
            .entry(current_connection_id())
            .or_default()
            .push((xid, change));
    }

    /// COMMIT: the log has the removals, so take the rows out of memory.
    pub(super) fn keep_queue_changes(&self, conn_id: u64) {
        let Some(changes) = self.inner.pending_queue_changes.write().remove(&conn_id) else {
            return;
        };
        let removed: Vec<EntityId> = changes
            .into_iter()
            .filter_map(|(_, change)| match change {
                QueueChange::Removed(id) => Some(id),
                QueueChange::Added(_) | QueueChange::Metadata { .. } => None,
            })
            .collect();
        self.forget_delivery_rows(&removed, None);
    }

    /// ROLLBACK, or ROLLBACK TO a savepoint whose changes start at `since`.
    pub(super) fn undo_queue_changes(&self, conn_id: u64, since: Xid) {
        let undone = {
            let mut pending = self.inner.pending_queue_changes.write();
            let Some(changes) = pending.remove(&conn_id) else {
                return;
            };
            let (undone, kept): (Vec<_>, Vec<_>) =
                changes.into_iter().partition(|(xid, _)| *xid >= since);
            if !kept.is_empty() {
                pending.insert(conn_id, kept);
            }
            undone
        };
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        if self.prepare_demotion_undo().is_err() {
            return;
        }
        let mut added = Vec::new();
        for (xid, change) in undone.into_iter().rev() {
            let result = match change {
                QueueChange::Added(id) => {
                    added.push(id);
                    Ok(())
                }
                QueueChange::Removed(id) => put_back(&store, id, xid),
                QueueChange::Metadata {
                    queue,
                    id,
                    previous,
                } => store.get_collection(&queue).map_or(Ok(()), |messages| {
                    messages
                        .set_metadata(id, previous.unwrap_or_default())
                        .map_err(|error| RedDBError::Internal(error.to_string()))
                }),
            };
            if let Err(error) = result {
                self.note_demotion_undo_failure(conn_id, &error);
                tracing::warn!(%error, "ROLLBACK could not restore a queue delivery");
            }
        }
        self.forget_delivery_rows(&added, Some(conn_id));
        if let Some(keys) = self.inner.pending_queue_dedup.write().get_mut(&conn_id) {
            keys.retain(|key| !added.contains(&key.row));
        }
        self.inner.queue_hot_index.invalidate_txn_dirty(conn_id);
    }

    fn forget_delivery_rows(&self, ids: &[EntityId], rollback: Option<u64>) {
        if ids.is_empty() {
            return;
        }
        let store = self.inner.db.snapshot().store();
        if let Err(error) = store.forget_rows(META, ids) {
            if let Some(conn_id) = rollback {
                self.note_demotion_undo_failure(conn_id, &error);
            }
            tracing::warn!(%error, "ended queue deliveries stay in memory");
        }
    }
}

fn put_back(store: &UnifiedStore, id: EntityId, xid: Xid) -> RedDBResult<()> {
    let Some(mut row) = store.try_get(META, id, usize::MAX)? else {
        return Ok(());
    };
    if row.xmax != xid {
        return Ok(());
    }
    row.set_xmax(0);
    store
        .get_collection(META)
        .ok_or_else(|| RedDBError::NotFound(META.to_string()))?
        .update(row)
        .map_err(|error| RedDBError::Internal(error.to_string()))
}
