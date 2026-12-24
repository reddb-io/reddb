//! Index entries of the rows that a finished transaction leaves dead.
//!
//! A reader checks every row that an index names. When one of them is deleted
//! or gone, the index can be behind the table, and the reader goes through the
//! whole table instead. A `DELETE` outside a transaction removes its entries
//! when it takes effect. A transaction knows only at its end which rows are
//! dead: those it deleted once it is committed, those it inserted when they
//! are undone. Their entries go here (B-783).
//!
//! No reader loses a row by it. Nobody sees an undone row. A deleted row is
//! seen by snapshots older than the `COMMIT`, and a statement with such a
//! snapshot does not use the indexes of a table that somebody changed after it
//! began; `begin_indexed_mutation` stops those that are reading an index
//! meanwhile. An entry that stays costs time and never a row, so nothing here
//! fails a transaction.
use super::*;
use crate::storage::transaction::snapshot::{SnapshotRetentionGuard, Xid};

/// Rows whose entries go under one hold of the publication lock.
const ROWS_PER_TURN: usize = 256;

/// Rows of indexed tables, each with the transaction that made it dead.
#[derive(Default)]
struct DeadRows(Vec<(String, Vec<(EntityId, Xid)>)>);

impl DeadRows {
    fn push(&mut self, collection: &str, id: EntityId, xid: Xid) {
        match self.0.last_mut() {
            Some((last, rows)) if last == collection => rows.push((id, xid)),
            _ => self.0.push((collection.to_string(), vec![(id, xid)])),
        }
    }
}

/// What the open transaction deletes. The clean-up of old versions leaves the
/// rows alone while this lives: the entries are found by the rows' values.
pub(super) struct PendingDeletions {
    rows: DeadRows,
    _kept: SnapshotRetentionGuard,
}

impl RedDBRuntime {
    fn has_index(&self, collection: &str) -> bool {
        !self.index_store_ref().list_indices(collection).is_empty()
    }

    /// Call it before the `COMMIT`, and
    /// [`unindex_deleted_rows`](Self::unindex_deleted_rows) after it.
    pub(super) fn pending_deletions(&self, conn_id: u64) -> Option<PendingDeletions> {
        let mut rows = DeadRows::default();
        {
            let pending = self.inner.pending_tombstones.read();
            let mut indexed = ("", false);
            for (collection, id, xid, _previous_xmax, branch) in pending.get(&conn_id)? {
                if indexed.0 != collection {
                    indexed = (collection.as_str(), self.has_index(collection));
                }
                // A row deleted on a branch lives on elsewhere.
                if indexed.1 && branch.is_none() {
                    rows.push(collection, *id, *xid);
                }
            }
        }
        if rows.0.is_empty() {
            return None;
        }
        let (_, kept) = self.snapshot_manager().fresh_retained_snapshot();
        Some(PendingDeletions { rows, _kept: kept })
    }

    /// After the `COMMIT`: the deleted rows leave the indexes.
    pub(super) fn unindex_deleted_rows(&self, deleted: PendingDeletions) {
        self.unindex_dead_rows(&deleted.rows, |row| row.xmax);
    }

    /// The rows that `conn_id` inserted in `first_undone` and later
    /// transactions leave the indexes. Call it while those are still open:
    /// the clean-up removes an undone row at once.
    pub(super) fn unindex_undone_rows(&self, conn_id: u64, first_undone: Xid) {
        let mut undone = DeadRows::default();
        {
            let pending = self.inner.pending_store_wal_actions.read();
            let Some(groups) = pending.get(&conn_id) else {
                return;
            };
            let snapshots = self.snapshot_manager();
            for (xid, actions) in groups {
                // An earlier ROLLBACK TO has done its part already.
                if *xid != 0 && *xid >= first_undone && !snapshots.is_aborted(*xid) {
                    actions.for_each_upserted_row(
                        |collection| self.has_index(collection),
                        |collection, id| undone.push(collection, id, *xid),
                    );
                }
            }
        }
        self.unindex_dead_rows(&undone, |row| row.xmin);
    }

    fn unindex_dead_rows(&self, dead: &DeadRows, made_dead_by: fn(&UnifiedEntity) -> Xid) {
        let store = self.db().store();
        let indexes = self.index_store_ref();
        for (collection, rows) in &dead.0 {
            let topology = indexes.collection_topology_lock(collection);
            for turn in rows.chunks(ROWS_PER_TURN) {
                // An index is being built or dropped: don't wait for that.
                let Some(_topology) = topology.try_read() else {
                    eprintln!("why: {collection} topology is taken");
                    break;
                };
                let _indexed_mutation = indexes.begin_indexed_mutation(collection);
                let _publication = store.vault_publication_lock.lock();
                let Some(manager) = store.get_collection(collection) else {
                    break;
                };
                let gone: Vec<UnifiedEntity> = turn
                    .iter()
                    .filter_map(|(id, xid)| {
                        manager.get(*id).filter(|row| made_dead_by(row) == *xid)
                    })
                    .collect();
                eprintln!("why: {collection} dead {turn:?}, found {}", gone.len());
                if let Err(error) = indexes.index_entity_delete_batch(collection, &gone) {
                    tracing::warn!(%collection, %error, "index entries of dead rows stay");
                    break;
                }
            }
        }
    }
}
