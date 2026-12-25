//! What the statements of a `READ COMMITTED` transaction had read when they
//! changed something.
//!
//! `COMMIT` refuses a change of a row that somebody else has changed as well,
//! since the transaction read it. Under `SNAPSHOT` and `SERIALIZABLE` every
//! statement reads the snapshot of `BEGIN`, so that one decides. Under
//! `READ COMMITTED` each statement reads what others have committed by then,
//! and only what they commit after that is a conflict.
//!
//! The snapshot of the running statement is the oldest one it reads with. An
//! `UPDATE` can choose its rows with a newer one. A change between the two is
//! then refused without need, never the other way round.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Arc;

use super::execution_context::{capture_current_snapshot, current_snapshot_is};
use super::RedDBRuntime;
use crate::storage::transaction::snapshot::Snapshot;
use crate::storage::EntityId;

type ByCollection<K> = HashMap<String, HashMap<K, Arc<Snapshot>>>;

/// Of one transaction. Empty unless that reads `READ COMMITTED`.
#[derive(Default)]
pub(super) struct StatementSnapshots {
    /// Of the last statement that changed something.
    last: Option<Arc<Snapshot>>,
    rows: ByCollection<EntityId>,
    keys: ByCollection<String>,
}

fn find<'s, K, Q>(notes: &'s ByCollection<K>, collection: &str, of: &Q) -> Option<&'s Snapshot>
where
    K: std::borrow::Borrow<Q> + Eq + std::hash::Hash,
    Q: Eq + std::hash::Hash + ?Sized,
{
    notes.get(collection)?.get(of).map(Arc::as_ref)
}

impl StatementSnapshots {
    /// The one behind the change of a row. `version` is the new version, or the
    /// deleted one. `None`: the one of `BEGIN`.
    pub(super) fn of_row(&self, collection: &str, version: EntityId) -> Option<&Snapshot> {
        find(&self.rows, collection, &version)
    }

    /// The one behind the first change of a key.
    pub(super) fn of_key(&self, collection: &str, key: &str) -> Option<&Snapshot> {
        find(&self.keys, collection, key)
    }

    /// Of several snapshots the one that has seen the least.
    pub(super) fn oldest<'s>(
        snapshots: impl Iterator<Item = &'s Snapshot>,
    ) -> Option<&'s Snapshot> {
        snapshots.min_by_key(|snapshot| (snapshot.xid, Reverse(snapshot.in_progress.len())))
    }

    fn running(&mut self) -> Option<Arc<Snapshot>> {
        let known = self.last.as_deref().is_some_and(current_snapshot_is);
        if !known {
            self.last = capture_current_snapshot().map(|context| Arc::new(context.snapshot));
        }
        self.last.clone()
    }
}

impl RedDBRuntime {
    fn note_statement_snapshot(
        &self,
        connection: u64,
        note: impl FnOnce(&mut StatementSnapshots, Option<Arc<Snapshot>>),
    ) {
        if !self.inner.transaction_state.reads_committed(connection) {
            return;
        }
        let mut transactions = self.inner.statement_snapshots.lock();
        let snapshots = transactions.entry(connection).or_default();
        let running = snapshots.running();
        note(snapshots, running);
    }

    /// The running statement has stored `version`, or marked it as deleted.
    pub(super) fn note_changed_row(&self, connection: u64, collection: &str, version: EntityId) {
        self.note_statement_snapshot(connection, |snapshots, running| {
            if !snapshots.rows.contains_key(collection) {
                snapshots
                    .rows
                    .insert(collection.to_string(), HashMap::new());
            }
            if let Some(rows) = snapshots.rows.get_mut(collection) {
                // A row that was deleted, brought back by `ROLLBACK TO` and
                // deleted again belongs to the last statement.
                match running {
                    Some(running) => rows.insert(version, running),
                    None => rows.remove(&version),
                };
            }
        });
    }

    /// The running statement stores rows for `keys`.
    pub(super) fn note_changed_keys<'k>(
        &self,
        connection: u64,
        collection: &str,
        keys: impl Iterator<Item = &'k str>,
    ) {
        self.note_statement_snapshot(connection, |snapshots, running| {
            let Some(running) = running else {
                return;
            };
            let known = snapshots.keys.entry(collection.to_string()).or_default();
            for key in keys {
                known
                    .entry(key.to_string())
                    .or_insert_with(|| Arc::clone(&running));
            }
        });
    }

    /// For the `COMMIT` of `connection`.
    pub(super) fn take_statement_snapshots(&self, connection: u64) -> StatementSnapshots {
        self.inner
            .statement_snapshots
            .lock()
            .remove(&connection)
            .unwrap_or_default()
    }
}
