//! One command that changes a tree, with all of its rows in one write.
//!
//! A node and the edge to its parent are rows of their own. Written one after
//! the other, a crash between the two left a node without a place, and after
//! that every command on the tree was refused (B-996).
use super::*;
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::{Metadata, UnifiedStore};
use std::cell::RefCell;

#[cfg(test)]
thread_local! {
    /// Runs after each step of a tree command of this thread.
    pub(super) static AFTER_STEP: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

pub(super) struct TreeWriter<'a> {
    pub(super) collection: &'a str,
    pub(super) tree_name: &'a str,
    store: &'a UnifiedStore,
    /// Taken with the first change in place and kept until that change is in
    /// the log. A checkpoint in between would save only a part of the command.
    fence: RefCell<Option<PublicationFenceGuard<'a>>>,
    /// The edges that were changed in place, as they were before.
    before: RefCell<Vec<(EntityId, Metadata)>>,
}

impl TreeWriter<'_> {
    /// Commands on the same tree wait for each other, so that each of them
    /// starts from the tree that the one before left.
    pub(super) fn wait_for_turn(&self, runtime: &RedDBRuntime) -> OwnedRmwRowLockGuard {
        let key = format!("tree:{}", self.tree_name);
        let locks = &runtime.inner.rmw_locks;
        locks.lock_for(self.collection, &key).lock_owned()
    }

    /// Changes the metadata of a stored edge without a new version of it. Only
    /// for the last steps of a command outside of a transaction.
    pub(super) fn change_in_place(
        &self,
        edge_id: EntityId,
        before: Metadata,
        after: Metadata,
    ) -> RedDBResult<()> {
        self.fence
            .borrow_mut()
            .get_or_insert_with(|| self.store.vault_publication_lock.lock());
        self.before.borrow_mut().push((edge_id, before));
        self.store
            .set_metadata(self.collection, edge_id, after)
            .map_err(|error| RedDBError::Internal(error.to_string()))
    }

    /// The command is in the log, or it failed and nothing of it stays.
    pub(super) fn finish(&self, stored: bool) {
        let before = std::mem::take(&mut *self.before.borrow_mut());
        if !stored {
            if let Some(manager) = self.store.get_collection(self.collection) {
                for (edge_id, metadata) in before.into_iter().rev() {
                    if let Err(error) = manager.set_metadata(edge_id, metadata) {
                        tracing::error!(%error, "the place of a tree node was not restored");
                    }
                }
            }
        }
        self.fence.borrow_mut().take();
    }
}

/// The end of one step of a tree command.
pub(super) fn step() {
    #[cfg(test)]
    AFTER_STEP.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook();
        }
    });
}

impl RedDBRuntime {
    /// Runs a command that changes the tree. Outside of a transaction `f` sees
    /// everything that is stored when its turn comes, and all that it writes
    /// is stored together or not at all, on the replicas too.
    pub(super) fn change_tree<T>(
        &self,
        collection: &str,
        tree_name: &str,
        f: impl FnOnce(&TreeWriter<'_>) -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let store = self.db().store();
        let writer = TreeWriter {
            collection,
            tree_name,
            store: &store,
            fence: RefCell::new(None),
            before: RefCell::new(Vec::new()),
        };
        let result = self.with_insert_writer(None, Some(&writer), None, || {
            let _snapshot = self
                .current_xid()
                .is_none()
                .then(execution_context::fresh_current_snapshot)
                .flatten()
                .map(execution_context::CurrentSnapshotGuard::install);
            f(&writer)
        });
        writer.finish(result.is_ok());
        result
    }
}
