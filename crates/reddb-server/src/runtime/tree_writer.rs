use super::*;
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::{Metadata, UnifiedStore};
use std::cell::RefCell;

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_STEP: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
}

pub(super) struct TreeWriter<'a> {
    pub(super) collection: &'a str,
    pub(super) tree_name: &'a str,
    store: &'a UnifiedStore,
    fence: RefCell<Option<PublicationFenceGuard<'a>>>,
    before: RefCell<Vec<(EntityId, Metadata)>>,
}

impl TreeWriter<'_> {
    pub(super) fn wait_for_turn(&self, runtime: &RedDBRuntime) -> OwnedRmwRowLockGuard {
        let key = format!("tree:{}", self.tree_name);
        let locks = &runtime.inner.rmw_locks;
        locks.lock_for(self.collection, &key).lock_owned()
    }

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

pub(super) fn step() {
    #[cfg(test)]
    AFTER_STEP.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook();
        }
    });
}

impl RedDBRuntime {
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
        let result = self.with_insert_writer(None, Some(&writer), || {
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
