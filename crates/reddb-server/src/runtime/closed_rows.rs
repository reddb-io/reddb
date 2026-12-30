use std::cell::RefCell;
use std::sync::Arc;

use super::impl_core::SnapshotContext;
use super::index_store::IndexStore;
use crate::storage::transaction::snapshot::SnapshotManager;
use crate::storage::unified::hash_index::HashCandidates;
use crate::storage::EntityId;
use crate::RedDBResult;

thread_local! {
    static READS_LIST: RefCell<Option<Arc<SnapshotManager>>> = const { RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    pub(crate) static LISTED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static INDEX_READ: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

struct ReadsList(Option<Arc<SnapshotManager>>);

impl ReadsList {
    fn enter(manager: &Arc<SnapshotManager>) -> Self {
        Self(READS_LIST.with(|slot| slot.replace(Some(Arc::clone(manager)))))
    }
}

impl Drop for ReadsList {
    fn drop(&mut self) {
        READS_LIST.with(|slot| *slot.borrow_mut() = self.0.take());
    }
}

pub(super) fn stamp_leaves_index_behind(xmax: u64) -> bool {
    xmax != 0
        && READS_LIST.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_none_or(|manager| !manager.closed_in_this_run(xmax))
        })
}

fn usable(context: &SnapshotContext) -> bool {
    context.branch.is_none()
        && context.serializable_reader.is_none()
        && (!context.requires_index_fallback
            || context.hidden_writers_only
            || !context.own_xids.is_empty())
}

pub(super) fn candidates(
    indexes: &IndexStore,
    context: &SnapshotContext,
    table: &str,
    rows: usize,
    lookup: impl FnOnce() -> RedDBResult<Option<HashCandidates>>,
) -> Option<Vec<EntityId>> {
    if !usable(context) {
        return None;
    }
    let generation = indexes.unlisted_mutation_generation(table)?;
    if !indexes.await_insert_publications(table, Some(&context.snapshot))
        || !indexes.await_update_publications(table, &context.snapshot)
    {
        return None;
    }
    let found = {
        let _reads_list = ReadsList::enter(&context.manager);
        lookup().ok().flatten()?
    };
    #[cfg(test)]
    if let Some(pause) = INDEX_READ.take() {
        pause();
    }
    let closed = context.manager.closed_since(
        &context.snapshot,
        &context.own_xids,
        table,
        (rows / 8).max(64),
    )?;
    if indexes.unlisted_mutation_generation(table) != Some(generation)
        || !indexes.collection_indexes_queryable(table)
    {
        return None;
    }
    let mut ids = Vec::with_capacity(found.len() + closed.len());
    ids.extend_from_slice(&found);
    ids.extend(closed.into_iter().map(|version| version.id));
    ids.sort_unstable();
    ids.dedup();
    #[cfg(test)]
    LISTED_READS.with(|count| count.set(count.get() + 1));
    Some(ids)
}
