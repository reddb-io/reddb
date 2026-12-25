//! Reads through the indexes of a table while other statements change it.
//!
//! An index holds the open version of each row. A statement whose snapshot is
//! older than a change still needs the version before it, and that one can be
//! gone from the index. The snapshot manager lists the versions that writers
//! closed ([`SnapshotManager::will_close`]). The entries of the index and the
//! versions of that list are together every row the statement can see:
//!
//! - A version it sees is still open, and then the index has it, or a writer
//!   that it does not see closed it, and then the list has it.
//! - A writer lists a version before it stamps it and before an entry goes.
//!   So the index is read first and the list second.
//!
//! The candidates can be too many and never too few. The caller tests the
//! visibility and the whole condition of each.
//!
//! [`SnapshotManager::will_close`]: crate::storage::transaction::snapshot::SnapshotManager::will_close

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
    /// How many reads of this thread used the list.
    pub(crate) static LISTED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Runs once, after this thread has read the index and before the list.
    pub(super) static INDEX_READ: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

/// While it lives, the lookups of this thread read the list after the index.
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

/// Whether an index on disk has to give up because it names a row version
/// that `xmax` closed. The entries of the version after it can be missing if
/// the row was closed before the last start. A version that was closed since
/// is no reason for a lookup that reads the list after the index.
pub(super) fn stamp_leaves_index_behind(xmax: u64) -> bool {
    xmax != 0
        && READS_LIST.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_none_or(|manager| !manager.closed_in_this_run(xmax))
        })
}

/// Whether the writers of a collection of this model list what they close. A
/// changed row or document gets a new version; the others can change in place.
pub(super) fn lists_versions_of(model: crate::catalog::CollectionModel) -> bool {
    matches!(
        model,
        crate::catalog::CollectionModel::TABLE | crate::catalog::CollectionModel::Document
    )
}

/// Whether the list can answer for this kind of snapshot at all: the one of a
/// transaction, or one that hides writers that are not done.
fn usable(context: &SnapshotContext) -> bool {
    context.branch.is_none()
        && context.serializable_reader.is_none()
        // `AS OF` has neither writers of its own nor hidden ones.
        && (!context.requires_index_fallback
            || context.hidden_writers_only
            || !context.own_xids.is_empty())
}

/// The sorted ids of every row version of `table` that `context` can see and
/// the condition behind `lookup` can match, or `None` if only the table itself
/// tells. `rows` is the number of its rows.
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
        // The read of the table reports an error, if there is one.
        lookup().ok().flatten()?
    };
    #[cfg(test)]
    if let Some(pause) = INDEX_READ.take() {
        pause();
    }
    // Each of these costs a separate read of its row.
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
