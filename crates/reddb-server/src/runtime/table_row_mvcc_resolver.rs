use std::collections::HashMap;

use crate::storage::unified::entity::{EntityId, EntityKind, UnifiedEntity};
use crate::storage::unified::UnifiedStore;

/// Table-row-only MVCC read resolver for the current statement.
///
/// Candidate discovery stays with each caller. This resolver owns the
/// table-row visibility decision before a candidate is materialized.
#[derive(Clone)]
pub(crate) struct TableRowMvccReadResolver {
    snapshot: TableRowReadSnapshot,
}

#[derive(Clone)]
enum TableRowReadSnapshot {
    CurrentThread,
    Captured(Option<super::impl_core::SnapshotContext>),
}

impl TableRowMvccReadResolver {
    pub(crate) fn current_statement() -> Self {
        Self {
            snapshot: TableRowReadSnapshot::CurrentThread,
        }
    }

    pub(crate) fn captured(snapshot: Option<super::impl_core::SnapshotContext>) -> Self {
        Self {
            snapshot: TableRowReadSnapshot::Captured(snapshot),
        }
    }

    pub(crate) fn resolve_candidate<'a>(
        &self,
        candidate: &'a UnifiedEntity,
    ) -> Option<&'a UnifiedEntity> {
        if !matches!(candidate.kind, EntityKind::TableRow { .. }) {
            return None;
        }
        if self.visible(candidate) {
            Some(candidate)
        } else {
            None
        }
    }

    pub(crate) fn resolve_read_candidate<'a>(
        &self,
        candidate: &'a UnifiedEntity,
    ) -> Option<&'a UnifiedEntity> {
        if matches!(candidate.kind, EntityKind::TableRow { .. }) {
            return self.resolve_candidate(candidate);
        }
        if self.visible(candidate) {
            Some(candidate)
        } else {
            None
        }
    }

    pub(crate) fn try_resolve_logical_id(
        &self,
        store: &UnifiedStore,
        collection: &str,
        logical_id: EntityId,
    ) -> crate::RedDBResult<Option<UnifiedEntity>> {
        let mut selected = reddb_engine::transaction::read::try_resolve_logical_id(
            store,
            collection,
            logical_id,
            self.needs_version_selection(),
            |entity| self.resolve_candidate(entity).is_some(),
        )?;
        if let Some(manager) = store.get_collection(collection) {
            manager.restore_owned_row_schemas(selected.iter_mut());
        }
        Ok(selected)
    }

    /// [`Self::try_resolve_logical_id`] for a caller that knows a physical
    /// version of the row. While that one is live and visible, no later
    /// version is, and the row is found without a hint. Without the hint, the
    /// search by logical id walks the table.
    pub(crate) fn try_resolve_version(
        &self,
        store: &UnifiedStore,
        collection: &str,
        physical_id: EntityId,
        logical_id: EntityId,
    ) -> crate::RedDBResult<Option<UnifiedEntity>> {
        let mut live = store
            .try_live_table_row_at(collection, physical_id, logical_id)?
            .filter(|entity| self.resolve_candidate(entity).is_some());
        if live.is_none() {
            return self.try_resolve_logical_id(store, collection, logical_id);
        }
        if let Some(manager) = store.get_collection(collection) {
            manager.restore_owned_row_schemas(live.iter_mut());
        }
        Ok(live)
    }

    fn needs_version_selection(&self) -> bool {
        match &self.snapshot {
            TableRowReadSnapshot::CurrentThread => {
                super::impl_core::capture_current_snapshot().is_some()
            }
            TableRowReadSnapshot::Captured(snapshot) => snapshot.is_some(),
        }
    }

    fn visible(&self, candidate: &UnifiedEntity) -> bool {
        match &self.snapshot {
            TableRowReadSnapshot::CurrentThread => {
                super::impl_core::entity_visible_under_current_snapshot(candidate)
            }
            TableRowReadSnapshot::Captured(snapshot) => {
                super::impl_core::entity_visible_with_context(snapshot.as_ref(), candidate)
            }
        }
    }
}

/// Finds the visible version of rows whose index entry names another one.
///
/// A deleted row has no visible version, and only a walk of the whole table
/// can tell. After a start the index also has the entries of deleted rows, so
/// one walk answers for all of them instead of one walk for each (B-931).
pub(crate) struct OtherRowVersions<'a> {
    resolver: &'a TableRowMvccReadResolver,
    store: &'a UnifiedStore,
    collection: &'a str,
    walks: u32,
    /// Rows a walk has looked for.
    walked: roaring::RoaringTreemap,
    /// The version it found for them, with the transaction that wrote it. A
    /// row that isn't here has no visible version.
    found: HashMap<EntityId, (u64, EntityId)>,
}

impl<'a> OtherRowVersions<'a> {
    pub(crate) fn new(
        resolver: &'a TableRowMvccReadResolver,
        store: &'a UnifiedStore,
        collection: &'a str,
    ) -> Self {
        Self {
            resolver,
            store,
            collection,
            walks: 0,
            walked: roaring::RoaringTreemap::new(),
            found: HashMap::new(),
        }
    }

    /// `more_rows` names the rows the caller may ask for next. It is called
    /// before a walk, with the number of walks so far.
    pub(crate) fn resolve(
        &mut self,
        logical_id: EntityId,
        more_rows: impl FnOnce(u32) -> crate::RedDBResult<roaring::RoaringTreemap>,
    ) -> crate::RedDBResult<Option<UnifiedEntity>> {
        if !self.walked.contains(logical_id.raw()) {
            // See `try_resolve_logical_id`: who sees the live version sees no
            // other version of the row.
            if let Some(head) = self
                .store
                .try_live_table_row_head(self.collection, logical_id)?
                .filter(|head| self.resolver.resolve_candidate(head).is_some())
            {
                return Ok(Some(self.with_schema(head)));
            }
            let mut rows = more_rows(self.walks)?;
            rows.insert(logical_id.raw());
            self.walk(rows)?;
        }
        let Some((_, id)) = self.found.get(&logical_id) else {
            return Ok(None);
        };
        if let Some(entity) = self
            .store
            .try_get(self.collection, *id, usize::MAX)?
            .filter(|entity| self.resolver.resolve_candidate(entity).is_some())
        {
            return Ok(Some(self.with_schema(entity)));
        }
        // Without a snapshot, a writer can have replaced it since the walk.
        self.resolver
            .try_resolve_logical_id(self.store, self.collection, logical_id)
    }

    fn walk(&mut self, rows: roaring::RoaringTreemap) -> crate::RedDBResult<()> {
        self.walks += 1;
        let snapshot = match &self.resolver.snapshot {
            TableRowReadSnapshot::CurrentThread => super::impl_core::capture_current_snapshot(),
            TableRowReadSnapshot::Captured(snapshot) => snapshot.clone(),
        };
        let has_snapshot = snapshot.is_some();
        let resolver = match snapshot {
            // The statement may not read all of these rows. `resolve` records
            // the ones it does for a serializable transaction.
            Some(mut snapshot) => {
                snapshot.serializable_reader = None;
                TableRowMvccReadResolver::captured(Some(snapshot))
            }
            None => self.resolver.clone(),
        };
        let found = &mut self.found;
        self.store.try_for_each_version_of_rows(
            self.collection,
            |row| rows.contains(row.raw()),
            |entity| {
                if resolver.resolve_candidate(entity).is_some() {
                    let version = (entity.xmin, entity.id);
                    found
                        .entry(entity.logical_id())
                        .and_modify(|old| {
                            if has_snapshot && version.0 >= old.0 {
                                *old = version;
                            }
                        })
                        .or_insert(version);
                }
                true
            },
        )?;
        self.walked |= rows;
        Ok(())
    }

    fn with_schema(&self, entity: UnifiedEntity) -> UnifiedEntity {
        let mut entity = [entity];
        if let Some(manager) = self.store.get_collection(self.collection) {
            manager.restore_owned_row_schemas(entity.iter_mut());
        }
        let [entity] = entity;
        entity
    }
}

impl reddb_engine::transaction::read::TableRowVersionStore for UnifiedStore {
    fn table_row_versions_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Vec<UnifiedEntity> {
        UnifiedStore::table_row_versions_by_logical_id(self, collection, logical_id)
    }

    fn get_table_row_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Option<UnifiedEntity> {
        UnifiedStore::get_table_row_by_logical_id(self, collection, logical_id)
    }
}

impl reddb_engine::transaction::read::FallibleTableRowVersionStore for UnifiedStore {
    type Error = crate::storage::StoreError;

    fn try_get_table_row_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Result<Option<UnifiedEntity>, Self::Error> {
        UnifiedStore::try_get_table_row_by_logical_id(self, collection, logical_id)
    }

    fn try_for_each_table_row_version(
        &self,
        collection: &str,
        logical_id: EntityId,
        visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), Self::Error> {
        UnifiedStore::try_for_each_table_row_version(self, collection, logical_id, visit)
    }

    fn try_live_table_row_head(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Result<Option<UnifiedEntity>, Self::Error> {
        UnifiedStore::try_live_table_row_head(self, collection, logical_id)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use super::*;
    use crate::storage::transaction::snapshot::{Snapshot, SnapshotManager};
    use crate::storage::unified::entity::{EntityId, UnifiedEntity};
    use reddb_types::Value;

    fn row_with_xids(xmin: u64, xmax: u64) -> UnifiedEntity {
        let mut row =
            UnifiedEntity::table_row(EntityId::new(1), "accounts", 1, vec![Value::Integer(1)]);
        row.set_xmin(xmin);
        row.set_xmax(xmax);
        row
    }

    fn snapshot_context(xid: u64) -> super::super::impl_core::SnapshotContext {
        super::super::impl_core::SnapshotContext {
            branch: None,
            snapshot: Snapshot {
                xid,
                in_progress: HashSet::new(),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        }
    }

    #[test]
    fn current_row_fallback_keeps_live_legacy_rows_visible() {
        super::super::impl_core::clear_current_snapshot();
        let resolver = TableRowMvccReadResolver::current_statement();
        let row = row_with_xids(0, 0);

        assert!(resolver.resolve_candidate(&row).is_some());
    }

    #[test]
    fn current_row_fallback_hides_tombstoned_rows() {
        super::super::impl_core::clear_current_snapshot();
        let resolver = TableRowMvccReadResolver::current_statement();
        let row = row_with_xids(0, 4);

        assert!(resolver.resolve_candidate(&row).is_none());
    }

    #[test]
    fn captured_snapshot_applies_xmin_and_xmax_visibility() {
        let resolver = TableRowMvccReadResolver::captured(Some(snapshot_context(10)));

        assert!(resolver.resolve_candidate(&row_with_xids(5, 0)).is_some());
        assert!(resolver.resolve_candidate(&row_with_xids(11, 0)).is_none());
        assert!(resolver.resolve_candidate(&row_with_xids(5, 9)).is_none());
        assert!(resolver.resolve_candidate(&row_with_xids(5, 11)).is_some());
    }

    #[test]
    fn read_candidate_uses_same_snapshot_gate_for_table_rows() {
        let resolver = TableRowMvccReadResolver::captured(Some(snapshot_context(10)));

        assert!(resolver
            .resolve_read_candidate(&row_with_xids(5, 11))
            .is_some());
        assert!(resolver
            .resolve_read_candidate(&row_with_xids(11, 0))
            .is_none());
    }
}
