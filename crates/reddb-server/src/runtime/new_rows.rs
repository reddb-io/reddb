//! New and removed rows of one statement on a primary: they and their records
//! for the replicas go into the log as one batch, so a crash keeps both or neither,
//! and the statement waits for the disk once (B-886).

use super::continuous_materialized_view::MaterializedViewDescriptor;
use super::transactional_replication::StatementRecords;
use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::{StoreError, StoreWalAction};
use crate::storage::unified::MetadataValue;
use crate::storage::{EntityId, Metadata, UnifiedStore};

/// Rows that are read again at once for their records.
const ROWS_PER_READ: usize = 1024;

/// The new rows of a materialized view, before they are announced.
#[must_use = "the change is not announced yet"]
pub(crate) enum NewViewRows<'a> {
    /// On disk together with their record.
    Logged(StatementRecords<'a>),
    /// Their record if this server sends any.
    Unsent(Option<Box<ChangeRecord>>),
}

impl RedDBRuntime {
    /// Runs `add`, which stores up to `count` new rows in `collection` and
    /// returns their ids. An error of `add` must leave no row behind.
    ///
    /// On a primary, outside a transaction, this logs the rows together with
    /// their records, and the caller passes what it gets to
    /// [`Self::announce_new_rows`]. After an error none of the rows is left.
    /// Everywhere else `add` logs its rows itself.
    ///
    /// `fence` is a hold of the store lock that `add` needs. It ends before
    /// the wait for the disk.
    pub(crate) fn add_rows(
        &self,
        collection: &str,
        kind: &str,
        count: usize,
        with_metadata: bool,
        fence: Option<PublicationFenceGuard<'_>>,
        add: impl FnOnce() -> RedDBResult<Vec<EntityId>>,
    ) -> RedDBResult<(Vec<EntityId>, Option<StatementRecords<'_>>)> {
        let Some(mut statement) = self.records_of_rows(count) else {
            return Ok((add()?, None));
        };
        let (ids, last_lsn) = self.change_rows_with_records(0, fence, add, |ids| {
            self.insertion_records(collection, kind, ids, with_metadata)
        })?;
        match last_lsn {
            Ok(last_lsn) => {
                statement.last_lsn = last_lsn;
                Ok((ids, Some(statement)))
            }
            Err(error) => {
                self.take_back_rows(collection, ids);
                Err(error)
            }
        }
    }

    /// Rows that are not in the log go from memory too.
    fn take_back_rows(&self, collection: &str, ids: Vec<EntityId>) {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        for id in ids {
            let removal = StoreWalAction::DeleteEntityRecord {
                collection: collection.to_string(),
                entity_id: id.raw(),
            };
            let _ = store.apply_replayed_action(&removal, true);
        }
    }

    /// [`Self::add_rows`] for `rows` and the metadata of each. All of it goes
    /// into the log as one batch, on every server.
    pub(crate) fn add_rows_with_metadata(
        &self,
        collection: &str,
        kind: &str,
        mut rows: Vec<UnifiedEntity>,
        mut metadata: Vec<Vec<(String, MetadataValue)>>,
    ) -> RedDBResult<(Vec<EntityId>, Option<StatementRecords<'_>>)> {
        let store = self.inner.db.snapshot().store();
        let failed = |error: StoreError| RedDBError::Internal(error.to_string());
        let with_metadata = metadata.iter().any(|fields| !fields.is_empty());
        if rows.len() == 1 {
            let fields = metadata.pop().unwrap_or_default();
            let metadata =
                with_metadata.then(|| Metadata::with_fields(fields.into_iter().collect()));
            let row = rows.remove(0);
            let (id, records) = self.add_row(collection, kind, with_metadata, || {
                store
                    .insert_auto_with_metadata(collection, row, metadata)
                    .map_err(failed)
            })?;
            return Ok((vec![id], records));
        }
        let count = rows.len();
        let add = || {
            let ids = store.bulk_insert(collection, rows).map_err(failed)?;
            for (id, fields) in ids.iter().zip(metadata) {
                if !fields.is_empty() {
                    let fields = Metadata::with_fields(fields.into_iter().collect());
                    store
                        .set_metadata(collection, *id, fields)
                        .map_err(failed)?;
                }
                let context = store.context_index();
                if context.is_collection_enabled(collection) {
                    if let Some(row) = store.get(collection, *id) {
                        context.index_entity(collection, &row);
                    }
                }
            }
            Ok(ids)
        };
        let alone = self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
            && self.primary_replication().is_none();
        if !with_metadata || !alone {
            return self.add_rows(collection, kind, count, with_metadata, None, add);
        }
        // Without records for replicas `add` would log each row's metadata after
        // the rows.
        let (ids, logged) = self.change_rows_with_records(0, None, add, |_| Ok(Vec::new()))?;
        if let Err(error) = logged {
            self.take_back_rows(collection, ids);
            return Err(error);
        }
        Ok((ids, None))
    }

    /// Change events for rows from [`Self::add_rows`], in their order, and
    /// their records unless they are logged already.
    pub(crate) fn announce_new_rows(
        &self,
        collection: &str,
        kind: &str,
        ids: &[EntityId],
        records: Option<StatementRecords<'_>>,
    ) -> RedDBResult<Vec<u64>> {
        let Some(records) = records else {
            return self.cdc_emit_insert_batch_no_cache_invalidate(collection, ids, kind);
        };
        let ids = ids.iter().map(|id| id.raw());
        let lsns = self.log_changes(ChangeOperation::Insert, collection, kind, ids);
        records.send()?;
        Ok(lsns)
    }

    /// [`Self::add_rows`] for one entity.
    pub(crate) fn add_row(
        &self,
        collection: &str,
        kind: &str,
        with_metadata: bool,
        add: impl FnOnce() -> RedDBResult<EntityId>,
    ) -> RedDBResult<(EntityId, Option<StatementRecords<'_>>)> {
        let add = || Ok(vec![add()?]);
        let (ids, records) = self.add_rows(collection, kind, 1, with_metadata, None, add)?;
        Ok((ids[0], records))
    }

    /// [`Self::announce_new_rows`] for one entity. Returns the position of the
    /// change in the change log.
    pub(crate) fn announce_new_row(
        &self,
        collection: &str,
        kind: &str,
        id: EntityId,
        records: Option<StatementRecords<'_>>,
    ) -> RedDBResult<u64> {
        self.invalidate_result_cache_for_table(collection);
        let lsns = self.announce_new_rows(collection, kind, &[id], records)?;
        Ok(lsns[0])
    }

    /// Removes rows of `collection` for good and returns those that were
    /// there. The caller passes what it gets to
    /// [`Self::announce_removed_rows`]. Not for rows that an older snapshot or
    /// a `ROLLBACK` may still need.
    pub(crate) fn remove_rows(
        &self,
        collection: &str,
        kind: &str,
        ids: &[EntityId],
    ) -> RedDBResult<(Vec<EntityId>, Option<StatementRecords<'_>>)> {
        self.note_deleted_tenants(ChangeOperation::Delete, collection, ids);
        let store = self.inner.db.snapshot().store();
        let failed = |error: StoreError| RedDBError::Internal(error.to_string());
        let Some(mut statement) = self.records_of_rows(ids.len()) else {
            let removed = match ids {
                // Does not keep the store lock while it waits for the disk.
                [id] => {
                    let removed = store.delete(collection, *id).map_err(failed)?;
                    removed.then_some(*id).into_iter().collect()
                }
                _ => store.delete_batch(collection, ids).map_err(failed)?,
            };
            return Ok((removed, None));
        };
        let remove = || store.delete_batch(collection, ids).map_err(failed);
        let (removed, last_lsn) = self.change_rows_with_records(0, None, remove, |removed| {
            let mut records = self.deletion_records(collection, removed, &HashMap::new());
            for record in &mut records {
                record.entity_kind = kind.to_string();
            }
            Ok(records)
        })?;
        statement.last_lsn = last_lsn?;
        let _storage = store.vault_publication_lock.lock();
        store.confirm_removals_logged_elsewhere(collection, &removed);
        Ok((removed, Some(statement)))
    }

    /// Change events for rows from [`Self::remove_rows`], in their order, and
    /// their records unless they are logged already.
    pub(crate) fn announce_removed_rows(
        &self,
        collection: &str,
        kind: &str,
        ids: &[EntityId],
        records: Option<StatementRecords<'_>>,
    ) -> RedDBResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        self.invalidate_result_cache_for_table(collection);
        let operation = ChangeOperation::Delete;
        let Some(records) = records else {
            self.cdc_emit_batch_no_cache_invalidate(operation, collection, ids, kind)?;
            return Ok(());
        };
        let ids = ids.iter().map(|id| id.raw());
        self.log_changes(operation, collection, kind, ids);
        records.send()
    }

    /// Gives the materialized view `name` the rows `rows` and nothing else.
    /// `definition` is the one that produced them; replicas have to know it.
    ///
    /// On a primary the rows and their record go into the log as one batch.
    /// The caller passes what it gets to [`Self::announce_view_rows`]. After
    /// an error the view has the rows from before.
    pub(crate) fn replace_view_rows(
        &self,
        name: &str,
        rows: Vec<UnifiedEntity>,
        definition: Option<MaterializedViewDescriptor>,
    ) -> RedDBResult<NewViewRows<'_>> {
        let store = self.inner.db.snapshot().store();
        let failed = |error: StoreError| RedDBError::Internal(error.to_string());
        let record = |rows: Vec<Vec<u8>>| {
            let now = crate::utils::now_unix_millis();
            let mut record = ChangeRecord::for_refresh(0, now, name, rows)
                .with_term(self.current_replication_term());
            record.metadata = definition.map(|view| ::serde_json::json!({ "view": view }));
            record
        };
        let Some(mut statement) = self.records_of_rows(1) else {
            let rows = store.refresh_collection(name, rows).map_err(failed)?;
            let sends = self.primary_replication().is_some();
            return Ok(NewViewRows::Unsent(sends.then(|| Box::new(record(rows)))));
        };
        let replace = || -> RedDBResult<_> {
            let before = store.get_collection(name);
            let bytes = store.refresh_collection(name, rows).map_err(failed)?;
            Ok((before, store.get_collection(name), bytes))
        };
        let ((before, after, _), last_lsn) =
            self.change_rows_with_records(0, None, replace, |(_, _, bytes)| {
                let mut record = record(bytes.clone());
                self.capture_publication(&mut record);
                Ok(vec![record])
            })?;
        match last_lsn {
            Ok(last_lsn) => {
                statement.last_lsn = last_lsn;
                Ok(NewViewRows::Logged(statement))
            }
            Err(error) => {
                let _storage = store.vault_publication_lock.lock();
                let same = match (&after, store.get_collection(name)) {
                    (Some(after), Some(now)) => Arc::ptr_eq(after, &now),
                    _ => false,
                };
                if let Some(before) = before.filter(|_| same) {
                    let version = store.format_version();
                    let mut records = Vec::new();
                    before
                        .try_for_each_entity(usize::MAX, |row| {
                            records.push(UnifiedStore::serialize_entity_record(row, None, version));
                            true
                        })
                        .map_err(failed)?;
                    let undo = StoreWalAction::RefreshCollection {
                        collection: name.to_string(),
                        records,
                    };
                    store.apply_replayed_action(&undo, true).map_err(failed)?;
                }
                Err(error)
            }
        }
    }

    /// The change event for rows from [`Self::replace_view_rows`], and their
    /// record unless it is logged already.
    pub(crate) fn announce_view_rows(&self, name: &str, rows: NewViewRows<'_>) -> RedDBResult<()> {
        if matches!(rows, NewViewRows::Unsent(None)) {
            return Ok(());
        }
        let lsn = self
            .inner
            .cdc
            .emit(ChangeOperation::Refresh, name, 0, "refresh");
        self.invalidate_result_cache_for_table(name);
        match rows {
            NewViewRows::Logged(records) => records.send(),
            NewViewRows::Unsent(Some(mut record)) => {
                record.lsn = lsn;
                self.stage_or_publish_logical_record(*record)
            }
            NewViewRows::Unsent(None) => Ok(()),
        }
    }

    /// `None` if the rows log themselves: a statement that logs everything at
    /// its end is running, or this server sends no records.
    fn records_of_rows(&self, count: usize) -> Option<StatementRecords<'_>> {
        if UnifiedStore::deferred_store_wal_capture_active() {
            return None;
        }
        self.statement_records(count)
    }

    /// What replicas get for new rows. The caller has held the store lock
    /// since it stored them.
    fn insertion_records(
        &self,
        collection: &str,
        kind: &str,
        ids: &[EntityId],
        with_metadata: bool,
    ) -> RedDBResult<Vec<ChangeRecord>> {
        let store = self.inner.db.snapshot().store();
        // The same for every row but its id, bytes and metadata.
        let mut record = ChangeRecord {
            term: self.current_replication_term(),
            lsn: 0,
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::Insert,
            collection: collection.to_string(),
            entity_id: 0,
            entity_kind: kind.to_string(),
            entity_bytes: None,
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        self.capture_publication(&mut record);
        let mut records = Vec::with_capacity(ids.len());
        for ids in ids.chunks(ROWS_PER_READ) {
            for (id, row) in ids.iter().zip(store.get_batch(collection, ids)) {
                let row = row.ok_or_else(|| {
                    RedDBError::Internal(format!("new row {id} of {collection} cannot be read"))
                })?;
                let mut record = record.clone();
                record.entity_id = id.raw();
                record.entity_bytes =
                    Some(UnifiedStore::serialize_entity(&row, store.format_version()));
                if with_metadata {
                    record.metadata = self.latest_metadata_for(collection, id.raw());
                }
                records.push(record);
            }
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests;
