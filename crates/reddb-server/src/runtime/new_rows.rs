//! New and removed rows of one statement on a primary: they and their records
//! for the replicas go into the log as one batch, so a crash keeps both or neither,
//! and the statement waits for the disk once (B-886).

use super::transactional_replication::StatementRecords;
use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::{StoreError, StoreWalAction};
use crate::storage::{EntityId, UnifiedEntity, UnifiedStore};

/// Rows that are read again at once for their records.
const ROWS_PER_READ: usize = 1024;

/// What is left to do for the new rows of a view.
#[must_use = "the replicas don't have the rows yet"]
pub(super) enum RefreshedRows<'a> {
    /// This server sends no records.
    OnlyHere,
    /// The rows and their record are in the log.
    Logged(StatementRecords<'a>),
    /// A transaction logs the rows and this record at its end.
    ToSend(Box<ChangeRecord>),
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
                let store = self.inner.db.snapshot().store();
                let _storage = store.vault_publication_lock.lock();
                for id in ids {
                    let removal = StoreWalAction::DeleteEntityRecord {
                        collection: collection.to_string(),
                        entity_id: id.raw(),
                    };
                    let _ = store.apply_replayed_action(&removal, true);
                }
                Err(error)
            }
        }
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

    /// Puts the result of a refresh in the place of the rows of the view
    /// `name`, if `view` is still its definition: the rows belong to the
    /// definition that produced them, not to one that replaced it meanwhile.
    ///
    /// The caller passes what it gets to [`Self::announce_refresh`]. If the log
    /// can't be written, the new rows stay in memory until the next refresh or
    /// restart, and no replica gets them.
    pub(super) fn replace_rows_of_a_view(
        &self,
        name: &str,
        view: &Arc<reddb_rql::ast::CreateViewQuery>,
        rows: Vec<UnifiedEntity>,
    ) -> RedDBResult<RefreshedRows<'_>> {
        let store = self.inner.db.snapshot().store();
        // `CREATE` and `DROP VIEW` take the locks in this order too.
        let publication = store.vault_publication_lock.lock();
        let replace = || {
            let views = self.inner.views.read();
            let current = views.get(name);
            if !current.is_some_and(|current| Arc::ptr_eq(current, view)) {
                return Err(RedDBError::Internal(
                    "the view was replaced or dropped during the refresh".to_string(),
                ));
            }
            store
                .refresh_collection(name, rows)
                .map_err(|error| RedDBError::Internal(error.to_string()))
        };
        if self.primary_replication().is_none() {
            replace()?;
            return Ok(RefreshedRows::OnlyHere);
        }
        let record = |rows| -> RedDBResult<ChangeRecord> {
            let now = crate::utils::now_unix_millis();
            let mut record = ChangeRecord::for_refresh(0, now, name, rows)
                .with_term(self.current_replication_term());
            // The replica has to know which definition these rows came from,
            // and whose they are.
            record.metadata = super::continuous_materialized_view::load(&store, name)?
                .map(|view| ::serde_json::json!({ "view": view }));
            self.capture_publication(&mut record);
            Ok(record)
        };
        let Some(mut statement) = self.records_of_rows(1) else {
            return Ok(RefreshedRows::ToSend(Box::new(record(replace()?)?)));
        };
        let (_, last_lsn) = self.change_rows_with_records(
            0,
            Some(publication),
            || replace().map(std::cell::Cell::new),
            |rows| Ok(vec![record(rows.take())?]),
        )?;
        statement.last_lsn = last_lsn?;
        Ok(RefreshedRows::Logged(statement))
    }

    /// The change event for rows from [`Self::replace_rows_of_a_view`], and
    /// their record unless it is logged already.
    pub(super) fn announce_refresh(&self, name: &str, rows: RefreshedRows<'_>) -> RedDBResult<()> {
        if matches!(rows, RefreshedRows::OnlyHere) {
            return Ok(());
        }
        let lsn = self
            .inner
            .cdc
            .emit(ChangeOperation::Refresh, name, 0, "refresh");
        self.invalidate_result_cache_for_table(name);
        match rows {
            RefreshedRows::OnlyHere => Ok(()),
            RefreshedRows::Logged(statement) => statement.send(),
            RefreshedRows::ToSend(mut record) => {
                record.lsn = lsn;
                self.stage_or_publish_logical_record(*record)
            }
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
