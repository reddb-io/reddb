use super::transactional_replication::StatementRecords;
use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::{StoreError, StoreWalAction};
use crate::storage::{EntityId, UnifiedStore};

const ROWS_PER_READ: usize = 1024;

impl RedDBRuntime {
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
            Ok(logged) => {
                statement.record_logged(logged);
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
    pub(crate) fn announce_new_rows(
        &self,
        collection: &str,
        kind: &str,
        ids: &[EntityId],
        records: Option<StatementRecords<'_>>,
    ) -> RedDBResult<Vec<u64>> {
        let Some(mut records) = records else {
            return self.cdc_emit_insert_batch_no_cache_invalidate(collection, ids, kind);
        };
        let ship_res = records.ship_now();
        let ids = ids.iter().map(|id| id.raw());
        let lsns = self.log_changes(ChangeOperation::Insert, collection, kind, ids);
        records.finish_retired();
        drop(records);
        ship_res?;
        Ok(lsns)
    }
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
        statement.record_logged(last_lsn?);
        let _storage = store.vault_publication_lock.lock();
        store.confirm_removals_logged_elsewhere(collection, &removed);
        Ok((removed, Some(statement)))
    }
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
    fn records_of_rows(&self, count: usize) -> Option<StatementRecords<'_>> {
        if UnifiedStore::deferred_store_wal_capture_active() {
            return None;
        }
        self.statement_records(count)
    }
    fn insertion_records(
        &self,
        collection: &str,
        kind: &str,
        ids: &[EntityId],
        with_metadata: bool,
    ) -> RedDBResult<Vec<ChangeRecord>> {
        let store = self.inner.db.snapshot().store();
        let mut record = ChangeRecord {
            term: self.current_replication_term(),
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::Insert,
            collection: collection.to_string(),
            entity_kind: kind.to_string(),
            ..Default::default()
        };
        self.capture_publication(&mut record);
        let mut records = vec![record; ids.len()];
        let version = store.format_version();
        let manager = store.get_collection(collection);
        for (ids, batch) in ids
            .chunks(ROWS_PER_READ)
            .zip(records.chunks_mut(ROWS_PER_READ))
        {
            if let Some(manager) = &manager {
                let schema = manager.column_schema();
                manager.for_each_id(ids, |i, row| {
                    let mut owned;
                    let entity = if row.data.as_row().is_some_and(|r| {
                        r.named.is_none() && r.schema.is_none() && schema.is_some()
                    }) {
                        owned = row.clone();
                        if let crate::storage::EntityData::Row(data) = &mut owned.data {
                            data.schema = schema.clone();
                        }
                        &owned
                    } else {
                        row
                    };
                    batch[i].entity_bytes = Some(UnifiedStore::serialize_entity(entity, version));
                });
            }
            for (id, record) in ids.iter().zip(batch) {
                if record.entity_bytes.is_none() {
                    return Err(RedDBError::Internal(format!(
                        "new row {id} of {collection} cannot be read"
                    )));
                }
                record.entity_id = id.raw();
                if with_metadata {
                    record.metadata = self.latest_metadata_for(collection, id.raw());
                }
            }
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests;
