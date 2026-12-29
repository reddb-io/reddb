//! Rows of a queue command and their records for the replicas in one write.
//!
//! Written one after the other, a crash between the two left a message or a
//! removal on the primary that no replica ever got (B-452).
use super::transactional_replication::{MAX_PENDING_BYTES, MAX_PENDING_RECORDS};
use super::RedDBRuntime;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::storage::unified::store::{PublishedRow, RecordedRows, RowPublication, RowRecords};
use crate::storage::unified::DeferredStoreWalActions;
use crate::storage::{EntityId, StoreError, UnifiedStore};
use crate::RedDBResult;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const META: &str = super::queue_storage_index::META_COLLECTION;

fn kind(collection: &str) -> &'static str {
    if collection == META {
        "queue_meta"
    } else {
        "queue_message"
    }
}

/// The records of one queue command. The command calls [`Self::send`] after
/// its rows are stored and it has released every lock.
pub(super) struct QueueRecords {
    runtime: RedDBRuntime,
    /// See [`RowRecords::together`].
    together: bool,
    logged: parking_lot::Mutex<Option<(Vec<PublishedRow>, u64)>>,
}

impl QueueRecords {
    /// Announces the changes and sends their records to the replicas.
    pub(super) fn send(&self) -> RedDBResult<()> {
        let Some((rows, last_lsn)) = self.logged.lock().take() else {
            return Ok(());
        };
        self.runtime.announce_queue_rows(&rows);
        self.runtime
            .inner
            .changes_to_announce
            .fetch_sub(rows.len() as u64, Ordering::AcqRel);
        self.runtime.note_commit_receipt(last_lsn);
        self.runtime.send_logged_records(last_lsn)
    }

    /// The value for [`RowPublication::records`].
    pub(super) fn log_with_rows(records: &Option<Arc<Self>>) -> Option<Arc<dyn RowRecords>> {
        records
            .clone()
            .map(|records| records as Arc<dyn RowRecords>)
    }
}

/// The records of one command as one transaction, if that is not too large.
pub(super) fn join(records: Vec<ChangeRecord>) -> Vec<ChangeRecord> {
    if records.len() < 2 {
        return records;
    }
    // The encoded transaction is at most twice as large as its records.
    if !fits_transaction(&records) {
        return records;
    }
    let (term, timestamp) = (records[0].term, records[0].timestamp);
    vec![ChangeRecord::for_transaction(0, timestamp, records).with_term(term)]
}

pub(super) fn transaction_byte_limit() -> usize {
    let limit = crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024) / 4;
    limit.min(MAX_PENDING_BYTES)
}

fn fits_transaction(records: &[ChangeRecord]) -> bool {
    records.len() <= MAX_PENDING_RECORDS
        && records
            .iter()
            .try_fold(transaction_byte_limit(), |remaining, record| {
                remaining.checked_sub(record.encode().len())
            })
            .is_some()
}

impl Drop for QueueRecords {
    fn drop(&mut self) {
        // The command failed after its rows were stored. They stay.
        let _ = self.send();
    }
}

fn operation(row: &PublishedRow) -> ChangeOperation {
    if row.stored {
        ChangeOperation::Insert
    } else {
        ChangeOperation::Delete
    }
}

impl RowRecords for QueueRecords {
    fn log(
        &self,
        actions: DeferredStoreWalActions,
        group: &[RecordedRows],
    ) -> Result<u64, StoreError> {
        let runtime = &self.runtime;
        let store = runtime.db().store();
        let term = runtime.current_replication_term();
        let timestamp = crate::utils::now_unix_millis();
        let mut records = Vec::new();
        let mut changes = 0;
        for (command, rows) in group {
            let mut of_command = Vec::with_capacity(rows.len());
            for row in rows {
                let entity_bytes = if row.stored {
                    let entity = store
                        .try_get(&row.collection, row.id, usize::MAX)?
                        .ok_or(StoreError::EntityNotFound(row.id))?;
                    Some(UnifiedStore::serialize_entity(
                        &entity,
                        store.format_version(),
                    ))
                } else {
                    None
                };
                let mut record = ChangeRecord {
                    term,
                    lsn: 0,
                    timestamp,
                    operation: operation(row),
                    collection: row.collection.clone(),
                    entity_id: row.id.raw(),
                    entity_kind: kind(&row.collection).into(),
                    entity_bytes,
                    metadata: row
                        .stored
                        .then(|| runtime.latest_metadata_for(&row.collection, row.id.raw()))
                        .flatten(),
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: None,
                    ownership_epoch: None,
                };
                runtime.capture_publication(&mut record);
                of_command.push(record);
            }
            changes += rows.len() as u64;
            records.extend(if command.together() {
                join(of_command)
            } else {
                of_command
            });
        }
        let announce_later = &runtime.inner.changes_to_announce;
        announce_later.fetch_add(changes, Ordering::AcqRel);
        UnifiedStore::without_deferred_fsyncs(|| {
            let logged = runtime.log_rows_and_records(actions, records, 0)?;
            runtime.finish_logged_records(logged)
        })
        .map_err(|error| {
            announce_later.fetch_sub(changes, Ordering::AcqRel);
            StoreError::Internal(error.to_string())
        })
    }

    fn together(&self) -> bool {
        self.together
    }

    fn logged(&self, rows: Vec<PublishedRow>, last_lsn: u64) {
        *self.logged.lock() = Some((rows, last_lsn));
    }
}

/// Rows of a queue command that are stored. The command announces them with
/// [`Self::send`] when it has finished its work and released every lock.
#[must_use = "the change is not announced yet"]
pub(super) struct StoredQueueRows<'a> {
    runtime: &'a RedDBRuntime,
    records: Option<Arc<QueueRecords>>,
    /// Only on a server without replicas.
    rows: Vec<PublishedRow>,
}

impl StoredQueueRows<'_> {
    pub(super) fn send(self) -> RedDBResult<()> {
        self.runtime.announce_queue_rows(&self.rows);
        self.records.map_or(Ok(()), |records| records.send())
    }
}

impl RedDBRuntime {
    /// Whether a queue command stores its rows by itself, not as a part of a
    /// transaction, of another statement or of a versioned operation.
    pub(super) fn queue_autocommit(&self, store: &UnifiedStore) -> bool {
        self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
            && super::vcs_queue::runtime(store).is_none()
    }

    /// The records of an autocommit queue command on a primary. `None` if this
    /// server sends no records, or if something else sends them.
    pub(super) fn queue_records(&self, together: bool) -> Option<Arc<QueueRecords>> {
        if self.primary_replication().is_none() || !self.queue_autocommit(&self.db().store()) {
            return None;
        }
        Some(Arc::new(QueueRecords {
            runtime: self.clone(),
            together,
            logged: parking_lot::Mutex::new(None),
        }))
    }

    fn announce_queue_rows(&self, rows: &[PublishedRow]) {
        let mut previous = None;
        for row in rows {
            self.inner.cdc.emit(
                operation(row),
                &row.collection,
                row.id.raw(),
                kind(&row.collection),
            );
            if previous != Some(&row.collection) {
                self.invalidate_result_cache_for_table(&row.collection);
                previous = Some(&row.collection);
            }
        }
    }

    /// Stores and removes rows of an autocommit queue command in one write. A
    /// row that is gone already is left out.
    pub(super) fn store_queue_rows(
        &self,
        rows: RowPublication,
    ) -> RedDBResult<StoredQueueRows<'_>> {
        let stored = self.store_queue_rows_unless(rows, false, |_, _| Ok(None::<()>))?;
        Ok(stored.expect("nothing refuses the rows"))
    }

    /// As [`Self::store_queue_rows`], unless `refuse` returns a value: then it
    /// stores nothing and returns that value. `refuse` sees what is stored, and
    /// the rows of the commands before this one that share its write. It can
    /// run on another thread. For `together` see [`RowRecords::together`].
    pub(super) fn store_queue_rows_unless<T: Send + 'static>(
        &self,
        mut rows: RowPublication,
        together: bool,
        refuse: impl FnOnce(&UnifiedStore, &[RowPublication]) -> RedDBResult<Option<T>> + Send + 'static,
    ) -> RedDBResult<Result<StoredQueueRows<'_>, T>> {
        #[cfg(test)]
        super::lock_order::before_storing();
        let records = self.queue_records(together);
        rows.records = QueueRecords::log_with_rows(&records);
        let mut announced = Vec::new();
        if records.is_none() {
            // Deliveries and settings are not change events of a queue.
            let messages = |collection: &str| collection != META;
            for (collection, entity, _) in &rows.inserts {
                if messages(collection) {
                    announced.push(PublishedRow {
                        collection: collection.clone(),
                        id: entity.id,
                        stored: true,
                    });
                }
            }
            for (collection, id) in &rows.deletes {
                if messages(collection) {
                    announced.push(PublishedRow {
                        collection: collection.clone(),
                        id: *id,
                        stored: false,
                    });
                }
            }
        }
        let outcome =
            self.db()
                .store()
                .prepare_and_publish_queue_rows(move |store, previous| {
                    match refuse(store, previous) {
                        Ok(None) => {}
                        Ok(Some(value)) => return Ok((RowPublication::default(), Ok(Some(value)))),
                        Err(error) => return Ok((RowPublication::default(), Err(error))),
                    }
                    let mut present = Vec::with_capacity(rows.deletes.len());
                    for (collection, id) in std::mem::take(&mut rows.deletes) {
                        if !taken_before(previous, &collection, id)
                            && store.try_get(&collection, id, usize::MAX)?.is_some()
                        {
                            present.push((collection, id));
                        }
                    }
                    rows.deletes = present;
                    Ok((rows, Ok(None)))
                })?;
        Ok(match outcome? {
            Some(value) => Err(value),
            None => Ok(StoredQueueRows {
                runtime: self,
                records,
                rows: announced,
            }),
        })
    }
}

/// Whether an earlier publication of the same group removes or replaces a row.
pub(super) fn taken_before(previous: &[RowPublication], collection: &str, id: EntityId) -> bool {
    previous.iter().any(|rows| {
        rows.deletes
            .iter()
            .any(|(name, taken)| *taken == id && name == collection)
            || rows
                .replacements
                .iter()
                .any(|(name, entity, _)| entity.id == id && name == collection)
    })
}
