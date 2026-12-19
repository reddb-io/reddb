//! Explicit transactions publish logical changes only after their store WAL batch.
//! The outbox row shares that batch, so a crash cannot lose a committed projection.

use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::runtime::execution_context::current_connection_id;
use crate::storage::unified::{DeferredStoreWalActions, EntityData, RowData};
use reddb_engine::storage::store_wal::StoreWalAction;
use std::sync::atomic::Ordering;

const OUTBOX_COLLECTION: &str = "red.storage.metadata";
const OUTBOX_KEY: &str = "replication.transaction_outbox";
// Members are hex-encoded inside the envelope and again by the JSON stream.
// Leave room below the default 32 MiB gRPC message bound for both expansions.
const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
const MAX_PENDING_RECORDS: usize = 65_536;

/// Recovery must republish the original bytes. JSON key order can differ
/// between builds, while the WAL checks duplicates byte for byte.
struct DurableLogicalRecord {
    lsn: u64,
    bytes: Vec<u8>,
    catalog_transaction: Option<ChangeRecord>,
}

impl DurableLogicalRecord {
    fn decode(payload: String) -> Result<Self, String> {
        let bytes = payload.into_bytes();
        let record = ChangeRecord::decode(&bytes)?;
        let is_catalog_create = record.operation == ChangeOperation::Transaction
            && record
                .metadata
                .as_ref()
                .and_then(|value| value.as_str())
                .and_then(ChangeOperation::from_wire_str)
                .is_some_and(ChangeOperation::is_catalog_create);
        Ok(Self {
            lsn: record.lsn,
            bytes,
            catalog_transaction: is_catalog_create.then_some(record),
        })
    }
}

thread_local! {
    static COMMIT_RECEIPTS: std::cell::RefCell<Vec<(usize, Option<u64>, bool)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// A synchronous statement owns its receipt even if another connection
/// commits before its response is built. Nested calls also notify their parent.
pub(super) struct CommitReceiptScope {
    index: usize,
    _thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl CommitReceiptScope {
    pub(super) fn begin(runtime: &RedDBRuntime) -> Self {
        let index = COMMIT_RECEIPTS.with(|frames| {
            let mut frames = frames.borrow_mut();
            let index = frames.len();
            frames.push((Arc::as_ptr(&runtime.inner) as usize, None, false));
            index
        });
        Self {
            index,
            _thread: std::marker::PhantomData,
        }
    }

    pub(super) fn defer_counter_projection(&self) {
        COMMIT_RECEIPTS.with(|frames| frames.borrow_mut()[self.index].2 = true);
    }

    pub(super) fn lsn(&self) -> Option<u64> {
        COMMIT_RECEIPTS.with(|frames| frames.borrow()[self.index].1)
    }
}

impl Drop for CommitReceiptScope {
    fn drop(&mut self) {
        COMMIT_RECEIPTS.with(|frames| {
            let mut frames = frames.borrow_mut();
            assert_eq!(
                frames.len(),
                self.index + 1,
                "commit receipt scopes must nest"
            );
            frames.pop();
        });
    }
}

#[derive(Default)]
pub(super) struct PendingLogicalChanges {
    records: Vec<(u64, ChangeRecord)>,
    encoded_bytes: usize,
    rejected: bool,
}

impl PendingLogicalChanges {
    pub(super) fn len(&self) -> usize {
        self.records.len()
    }

    pub(super) fn truncate(&mut self, length: usize) {
        self.records.truncate(length);
        self.encoded_bytes = self
            .records
            .iter()
            .map(|(_, record)| record.encode().len())
            .sum();
    }

    fn push(&mut self, xid: u64, record: ChangeRecord) -> RedDBResult<()> {
        let bytes = record.encode().len();
        if self.rejected
            || self.records.len() >= MAX_PENDING_RECORDS
            || self.encoded_bytes.saturating_add(bytes) > MAX_PENDING_BYTES
        {
            self.rejected = true;
            return Err(Self::limit_error());
        }
        self.encoded_bytes += bytes;
        self.records.push((xid, record));
        Ok(())
    }

    fn limit_error() -> RedDBError {
        RedDBError::InvalidOperation(
            "transaction replication buffer limit exceeded; ROLLBACK is required".into(),
        )
    }
}

impl RedDBRuntime {
    /// Under the store publication fence, an explicit transaction with logical
    /// changes consumes exactly one LSN. Its receipt can be included in that
    /// same transaction before the outbox is written.
    pub(crate) fn next_logical_transaction_lsn(&self) -> RedDBResult<Option<u64>> {
        self.primary_replication()
            .map(|_| {
                assert!(self
                    .db()
                    .store()
                    .vault_publication_lock
                    .is_owned_by_current_thread());
                self.inner
                    .logical_allocated_lsn
                    .load(Ordering::Acquire)
                    .checked_add(1)
                    .ok_or_else(|| RedDBError::Internal("logical replication LSN exhausted".into()))
            })
            .transpose()
    }

    pub(super) fn stage_or_publish_logical_record(&self, record: ChangeRecord) -> RedDBResult<()> {
        self.stage_logical_record(record, false)
    }

    /// Stage or publish a batch of logical replication records in a single
    /// outbox commit and a single primary WAL segment / `LogicalWalSpool` durability
    /// barrier instead of paying N per-row outbox + WAL syncs.
    pub(super) fn stage_or_publish_logical_records(
        &self,
        mut records: Vec<ChangeRecord>,
    ) -> RedDBResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        if records.len() == 1 {
            return self.stage_or_publish_logical_record(records.pop().unwrap());
        }
        for record in &mut records {
            self.capture_publication(record);
        }
        if let Some(xid) = self
            .current_xid()
            .filter(|_| UnifiedStore::deferred_store_wal_capture_active())
        {
            let mut pending = self.inner.pending_logical_records.lock();
            let entry = pending.entry(current_connection_id()).or_default();
            for record in records {
                entry.push(xid, record)?;
            }
            return Ok(());
        }
        if self.primary_replication().is_none() {
            return Ok(());
        }
        let target_lsn =
            self.persist_logical_outbox_grouped(records, 0, DeferredStoreWalActions::default())?;
        self.wait_for_prior_outboxes_durable(target_lsn);
        self.recover_transactional_replication().map_err(|error| {
            RedDBError::Internal(format!(
                "commit is locally durable; replication publication is pending: {error}"
            ))
        })
    }

    pub(super) fn stage_keyed_logical_record(&self, record: ChangeRecord) -> RedDBResult<()> {
        let defer = COMMIT_RECEIPTS.with(|frames| {
            frames.borrow().last().is_some_and(|(owner, _, defer)| {
                *defer && *owner == Arc::as_ptr(&self.inner) as usize
            })
        });
        self.stage_logical_record(record, defer)
    }

    #[cfg(target_family = "wasm")]
    fn capture_publication(&self, _record: &mut ChangeRecord) {}

    #[cfg(not(target_family = "wasm"))]
    fn capture_publication(&self, record: &mut ChangeRecord) {
        if self.primary_replication().is_none() || record.collection.is_empty() {
            return;
        }
        let Some(contract) = self.db().collection_contract_arc(&record.collection) else {
            return;
        };
        if contract.pg_publications.is_empty() {
            return;
        }
        if let Some(def) = &contract.table_def {
            record.publication = Some(reddb_wire::replication::change_record::PublishedRelation {
                names: contract.pg_publications.clone(),
                columns: contract
                    .declared_columns
                    .iter()
                    .map(|col| {
                        (
                            col.name.clone(),
                            crate::wire::postgres::pg_type_oid(&col.data_type),
                            def.primary_key.contains(&col.name),
                        )
                    })
                    .collect(),
            });
        }
    }

    fn stage_logical_record(&self, mut record: ChangeRecord, defer: bool) -> RedDBResult<()> {
        self.capture_publication(&mut record);
        if let Some(xid) = self
            .current_xid()
            .filter(|_| UnifiedStore::deferred_store_wal_capture_active())
        {
            return self
                .inner
                .pending_logical_records
                .lock()
                .entry(current_connection_id())
                .or_default()
                .push(xid, record);
        }
        if self.primary_replication().is_none() {
            return Ok(());
        }
        // This path also retains already-running autocommits when an earlier
        // transaction's projection failed. Never skip an unpublished prefix.
        let target_lsn = self.persist_logical_outbox_grouped(
            vec![record],
            0,
            DeferredStoreWalActions::default(),
        )?;
        if defer {
            return Ok(());
        }
        self.wait_for_prior_outboxes_durable(target_lsn);
        self.recover_transactional_replication().map_err(|error| {
            RedDBError::Internal(format!(
                "commit is locally durable; replication publication is pending: {error}"
            ))
        })
    }

    pub(super) fn stage_published_delete(
        &self,
        collection: &str,
        id: EntityId,
        key: Vec<(String, String)>,
    ) -> RedDBResult<()> {
        let xid = self
            .current_xid()
            .expect("transactional delete has a writer");
        let mut record = ChangeRecord {
            term: self.current_replication_term(),
            lsn: 0,
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::Delete,
            collection: collection.to_string(),
            entity_id: id.raw(),
            entity_kind: "entity".into(),
            entity_bytes: None,
            metadata: None,
            publication: None,
            old_key: Some(key),
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        self.capture_publication(&mut record);
        self.inner
            .pending_logical_records
            .lock()
            .entry(current_connection_id())
            .or_default()
            .push(xid, record)
    }

    pub(super) fn commit_transactional_replication(
        &self,
        connection_id: u64,
        actions: DeferredStoreWalActions,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let pending = self
            .inner
            .pending_logical_records
            .lock()
            .remove(&connection_id)
            .unwrap_or_default();
        if pending.rejected {
            return Err(PendingLogicalChanges::limit_error());
        }
        let retained: Vec<_> = pending
            .records
            .into_iter()
            .filter(|(xid, _)| !self.snapshot_manager().is_aborted(*xid))
            .collect();
        let mut outbox_xid = retained.first().map(|(xid, _)| *xid).unwrap_or(0);
        // Published deletes were staged at the mutation, in statement order. Other
        // tombstones (including KV and queues) still arrive through the commit list.
        let staged_deletes: std::collections::HashSet<_> = retained
            .iter()
            .filter(|(_, record)| {
                record.operation == ChangeOperation::Delete && record.old_key.is_some()
            })
            .map(|(xid, record)| (*xid, record.collection.clone(), record.entity_id))
            .collect();
        let mut records: Vec<_> = retained.into_iter().map(|(_, record)| record).collect();
        if self.primary_replication().is_some() {
            for (collection, id, xid, _, _) in self
                .inner
                .pending_tombstones
                .read()
                .get(&connection_id)
                .into_iter()
                .flatten()
            {
                if self.snapshot_manager().is_aborted(*xid) {
                    continue;
                }
                if outbox_xid == 0 {
                    outbox_xid = *xid;
                }
                let cdc_lsn = self.inner.cdc.emit(
                    crate::replication::cdc::ChangeOperation::Delete,
                    collection,
                    id.raw(),
                    "entity",
                );
                if staged_deletes.contains(&(*xid, collection.clone(), id.raw())) {
                    continue;
                }
                records.push(ChangeRecord {
                    term: self.current_replication_term(),
                    lsn: cdc_lsn,
                    timestamp: crate::utils::now_unix_millis(),
                    operation: crate::replication::cdc::ChangeOperation::Delete,
                    collection: collection.clone(),
                    entity_id: id.raw(),
                    entity_kind: "entity".into(),
                    entity_bytes: None,
                    metadata: None,
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: None,
                    ownership_epoch: None,
                });
            }
        }
        if records.is_empty() {
            return store
                .append_deferred_store_wal_actions(actions)
                .map_err(|error| RedDBError::Internal(error.to_string()));
        }
        self.persist_logical_outbox(records, outbox_xid, actions)
    }

    fn wait_for_prior_outboxes_durable(&self, target_lsn: u64) {
        if target_lsn == 0 {
            return;
        }
        let mut guard = self.inner.pending_outbox_lsns.lock();
        while guard.first().is_some_and(|&min| min <= target_lsn) {
            self.inner.pending_outbox_cv.wait(&mut guard);
        }
    }

    /// Split-phase grouped variant of [`Self::persist_logical_outbox`] for
    /// autocommit primary writes: enqueues the outbox + retired deletes under
    /// `vault_publication_lock`, then drops both locks before awaiting the
    /// coalesced `WalDurableGrouped` `fdatasync` so concurrent primary writers
    /// share ONE `.rdb` WAL fsync per wave.
    fn persist_logical_outbox_grouped(
        &self,
        mut records: Vec<ChangeRecord>,
        outbox_xid: u64,
        mut actions: DeferredStoreWalActions,
    ) -> RedDBResult<u64> {
        let store = self.inner.db.snapshot().store();
        if records.is_empty() {
            let _storage = store.vault_publication_lock.lock();
            store
                .append_deferred_store_wal_actions(actions)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            return Ok(0);
        }

        let (last, outbox_id, retired_deletes, pending_wal) = {
            let _storage = store.vault_publication_lock.lock();
            let _publication = self.inner.logical_publication.lock();
            let first = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
            if outbox_xid != 0 {
                if records.len() > MAX_PENDING_RECORDS
                    || records
                        .iter()
                        .map(|record| record.encode().len())
                        .sum::<usize>()
                        > MAX_PENDING_BYTES
                {
                    return Err(PendingLogicalChanges::limit_error());
                }
                records = vec![ChangeRecord::for_transaction(
                    0,
                    crate::utils::now_unix_millis(),
                    records,
                )
                .with_term(self.current_replication_term())];
            }
            for (index, record) in records.iter_mut().enumerate() {
                record.lsn = first.checked_add(index as u64 + 1).ok_or_else(|| {
                    RedDBError::Internal("logical replication LSN exhausted".into())
                })?;
            }
            let payloads: Vec<String> = records
                .iter()
                .map(|record| String::from_utf8(record.encode()).expect("JSON is UTF-8"))
                .collect();
            if outbox_xid != 0
                && payloads.iter().any(|payload| {
                    payload.len().saturating_mul(2).saturating_add(96)
                        > crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024)
                })
            {
                return Err(RedDBError::InvalidOperation(
                    "transaction exceeds replication transport limit; ROLLBACK is required".into(),
                ));
            }
            let last = records.last().expect("nonempty outbox").lsn;
            let payload = crate::serde_json::to_string(&payloads)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            let outbox_id = store.next_entity_id();
            let mut outbox = UnifiedEntity::new(
                outbox_id,
                EntityKind::TableRow {
                    table: Arc::from(OUTBOX_COLLECTION),
                    row_id: 0,
                },
                EntityData::Row(RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(
                        [
                            ("key".into(), reddb_types::Value::text(OUTBOX_KEY)),
                            ("value".into(), reddb_types::Value::text(payload)),
                            (
                                "cdc_lsn".into(),
                                reddb_types::Value::UnsignedInteger(self.inner.cdc.current_lsn()),
                            ),
                            ("last_lsn".into(), reddb_types::Value::UnsignedInteger(last)),
                        ]
                        .into_iter()
                        .collect(),
                    )),
                    schema: None,
                }),
            );
            outbox.set_xmin(outbox_xid);
            let action = StoreWalAction::upsert_entity(
                OUTBOX_COLLECTION,
                &outbox,
                None,
                store.format_version(),
            );
            let mut retired_deletes = Vec::new();
            if let Some(primary) = self.primary_replication() {
                let durable_head = primary.durable_projection_lsn();
                if let Some(manager) = store.get_collection(OUTBOX_COLLECTION) {
                    let _ =
                        manager.try_for_each_entity(usize::MAX, &mut |entity: &UnifiedEntity| {
                            if !self.snapshot_manager().is_active(entity.xmin) {
                                if let EntityData::Row(row) = &entity.data {
                                    let is_outbox = row.get_field("key").and_then(|v| v.as_text())
                                        == Some(OUTBOX_KEY);
                                    let old_last_lsn =
                                        row.get_field("last_lsn").and_then(|v| match v {
                                            reddb_types::Value::UnsignedInteger(v) => Some(*v),
                                            _ => None,
                                        });
                                    if is_outbox
                                        && old_last_lsn
                                            .is_some_and(|old_lsn| old_lsn <= durable_head)
                                    {
                                        retired_deletes.push(StoreWalAction::DeleteEntityRecord {
                                            collection: OUTBOX_COLLECTION.into(),
                                            entity_id: entity.id.raw(),
                                        });
                                    }
                                }
                            }
                            true
                        });
                }
            }
            store.get_or_create_collection(OUTBOX_COLLECTION);
            store
                .apply_replayed_action(&action, true)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            actions.push(action);
            for delete_action in &retired_deletes {
                actions.push(delete_action.clone());
            }
            replication_crash_point("before_wal");
            self.inner.pending_outbox_lsns.lock().insert(last);
            let pending_wal = match store.enqueue_deferred_store_wal_actions(actions) {
                Ok(pending) => pending,
                Err(error) => {
                    self.inner.pending_outbox_lsns.lock().remove(&last);
                    self.inner.pending_outbox_cv.notify_all();
                    store
                        .apply_replayed_action(
                            &StoreWalAction::DeleteEntityRecord {
                                collection: OUTBOX_COLLECTION.into(),
                                entity_id: outbox_id.raw(),
                            },
                            true,
                        )
                        .map_err(|undo| RedDBError::Internal(undo.to_string()))?;
                    return Err(RedDBError::Internal(error.to_string()));
                }
            };
            self.inner
                .logical_allocated_lsn
                .store(last, Ordering::Release);
            COMMIT_RECEIPTS.with(|frames| {
                for (runtime, receipt, _) in frames.borrow_mut().iter_mut() {
                    if *runtime == Arc::as_ptr(&self.inner) as usize {
                        *receipt = Some(last);
                    }
                }
            });
            if pending_wal.is_none() {
                for delete_action in &retired_deletes {
                    let _ = store.apply_replayed_action(delete_action, true);
                }
                self.inner.pending_outbox_lsns.lock().remove(&last);
                self.inner.pending_outbox_cv.notify_all();
            }
            (last, outbox_id, retired_deletes, pending_wal)
        };

        if let Some((mut pending, fallback_actions)) = pending_wal {
            let flush_res = store.complete_grouped_actions(&mut pending, &fallback_actions);
            if let Err(error) = flush_res {
                let _storage = store.vault_publication_lock.lock();
                let _ = store.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: OUTBOX_COLLECTION.into(),
                        entity_id: outbox_id.raw(),
                    },
                    true,
                );
                self.inner.pending_outbox_lsns.lock().remove(&last);
                self.inner.pending_outbox_cv.notify_all();
                return Err(RedDBError::Internal(error.to_string()));
            }
            if !retired_deletes.is_empty() {
                let _storage = store.vault_publication_lock.lock();
                for delete_action in &retired_deletes {
                    let _ = store.apply_replayed_action(delete_action, true);
                }
            }
            self.inner.pending_outbox_lsns.lock().remove(&last);
            self.inner.pending_outbox_cv.notify_all();
        }
        replication_crash_point("after_wal");
        Ok(last)
    }

    fn persist_logical_outbox(
        &self,
        mut records: Vec<ChangeRecord>,
        outbox_xid: u64,
        mut actions: DeferredStoreWalActions,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        if records.is_empty() {
            return store
                .append_deferred_store_wal_actions(actions)
                .map_err(|error| RedDBError::Internal(error.to_string()));
        }
        let _publication = self.inner.logical_publication.lock();
        let first = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
        if outbox_xid != 0 {
            if records.len() > MAX_PENDING_RECORDS
                || records
                    .iter()
                    .map(|record| record.encode().len())
                    .sum::<usize>()
                    > MAX_PENDING_BYTES
            {
                return Err(PendingLogicalChanges::limit_error());
            }
            records =
                vec![
                    ChangeRecord::for_transaction(0, crate::utils::now_unix_millis(), records)
                        .with_term(self.current_replication_term()),
                ];
        }
        for (index, record) in records.iter_mut().enumerate() {
            record.lsn = first
                .checked_add(index as u64 + 1)
                .ok_or_else(|| RedDBError::Internal("logical replication LSN exhausted".into()))?;
        }
        let payloads: Vec<String> = records
            .iter()
            .map(|record| String::from_utf8(record.encode()).expect("JSON is UTF-8"))
            .collect();
        if outbox_xid != 0
            && payloads.iter().any(|payload| {
                payload.len().saturating_mul(2).saturating_add(96)
                    > crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024)
            })
        {
            return Err(RedDBError::InvalidOperation(
                "transaction exceeds replication transport limit; ROLLBACK is required".into(),
            ));
        }
        let last = records.last().expect("nonempty outbox").lsn;
        let payload = crate::serde_json::to_string(&payloads)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        let mut outbox = UnifiedEntity::new(
            store.next_entity_id(),
            EntityKind::TableRow {
                table: Arc::from(OUTBOX_COLLECTION),
                row_id: 0,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(
                    [
                        ("key".into(), reddb_types::Value::text(OUTBOX_KEY)),
                        ("value".into(), reddb_types::Value::text(payload)),
                        (
                            "cdc_lsn".into(),
                            reddb_types::Value::UnsignedInteger(self.inner.cdc.current_lsn()),
                        ),
                        ("last_lsn".into(), reddb_types::Value::UnsignedInteger(last)),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        outbox.set_xmin(outbox_xid);
        let action =
            StoreWalAction::upsert_entity(OUTBOX_COLLECTION, &outbox, None, store.format_version());
        // Coalesce retirement of already-published outbox frontier rows into
        // the SAME `.rdb` WAL write so steady-state commits do not pay an
        // extra synchronous `store.delete(OUTBOX_COLLECTION, previous)` fsync.
        let mut retired_deletes = Vec::new();
        if let Some(primary) = self.primary_replication() {
            let durable_head = primary.durable_projection_lsn();
            if let Some(manager) = store.get_collection(OUTBOX_COLLECTION) {
                let _ = manager.try_for_each_entity(usize::MAX, &mut |entity: &UnifiedEntity| {
                    if !self.snapshot_manager().is_active(entity.xmin) {
                        if let EntityData::Row(row) = &entity.data {
                            let is_outbox =
                                row.get_field("key").and_then(|v| v.as_text()) == Some(OUTBOX_KEY);
                            let old_last_lsn = row.get_field("last_lsn").and_then(|v| match v {
                                reddb_types::Value::UnsignedInteger(v) => Some(*v),
                                _ => None,
                            });
                            if is_outbox
                                && old_last_lsn.is_some_and(|old_lsn| old_lsn <= durable_head)
                            {
                                retired_deletes.push(StoreWalAction::DeleteEntityRecord {
                                    collection: OUTBOX_COLLECTION.into(),
                                    entity_id: entity.id.raw(),
                                });
                            }
                        }
                    }
                    true
                });
            }
        }
        // The caller holds the checkpoint fence. Install the outbox privately,
        // then persist it together with the transaction's data and any
        // already-published outbox retirements in one atomic WAL batch.
        store.get_or_create_collection(OUTBOX_COLLECTION);
        store
            .apply_replayed_action(&action, true)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        actions.push(action);
        for delete_action in &retired_deletes {
            actions.push(delete_action.clone());
        }
        replication_crash_point("before_wal");
        if let Err(error) = store.append_deferred_store_wal_actions(actions) {
            store
                .apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: OUTBOX_COLLECTION.into(),
                        entity_id: outbox.id.raw(),
                    },
                    true,
                )
                .map_err(|undo| RedDBError::Internal(undo.to_string()))?;
            return Err(RedDBError::Internal(error.to_string()));
        }
        // Apply retired outbox deletes in memory only after the atomic WAL
        // batch containing the replacement frontier has succeeded.
        for delete_action in &retired_deletes {
            let _ = store.apply_replayed_action(delete_action, true);
        }
        self.inner
            .logical_allocated_lsn
            .store(last, Ordering::Release);
        COMMIT_RECEIPTS.with(|frames| {
            for (runtime, receipt, _) in frames.borrow_mut().iter_mut() {
                if *runtime == Arc::as_ptr(&self.inner) as usize {
                    *receipt = Some(last);
                }
            }
        });
        replication_crash_point("after_wal");
        // The source transaction's visibility has not been committed yet.
        // Projection and outbox retirement run only after MVCC finalization.
        Ok(())
    }

    pub(super) fn create_replicated_kv(
        &self,
        contract: crate::physical::CollectionContract,
        tenant: Option<String>,
    ) -> RedDBResult<()> {
        self.create_replicated_catalog(ChangeOperation::CreateKv, contract, tenant.map(Into::into))
    }

    pub(super) fn create_replicated_tenant_table(
        &self,
        contract: crate::physical::CollectionContract,
        options: crate::replication::logical::CatalogCreateOptions,
    ) -> RedDBResult<()> {
        let metadata = ::serde_json::to_value(options)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        self.create_replicated_catalog(ChangeOperation::CreateTenantTable, contract, Some(metadata))
    }

    pub(super) fn create_replicated_table(
        &self,
        contract: crate::physical::CollectionContract,
        options: crate::replication::logical::CatalogCreateOptions,
    ) -> RedDBResult<()> {
        let metadata = ::serde_json::to_value(options)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        self.create_replicated_catalog(ChangeOperation::CreateTable, contract, Some(metadata))
    }

    pub(super) fn replicate_create_index(
        &self,
        spec: crate::replication::logical::ReplicatedIndexSpec,
    ) -> RedDBResult<()> {
        if self.primary_replication().is_none() {
            return Ok(());
        }
        let metadata = ::serde_json::to_value(&spec)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        let record = ChangeRecord {
            term: self.current_replication_term(),
            lsn: 0,
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::CreateIndex,
            collection: spec.table,
            entity_kind: "index".into(),
            entity_id: 0,
            entity_bytes: None,
            metadata: Some(metadata),
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        if record.encode().len() > MAX_PENDING_BYTES {
            return Err(RedDBError::InvalidOperation(
                "create_index exceeds replication size limit".into(),
            ));
        }
        crate::replication::logical::validate_catalog_create(&self.inner.db.snapshot(), &record)?;
        let mut envelope = ChangeRecord::for_transaction(0, record.timestamp, vec![record.clone()])
            .with_term(record.term);
        envelope.metadata = Some(ChangeOperation::CreateIndex.as_wire_str().into());
        self.persist_logical_outbox(vec![envelope], 0, DeferredStoreWalActions::default())?;
        self.recover_transactional_replication()?;
        Ok(())
    }

    fn create_replicated_catalog(
        &self,
        operation: ChangeOperation,
        contract: crate::physical::CollectionContract,
        metadata: Option<reddb_wire::replication::ChangeRecordJsonValue>,
    ) -> RedDBResult<()> {
        let entity_kind = if operation == ChangeOperation::CreateKv {
            "kv"
        } else {
            "table_row"
        };
        let record = ChangeRecord {
            term: self.current_replication_term(),
            lsn: 0,
            timestamp: crate::utils::now_unix_millis(),
            operation,
            collection: contract.name.clone(),
            entity_kind: entity_kind.into(),
            entity_id: 0,
            entity_bytes: Some(crate::physical::serialize_collection_contracts(&[contract])),
            metadata,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        // Use the same admission ceiling as an ordinary transaction member.
        if record.encode().len() > MAX_PENDING_BYTES {
            return Err(RedDBError::InvalidOperation(format!(
                "{} exceeds replication size limit",
                operation.as_wire_str()
            )));
        }
        crate::replication::logical::validate_catalog_create(&self.inner.db.snapshot(), &record)?;
        // DDL takes effect immediately. Persist its intent under the caller's
        // storage fence before changing the catalog or exposing the logical LSN.
        // Older replicas reject the unknown member inside this known envelope.
        // Store the exact envelope that will be published, including on retry.
        let mut envelope = ChangeRecord::for_transaction(0, record.timestamp, vec![record.clone()])
            .with_term(record.term);
        envelope.metadata = Some(operation.as_wire_str().into());
        self.persist_logical_outbox(vec![envelope], 0, DeferredStoreWalActions::default())?;
        self.recover_transactional_replication()?;
        if self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection(&record.collection)
            .is_none()
        {
            // An earlier open transaction can temporarily block publication.
            crate::replication::logical::apply_catalog_create(&self.inner.db.snapshot(), &record)?;
        }
        Ok(())
    }

    fn publish_transaction_outbox(
        &self,
        records: impl Iterator<Item = DurableLogicalRecord>,
        sync_immediately: bool,
    ) -> RedDBResult<()> {
        let Some(primary) = self.primary_replication() else {
            return Ok(());
        };
        let head = primary.current_logical_lsn();
        let mut publishes_new = false;
        let mut pending =
            Vec::with_capacity(reddb_file::PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT);
        let flush = |pending: &mut Vec<(u64, Vec<u8>)>, force_sync: bool| -> RedDBResult<()> {
            if pending.is_empty() {
                return Ok(());
            }
            if force_sync || sync_immediately {
                primary
                    .try_append_logical_records(pending)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            } else {
                primary
                    .try_append_logical_records_outbox_backed(pending)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
            pending.clear();
            Ok(())
        };
        for record in records {
            publishes_new |= record.lsn > head;
            if let Some(catalog) = &record.catalog_transaction {
                // Keep the previous records visible before applying catalog changes.
                flush(&mut pending, false)?;
                if record.lsn > primary.current_logical_lsn() {
                    use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
                    LogicalChangeApplier::apply_record(
                        &self.inner.db.snapshot(),
                        catalog,
                        ApplyMode::Restore,
                    )?;
                }
            }
            let is_catalog = record.catalog_transaction.is_some();
            pending.push((record.lsn, record.bytes));
            if pending.len() == reddb_file::PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT
                || is_catalog
            {
                flush(&mut pending, is_catalog)?;
            }
        }
        flush(&mut pending, false)?;
        if publishes_new {
            replication_crash_point("after_projection");
        }
        Ok(())
    }

    pub(crate) fn recover_transactional_replication(&self) -> RedDBResult<()> {
        let Some(primary) = self.primary_replication() else {
            return Ok(());
        };
        let store = self.inner.db.snapshot().store();
        let storage = store.vault_publication_lock.lock();
        let publication = self.inner.logical_publication.lock();
        let boot_reconcile = primary.needs_boot_projection_reconcile();
        let Some(manager) = store.get_collection(OUTBOX_COLLECTION) else {
            if boot_reconcile {
                primary.mark_boot_projection_reconciled();
            }
            return Ok(());
        };
        let published_head = primary.current_logical_lsn();
        let min_inflight = self
            .inner
            .pending_outbox_lsns
            .lock()
            .first()
            .copied()
            .unwrap_or(u64::MAX);
        let mut batches = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, &mut |entity: &UnifiedEntity| {
                if let EntityData::Row(row) = &entity.data {
                    if row.get_field("key").and_then(|value| value.as_text()) == Some(OUTBOX_KEY) {
                        let last_lsn = row.get_field("last_lsn").and_then(|value| match value {
                            reddb_types::Value::UnsignedInteger(value) => Some(*value),
                            _ => None,
                        });
                        let cdc_lsn = row
                            .get_field("cdc_lsn")
                            .and_then(|value| match value {
                                reddb_types::Value::UnsignedInteger(value) => Some(*value),
                                _ => None,
                            })
                            .unwrap_or(0);
                        if cdc_lsn > 0 {
                            self.inner.cdc.set_current_lsn(cdc_lsn);
                        }
                        if let Some(lsn) = last_lsn {
                            self.inner
                                .logical_allocated_lsn
                                .fetch_max(lsn, Ordering::AcqRel);
                            // Already published into primary WAL & spool; skip JSON
                            // decoding on the steady-state hot path (on boot we
                            // reconcile unretired outboxes idempotently in case a
                            // power loss split the segment/spool flush).
                            if !boot_reconcile && lsn <= published_head {
                                return true;
                            }
                        }
                        batches.push((
                            entity.id,
                            entity.xmin,
                            row.get_field("value").cloned(),
                            cdc_lsn,
                        ));
                    }
                }
                true
            })
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        if batches.is_empty() {
            if boot_reconcile {
                primary.mark_boot_projection_reconciled();
            }
            return Ok(());
        }
        let mut decoded = Vec::with_capacity(batches.len());
        for (id, xid, value, cdc_lsn) in batches {
            self.inner.cdc.set_current_lsn(cdc_lsn);
            let payload = value
                .as_ref()
                .and_then(|value| value.as_text())
                .ok_or_else(|| RedDBError::Internal("invalid replication outbox".into()))?;
            let payloads: Vec<String> = crate::serde_json::from_str(payload)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            let records = payloads
                .into_iter()
                .map(DurableLogicalRecord::decode)
                .collect::<Result<Vec<_>, _>>()
                .map_err(RedDBError::Internal)?;
            if let Some(last) = records.last() {
                self.inner
                    .logical_allocated_lsn
                    .fetch_max(last.lsn, Ordering::AcqRel);
            }
            decoded.push((id, xid, records));
        }
        decoded.sort_by_key(|(_, _, records)| records.first().map(|record| record.lsn));
        let ready: Vec<_> = decoded
            .into_iter()
            .take_while(|(_, xid, records)| {
                !self.snapshot_manager().is_active(*xid)
                    && records
                        .last()
                        .is_none_or(|record| record.lsn < min_inflight)
            })
            .collect();
        let has_catalog = ready.iter().any(|(_, _, records)| {
            records
                .iter()
                .any(|record| record.catalog_transaction.is_some())
        });
        // For non-DDL outboxes, release `vault_publication_lock` before
        // flushing the primary logical WAL segment + spool so concurrent
        // writers can commit into `.rdb` WAL and coalesce into the next
        // logical WAL batch instead of serializing on every disk sync.
        let _storage = if has_catalog {
            Some(storage)
        } else {
            drop(storage);
            None
        };
        let mut ready_iter = ready.into_iter();
        let mut previous = None;
        let mut to_retire = Vec::new();
        loop {
            // Only coalesce outboxes already committed under the publication fence.
            let mut group: Vec<_> = ready_iter
                .by_ref()
                .take(reddb_file::PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT)
                .collect();
            if group.is_empty() {
                break;
            }
            self.publish_transaction_outbox(
                group
                    .iter_mut()
                    .flat_map(|(_, _, records)| records.drain(..)),
                boot_reconcile,
            )?;
            // Retain the latest durable envelope as the logical and CDC frontier.
            for (id, _, _) in group {
                if let Some(prev) = previous.replace(id) {
                    to_retire.push(prev);
                }
            }
        }
        if boot_reconcile {
            primary
                .sync_durable_projections()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            primary.mark_boot_projection_reconciled();
        }
        drop(publication);
        // Normal commits retire already-published outbox rows for free inside
        // the next `persist_logical_outbox` WAL batch; only pay an explicit
        // cleanup WAL append here when recovering a large backlog.
        if to_retire.len() >= 64 {
            primary
                .sync_durable_projections()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            let _retire_storage = store.vault_publication_lock.lock();
            let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
            for prev in to_retire {
                store
                    .delete(OUTBOX_COLLECTION, prev)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
            store
                .append_deferred_store_wal_actions(capture.finish())
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        Ok(())
    }
}

fn replication_crash_point(point: &str) {
    #[cfg(debug_assertions)]
    if std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_AT")
        .ok()
        .as_deref()
        == Some(point)
    {
        std::process::exit(173);
    }
    let _ = point;
}

#[cfg(test)]
mod receipt_tests {
    use super::*;

    #[test]
    fn published_keys_survive_reopen_and_private_updates_keep_the_legacy_shape() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("keys.rdb");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .unwrap()
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .unwrap()
        };
        {
            let rt = open();
            for table in ["items", "private_items"] {
                rt.execute_query(&format!(
                    "CREATE TABLE {table} (tenant_id TEXT, id INT, PRIMARY KEY (tenant_id,id))"
                ))
                .unwrap();
            }
            rt.db()
                .change_pg_publication("p", Some(&["items".into()]))
                .unwrap();
            for table in ["items", "private_items"] {
                rt.execute_query(&format!(
                    "INSERT INTO {table} (tenant_id,id) VALUES ('a',1),('b',1)"
                ))
                .unwrap();
            }
            for sql in [
                "BEGIN",
                "SAVEPOINT s",
                "UPDATE items SET id=9 WHERE tenant_id='a'",
                "ROLLBACK TO s",
                "UPDATE items SET id=2 WHERE tenant_id='a'",
                "UPDATE items SET tenant_id='c' WHERE id=2",
                "DELETE FROM items WHERE tenant_id='c'",
                "UPDATE private_items SET id=2 WHERE tenant_id='a'",
                "DELETE FROM private_items WHERE id=2",
                "COMMIT",
            ] {
                rt.execute_query(sql).unwrap();
            }
        }
        let rt = open();
        let db = rt.db();
        assert_eq!(
            db.collection_contract_arc("items").unwrap().pg_publications,
            ["p"]
        );
        let primary = rt.primary_replication().unwrap();
        let spool = primary.logical_wal_spool.as_ref().unwrap();
        let mut keys = Vec::new();
        let mut private_changes = 0;
        for (_, bytes) in spool.read_since(0, 100).unwrap() {
            let record = ChangeRecord::decode(&bytes).unwrap();
            if record.operation != ChangeOperation::Transaction {
                continue;
            }
            for nested in record.refresh_records.unwrap() {
                let member = ChangeRecord::decode(&nested).unwrap();
                if member.operation.is_catalog_create() {
                    continue;
                }
                if member.collection == "items" {
                    assert_eq!(member.publication.unwrap().names, ["p"]);
                    if matches!(
                        member.operation,
                        ChangeOperation::Update | ChangeOperation::Delete
                    ) {
                        keys.push(member.old_key.unwrap());
                    } else {
                        assert!(member.old_key.is_none());
                    }
                } else if member.collection == "private_items" {
                    if matches!(
                        member.operation,
                        ChangeOperation::Update | ChangeOperation::Delete
                    ) {
                        private_changes += 1;
                    }
                    assert!(member.old_key.is_none());
                    assert!(member.publication.is_none());
                }
            }
        }
        let key = |tenant: &str, id: &str| {
            vec![
                ("tenant_id".to_string(), tenant.to_string()),
                ("id".to_string(), id.to_string()),
            ]
        };
        assert_eq!(keys, vec![key("a", "1"), key("a", "2"), key("c", "2")]);
        assert_eq!(private_changes, 2);
    }

    #[test]
    fn concurrent_grouped_primary_outbox_publishes_contiguous_lsns_without_gaps() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("grouped_primary.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaProductionHa
                        .selection(),
                )
                .unwrap()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap();
        rt.execute_query("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        let base_lsn = rt.primary_replication().unwrap().current_logical_lsn();

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::new();
        for w in 0..8usize {
            let rt_w = rt.clone();
            let b = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                for j in 0..10usize {
                    let id = (w * 10 + j + 1) as i64;
                    rt_w.execute_query(&format!(
                        "INSERT INTO items (id, val) VALUES ({id}, 'v-{id}')"
                    ))
                    .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let primary = rt.primary_replication().unwrap();
        let head = primary.current_logical_lsn();
        assert_eq!(head, base_lsn + 80);
        let spool = primary.logical_wal_spool.as_ref().unwrap();
        let records = spool.read_since(base_lsn, 200).unwrap();
        assert_eq!(records.len(), 80);
        for (idx, (lsn, _)) in records.iter().enumerate() {
            assert_eq!(*lsn, base_lsn + idx as u64 + 1);
        }
    }

    #[test]
    fn retained_outbox_keeps_the_original_wire_encoding() {
        let payload = r#"{ "lsn": 1, "operation":"delete", "collection":"keys", "rid":12, "kind":"kv", "timestamp":7, "term":1 }"#;
        let record = DurableLogicalRecord::decode(payload.to_string()).expect("valid outbox");
        assert_eq!(record.lsn, 1);
        assert_eq!(record.bytes, payload.as_bytes());
        assert!(record.catalog_transaction.is_none());
    }

    #[test]
    fn commit_receipt_ignores_other_connections_and_other_runtimes() {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("valid commit receipt test setup");
        runtime
            .execute_query("CREATE TABLE receipts (id INT)")
            .expect("valid commit receipt test setup");
        let outer = CommitReceiptScope::begin(&runtime);
        let first = runtime
            .execute_query("INSERT INTO receipts (id) VALUES (1)")
            .expect("valid commit receipt test setup");
        let first_lsn = crate::replication::CausalBookmark::decode(
            first
                .bookmark
                .as_deref()
                .expect("valid commit receipt test setup"),
        )
        .expect("valid commit receipt test setup")
        .commit_lsn();
        assert_eq!(outer.lsn(), Some(first_lsn));
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    runtime
                        .execute_query("INSERT INTO receipts (id) VALUES (2)")
                        .expect("valid commit receipt test setup");
                })
                .join()
                .expect("valid commit receipt test setup");
        });
        assert!(runtime.primary_logical_head_lsn() > first_lsn);
        assert_eq!(outer.lsn(), Some(first_lsn));
        let other = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("valid commit receipt test setup");
        other
            .execute_query("CREATE TABLE unrelated (id INT)")
            .expect("valid commit receipt test setup");
        other
            .execute_query("INSERT INTO unrelated (id) VALUES (1), (2), (3)")
            .expect("valid commit receipt test setup");
        assert_eq!(outer.lsn(), Some(first_lsn));
    }
}
