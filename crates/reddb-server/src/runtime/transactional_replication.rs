//! Explicit transactions publish logical changes only after their store WAL batch.
//! The outbox row shares that batch, so a crash cannot lose a committed projection.

use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::runtime::execution_context::current_connection_id;
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::TheseRows;
use crate::storage::unified::{DeferredStoreWalActions, EntityData, RowData};
use reddb_engine::storage::store_wal::StoreWalAction;
use std::sync::atomic::Ordering;

const OUTBOX_COLLECTION: &str = "red.storage.metadata";
const OUTBOX_KEY: &str = "replication.transaction_outbox";
/// Binary framing header for outbox payloads stored as `Value::Blob` so
/// primary commits avoid double-JSON-escaping `ChangeRecord` payloads while
/// preserving exact byte-for-byte recovery fidelity.
const OUTBOX_BINARY_MAGIC: &[u8; 4] = b"RBO1";
// Members are hex-encoded inside the envelope and again by the JSON stream.
// Leave room below the default 32 MiB gRPC message bound for both expansions.
pub(super) const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
pub(super) const MAX_PENDING_RECORDS: usize = 65_536;

/// In-memory index of durable primary outbox rows eliminating per-commit full
/// scans of `OUTBOX_COLLECTION` and JSON re-decoding on the steady-state path.
///
/// Seeded on boot by `recover_transactional_replication()` and invalidated on
/// any publication error or non-grouped transaction commit so recovery always
/// fails closed to a full authoritative outbox scan.
#[derive(Default)]
pub(super) struct PrimaryOutboxTracker {
    seeded: bool,
    ready_to_publish: std::collections::BTreeMap<u64, (EntityId, u64, Vec<DurableLogicalRecord>)>,
    unretired: std::collections::VecDeque<(u64, EntityId)>,
    /// Paged `.rdb` WAL coordinates `(lane_id, wal_generation, target_lsn)` for
    /// currently in-flight primary outboxes keyed by `last_lsn` (`B-39`). Lets
    /// the first writer waking from a coalesced `.rdb` `fdatasync` wait up to
    /// ~100 µs for sibling commits already durable in the SAME `.rdb` wave so
    /// all of them publish in ONE `wal_buffer` batch -> ONE `StreamWalBidi` frame.
    inflight_wal_coords: std::collections::HashMap<u64, (usize, u64, u64)>,
}

impl PrimaryOutboxTracker {
    fn invalidate(&mut self) {
        self.seeded = false;
        self.ready_to_publish.clear();
        self.unretired.clear();
        self.inflight_wal_coords.clear();
    }
}

fn encode_outbox_payload_binary(records: &[DurableLogicalRecord]) -> Vec<u8> {
    let total_len = 8 + records
        .iter()
        .map(|record| 4 + record.bytes.len())
        .sum::<usize>();
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(OUTBOX_BINARY_MAGIC);
    out.extend_from_slice(&(records.len() as u32).to_le_bytes());
    for record in records {
        out.extend_from_slice(&(record.bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&record.bytes);
    }
    out
}

fn decode_outbox_payload_value(
    value: Option<&reddb_types::Value>,
) -> Result<Vec<DurableLogicalRecord>, String> {
    match value {
        Some(reddb_types::Value::Blob(raw)) => {
            if raw.len() < 8 || &raw[..4] != OUTBOX_BINARY_MAGIC {
                return Err("invalid binary replication outbox header".into());
            }
            let count = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]) as usize;
            let mut cursor = 8usize;
            let mut records = Vec::with_capacity(count);
            for _ in 0..count {
                if cursor + 4 > raw.len() {
                    return Err("truncated binary replication outbox length".into());
                }
                let len = u32::from_le_bytes([
                    raw[cursor],
                    raw[cursor + 1],
                    raw[cursor + 2],
                    raw[cursor + 3],
                ]) as usize;
                cursor += 4;
                if cursor + len > raw.len() {
                    return Err("truncated binary replication outbox record".into());
                }
                let bytes = raw[cursor..cursor + len].to_vec();
                cursor += len;
                records.push(DurableLogicalRecord::decode_bytes(bytes)?);
            }
            Ok(records)
        }
        Some(reddb_types::Value::Text(payload)) => {
            let payloads: Vec<String> =
                crate::serde_json::from_str(payload).map_err(|error| error.to_string())?;
            payloads
                .into_iter()
                .map(DurableLogicalRecord::decode)
                .collect()
        }
        _ => Err("invalid replication outbox".into()),
    }
}

/// Recovery must republish the original bytes. JSON key order can differ
/// between builds, while the WAL checks duplicates byte for byte.
struct DurableLogicalRecord {
    lsn: u64,
    bytes: Vec<u8>,
    catalog_transaction: Option<ChangeRecord>,
}

impl DurableLogicalRecord {
    fn from_record(record: &ChangeRecord) -> Self {
        let bytes = record.encode_compact();
        let is_catalog_create = record.operation == ChangeOperation::Transaction
            && record
                .metadata
                .as_ref()
                .and_then(|value| value.as_str())
                .and_then(ChangeOperation::from_wire_str)
                .is_some_and(ChangeOperation::is_catalog_create);
        Self {
            lsn: record.lsn,
            bytes,
            catalog_transaction: is_catalog_create.then(|| record.clone()),
        }
    }

    fn decode(payload: String) -> Result<Self, String> {
        Self::decode_bytes(payload.into_bytes())
    }

    fn decode_bytes(bytes: Vec<u8>) -> Result<Self, String> {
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
    /// Each with its transaction and the rows that it changes.
    records: Vec<(u64, ChangeRecord, Option<TheseRows>)>,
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
            .map(|(_, record, _)| record.encode_compact().len())
            .sum();
    }

    fn push(&mut self, xid: u64, record: ChangeRecord, rows: Option<TheseRows>) -> RedDBResult<()> {
        let bytes = record.encode_compact().len();
        if self.rejected
            || self.records.len() >= MAX_PENDING_RECORDS
            || self.encoded_bytes.saturating_add(bytes) > MAX_PENDING_BYTES
        {
            self.rejected = true;
            return Err(Self::limit_error());
        }
        self.encoded_bytes += bytes;
        self.records.push((xid, record, rows));
        Ok(())
    }

    fn insert_before_matching_insert(
        &mut self,
        xid: u64,
        collection: &str,
        new_entity_id: EntityId,
        record: ChangeRecord,
        rows: Option<TheseRows>,
    ) -> RedDBResult<()> {
        let bytes = record.encode_compact().len();
        if self.rejected
            || self.records.len() >= MAX_PENDING_RECORDS
            || self.encoded_bytes.saturating_add(bytes) > MAX_PENDING_BYTES
        {
            self.rejected = true;
            return Err(Self::limit_error());
        }
        self.encoded_bytes += bytes;
        if let Some(pos) = self.records.iter().rposition(|(entry_xid, entry, _)| {
            *entry_xid == xid
                && entry.operation == ChangeOperation::Insert
                && entry.collection == collection
                && entry.entity_id == new_entity_id.raw()
        }) {
            self.records.insert(pos, (xid, record, rows));
        } else {
            self.records.push((xid, record, rows));
        }
        Ok(())
    }

    fn limit_error() -> RedDBError {
        RedDBError::InvalidOperation(
            "transaction replication buffer limit exceeded; ROLLBACK is required".into(),
        )
    }
}

/// Deferred Primary replication outbox handle whose `RBO1` outbox row was
/// enqueued into the **same** atomic `.rdb` WAL `TxCommitBatch` as the user
/// data row under an unbroken `vault_publication_lock -> logical_publication`
/// fence (`M-07`), collapsing 2 `.rdb` WAL `fdatasync`s into 1.
pub(crate) struct PendingPrimaryOutbox {
    cdc_lsn: u64,
    first_lsn: u64,
    last_lsn: u64,
    outbox_id: EntityId,
    durable_records: Vec<DurableLogicalRecord>,
    retired_deletes: Vec<StoreWalAction>,
    /// Paged `.rdb` WAL coordinates `(lane_id, wal_generation, target_lsn)` when
    /// enqueued onto a paged WAL lane (`B-39`).
    wal_coords: Option<(usize, u64, u64)>,
}

/// One outbox row: the records of a statement, or a part of them.
struct LoggedOutbox {
    id: EntityId,
    first_lsn: u64,
    last_lsn: u64,
    records: Vec<DurableLogicalRecord>,
}

impl LoggedOutbox {
    fn row(&self, xid: u64, cdc_lsn: u64) -> UnifiedEntity {
        let payload = encode_outbox_payload_binary(&self.records);
        let mut row = UnifiedEntity::new(
            self.id,
            EntityKind::TableRow {
                table: Arc::from(OUTBOX_COLLECTION),
                row_id: 0,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(
                    [
                        ("key".into(), reddb_types::Value::text(OUTBOX_KEY)),
                        ("value".into(), reddb_types::Value::Blob(payload)),
                        (
                            "cdc_lsn".into(),
                            reddb_types::Value::UnsignedInteger(cdc_lsn),
                        ),
                        (
                            "last_lsn".into(),
                            reddb_types::Value::UnsignedInteger(self.last_lsn),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        row.set_xmin(xid);
        row
    }

    fn removal(&self) -> StoreWalAction {
        StoreWalAction::DeleteEntityRecord {
            collection: OUTBOX_COLLECTION.into(),
            entity_id: self.id.raw(),
        }
    }
}

/// A large statement gets several outbox rows, so that no single one has to
/// hold all of its records.
fn split_outbox(records: Vec<DurableLogicalRecord>) -> Vec<Vec<DurableLogicalRecord>> {
    let mut parts = vec![Vec::new()];
    let mut bytes = 0;
    for record in records {
        if bytes + record.bytes.len() > MAX_PENDING_BYTES && bytes > 0 {
            parts.push(Vec::new());
            bytes = 0;
        }
        bytes += record.bytes.len();
        parts.last_mut().expect("one part").push(record);
    }
    parts
}

/// Rows and their records in one log batch; see
/// [`RedDBRuntime::log_rows_and_records`].
#[derive(Default)]
#[must_use = "the batch may not be on disk yet"]
pub(super) struct LoggedRecords {
    last_lsn: u64,
    outboxes: Vec<LoggedOutbox>,
    retired_deletes: Vec<StoreWalAction>,
    pending_wal: Option<(
        crate::storage::unified::store::PendingResultCacheAppend,
        Vec<StoreWalAction>,
    )>,
}

/// The records of one autocommit statement; see
/// [`RedDBRuntime::statement_records`]. The statement announces its changes
/// while it holds this value, and sends the records after that.
pub(crate) struct StatementRecords<'a> {
    runtime: &'a RedDBRuntime,
    changes: u64,
    /// The last record that is on disk, or 0.
    pub(super) last_lsn: u64,
}

impl StatementRecords<'_> {
    /// The end of a statement that updated only this one entity. Returns the
    /// position of the change in the change log.
    pub(crate) fn announce_update(
        self,
        collection: &str,
        entity: &crate::storage::UnifiedEntity,
        changed_columns: Option<Vec<String>>,
    ) -> RedDBResult<u64> {
        self.runtime.invalidate_result_cache();
        let lsn = self.runtime.inner.cdc.emit_with_columns(
            crate::replication::cdc::ChangeOperation::Update,
            collection,
            entity.logical_id().raw(),
            "entity",
            changed_columns,
        );
        self.send()?;
        Ok(lsn)
    }

    pub(super) fn send(mut self) -> RedDBResult<()> {
        self.runtime
            .send_logged_records(std::mem::take(&mut self.last_lsn))
    }
}

impl Drop for StatementRecords<'_> {
    fn drop(&mut self) {
        self.runtime
            .inner
            .changes_to_announce
            .fetch_sub(self.changes, Ordering::AcqRel);
        // The statement failed after it had stored rows. They stay.
        let _ = self.runtime.send_logged_records(self.last_lsn);
    }
}

// Every replicated commit builds one `PendingFsync` and consumes it at once.
// Boxing it would add an allocation to the commit path.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StagedPrimaryOutbox {
    PendingFsync {
        wal_pending: crate::storage::unified::store::PendingResultCacheAppend,
        wal_actions: Vec<StoreWalAction>,
        outbox: PendingPrimaryOutbox,
    },
    AlreadyDurable {
        cdc_lsn: u64,
        last_lsn: u64,
    },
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
            .map(OpenXid::for_bookkeeping)
        {
            let rows: Vec<_> = records.iter().map(|record| self.rows_of(record)).collect();
            let mut pending = self.inner.pending_logical_records.lock();
            let entry = pending.entry(current_connection_id()).or_default();
            for (record, rows) in records.into_iter().zip(rows) {
                entry.push(xid, record, rows)?;
            }
            return Ok(());
        }
        if self.primary_replication().is_none() || self.keep_records_for_statement(&mut records) {
            return Ok(());
        }
        let target_lsn =
            self.persist_logical_outbox_grouped(records, 0, DeferredStoreWalActions::default())?;
        self.send_logged_records(target_lsn)
    }

    /// Keep both sides of a dead-letter move and all group metadata in one
    /// replica transaction. Never return a post-commit projection error to the
    /// storage rollback guard.
    pub(super) fn publish_queue_retirement(
        &self,
        rows: crate::storage::unified::store::RowPublication,
    ) -> RedDBResult<()> {
        use crate::application::entity::metadata_to_json;
        use crate::replication::cdc::server_json_to_wire_json;
        let store = self.db().store();
        let replicated = self.primary_replication().is_some();
        let term = self.current_replication_term();
        let timestamp = crate::utils::now_unix_millis();
        let mut records = Vec::new();
        let mut changes = Vec::new();
        let mut add = |op,
                       collection: &str,
                       id: EntityId,
                       entity: Option<&UnifiedEntity>,
                       metadata: Option<&crate::storage::Metadata>| {
            let kind = if collection == super::queue_storage_index::META_COLLECTION {
                "queue_meta"
            } else {
                "queue_message"
            };
            changes.push((op, collection.to_owned(), id, kind));
            if replicated {
                let mut record = ChangeRecord {
                    term,
                    timestamp,
                    operation: op,
                    lsn: 0,
                    collection: collection.to_owned(),
                    entity_id: id.raw(),
                    entity_kind: kind.into(),
                    entity_bytes: entity
                        .map(|e| UnifiedStore::serialize_entity(e, store.format_version())),
                    metadata: metadata.map(metadata_to_json).map(server_json_to_wire_json),
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: None,
                    ownership_epoch: None,
                };
                self.capture_publication(&mut record);
                records.push(record);
            }
        };
        for (collection, id) in &rows.deletes {
            add(ChangeOperation::Delete, collection, *id, None, None);
        }
        for (collection, entity, _) in &rows.replacements {
            add(ChangeOperation::Delete, collection, entity.id, None, None);
        }
        for (collection, entity, meta) in rows.replacements.iter().chain(&rows.inserts) {
            add(
                ChangeOperation::Insert,
                collection,
                entity.id,
                Some(entity),
                meta.as_ref(),
            );
        }
        if replicated {
            if records.len() > MAX_PENDING_RECORDS
                || records.iter().map(|r| r.encode().len()).sum::<usize>() > MAX_PENDING_BYTES
            {
                return Err(PendingLogicalChanges::limit_error());
            }
            let envelope = ChangeRecord::for_transaction(0, timestamp, records).with_term(term);
            if envelope.encode().len().saturating_mul(2).saturating_add(96)
                > crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024)
            {
                return Err(RedDBError::InvalidOperation(
                    "queue promotion exceeds replication transport limit".into(),
                ));
            }
            store.publish_rows_with_outbox(rows, |actions| {
                self.persist_logical_outbox(vec![envelope], 0, actions)
                    .map_err(|e| crate::storage::StoreError::Internal(e.to_string()))
            })?;
        } else {
            store.publish_rows(rows)?;
        }
        for (op, collection, id, kind) in changes {
            self.inner.cdc.emit(op, &collection, id.raw(), kind);
            self.invalidate_result_cache_for_table(&collection);
        }
        Ok(())
    }

    /// Stages the rows that one operation on a versioned queue stored and removed
    /// as one replica transaction, so that no replica holds half of it. The
    /// records are logged together with the rows.
    pub(super) fn stage_queue_changes(
        &self,
        changes: super::vcs_queue::Changes,
    ) -> RedDBResult<super::vcs_queue::StagedChanges<'_>> {
        use crate::application::entity::metadata_to_json;
        use crate::replication::cdc::server_json_to_wire_json;
        let mut staged = Vec::new();
        let store = self.db().store();
        let replicated = self.primary_replication().is_some();
        let term = self.current_replication_term();
        let timestamp = crate::utils::now_unix_millis();
        // Stored rows go first. An operation too large for one transaction can
        // then repeat a message after a takeover, but it can't lose one.
        let (stored, removed): (Vec<_>, Vec<_>) = changes
            .into_iter()
            .partition(|(operation, _, _)| *operation == ChangeOperation::Insert);
        let mut records = Vec::new();
        for (operation, collection, id) in stored.into_iter().chain(removed) {
            let kind = if collection == super::queue_storage_index::META_COLLECTION {
                "queue_meta"
            } else {
                "queue_message"
            };
            if !replicated && kind == "queue_meta" {
                continue;
            }
            let (entity, metadata) = if operation == ChangeOperation::Insert {
                let Some(entity) = store.get(&collection, id) else {
                    continue;
                };
                (Some(entity), store.get_metadata(&collection, id))
            } else {
                (None, None)
            };
            staged.push((operation, collection.clone(), id, kind));
            if !replicated {
                continue;
            }
            let mut record = ChangeRecord {
                term,
                lsn: 0,
                timestamp,
                operation,
                collection,
                entity_id: id.raw(),
                entity_kind: kind.into(),
                entity_bytes: entity
                    .map(|entity| UnifiedStore::serialize_entity(&entity, store.format_version())),
                metadata: metadata
                    .map(|metadata| server_json_to_wire_json(metadata_to_json(&metadata))),
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            self.capture_publication(&mut record);
            records.push(record);
        }
        self.inner
            .changes_to_announce
            .fetch_add(staged.len() as u64, Ordering::AcqRel);
        let staged = super::vcs_queue::StagedChanges {
            runtime: self,
            changes: staged,
        };
        if self.current_xid().is_some() {
            self.stage_or_publish_logical_records(records)?;
            return Ok(staged);
        }
        // The encoded transaction is at most twice as large as its records.
        let limit = crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024) / 4;
        let limit = limit.min(MAX_PENDING_BYTES);
        let mut parts: Vec<Vec<ChangeRecord>> = Vec::new();
        let mut bytes = 0usize;
        for record in records {
            let size = record.encode().len();
            match parts.last_mut() {
                Some(part) if part.len() < MAX_PENDING_RECORDS && bytes + size <= limit => {
                    bytes += size;
                    part.push(record);
                }
                _ => {
                    bytes = size;
                    parts.push(vec![record]);
                }
            }
        }
        let records = parts
            .into_iter()
            .map(|mut part| match part.len() {
                1 => part.remove(0),
                _ => ChangeRecord::for_transaction(0, timestamp, part).with_term(term),
            })
            .collect();
        self.stage_or_publish_logical_records(records)?;
        Ok(staged)
    }

    /// Whether this statement leaves its records, once they are on disk, to
    /// the last of the waiting `KV INCR`s of its key, which sends them all.
    fn sends_records_later(&self) -> bool {
        COMMIT_RECEIPTS.with(|frames| {
            frames.borrow().last().is_some_and(|(owner, _, later)| {
                *later && *owner == Arc::as_ptr(&self.inner) as usize
            })
        })
    }

    pub(super) fn stage_keyed_logical_record(&self, record: ChangeRecord) -> RedDBResult<()> {
        self.stage_logical_record(record, self.sends_records_later())
    }

    #[cfg(target_family = "wasm")]
    pub(super) fn capture_publication(&self, _record: &mut ChangeRecord) {}

    #[cfg(not(target_family = "wasm"))]
    pub(super) fn capture_publication(&self, record: &mut ChangeRecord) {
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
            .map(OpenXid::for_bookkeeping)
        {
            let rows = self.rows_of(&record);
            return self
                .inner
                .pending_logical_records
                .lock()
                .entry(current_connection_id())
                .or_default()
                .push(xid, record, rows);
        }
        let mut records = vec![record];
        if self.primary_replication().is_none() || self.keep_records_for_statement(&mut records) {
            return Ok(());
        }
        // This path also retains already-running autocommits when an earlier
        // transaction's projection failed. Never skip an unpublished prefix.
        let target_lsn =
            self.persist_logical_outbox_grouped(records, 0, DeferredStoreWalActions::default())?;
        if defer {
            return Ok(());
        }
        self.send_logged_records(target_lsn)
    }

    pub(super) fn stage_published_delete(
        &self,
        collection: &str,
        id: EntityId,
        key: Vec<(String, String)>,
    ) -> RedDBResult<()> {
        let xid = self
            .current_xid()
            .expect("transactional delete has a writer")
            .for_bookkeeping();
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
        let rows = self.rows_of(&record);
        self.inner
            .pending_logical_records
            .lock()
            .entry(current_connection_id())
            .or_default()
            .push(xid, record, rows)
    }

    /// Stage a predecessor `Delete(old_id)` immediately before the matching
    /// `Insert(new_id)` in the active transaction's logical replication buffer.
    ///
    /// Used by non-versioned KV overwrites inside `BEGIN ... COMMIT` (`PUT`,
    /// `INCR`, `DECR`, `CAS`, and batch `INSERT KV`) so replicas apply
    /// `[Delete(old_id), Insert(new_id)]` in original statement order within
    /// the same committed `Transaction` envelope without leaving duplicate live
    /// rows. Savepoint rollbacks truncate both records cleanly because both are
    /// stamped with the same sub-transaction `xid`.
    pub(super) fn stage_kv_predecessor_delete_before_insert(
        &self,
        collection: &str,
        old_id: EntityId,
        new_id: EntityId,
        xid: u64,
    ) -> RedDBResult<()> {
        if self.primary_replication().is_none()
            || !UnifiedStore::deferred_store_wal_capture_active()
        {
            return Ok(());
        }
        let mut record = ChangeRecord {
            term: self.current_replication_term(),
            lsn: 0,
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::Delete,
            collection: collection.to_string(),
            entity_id: old_id.raw(),
            entity_kind: "kv".into(),
            entity_bytes: None,
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        self.capture_publication(&mut record);
        let rows = self.rows_of(&record);
        self.inner
            .pending_logical_records
            .lock()
            .entry(current_connection_id())
            .or_default()
            .insert_before_matching_insert(xid, collection, new_id, record, rows)
    }

    /// Atomically delete one or more non-versioned KV entities in autocommit
    /// mode so the physical `DeleteEntityRecord` store WAL actions and their
    /// `RBO1` logical replication outbox row land in ONE durable `.rdb` WAL
    /// commit decision before returning ACK.
    ///
    /// On WAL failure, every in-memory deletion is restored before releasing
    /// `vault_publication_lock`, preventing local/replica divergence.
    pub(super) fn delete_kv_entities_autocommit_atomic(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> RedDBResult<Vec<EntityId>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let store = self.inner.db.snapshot().store();
        if self.primary_replication().is_none()
            || self.current_xid().is_some()
            || UnifiedStore::deferred_store_wal_capture_active()
        {
            let mut deleted = Vec::with_capacity(ids.len());
            for &id in ids {
                if store
                    .delete(collection, id)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?
                {
                    deleted.push(id);
                }
            }
            if self.primary_replication().is_some() && self.current_xid().is_none() {
                // The statement logs these rows at its end, without records.
                self.cdc_emit_batch_no_cache_invalidate(
                    ChangeOperation::Delete,
                    collection,
                    &deleted,
                    "kv",
                )?;
            }
            return Ok(deleted);
        }

        let deleted_ids = {
            let _storage = store.vault_publication_lock.lock();
            let mut targets = Vec::with_capacity(ids.len());
            for &id in ids {
                if let Some((entity, metadata)) = store
                    .try_get_with_metadata(collection, id, usize::MAX)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?
                {
                    targets.push((id, entity, metadata));
                }
            }
            if targets.is_empty() {
                return Ok(Vec::new());
            }

            let mut deleted_preimages = Vec::with_capacity(targets.len());
            let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
            for (id, entity, metadata) in targets {
                match store.delete(collection, id) {
                    Ok(true) => deleted_preimages.push((id, entity, metadata)),
                    Ok(false) => {}
                    Err(err) => {
                        drop(capture);
                        for (_, prev_entity, prev_meta) in &deleted_preimages {
                            let _ = store.apply_replayed_action(
                                &StoreWalAction::upsert_entity(
                                    collection,
                                    prev_entity,
                                    prev_meta.as_ref(),
                                    store.format_version(),
                                ),
                                true,
                            );
                        }
                        return Err(RedDBError::Internal(err.to_string()));
                    }
                }
            }
            let actions = capture.finish();
            if deleted_preimages.is_empty() {
                return Ok(Vec::new());
            }

            let term = self.current_replication_term();
            let timestamp = crate::utils::now_unix_millis();
            let mut records = Vec::with_capacity(deleted_preimages.len());
            for (id, _, _) in &deleted_preimages {
                let cdc_lsn =
                    self.inner
                        .cdc
                        .emit(ChangeOperation::Delete, collection, id.raw(), "kv");
                let mut record = ChangeRecord {
                    term,
                    lsn: cdc_lsn,
                    timestamp,
                    operation: ChangeOperation::Delete,
                    collection: collection.to_string(),
                    entity_id: id.raw(),
                    entity_kind: "kv".into(),
                    entity_bytes: None,
                    metadata: None,
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: None,
                    ownership_epoch: None,
                };
                self.capture_publication(&mut record);
                records.push(record);
            }

            let outbox_records = if records.len() > 1
                && records.len() <= MAX_PENDING_RECORDS
                && records
                    .iter()
                    .map(|record| record.encode().len())
                    .sum::<usize>()
                    <= MAX_PENDING_BYTES
            {
                vec![ChangeRecord::for_transaction(0, timestamp, records).with_term(term)]
            } else {
                records
            };

            if let Err(err) = self.persist_logical_outbox(outbox_records, 0, actions) {
                for (_, prev_entity, prev_meta) in &deleted_preimages {
                    let _ = store.apply_replayed_action(
                        &StoreWalAction::upsert_entity(
                            collection,
                            prev_entity,
                            prev_meta.as_ref(),
                            store.format_version(),
                        ),
                        true,
                    );
                }
                return Err(err);
            }

            deleted_preimages
                .into_iter()
                .map(|(id, _, _)| id)
                .collect::<Vec<_>>()
        };

        self.invalidate_result_cache_for_table(collection);
        if !self.sends_records_later() {
            self.recover_transactional_replication()
                .map_err(|error| self.stored_but_not_replicated(error))?;
        }
        Ok(deleted_ids)
    }

    /// Atomically persist an autocommit MVCC tombstone on a versioned KV
    /// entity together with its `RBO1` logical `Delete` outbox in ONE `.rdb`
    /// WAL commit decision before returning ACK.
    ///
    /// On WAL failure, restores the entity's prior `xmax` before releasing
    /// `vault_publication_lock`.
    pub(super) fn tombstone_kv_entity_autocommit_atomic(
        &self,
        collection: &str,
        id: EntityId,
        xid: u64,
        previous_xmax: u64,
        epoch: Option<u64>,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        {
            let _storage = store.vault_publication_lock.lock();
            let Some(manager) = store.get_collection(collection) else {
                return Ok(());
            };
            let mut entity = manager
                .try_get(id, usize::MAX)?
                .ok_or_else(|| RedDBError::NotFound(id.to_string()))?;
            let restore_entity = entity.clone();
            if let Some(epoch) = epoch {
                entity.set_branch_xmax(epoch, xid);
            } else {
                entity.set_xmax(xid);
            }

            let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
            manager
                .update(entity.clone())
                .map_err(|err| RedDBError::Internal(format!("{err:?}")))?;
            if let Err(err) =
                store.persist_entities_to_pager(collection, std::slice::from_ref(&entity))
            {
                drop(capture);
                let _ = manager.update(restore_entity);
                return Err(RedDBError::Internal(err.to_string()));
            }
            let actions = capture.finish();

            let cdc_lsn = self
                .inner
                .cdc
                .emit(ChangeOperation::Delete, collection, id.raw(), "kv");
            let mut record = ChangeRecord {
                term: self.current_replication_term(),
                lsn: cdc_lsn,
                timestamp: crate::utils::now_unix_millis(),
                operation: ChangeOperation::Delete,
                collection: collection.to_string(),
                entity_id: id.raw(),
                entity_kind: "kv".into(),
                entity_bytes: None,
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            self.capture_publication(&mut record);

            if let Err(err) = self.persist_logical_outbox(vec![record], 0, actions) {
                let mut restored = restore_entity;
                if let Some(epoch) = epoch {
                    restored.set_branch_xmax(epoch, previous_xmax);
                } else {
                    restored.set_xmax(previous_xmax);
                }
                let _ = manager.update(restored);
                return Err(err);
            }
            store.context_index().remove_entity(id);
        }

        self.invalidate_result_cache_for_table(collection);
        if !self.sends_records_later() {
            self.recover_transactional_replication()
                .map_err(|error| self.stored_but_not_replicated(error))?;
        }
        Ok(())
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
            .filter(|(xid, ..)| !self.snapshot_manager().is_aborted(*xid))
            // Rows that another client has dropped or emptied meanwhile. The
            // replicas have followed that already.
            .filter(|(_, _, rows)| {
                rows.as_ref()
                    .is_none_or(|rows| rows.are_still_there(&store))
            })
            .map(|(xid, record, _)| (xid, record))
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
            self.log_transaction_changes(connection_id);
            for (collection, id, xid, ..) in self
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
                self.note_deleted_tenants(ChangeOperation::Delete, collection, &[*id]);
                let cdc_lsn =
                    self.inner
                        .cdc
                        .emit(ChangeOperation::Delete, collection, id.raw(), "entity");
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

    /// Returns true when an autocommit single-row insert on a Primary server
    /// can fuse its user data row and `RBO1` replication outbox row into ONE
    /// atomic `.rdb` WAL `TxCommitBatch` and ONE coalesced `fdatasync`.
    pub(crate) fn can_fuse_autocommit_primary_insert(&self) -> bool {
        self.primary_replication().is_some()
            && self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
    }

    /// Enqueue a single autocommit Primary `INSERT` row action together with
    /// its `RBO1` `Value::Blob` replication outbox row and O(1) retired-outbox
    /// deletes as ONE atomic `TxCommitBatch`.
    ///
    /// Caller MUST hold `store.vault_publication_lock` continuously from
    /// `UnifiedStore::insert_auto_staged` through this call so no checkpoint
    /// can observe the user row without its matching outbox row.
    pub(crate) fn enqueue_autocommit_primary_outbox_with_actions(
        &self,
        collection: &str,
        entity_id: EntityId,
        entity_kind: &str,
        entity_bytes: Option<Vec<u8>>,
        row_action: Option<StoreWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let cdc_lsn = self.inner.cdc.emit(
            ChangeOperation::Insert,
            collection,
            entity_id.raw(),
            entity_kind,
        );
        self.invalidate_result_cache_for_table(collection);

        let mut record = ChangeRecord {
            term: self.current_replication_term(),
            lsn: cdc_lsn,
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::Insert,
            collection: collection.to_string(),
            entity_id: entity_id.raw(),
            entity_kind: entity_kind.to_string(),
            entity_bytes,
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        self.capture_publication(&mut record);
        self.enqueue_staged_single_primary_record(cdc_lsn, record, row_action.into_iter().collect())
    }

    /// Enqueue an unversioned autocommit Primary keyed write (brand-new KV
    /// insert or atomic `[Delete(previous), Insert(entity_id)]` replacement +
    /// optional metadata) together with its `RBO1` `Value::Blob` replication
    /// outbox row and O(1) retired-outbox deletes as ONE atomic `TxCommitBatch`
    /// (`B-48`).
    ///
    /// Caller MUST hold `store.vault_publication_lock` continuously from
    /// `UnifiedStore::write_keyed_row_staged` through this call so no
    /// checkpoint can observe the staged KV row without its matching outbox row.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn enqueue_autocommit_primary_keyed_outbox_with_actions(
        &self,
        collection: &str,
        entity_id: EntityId,
        entity_kind: &str,
        entity_bytes: Vec<u8>,
        metadata: Option<reddb_wire::replication::ChangeRecordJsonValue>,
        replaced_id: Option<EntityId>,
        staged_actions: Vec<StoreWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let cdc_lsn = self.inner.cdc.emit(
            ChangeOperation::Insert,
            collection,
            entity_id.raw(),
            entity_kind,
        );
        self.invalidate_result_cache_for_table(collection);

        let term = self.current_replication_term();
        let timestamp = crate::utils::now_unix_millis();
        let mut insert_record = ChangeRecord {
            term,
            lsn: cdc_lsn,
            timestamp,
            operation: ChangeOperation::Insert,
            collection: collection.to_string(),
            entity_id: entity_id.raw(),
            entity_kind: entity_kind.to_string(),
            entity_bytes: Some(entity_bytes),
            metadata,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        self.capture_publication(&mut insert_record);

        // One source commit and one replica cursor for the entire keyed
        // replacement. Encode both inner members in compact binary (`RCB1`) so
        // KV overwrites avoid 2x JSON+hex bloat on Primary WAL, wire, and
        // Replica `wal_stage.bin`.
        let record = if let Some(previous) = replaced_id {
            let deletion = ChangeRecord {
                term,
                lsn: cdc_lsn,
                timestamp,
                operation: ChangeOperation::Delete,
                collection: collection.to_string(),
                entity_id: previous.raw(),
                entity_kind: entity_kind.to_string(),
                entity_bytes: None,
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            let mut envelope = ChangeRecord::for_refresh(
                cdc_lsn,
                timestamp,
                "",
                vec![deletion.encode_compact(), insert_record.encode_compact()],
            )
            .with_term(term);
            envelope.operation = ChangeOperation::Transaction;
            envelope.entity_kind = "transaction".into();
            envelope
        } else {
            insert_record
        };

        self.enqueue_staged_single_primary_record(cdc_lsn, record, staged_actions)
    }

    fn enqueue_staged_single_primary_record(
        &self,
        cdc_lsn: u64,
        mut record: ChangeRecord,
        staged_actions: Vec<StoreWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        let _publication = self.inner.logical_publication.lock();

        let first = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
        let last = first
            .checked_add(1)
            .ok_or_else(|| RedDBError::Internal("logical replication LSN exhausted".into()))?;
        record.lsn = last;
        let durable_records = vec![DurableLogicalRecord::from_record(&record)];
        let payload_bytes = encode_outbox_payload_binary(&durable_records);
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
                        ("value".into(), reddb_types::Value::Blob(payload_bytes)),
                        (
                            "cdc_lsn".into(),
                            reddb_types::Value::UnsignedInteger(self.cdc_lsn_to_keep()),
                        ),
                        ("last_lsn".into(), reddb_types::Value::UnsignedInteger(last)),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        outbox.set_xmin(0);
        let outbox_action =
            StoreWalAction::upsert_entity(OUTBOX_COLLECTION, &outbox, None, store.format_version());
        let mut retired_deletes = Vec::new();
        if let Some(primary) = self.primary_replication() {
            let durable_head = primary.durable_projection_lsn();
            let mut tracker = self.inner.outbox_tracker.lock();
            if tracker.seeded {
                while retired_deletes.len() < 64
                    && tracker
                        .unretired
                        .front()
                        .is_some_and(|&(old_lsn, _)| old_lsn <= durable_head)
                {
                    let (_, old_id) = tracker.unretired.pop_front().expect("checked");
                    retired_deletes.push(StoreWalAction::DeleteEntityRecord {
                        collection: OUTBOX_COLLECTION.into(),
                        entity_id: old_id.raw(),
                    });
                }
            } else {
                drop(tracker);
                if let Some(manager) = store.get_collection(OUTBOX_COLLECTION) {
                    let _ = manager.rows(crate::storage::Versions::All).each(
                        &mut |entity: &UnifiedEntity| {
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
                        },
                    );
                }
            }
        }

        store.get_or_create_collection(OUTBOX_COLLECTION);
        store
            .apply_replayed_action(&outbox_action, true)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;

        let mut actions = DeferredStoreWalActions::default();
        for action in staged_actions {
            actions.push(action);
        }
        actions.push(outbox_action);
        for delete_action in &retired_deletes {
            actions.push(delete_action.clone());
        }

        replication_crash_point("before_wal");
        let staged_count = {
            let mut pending = self.inner.pending_outbox_lsns.lock();
            pending.insert(last);
            pending.len()
        };
        let sync_coalesce_target = self.primary_replication().map_or(0u8, |primary| {
            u8::try_from(primary.sync_coalesce_target(staged_count)).unwrap_or(u8::MAX)
        });
        let pending_wal = match store
            .enqueue_deferred_store_wal_actions_with_sync_target(actions, sync_coalesce_target)
        {
            Ok(pending) => pending,
            Err(error) => {
                self.inner.outbox_tracker.lock().invalidate();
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

        match pending_wal {
            Some((wal_pending, wal_actions)) => {
                let wal_coords = wal_pending.paged_wal_coords();
                if let Some(coords) = wal_coords {
                    self.inner
                        .outbox_tracker
                        .lock()
                        .inflight_wal_coords
                        .insert(last, coords);
                }
                Ok(StagedPrimaryOutbox::PendingFsync {
                    wal_pending,
                    wal_actions,
                    outbox: PendingPrimaryOutbox {
                        cdc_lsn,
                        first_lsn: last,
                        last_lsn: last,
                        outbox_id,
                        durable_records,
                        retired_deletes,
                        wal_coords,
                    },
                })
            }
            None => {
                for delete_action in &retired_deletes {
                    let _ = store.apply_replayed_action(delete_action, true);
                }
                {
                    let mut tracker = self.inner.outbox_tracker.lock();
                    if tracker.seeded {
                        tracker.unretired.push_back((last, outbox_id));
                        tracker
                            .ready_to_publish
                            .insert(last, (outbox_id, last, durable_records));
                    }
                }
                self.inner.pending_outbox_lsns.lock().remove(&last);
                self.inner.pending_outbox_cv.notify_all();
                replication_crash_point("after_wal");
                Ok(StagedPrimaryOutbox::AlreadyDurable {
                    cdc_lsn,
                    last_lsn: last,
                })
            }
        }
    }

    /// Enqueue a multi-row autocommit Primary `INSERT` batch (`BulkUpsertEntityRecords`)
    /// together with ONE `RBO1` `Value::Blob` replication outbox row containing
    /// all `N` `RCB1` compact binary `ChangeRecord`s and O(1) retired-outbox
    /// deletes as ONE atomic `TxCommitBatch` (`M-07` Part 6B).
    ///
    /// Caller MUST hold `store.vault_publication_lock` continuously from
    /// `UnifiedStore::bulk_insert_preserialized_staged` through this call so no
    /// checkpoint can observe the `N` user rows without their matching outbox.
    pub(crate) fn enqueue_autocommit_primary_batch_outbox_with_actions(
        &self,
        collection: &str,
        entity_ids: &[EntityId],
        entity_kind: &str,
        entity_bytes_batch: Vec<Vec<u8>>,
        row_action: Option<StoreWalAction>,
    ) -> RedDBResult<(Vec<u64>, StagedPrimaryOutbox)> {
        let count = entity_ids.len();
        if count == 0 || count != entity_bytes_batch.len() {
            return Err(RedDBError::Internal(
                "primary batch outbox entity count mismatch".into(),
            ));
        }
        if count > MAX_PENDING_RECORDS {
            return Err(RedDBError::Internal(format!(
                "transaction exceeds replication buffer limit ({MAX_PENDING_RECORDS} records, {MAX_PENDING_BYTES} bytes)"
            )));
        }

        let term = self.current_replication_term();
        let now_ms = crate::utils::now_unix_millis();
        let mut cdc_lsns = Vec::with_capacity(count);
        for &eid in entity_ids {
            cdc_lsns.push(self.inner.cdc.emit(
                ChangeOperation::Insert,
                collection,
                eid.raw(),
                entity_kind,
            ));
        }
        let last_cdc_lsn = *cdc_lsns.last().expect("non-empty batch");
        self.invalidate_result_cache_for_table(collection);

        // Capture publication metadata once for the whole collection batch.
        let mut pub_probe = ChangeRecord {
            term,
            lsn: 0,
            timestamp: now_ms,
            operation: ChangeOperation::Insert,
            collection: collection.to_string(),
            entity_id: 0,
            entity_kind: entity_kind.to_string(),
            entity_bytes: None,
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        self.capture_publication(&mut pub_probe);
        let shared_publication = pub_probe.publication;

        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        let _publication = self.inner.logical_publication.lock();

        let prev_lsn = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
        let first_lsn = prev_lsn
            .checked_add(1)
            .ok_or_else(|| RedDBError::Internal("logical replication LSN exhausted".into()))?;
        let last_lsn = prev_lsn
            .checked_add(count as u64)
            .ok_or_else(|| RedDBError::Internal("logical replication LSN exhausted".into()))?;

        let mut durable_records = Vec::with_capacity(count);
        let mut total_encoded_bytes = 0usize;
        for (idx, (&eid, bytes)) in entity_ids.iter().zip(entity_bytes_batch).enumerate() {
            let record = ChangeRecord {
                term,
                lsn: first_lsn + idx as u64,
                timestamp: now_ms,
                operation: ChangeOperation::Insert,
                collection: collection.to_string(),
                entity_id: eid.raw(),
                entity_kind: entity_kind.to_string(),
                entity_bytes: Some(bytes),
                metadata: None,
                publication: shared_publication.clone(),
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            let durable = DurableLogicalRecord::from_record(&record);
            total_encoded_bytes = total_encoded_bytes.saturating_add(durable.bytes.len());
            if total_encoded_bytes > MAX_PENDING_BYTES {
                return Err(RedDBError::Internal(format!(
                    "transaction exceeds replication buffer limit ({MAX_PENDING_RECORDS} records, {MAX_PENDING_BYTES} bytes)"
                )));
            }
            durable_records.push(durable);
        }

        let payload_bytes = encode_outbox_payload_binary(&durable_records);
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
                        ("value".into(), reddb_types::Value::Blob(payload_bytes)),
                        (
                            "cdc_lsn".into(),
                            reddb_types::Value::UnsignedInteger(self.cdc_lsn_to_keep()),
                        ),
                        (
                            "last_lsn".into(),
                            reddb_types::Value::UnsignedInteger(last_lsn),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        outbox.set_xmin(0);
        let outbox_action =
            StoreWalAction::upsert_entity(OUTBOX_COLLECTION, &outbox, None, store.format_version());
        let mut retired_deletes = Vec::new();
        if let Some(primary) = self.primary_replication() {
            let durable_head = primary.durable_projection_lsn();
            let mut tracker = self.inner.outbox_tracker.lock();
            if tracker.seeded {
                while retired_deletes.len() < 64
                    && tracker
                        .unretired
                        .front()
                        .is_some_and(|&(old_lsn, _)| old_lsn <= durable_head)
                {
                    let (_, old_id) = tracker.unretired.pop_front().expect("checked");
                    retired_deletes.push(StoreWalAction::DeleteEntityRecord {
                        collection: OUTBOX_COLLECTION.into(),
                        entity_id: old_id.raw(),
                    });
                }
            } else {
                drop(tracker);
                if let Some(manager) = store.get_collection(OUTBOX_COLLECTION) {
                    let _ = manager.rows(crate::storage::Versions::All).each(
                        &mut |entity: &UnifiedEntity| {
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
                        },
                    );
                }
            }
        }

        store.get_or_create_collection(OUTBOX_COLLECTION);
        store
            .apply_replayed_action(&outbox_action, true)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;

        let mut actions = DeferredStoreWalActions::default();
        if let Some(row_action) = row_action {
            actions.push(row_action);
        }
        actions.push(outbox_action);
        for delete_action in &retired_deletes {
            actions.push(delete_action.clone());
        }

        replication_crash_point("before_wal");
        let staged_count = {
            let mut pending = self.inner.pending_outbox_lsns.lock();
            pending.insert(last_lsn);
            pending.len()
        };
        let sync_coalesce_target = self.primary_replication().map_or(0u8, |primary| {
            u8::try_from(primary.sync_coalesce_target(staged_count)).unwrap_or(u8::MAX)
        });
        let pending_wal = match store
            .enqueue_deferred_store_wal_actions_with_sync_target(actions, sync_coalesce_target)
        {
            Ok(pending) => pending,
            Err(error) => {
                self.inner.outbox_tracker.lock().invalidate();
                self.inner.pending_outbox_lsns.lock().remove(&last_lsn);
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
            .store(last_lsn, Ordering::Release);
        COMMIT_RECEIPTS.with(|frames| {
            for (runtime, receipt, _) in frames.borrow_mut().iter_mut() {
                if *runtime == Arc::as_ptr(&self.inner) as usize {
                    *receipt = Some(last_lsn);
                }
            }
        });

        let staged = match pending_wal {
            Some((wal_pending, wal_actions)) => {
                let wal_coords = wal_pending.paged_wal_coords();
                if let Some(coords) = wal_coords {
                    self.inner
                        .outbox_tracker
                        .lock()
                        .inflight_wal_coords
                        .insert(last_lsn, coords);
                }
                StagedPrimaryOutbox::PendingFsync {
                    wal_pending,
                    wal_actions,
                    outbox: PendingPrimaryOutbox {
                        cdc_lsn: last_cdc_lsn,
                        first_lsn,
                        last_lsn,
                        outbox_id,
                        durable_records,
                        retired_deletes,
                        wal_coords,
                    },
                }
            }
            None => {
                for delete_action in &retired_deletes {
                    let _ = store.apply_replayed_action(delete_action, true);
                }
                {
                    let mut tracker = self.inner.outbox_tracker.lock();
                    if tracker.seeded {
                        tracker.unretired.push_back((last_lsn, outbox_id));
                        tracker
                            .ready_to_publish
                            .insert(first_lsn, (outbox_id, last_lsn, durable_records));
                    }
                }
                self.inner.pending_outbox_lsns.lock().remove(&last_lsn);
                self.inner.pending_outbox_cv.notify_all();
                replication_crash_point("after_wal");
                StagedPrimaryOutbox::AlreadyDurable {
                    cdc_lsn: last_cdc_lsn,
                    last_lsn,
                }
            }
        };
        Ok((cdc_lsns, staged))
    }

    /// Complete or roll back a fused Primary outbox after the caller has
    /// released all collection/stripe locks and awaited the single coalesced
    /// `.rdb` WAL `fdatasync`.
    pub(crate) fn finalize_staged_primary_outbox(
        &self,
        outbox: PendingPrimaryOutbox,
        fsync_result: Result<(), crate::storage::unified::store::StoreError>,
    ) -> RedDBResult<u64> {
        let store = self.inner.db.snapshot().store();
        if let Err(error) = fsync_result {
            self.inner.outbox_tracker.lock().invalidate();
            {
                let _storage = store.vault_publication_lock.lock();
                let _ = store.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: OUTBOX_COLLECTION.into(),
                        entity_id: outbox.outbox_id.raw(),
                    },
                    true,
                );
            }
            self.inner
                .pending_outbox_lsns
                .lock()
                .remove(&outbox.last_lsn);
            self.inner.pending_outbox_cv.notify_all();
            // A later writer may have left its durable record to this one.
            let _ = self.publish_ready_outboxes_fast();
            return Err(RedDBError::Internal(error.to_string()));
        }
        if !outbox.retired_deletes.is_empty() {
            let _storage = store.vault_publication_lock.lock();
            for delete_action in &outbox.retired_deletes {
                let _ = store.apply_replayed_action(delete_action, true);
            }
        }
        {
            let mut tracker = self.inner.outbox_tracker.lock();
            tracker.inflight_wal_coords.remove(&outbox.last_lsn);
            if tracker.seeded {
                tracker
                    .unretired
                    .push_back((outbox.last_lsn, outbox.outbox_id));
                tracker.ready_to_publish.insert(
                    outbox.first_lsn,
                    (outbox.outbox_id, outbox.last_lsn, outbox.durable_records),
                );
            }
        }
        self.inner
            .pending_outbox_lsns
            .lock()
            .remove(&outbox.last_lsn);
        self.inner.pending_outbox_cv.notify_all();
        replication_crash_point("after_wal");
        if self.sends_records_later() {
            return Ok(outbox.cdc_lsn);
        }
        if let Some((lane_id, wal_generation, _)) = outbox.wal_coords {
            if let Some(durable_wal_lsn) = store.paged_wal_durable_lsn(lane_id, wal_generation) {
                self.wait_for_same_wave_siblings(lane_id, wal_generation, durable_wal_lsn);
            }
        }
        self.publish_staged_primary_outbox_already_durable(outbox.last_lsn)?;
        Ok(outbox.cdc_lsn)
    }

    /// Briefly wait (up to 100 µs, waking immediately on `pending_outbox_cv`)
    /// for sibling writers whose `.rdb` WAL records ALREADY became durable in
    /// the SAME coalesced `fdatasync` wave (`target_lsn <= durable_wal_lsn`) to
    /// move into `ready_to_publish`, so all siblings from one Primary fsync
    /// publish as ONE atomic `wal_buffer` batch -> ONE `StreamWalBidi` frame
    /// (`B-39`). Adds 0 ns when no same-wave sibling is pending (e.g. 1w serial).
    fn wait_for_same_wave_siblings(
        &self,
        lane_id: usize,
        wal_generation: u64,
        durable_wal_lsn: u64,
    ) {
        let same_wave_lsns: Vec<u64> = {
            let tracker = self.inner.outbox_tracker.lock();
            if tracker.inflight_wal_coords.is_empty() {
                return;
            }
            tracker
                .inflight_wal_coords
                .iter()
                .filter_map(|(&lsn, &(l, g, target))| {
                    (l == lane_id && g == wal_generation && target <= durable_wal_lsn)
                        .then_some(lsn)
                })
                .collect()
        };
        if same_wave_lsns.is_empty() {
            return;
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_micros(100);
        let mut guard = self.inner.pending_outbox_lsns.lock();
        while same_wave_lsns.iter().any(|lsn| guard.contains(lsn)) {
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            #[cfg(windows)]
            {
                drop(guard);
                std::thread::yield_now();
                guard = self.inner.pending_outbox_lsns.lock();
            }
            #[cfg(not(windows))]
            {
                let _ = self
                    .inner
                    .pending_outbox_cv
                    .wait_until(&mut guard, deadline);
            }
        }
    }

    /// The error for a write that is stored here, but could not be written to
    /// the replication log. The cause can name files, so only the server's log
    /// gets it. A later write or a restart completes the replication log.
    pub(super) fn stored_but_not_replicated(&self, cause: impl std::fmt::Display) -> RedDBError {
        let lsn = COMMIT_RECEIPTS
            .with(|frames| frames.borrow().last().and_then(|(_, lsn, _)| *lsn))
            .unwrap_or_else(|| self.inner.logical_allocated_lsn.load(Ordering::Acquire));
        Self::stored_but_not_replicated_at(lsn, cause)
    }

    pub(super) fn stored_but_not_replicated_at(
        lsn: u64,
        cause: impl std::fmt::Display,
    ) -> RedDBError {
        tracing::error!(
            target: "reddb::replication",
            lsn,
            error = %cause,
            "a stored write could not be written to the replication log"
        );
        RedDBError::CommitUncertain {
            lsn,
            detail: "the replication log could not be written; see the server log".into(),
        }
    }

    pub(crate) fn publish_staged_primary_outbox_already_durable(
        &self,
        target_lsn: u64,
    ) -> RedDBResult<()> {
        if self.sends_records_later() {
            return Ok(());
        }
        self.wait_for_prior_outboxes_durable(target_lsn);
        self.publish_ready_outboxes_fast()
            .map_err(|error| self.stored_but_not_replicated(error))
    }

    /// Abort a staged Primary outbox before fsync (e.g., if secondary-index
    /// update fails after WAL enqueue), cleaning up `outbox_tracker` and
    /// `pending_outbox_lsns`.
    pub(crate) fn abort_staged_primary_outbox(&self, staged: StagedPrimaryOutbox, reason: &str) {
        if let StagedPrimaryOutbox::PendingFsync { outbox, .. } = staged {
            let _ = self.finalize_staged_primary_outbox(
                outbox,
                Err(crate::storage::unified::store::StoreError::Io(
                    std::io::Error::other(reason.to_string()),
                )),
            );
        }
    }

    /// Await the single coalesced `.rdb` WAL `fdatasync` for a staged Primary
    /// outbox (after all collection/publication locks are dropped), invoking
    /// `on_fsync_err` before returning if disk durability fails.
    pub(crate) fn complete_staged_primary_outbox_with_rollback(
        &self,
        staged: StagedPrimaryOutbox,
        on_fsync_err: impl FnOnce(),
    ) -> RedDBResult<()> {
        match staged {
            StagedPrimaryOutbox::PendingFsync {
                mut wal_pending,
                wal_actions,
                outbox,
            } => {
                let store = self.inner.db.snapshot().store();
                let fsync_res = store.complete_grouped_actions_with_resident(
                    &mut wal_pending,
                    &wal_actions,
                    true,
                );
                drop(wal_pending);
                if fsync_res.is_err() {
                    on_fsync_err();
                }
                self.finalize_staged_primary_outbox(outbox, fsync_res)?;
                Ok(())
            }
            StagedPrimaryOutbox::AlreadyDurable { last_lsn, .. } => {
                self.publish_staged_primary_outbox_already_durable(last_lsn)
            }
        }
    }

    /// Returns `true` when at least one Primary writer has staged a logical
    /// outbox LSN in `.rdb` WAL and is completing its coalesced fsync /
    /// publication handoff. Used by `StreamWalBidi` to coalesce concurrent
    /// writers from the same `.rdb` fsync wave into a single gRPC frame
    /// without adding any delay for lone single-thread writers.
    pub(crate) fn has_inflight_primary_outboxes(&self) -> bool {
        !self.inner.pending_outbox_lsns.lock().is_empty()
    }

    fn wait_for_prior_outboxes_durable(&self, target_lsn: u64) {
        if target_lsn == 0 {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let mut guard = self.inner.pending_outbox_lsns.lock();
        while guard.first().is_some_and(|&min| min <= target_lsn) {
            // The earlier writer can need this fence to finish, so its holder
            // must not wait. That writer then publishes both records in order.
            if store.vault_publication_lock.is_owned_by_current_thread() {
                return;
            }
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
        records: Vec<ChangeRecord>,
        outbox_xid: u64,
        actions: DeferredStoreWalActions,
    ) -> RedDBResult<u64> {
        let logged = self.log_rows_and_records(actions, records, outbox_xid)?;
        self.finish_logged_records(logged)
    }

    /// Changes rows on a primary, outside a transaction, and logs them in one
    /// batch with their records for the replicas: a crash keeps both or neither.
    ///
    /// `change` changes the rows in memory. If it fails, it must leave nothing
    /// behind. `records` makes the records from the changed rows. No checkpoint
    /// sees the rows without their records. The wait for the disk comes after
    /// the store lock, so other writers share it. `xid` is the transaction of
    /// the rows, or 0 if they need none. `outer` is a hold of the store lock
    /// that the caller has already: it ends together with the one in here.
    ///
    /// Returns what `change` did, and the position of the last record once it
    /// is on disk. If that is an error, the rows are changed in memory only,
    /// and the caller has to take them back.
    pub(super) fn change_rows_with_records<T>(
        &self,
        xid: u64,
        outer: Option<PublicationFenceGuard<'_>>,
        change: impl FnOnce() -> RedDBResult<T>,
        records: impl FnOnce(&T) -> RedDBResult<Vec<ChangeRecord>>,
    ) -> RedDBResult<(T, RedDBResult<u64>)> {
        let store = self.inner.db.snapshot().store();
        let storage = store.vault_publication_lock.lock();
        let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
        let changed = change();
        let actions = capture.finish();
        let changed = changed?;
        let logged = records(&changed)
            .and_then(|records| self.log_rows_and_records(actions, records, 0))
            .inspect(|_| {
                if xid != 0 {
                    self.snapshot_manager().note_logged(xid);
                }
            });
        drop(storage);
        drop(outer);
        let last_lsn = logged.and_then(|logged| self.finish_logged_records(logged));
        Ok((changed, last_lsn))
    }

    /// Puts rows (`actions`) and their records for the replicas into the log
    /// as one batch, so a crash keeps both or neither. The rows must have been
    /// staged under the same hold of `vault_publication_lock`.
    ///
    /// The batch need not be on disk when this returns. Call
    /// [`Self::finish_logged_records`] without the lock to wait for it.
    pub(super) fn log_rows_and_records(
        &self,
        mut actions: DeferredStoreWalActions,
        mut records: Vec<ChangeRecord>,
        outbox_xid: u64,
    ) -> RedDBResult<LoggedRecords> {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        let gone = actions.leave_out_rows_that_are_gone(&store);
        records.retain(|record| !changes_rows(record) || !gone.contains(&record.collection));
        forget_outdated_rows(&store, &mut records)?;
        if records.is_empty() {
            store
                .append_deferred_store_wal_actions(actions)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            return Ok(LoggedRecords::default());
        }
        let _publication = self.inner.logical_publication.lock();
        let first = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
        if outbox_xid != 0 {
            if records.len() > MAX_PENDING_RECORDS
                || records
                    .iter()
                    .map(|record| record.encode_compact().len())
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
        let durable_records: Vec<DurableLogicalRecord> = records
            .iter()
            .map(DurableLogicalRecord::from_record)
            .collect();
        if outbox_xid != 0
            && durable_records.iter().any(|record| {
                record.bytes.len().saturating_mul(2).saturating_add(96)
                    > crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024)
            })
        {
            return Err(RedDBError::InvalidOperation(
                "transaction exceeds replication transport limit; ROLLBACK is required".into(),
            ));
        }
        let last = durable_records.last().expect("nonempty outbox").lsn;
        let cdc_lsn = self.cdc_lsn_to_keep();
        let outboxes: Vec<LoggedOutbox> = split_outbox(durable_records)
            .into_iter()
            .map(|records| LoggedOutbox {
                id: store.next_entity_id(),
                first_lsn: records.first().expect("nonempty outbox").lsn,
                last_lsn: records.last().expect("nonempty outbox").lsn,
                records,
            })
            .collect();
        let mut retired_deletes = Vec::new();
        if let Some(primary) = self.primary_replication() {
            let durable_head = primary.durable_projection_lsn();
            let mut tracker = self.inner.outbox_tracker.lock();
            if tracker.seeded {
                // O(1) amortized retirement from the in-memory ordered queue
                // instead of scanning all of `red.storage.metadata` under
                // both global locks on every primary commit.
                while retired_deletes.len() < 64
                    && tracker
                        .unretired
                        .front()
                        .is_some_and(|&(old_lsn, _)| old_lsn <= durable_head)
                {
                    let (_, old_id) = tracker.unretired.pop_front().expect("checked");
                    retired_deletes.push(StoreWalAction::DeleteEntityRecord {
                        collection: OUTBOX_COLLECTION.into(),
                        entity_id: old_id.raw(),
                    });
                }
            } else {
                drop(tracker);
                if let Some(manager) = store.get_collection(OUTBOX_COLLECTION) {
                    let _ = manager.rows(crate::storage::Versions::All).each(
                        &mut |entity: &UnifiedEntity| {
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
                        },
                    );
                }
            }
        }
        store.get_or_create_collection(OUTBOX_COLLECTION);
        for outbox in &outboxes {
            let action = StoreWalAction::upsert_entity(
                OUTBOX_COLLECTION,
                &outbox.row(outbox_xid, cdc_lsn),
                None,
                store.format_version(),
            );
            store
                .apply_replayed_action(&action, true)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            actions.push(action);
        }
        for delete_action in &retired_deletes {
            actions.push(delete_action.clone());
        }
        replication_crash_point("before_wal");
        let staged_count = {
            let mut pending = self.inner.pending_outbox_lsns.lock();
            let others = pending.len();
            pending.extend(outboxes.iter().map(|outbox| outbox.last_lsn));
            others + 1
        };
        let sync_coalesce_target = self.primary_replication().map_or(0u8, |primary| {
            u8::try_from(primary.sync_coalesce_target(staged_count)).unwrap_or(u8::MAX)
        });
        let pending_wal = match store
            .enqueue_deferred_store_wal_actions_with_sync_target(actions, sync_coalesce_target)
        {
            Ok(pending) => pending,
            Err(error) => {
                self.inner.outbox_tracker.lock().invalidate();
                self.forget_pending_outboxes(outboxes.iter().map(|outbox| outbox.last_lsn));
                for outbox in &outboxes {
                    store
                        .apply_replayed_action(&outbox.removal(), true)
                        .map_err(|undo| RedDBError::Internal(undo.to_string()))?;
                }
                return Err(RedDBError::Internal(error.to_string()));
            }
        };
        self.inner
            .logical_allocated_lsn
            .store(last, Ordering::Release);
        self.note_commit_receipt(last);
        let mut logged = LoggedRecords {
            last_lsn: last,
            outboxes,
            retired_deletes,
            pending_wal,
        };
        if logged.pending_wal.is_none() {
            for delete_action in &logged.retired_deletes {
                let _ = store.apply_replayed_action(delete_action, true);
            }
            self.note_durable_records(&mut logged);
        }
        Ok(logged)
    }

    /// The running statement of this thread has its last record at `last`.
    pub(super) fn note_commit_receipt(&self, last: u64) {
        COMMIT_RECEIPTS.with(|frames| {
            for (runtime, receipt, _) in frames.borrow_mut().iter_mut() {
                if *runtime == Arc::as_ptr(&self.inner) as usize {
                    *receipt = Some(last);
                }
            }
        });
    }

    /// Waits until the batch is on disk and returns the position of its last
    /// record, or 0 if it had none. After an error nothing of it is kept, and
    /// the caller has to take back its rows.
    pub(super) fn finish_logged_records(&self, mut logged: LoggedRecords) -> RedDBResult<u64> {
        let last = logged.last_lsn;
        if last == 0 {
            return Ok(0);
        }
        if let Some((mut pending, fallback_actions)) = logged.pending_wal.take() {
            let store = self.inner.db.snapshot().store();
            let flush_res = store.complete_grouped_actions(&mut pending, &fallback_actions);
            if let Err(error) = flush_res {
                self.inner.outbox_tracker.lock().invalidate();
                let _storage = store.vault_publication_lock.lock();
                for outbox in &logged.outboxes {
                    let _ = store.apply_replayed_action(&outbox.removal(), true);
                }
                self.forget_pending_outboxes(logged.outboxes.iter().map(|outbox| outbox.last_lsn));
                // A later writer may have left its durable record to this one.
                let _ = self.publish_ready_outboxes_fast();
                return Err(RedDBError::Internal(error.to_string()));
            }
            if !logged.retired_deletes.is_empty() {
                let _storage = store.vault_publication_lock.lock();
                for delete_action in &logged.retired_deletes {
                    let _ = store.apply_replayed_action(delete_action, true);
                }
            }
            self.note_durable_records(&mut logged);
        }
        replication_crash_point("after_wal");
        Ok(last)
    }

    /// The records are on disk: they may go to the replicas in their order.
    fn note_durable_records(&self, logged: &mut LoggedRecords) {
        let outboxes = std::mem::take(&mut logged.outboxes);
        let written: Vec<u64> = outboxes.iter().map(|outbox| outbox.last_lsn).collect();
        {
            let mut tracker = self.inner.outbox_tracker.lock();
            if tracker.seeded {
                for outbox in outboxes {
                    tracker.unretired.push_back((outbox.last_lsn, outbox.id));
                    tracker.ready_to_publish.insert(
                        outbox.first_lsn,
                        (outbox.id, outbox.last_lsn, outbox.records),
                    );
                }
            }
        }
        self.forget_pending_outboxes(written);
    }

    fn forget_pending_outboxes(&self, last_lsns: impl IntoIterator<Item = u64>) {
        let mut pending = self.inner.pending_outbox_lsns.lock();
        for lsn in last_lsns {
            pending.remove(&lsn);
        }
        drop(pending);
        self.inner.pending_outbox_cv.notify_all();
    }

    /// Sends records that are on disk to the replicas, after all earlier ones.
    pub(super) fn send_logged_records(&self, last_lsn: u64) -> RedDBResult<()> {
        if last_lsn == 0 {
            return Ok(());
        }
        self.wait_for_prior_outboxes_durable(last_lsn);
        self.publish_ready_outboxes_fast()
            .map_err(|error| self.stored_but_not_replicated(error))
    }

    /// The position of the change events that a restart has to continue from.
    /// It counts the changes that are being logged and are announced later, so
    /// a restart never gives a number twice.
    fn cdc_lsn_to_keep(&self) -> u64 {
        // In this order: a change that is announced in between counts twice,
        // which only leaves out a number.
        let announced_later = self.inner.changes_to_announce.load(Ordering::Acquire);
        self.inner.cdc.current_lsn().saturating_add(announced_later)
    }

    /// The records of an autocommit statement on a primary that changes up to
    /// `changes` rows and logs the records together with them. `None` if this
    /// server sends no records, or if a transaction sends them.
    pub(crate) fn statement_records(&self, changes: usize) -> Option<StatementRecords<'_>> {
        if self.primary_replication().is_none() || self.current_xid().is_some() {
            return None;
        }
        let changes = changes as u64;
        self.inner
            .changes_to_announce
            .fetch_add(changes, Ordering::AcqRel);
        Some(StatementRecords {
            runtime: self,
            changes,
            last_lsn: 0,
        })
    }

    pub(super) fn persist_logical_outbox(
        &self,
        mut records: Vec<ChangeRecord>,
        outbox_xid: u64,
        mut actions: DeferredStoreWalActions,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        forget_outdated_rows(&store, &mut records)?;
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
        let durable_records: Vec<DurableLogicalRecord> = records
            .iter()
            .map(DurableLogicalRecord::from_record)
            .collect();
        if outbox_xid != 0
            && durable_records.iter().any(|record| {
                record.bytes.len().saturating_mul(2).saturating_add(96)
                    > crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024)
            })
        {
            return Err(RedDBError::InvalidOperation(
                "transaction exceeds replication transport limit; ROLLBACK is required".into(),
            ));
        }
        let last = durable_records.last().expect("nonempty outbox").lsn;
        let payload_bytes = encode_outbox_payload_binary(&durable_records);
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
                        ("value".into(), reddb_types::Value::Blob(payload_bytes)),
                        (
                            "cdc_lsn".into(),
                            reddb_types::Value::UnsignedInteger(self.cdc_lsn_to_keep()),
                        ),
                        ("last_lsn".into(), reddb_types::Value::UnsignedInteger(last)),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        // Non-grouped transactions/DDL always re-scan authoritatively via
        // `recover_transactional_replication`, so invalidate the fast tracker.
        self.inner.outbox_tracker.lock().invalidate();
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
                let _ = manager.rows(crate::storage::Versions::All).each(
                    &mut |entity: &UnifiedEntity| {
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
                    },
                );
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
        self.note_commit_receipt(last);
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

    pub(super) fn publish_access_records(&self, records: Vec<ChangeRecord>) -> RedDBResult<()> {
        let envelopes = records.iter().map(Self::catalog_envelope);
        let envelopes = envelopes.collect::<RedDBResult<Vec<_>>>()?;
        self.persist_logical_outbox(envelopes, 0, DeferredStoreWalActions::default())?;
        self.recover_transactional_replication()
    }

    /// A catalog record travels alone in a transaction envelope.
    pub(super) fn catalog_envelope(record: &ChangeRecord) -> RedDBResult<ChangeRecord> {
        let member = record.encode_compact();
        if member.len() > crate::transport::max_replicated_entity_bytes() {
            return Err(RedDBError::InvalidOperation(format!(
                "{} exceeds replication size limit",
                record.operation.as_wire_str()
            )));
        }
        let mut envelope =
            ChangeRecord::for_transaction(0, record.timestamp, Vec::new()).with_term(record.term);
        envelope.refresh_records = Some(vec![member]);
        envelope.metadata = Some(record.operation.as_wire_str().into());
        Ok(envelope)
    }

    /// Add a change that is only stored while its transaction commits.
    pub(super) fn stage_commit_record(
        &self,
        connection_id: u64,
        xid: u64,
        record: ChangeRecord,
    ) -> RedDBResult<()> {
        let mut pending = self.inner.pending_logical_records.lock();
        let entry = pending.entry(connection_id).or_default();
        entry.push(xid, record, None)
    }

    /// The rows that `record` changes, as they are now.
    fn rows_of(&self, record: &ChangeRecord) -> Option<TheseRows> {
        changes_rows(record)
            .then(|| TheseRows::now(&self.inner.db.snapshot().store(), &record.collection))
            .flatten()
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

    /// Fast-path steady-state primary publication: drains already-encoded
    /// `DurableLogicalRecord` batches from `outbox_tracker.ready_to_publish`
    /// under `logical_sending` WITHOUT acquiring `vault_publication_lock` or
    /// `logical_publication`, so that other writers can log their rows
    /// meanwhile, WITHOUT scanning `red.storage.metadata`, and WITHOUT re-decoding JSON.
    ///
    /// Falls back transparently to full [`Self::recover_transactional_replication`]
    /// on boot reconciliation, unseeded tracker state, catalog DDL, or any error.
    fn publish_ready_outboxes_fast(&self) -> RedDBResult<()> {
        let Some(primary) = self.primary_replication() else {
            return Ok(());
        };
        if primary.needs_boot_projection_reconcile() {
            return self.recover_transactional_replication();
        }
        // A record that is logged now has a later position than all that are
        // ready, so the order stays right without `logical_publication`.
        let sending = self.inner.logical_sending.lock();
        let published_head = primary.current_logical_lsn();
        let ready: Vec<(EntityId, u64, Vec<DurableLogicalRecord>)> = {
            let mut tracker = self.inner.outbox_tracker.lock();
            if !tracker.seeded {
                drop(tracker);
                drop(sending);
                return self.recover_transactional_replication();
            }
            let min_inflight = self
                .inner
                .pending_outbox_lsns
                .lock()
                .first()
                .copied()
                .unwrap_or(u64::MAX);
            let mut drained = Vec::new();
            while let Some((&first_lsn, (_, last_lsn, records))) =
                tracker.ready_to_publish.first_key_value()
            {
                if *last_lsn >= min_inflight {
                    break;
                }
                if records
                    .iter()
                    .any(|record| record.catalog_transaction.is_some())
                {
                    tracker.invalidate();
                    drop(tracker);
                    drop(sending);
                    return self.recover_transactional_replication();
                }
                let entry = tracker
                    .ready_to_publish
                    .remove(&first_lsn)
                    .expect("checked");
                // A scan that met a later unfinished write has published this
                // entry and left it here. The segment refuses a second copy.
                if entry.1 > published_head {
                    drained.push(entry);
                }
            }
            drained
        };
        if ready.is_empty() {
            return Ok(());
        }
        let published_batches = ready.len();
        let mut ready_iter = ready.into_iter();
        loop {
            let mut group: Vec<_> = ready_iter
                .by_ref()
                .take(reddb_file::PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT)
                .collect();
            if group.is_empty() {
                break;
            }
            if let Err(err) = self.publish_transaction_outbox(
                group
                    .iter_mut()
                    .flat_map(|(_, _, records)| records.drain(..)),
                false,
            ) {
                self.inner.outbox_tracker.lock().invalidate();
                return Err(err);
            }
        }
        primary.note_primary_wave_outcome(published_batches);
        Ok(())
    }

    pub(crate) fn recover_transactional_replication(&self) -> RedDBResult<()> {
        let Some(primary) = self.primary_replication() else {
            return Ok(());
        };
        let store = self.inner.db.snapshot().store();
        let storage = store.vault_publication_lock.lock();
        let publication = self.inner.logical_publication.lock();
        let sending = self.inner.logical_sending.lock();
        let boot_reconcile = primary.needs_boot_projection_reconcile();
        if boot_reconcile {
            primary.begin_projection_repair();
        }
        let Some(manager) = store.get_collection(OUTBOX_COLLECTION) else {
            if boot_reconcile {
                primary.mark_boot_projection_reconciled();
            }
            let mut tracker = self.inner.outbox_tracker.lock();
            tracker.ready_to_publish.clear();
            tracker.unretired.clear();
            tracker.seeded = true;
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
        let mut live_unretired: Vec<(u64, EntityId)> = Vec::new();
        manager
            .rows(crate::storage::Versions::All)
            .each(&mut |entity: &UnifiedEntity| {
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
                            if !self.snapshot_manager().is_active(entity.xmin) {
                                live_unretired.push((lsn, entity.id));
                            }
                            // Already published into primary WAL & spool; skip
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
            live_unretired.sort_unstable_by_key(|&(lsn, id)| (lsn, id.raw()));
            let mut tracker = self.inner.outbox_tracker.lock();
            tracker.ready_to_publish.clear();
            tracker.unretired = live_unretired.into();
            tracker.seeded = true;
            return Ok(());
        }
        let mut decoded = Vec::with_capacity(batches.len());
        for (id, xid, value, cdc_lsn) in batches {
            self.inner.cdc.set_current_lsn(cdc_lsn);
            let records =
                decode_outbox_payload_value(value.as_ref()).map_err(RedDBError::Internal)?;
            if let Some(last) = records.last() {
                self.inner
                    .logical_allocated_lsn
                    .fetch_max(last.lsn, Ordering::AcqRel);
            }
            decoded.push((id, xid, records));
        }
        decoded.sort_by_key(|(_, _, records)| records.first().map(|record| record.lsn));
        let decoded_len = decoded.len();
        let ready: Vec<_> = decoded
            .into_iter()
            .take_while(|(_, xid, records)| {
                !self.snapshot_manager().is_active(*xid)
                    && records
                        .last()
                        .is_none_or(|record| record.lsn < min_inflight)
            })
            .collect();
        let all_drained = ready.len() == decoded_len;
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
        let retired_now = to_retire.len() >= 64;
        if all_drained && !retired_now {
            live_unretired.sort_unstable_by_key(|&(lsn, id)| (lsn, id.raw()));
            let mut tracker = self.inner.outbox_tracker.lock();
            tracker.ready_to_publish.clear();
            tracker.unretired = live_unretired.into();
            tracker.seeded = true;
        }
        drop(sending);
        drop(publication);
        // Normal commits retire already-published outbox rows for free inside
        // the next `persist_logical_outbox` WAL batch; only pay an explicit
        // cleanup WAL append here when recovering a large backlog.
        if retired_now {
            primary
                .sync_durable_projections()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            if primary.needs_boot_projection_reconcile() {
                // Some of these records are missing in the files.
                self.inner.outbox_tracker.lock().invalidate();
                return Ok(());
            }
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
            self.inner.outbox_tracker.lock().invalidate();
        }
        Ok(())
    }
}

fn changes_rows(record: &ChangeRecord) -> bool {
    matches!(
        record.operation,
        ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
    )
}

/// Rows can still wait to be sent when their collection is dropped, or when the
/// view they belong to gets another definition, for example in an open
/// transaction. Sent after that, they would bring back the collection or the
/// old rows on the replicas. The caller holds the publication lock.
pub(super) fn forget_outdated_rows(
    store: &UnifiedStore,
    records: &mut Vec<ChangeRecord>,
) -> RedDBResult<()> {
    use super::continuous_materialized_view::{load, of_refresh};
    let is_current = |record: &ChangeRecord| -> RedDBResult<bool> {
        if !matches!(
            record.operation,
            ChangeOperation::Insert
                | ChangeOperation::Update
                | ChangeOperation::Delete
                | ChangeOperation::Refresh
        ) {
            return Ok(true);
        }
        if store.get_collection(&record.collection).is_none() {
            return Ok(false);
        }
        if record.operation != ChangeOperation::Refresh {
            return Ok(true);
        }
        let view = of_refresh(record)?;
        Ok(view.is_none() || view == load(store, &record.collection)?)
    };
    let mut result = Ok(());
    records.retain(|record| {
        is_current(record).unwrap_or_else(|error| {
            result = Err(error);
            false
        })
    });
    result
}

fn replication_crash_point(point: &str) {
    #[cfg(debug_assertions)]
    if std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_AT")
        .ok()
        .as_deref()
        == Some(point)
    {
        // Stop as a kill does. `exit` runs the destructors of this thread, and
        // they take back a statement that is not finished.
        #[cfg(unix)]
        unsafe {
            libc::_exit(173)
        };
        #[cfg(windows)]
        unsafe {
            use windows_sys::Win32::System::Threading::{GetCurrentProcess, TerminateProcess};
            TerminateProcess(GetCurrentProcess(), 173);
        }
        #[cfg(not(unix))]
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
    fn writers_log_their_rows_while_records_are_sent() {
        let directory = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("data.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap();
        // UPDATEs of one table without a key wait for each other.
        for table in 0..3 {
            rt.execute_query(&format!("CREATE TABLE items{table} (n INTEGER)"))
                .unwrap();
            rt.execute_query(&format!("INSERT INTO items{table} (n) VALUES (0)"))
                .unwrap();
        }
        let primary = rt.primary_replication().unwrap();
        let store = rt.db().store();
        let logged = || rt.inner.logical_allocated_lsn.load(Ordering::Acquire);
        let (first, sent) = (logged(), primary.current_logical_lsn());
        std::thread::scope(|scope| {
            // As if another thread was writing records into the log for the
            // replicas.
            let sending = rt.inner.logical_sending.lock();
            let writers: Vec<_> = (0..3)
                .map(|table| {
                    let rt = &rt;
                    scope.spawn(move || {
                        rt.execute_query(&format!("UPDATE items{table} SET n = 1"))
                            .unwrap();
                    })
                })
                .collect();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            while logged() < first + 3 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            let (all, still) = (logged(), primary.current_logical_lsn());
            let free = store
                .vault_publication_lock
                .try_lock_for(std::time::Duration::from_secs(20))
                .is_some();
            let waiting = writers.iter().all(|writer| !writer.is_finished());
            drop(sending);
            assert_eq!(all, first + 3, "every writer logs its row and its record");
            assert_eq!(still, sent, "nothing was sent meanwhile");
            assert!(
                free,
                "a waiting writer must not hold the lock of the others"
            );
            assert!(waiting, "no writer answers before its record was sent");
        });
        assert_eq!(primary.current_logical_lsn(), first + 3);
        let positions: Vec<u64> = primary
            .wal_buffer
            .read_since(first, usize::MAX)
            .into_iter()
            .map(|(lsn, _)| lsn)
            .collect();
        assert_eq!(positions, [first + 1, first + 2, first + 3]);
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
        // Drain the ordered background projection worker before inspecting the
        // on-disk `LogicalWalSpool` file directly.
        primary.sync_durable_projections().unwrap();
        let spool = primary.logical_wal_spool.as_ref().unwrap();
        let records = spool.read_since(base_lsn, 200).unwrap();
        assert_eq!(records.len(), 80);
        for (idx, (lsn, _)) in records.iter().enumerate() {
            assert_eq!(*lsn, base_lsn + idx as u64 + 1);
        }
    }

    fn b406_open_primary(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaProductionHa
                        .selection(),
                )
                .unwrap()
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap()
    }

    fn b406_published(rt: &RedDBRuntime, since: u64) -> Vec<u64> {
        let primary = rt.primary_replication().unwrap();
        primary.sync_durable_projections().unwrap();
        let spool = primary.logical_wal_spool.as_ref().unwrap();
        let records = spool.read_since(since, 10).unwrap();
        records.iter().map(|(lsn, _)| *lsn).collect()
    }

    fn b406_copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                b406_copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    /// B-406: the holder of the publication fence waited for an earlier
    /// record, whose writer needed that fence to finish it.
    #[test]
    fn a_fence_holder_leaves_its_record_to_the_earlier_writer() {
        for earlier_fails in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let files = directory.path().join("primary");
            std::fs::create_dir(&files).unwrap();
            let rt = b406_open_primary(&files.join("fence.rdb"));
            rt.execute_query("CREATE TABLE items (id INTEGER)").unwrap();
            let primary = rt.primary_replication().unwrap();
            let store = rt.db().store();
            let base = primary.current_logical_lsn();

            let earlier = rt
                .enqueue_autocommit_primary_outbox_with_actions(
                    "items",
                    store.next_entity_id(),
                    "table",
                    None,
                    None,
                )
                .unwrap();
            assert!(matches!(earlier, StagedPrimaryOutbox::PendingFsync { .. }));
            let (done, finished) = std::sync::mpsc::channel();
            let later = rt.clone();
            std::thread::spawn(move || {
                let store = later.db().store();
                let _fence = store.vault_publication_lock.lock();
                let id = store.next_entity_id().raw();
                done.send(later.with_commit_lsn(|| {
                    later.cdc_emit(ChangeOperation::Delete, "items", id, "table")
                }))
            });
            let (written, wait_for) = finished
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("the fence holder waits for the earlier record");
            written.unwrap();
            assert_eq!(primary.current_logical_lsn(), base, "published too early");
            assert_eq!(wait_for, base + 2, "a replica must have the own record");

            // The process dies now: both records are on disk, without a gap.
            let crashed = directory.path().join("crashed");
            b406_copy(&files, &crashed);
            let restarted = b406_open_primary(&crashed.join("fence.rdb"));
            assert_eq!(b406_published(&restarted, base)[..2], [base + 1, base + 2]);
            // A start only adds the definition of the vault.
            let primary = restarted.primary_replication().unwrap();
            let spool = primary.logical_wal_spool.as_ref().unwrap();
            for (_, record) in spool.read_since(base + 2, 10).unwrap() {
                let envelope = ChangeRecord::decode(&record).unwrap();
                let members = envelope.refresh_records.unwrap();
                assert_eq!(members.len(), 1);
                let record = ChangeRecord::decode(&members[0]).unwrap();
                let added = (record.operation, record.collection.as_str());
                assert_eq!(added, (ChangeOperation::AccessRules, "red.vault"));
            }

            if earlier_fails {
                rt.abort_staged_primary_outbox(earlier, "injected");
            } else {
                rt.complete_staged_primary_outbox_with_rollback(earlier, || {})
                    .unwrap();
            }
            let published = b406_published(&rt, base);
            assert_eq!(published.last(), Some(&(base + 2)));
            assert_eq!(published.first() == Some(&(base + 1)), !earlier_fails);
        }
    }

    fn one_row_update_table(rt: &RedDBRuntime) {
        rt.execute_query("CREATE TABLE counted (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)")
            .unwrap();
        rt.execute_query("CREATE INDEX counted_grp ON counted (grp) USING BTREE")
            .unwrap();
        rt.execute_query("INSERT INTO counted (id, grp, n) VALUES (1, 10, 0), (2, 20, 0)")
            .unwrap();
    }

    fn counted(rt: &RedDBRuntime, condition: &str) -> Vec<reddb_types::Value> {
        let sql = format!("SELECT n FROM counted WHERE {condition}");
        let records = rt.execute_query(&sql).expect(&sql).result.records;
        records
            .iter()
            .map(|row| row.get("n").expect("n").clone())
            .collect()
    }

    fn records_since(rt: &RedDBRuntime, since: u64) -> Vec<ChangeRecord> {
        let primary = rt.primary_replication().unwrap();
        primary.sync_durable_projections().unwrap();
        let spool = primary.logical_wal_spool.as_ref().unwrap();
        let records = spool.read_since(since, 100).unwrap();
        records
            .iter()
            .map(|(_, bytes)| ChangeRecord::decode(bytes).unwrap())
            .collect()
    }

    /// An `UPDATE` of one row by its key takes the short way on a primary too.
    /// A replica gets the same from it as from the long way.
    #[test]
    fn a_primary_updates_one_row_the_short_way_and_a_replica_gets_the_same() {
        use reddb_types::Value;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("primary.rdb");
        let rt = b406_open_primary(&path);
        let replica = b91_open_replica(&directory.path().join("replica.rdb"));
        one_row_update_table(&rt);
        let (applied, _) = b91_apply_spool_to_replica(&rt, &replica, 0);
        let store = rt.db().store();
        let base = rt.primary_logical_head_lsn();
        assert_eq!(applied, base);

        let fsyncs = store.wal_fsync_count();
        let by_parameter = rt
            .try_fast_param_update(
                "UPDATE counted SET n = $1 WHERE id = $2",
                &[Value::Integer(5), Value::Integer(1)],
            )
            .expect("the short way")
            .unwrap();
        assert_eq!(by_parameter.affected_rows, 1);
        let by_literal = rt
            .execute_query("UPDATE counted SET n = n + 1 WHERE id = 1")
            .unwrap();
        assert_eq!(by_literal.engine, "runtime-dml-fast");
        assert!(store.wal_fsync_count() - fsyncs <= 2, "one write each");
        let long_way = rt
            .execute_query("UPDATE counted SET n = 6 WHERE grp = 20")
            .unwrap();
        assert_eq!(long_way.engine, "runtime-dml");

        let records = records_since(&rt, base);
        let lsns: Vec<u64> = records.iter().map(|record| record.lsn).collect();
        assert_eq!(lsns, [base + 1, base + 2, base + 3]);
        for record in &records {
            assert_eq!(record.operation, ChangeOperation::Update);
            assert_eq!(record.collection, "counted");
            assert_eq!(record.entity_kind, "row");
            assert_eq!(record.term, records[2].term);
            assert!(record.entity_bytes.is_some());
            assert_eq!(record.metadata, records[2].metadata);
            assert!(record.old_key.is_none());
            assert!(record.publication.is_none() && record.refresh_records.is_none());
        }
        let row = |record: &ChangeRecord| {
            let bytes = record.entity_bytes.as_ref().unwrap();
            UnifiedStore::deserialize_entity(bytes, store.format_version()).unwrap()
        };
        assert_eq!(row(&records[0]).logical_id(), row(&records[1]).logical_id());
        assert_ne!(row(&records[0]).id, row(&records[1]).id);

        b91_apply_spool_to_replica(&rt, &replica, applied);
        let check = |rt: &RedDBRuntime, server: &str| {
            for condition in ["id = 1", "id = 2", "grp = 10", "grp = 20"] {
                assert_eq!(
                    counted(rt, condition),
                    [Value::Integer(6)],
                    "{server}, {condition}"
                );
            }
            assert_eq!(counted(rt, "id > 0").len(), 2, "{server}");
        };
        check(&rt, "primary");
        check(&replica, "replica");
        drop(store);
        drop(rt);
        check(&b406_open_primary(&path), "primary after a restart");
    }

    /// The short way logs the row and its record together: a kill right after
    /// that keeps both.
    #[test]
    fn a_kill_after_the_short_way_keeps_the_row_and_its_record() {
        use reddb_types::Value;
        let directory = tempfile::tempdir().unwrap();
        let files = directory.path().join("files");
        std::fs::create_dir(&files).unwrap();
        let rt = b406_open_primary(&files.join("killed.rdb"));
        one_row_update_table(&rt);
        rt.primary_replication()
            .unwrap()
            .sync_durable_projections()
            .unwrap();
        let base = rt.primary_logical_head_lsn();
        let crashed = directory.path().join("crashed");
        let (from, to) = (files.clone(), crashed.clone());
        crate::runtime::FAST_UPDATE_LOGGED.set(Some(Box::new(move || b406_copy(&from, &to))));
        rt.execute_query("UPDATE counted SET n = n + 1 WHERE id = 1")
            .unwrap();
        assert!(crashed.exists(), "the short way");

        let restarted = b406_open_primary(&crashed.join("killed.rdb"));
        assert_eq!(counted(&restarted, "id = 1"), [Value::Integer(1)]);
        let records = records_since(&restarted, base);
        assert_eq!(records[0].lsn, base + 1);
        assert_eq!(records[0].operation, ChangeOperation::Update);
        assert_eq!(records[0].collection, "counted");
    }

    /// An `UPDATE` that fails halfway leaves the old row and no record.
    #[test]
    fn a_failed_update_the_short_way_leaves_no_record() {
        use reddb_types::Value;
        for phase in [1, 2] {
            let directory = tempfile::tempdir().unwrap();
            let rt = b406_open_primary(&directory.path().join("failed.rdb"));
            one_row_update_table(&rt);
            let base = rt.primary_logical_head_lsn();
            let update = || rt.execute_query("UPDATE counted SET n = n + 1 WHERE id = 1");
            rt.db()
                .store()
                .test_fail_versioned_update_phase
                .store(phase, Ordering::SeqCst);
            update().expect_err("injected");
            assert_eq!(rt.primary_logical_head_lsn(), base);
            for condition in ["id = 1", "grp = 10"] {
                assert_eq!(
                    counted(&rt, condition),
                    [Value::Integer(0)],
                    "phase {phase}"
                );
            }
            assert_eq!(update().unwrap().engine, "runtime-dml-fast");
            assert_eq!(counted(&rt, "id = 1"), [Value::Integer(1)]);
            let records = records_since(&rt, base);
            assert_eq!(records.len(), 1, "phase {phase}");
            assert_eq!(records[0].lsn, base + 1);
        }
    }

    /// `ack_n` holds the answer of the short way back until the replica has
    /// the change: it waits for the position of that change.
    #[test]
    fn the_short_way_waits_for_the_replicas_of_the_commit_policy() {
        use crate::replication::CommitPolicy;
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("waits.rdb"));
        one_row_update_table(&rt);
        let base = rt.primary_logical_head_lsn();
        let (answer, lsn) = rt.with_commit_lsn(|| {
            rt.execute_query("UPDATE counted SET n = n + 1 WHERE id = 1")
                .unwrap()
        });
        assert_eq!(answer.engine, "runtime-dml-fast");
        assert_eq!(lsn, base + 1);
        let waiter = &rt.primary_replication().unwrap().commit_waiter;
        waiter.record_replica_ack("replica", base);
        std::thread::scope(|scope| {
            let (sent, confirmed) = std::sync::mpsc::channel();
            let rt = &rt;
            scope.spawn(move || {
                let kept = rt.enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1));
                sent.send(kept.is_ok()).unwrap();
            });
            let early = confirmed.recv_timeout(std::time::Duration::from_millis(100));
            assert!(early.is_err(), "confirmed without the replica");
            waiter.record_replica_ack("replica", lsn);
            assert!(confirmed.recv().unwrap());
        });
    }

    /// A primary keeps all rows in memory. When a new version does not fit,
    /// the short way leaves the statement to the long way, which refuses it.
    #[test]
    fn the_short_way_asks_for_memory_on_a_primary() {
        use reddb_types::Value;
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("memory.rdb"));
        one_row_update_table(&rt);
        let update = || {
            rt.try_fast_param_update(
                "UPDATE counted SET n = $1 WHERE id = $2",
                &[Value::Integer(5), Value::Integer(1)],
            )
        };
        let base = rt.primary_logical_head_lsn();
        let mut full = Vec::new();
        let mut bytes = rt.memory_accounting().budget().resolved_bytes;
        while bytes > 0 {
            match rt.try_reserve_memory_growth(bytes) {
                Some(part) => full.push(part),
                None => bytes /= 2,
            }
        }
        assert!(update().is_none(), "the short way without memory");
        assert_eq!(rt.primary_logical_head_lsn(), base);

        drop(full);
        update().expect("the short way").unwrap();
        assert_eq!(counted(&rt, "id = 1"), [Value::Integer(5)]);
        assert_eq!(rt.primary_logical_head_lsn(), base + 1);
    }

    /// A primary that lost its lease refuses the short way like every write.
    #[test]
    fn a_primary_without_its_lease_refuses_the_short_way() {
        use crate::runtime::write_gate::LeaseGateState;
        use reddb_types::Value;
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("lease.rdb"));
        one_row_update_table(&rt);
        let base = rt.primary_logical_head_lsn();
        let update = || {
            rt.try_fast_param_update(
                "UPDATE counted SET n = $1 WHERE id = $2",
                &[Value::Integer(5), Value::Integer(1)],
            )
            .expect("the short way")
        };
        rt.write_gate().set_lease_state(LeaseGateState::NotHeld);
        update().expect_err("no lease");
        assert_eq!(counted(&rt, "id = 1"), [Value::Integer(0)]);
        assert_eq!(rt.primary_logical_head_lsn(), base);

        let later = std::time::Instant::now() + std::time::Duration::from_secs(600);
        rt.write_gate().grant_lease_until(later);
        update().unwrap();
        assert_eq!(counted(&rt, "id = 1"), [Value::Integer(5)]);
        assert_eq!(rt.primary_logical_head_lsn(), base + 1);
    }

    /// B-554: a scan publishes a finished write and keeps it in the tracker
    /// when a later write is unfinished. Its own writer must not send it again.
    #[test]
    fn a_write_that_a_scan_published_is_not_published_again() {
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("twice.rdb"));
        rt.execute_query("CREATE TABLE items (id INTEGER)").unwrap();
        let primary = rt.primary_replication().unwrap();
        let _stream = primary.register_active_wal_stream();
        rt.execute_query("INSERT INTO items (id) VALUES (1)")
            .unwrap();
        primary.sync_durable_projections().unwrap();
        assert!(rt.inner.outbox_tracker.lock().seeded);
        let base = primary.current_logical_lsn();
        let written = primary.projection_stats().3;

        let store = rt.db().store();
        let stage = || {
            rt.enqueue_autocommit_primary_outbox_with_actions(
                "items",
                store.next_entity_id(),
                "table",
                None,
                None,
            )
            .unwrap()
        };
        let StagedPrimaryOutbox::PendingFsync {
            mut wal_pending,
            wal_actions,
            outbox,
        } = stage()
        else {
            panic!("the first write is already finished");
        };
        let later = stage();
        store
            .complete_grouped_actions_with_resident(&mut wal_pending, &wal_actions, true)
            .unwrap();
        // The first writer has announced its write, but not published it yet.
        {
            let mut tracker = rt.inner.outbox_tracker.lock();
            tracker.inflight_wal_coords.remove(&outbox.last_lsn);
            tracker.ready_to_publish.insert(
                outbox.first_lsn,
                (outbox.outbox_id, outbox.last_lsn, outbox.durable_records),
            );
        }
        rt.inner.pending_outbox_lsns.lock().remove(&outbox.last_lsn);

        rt.recover_transactional_replication().unwrap();
        assert_eq!(primary.current_logical_lsn(), base + 1);
        assert_eq!(rt.inner.outbox_tracker.lock().ready_to_publish.len(), 1);
        rt.publish_ready_outboxes_fast().unwrap();
        primary.sync_durable_projections().unwrap();
        assert_eq!(primary.projection_stats().3 - written, 1, "sent twice");

        rt.complete_staged_primary_outbox_with_rollback(later, || {})
            .unwrap();
        assert_eq!(b406_published(&rt, base), [base + 1, base + 2]);
        assert_eq!(primary.projection_stats().3 - written, 2);
    }

    /// B-554: the next write also writes what a failed batch left out.
    #[test]
    fn records_that_the_background_left_out_are_written_with_the_next_change() {
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("left_out.rdb"));
        rt.execute_query("CREATE TABLE items (id INTEGER)").unwrap();
        let primary = rt.primary_replication().unwrap();
        let _stream = primary.register_active_wal_stream();
        primary.sync_durable_projections().unwrap();
        let base = primary.current_logical_lsn();

        primary.break_projection_for_test(false);
        for id in 1..=2 {
            rt.execute_query(&format!("INSERT INTO items (id) VALUES ({id})"))
                .unwrap();
        }
        assert_eq!(primary.current_logical_lsn(), base + 2);
        assert!(b406_published(&rt, base).is_empty());
        assert_eq!(primary.durable_projection_lsn(), base);

        primary.break_projection_for_test(true);
        rt.execute_query("INSERT INTO items (id) VALUES (3)")
            .unwrap();
        assert!(!primary.needs_boot_projection_reconcile());
        assert_eq!(b406_published(&rt, base), [base + 1, base + 2, base + 3]);
        assert_eq!(primary.durable_projection_lsn(), base + 3);
    }

    /// B-406: a write that fails after it got its number leaves that number
    /// unused. Nobody else may wait for a replica to reach it.
    #[test]
    fn a_number_that_was_never_used_does_not_hold_up_other_writes() {
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("skipped.rdb"));
        rt.execute_query("CREATE TABLE items (id INTEGER)").unwrap();
        let primary = rt.primary_replication().unwrap();
        let store = rt.db().store();
        let (_, wait_for) = rt.with_commit_lsn(|| {
            rt.execute_query("INSERT INTO items (id) VALUES (1)")
                .unwrap();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let id = store.next_entity_id();
                    let failing = rt
                        .enqueue_autocommit_primary_outbox_with_actions(
                            "items", id, "table", None, None,
                        )
                        .unwrap();
                    rt.abort_staged_primary_outbox(failing, "injected");
                });
            });
        });

        let head = primary.current_logical_lsn();
        let given_out = rt.inner.logical_allocated_lsn.load(Ordering::Acquire);
        assert_eq!(given_out, head + 1, "the failed write used no number");
        primary.register_replica("replica".into());
        primary.ack_replica_lsn("replica", head, head);
        let limit = std::time::Duration::from_millis(200);
        let outcome = |lsn| rt.await_replica_acks(lsn, 1, limit);
        assert!(matches!(
            outcome(wait_for),
            crate::replication::AwaitOutcome::Reached(1)
        ));
        assert!(matches!(
            outcome(given_out),
            crate::replication::AwaitOutcome::TimedOut { .. }
        ));
    }

    /// B-406: queue commands that hold the publication fence run next to
    /// ordinary writers. Every message is delivered exactly once.
    #[test]
    fn concurrent_queue_commands_on_a_primary_always_finish() {
        const WORKERS: usize = 4;
        const MESSAGES: usize = 60;
        let directory = tempfile::tempdir().unwrap();
        let rt = b406_open_primary(&directory.path().join("queues.rdb"));
        // Commands on a queue with history hold the fence until they finish.
        for sql in [
            "CREATE TABLE items (id INTEGER)",
            "CREATE QUEUE jobs LOCK_DEADLINE_MS 600000",
            "QUEUE GROUP CREATE jobs workers",
            "CREATE QUEUE history LOCK_DEADLINE_MS 600000",
            "QUEUE GROUP CREATE history workers",
        ] {
            rt.execute_query(sql).unwrap();
        }
        rt.vcs_set_versioned("history", true).unwrap();

        let (done, finished) = std::sync::mpsc::channel();
        for worker in 0..WORKERS {
            for queue in ["jobs", "history"] {
                let (rt, done) = (rt.clone(), done.clone());
                std::thread::spawn(move || {
                    let connection = 40_600 + worker * 2 + usize::from(queue == "jobs");
                    crate::runtime::execution_context::set_current_connection_id(connection as u64);
                    let run = |sql: String| rt.execute_query(&sql).expect(&sql);
                    let mut taken = Vec::new();
                    for number in 0..MESSAGES {
                        // From here on, the next writers remove old records.
                        // They need the fence for that before they finish.
                        let primary = rt.primary_replication().unwrap();
                        primary.sync_durable_projections().unwrap();
                        let id = worker * MESSAGES + number;
                        run(format!("QUEUE PUSH {queue} '{queue}-{id}'"));
                        run(format!("INSERT INTO items (id) VALUES ({id})"));
                        let read = run(format!(
                            "QUEUE READ {queue} GROUP workers CONSUMER c{worker} COUNT 1"
                        ));
                        for row in &read.result.records {
                            let field = |name| match row.get(name) {
                                Some(reddb_types::Value::Text(text)) => text.to_string(),
                                other => panic!("{name}: {other:?}"),
                            };
                            taken.push(field("payload"));
                            run(format!(
                                "QUEUE ACK {queue} GROUP workers '{}'",
                                field("message_id")
                            ));
                        }
                    }
                    done.send(taken).unwrap();
                });
            }
        }
        let mut taken = Vec::new();
        for _ in 0..WORKERS * 2 {
            taken.extend(
                finished
                    .recv_timeout(std::time::Duration::from_secs(120))
                    .expect("queue commands stopped answering"),
            );
        }
        for queue in ["jobs", "history"] {
            let left = rt
                .execute_query(&format!("QUEUE PEEK {queue} 1000"))
                .unwrap();
            for row in &left.result.records {
                match row.get("payload") {
                    Some(reddb_types::Value::Text(text)) => taken.push(text.to_string()),
                    other => panic!("payload: {other:?}"),
                }
            }
        }
        let mut expected: Vec<String> = (0..WORKERS * MESSAGES)
            .flat_map(|id| [format!("jobs-{id}"), format!("history-{id}")])
            .collect();
        taken.sort();
        expected.sort();
        assert_eq!(taken, expected);
        assert!(!rt.has_inflight_primary_outboxes());
        assert_eq!(
            rt.primary_replication().unwrap().current_logical_lsn(),
            rt.inner.logical_allocated_lsn.load(Ordering::Acquire),
            "every record is published"
        );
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

    #[test]
    fn binary_outbox_round_trips_byte_for_byte_and_reads_legacy_json() {
        let rec = ChangeRecord {
            term: 2,
            lsn: 42,
            timestamp: 1_700_000_000_000,
            operation: ChangeOperation::Insert,
            collection: "accounts".into(),
            entity_id: 99,
            entity_kind: "table_row".into(),
            entity_bytes: Some(vec![1, 2, 3, 4, 255]),
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        let original = DurableLogicalRecord::from_record(&rec);
        assert!(
            original
                .bytes
                .starts_with(&reddb_wire::replication::change_record::CHANGE_RECORD_BINARY_MAGIC),
            "M-07 Part 6A must emit RCB1 compact binary payloads in Primary outbox"
        );
        let encoded = encode_outbox_payload_binary(std::slice::from_ref(&original));
        let decoded = decode_outbox_payload_value(Some(&reddb_types::Value::Blob(encoded)))
            .expect("decode RBO1 binary outbox");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].lsn, 42);
        assert_eq!(decoded[0].bytes, original.bytes);
        let decoded_rec = ChangeRecord::decode(&decoded[0].bytes).expect("decode RCB1 record");
        assert_eq!(decoded_rec.lsn, 42);
        assert_eq!(decoded_rec.entity_bytes, rec.entity_bytes);

        // Legacy Value::Text JSON array format must continue decoding identically.
        let legacy_json_bytes = rec.encode();
        let legacy_json =
            crate::serde_json::to_string(&vec![
                String::from_utf8(legacy_json_bytes.clone()).expect("legacy json utf-8")
            ])
            .expect("serialize legacy json");
        let legacy_decoded =
            decode_outbox_payload_value(Some(&reddb_types::Value::text(legacy_json)))
                .expect("decode legacy text outbox");
        assert_eq!(legacy_decoded.len(), 1);
        assert_eq!(legacy_decoded[0].lsn, 42);
        assert_eq!(legacy_decoded[0].bytes, legacy_json_bytes);
        let legacy_rec =
            ChangeRecord::decode(&legacy_decoded[0].bytes).expect("decode legacy JSON record");
        assert_eq!(legacy_rec.entity_bytes, rec.entity_bytes);
    }

    #[test]
    fn primary_outbox_tracker_hydrates_on_restart_and_retires_precrash_rows_without_leaks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("outbox_restart.rdb");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("open primary")
        };

        let outbox_count = |rt: &RedDBRuntime| -> usize {
            let store = rt.db().store();
            let Some(manager) = store.get_collection(OUTBOX_COLLECTION) else {
                return 0;
            };
            let mut count = 0usize;
            let _ =
                manager
                    .rows(crate::storage::Versions::All)
                    .each(&mut |entity: &UnifiedEntity| {
                        if let EntityData::Row(row) = &entity.data {
                            if row.get_field("key").and_then(|v| v.as_text()) == Some(OUTBOX_KEY) {
                                count += 1;
                            }
                        }
                        true
                    });
            count
        };

        // Session 1: write several rows so durable outbox rows exist on disk.
        {
            let rt = open();
            rt.execute_query("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
                .expect("create table");
            for i in 1..=10 {
                rt.execute_query(&format!("INSERT INTO t (id, v) VALUES ({i}, {i})"))
                    .expect("insert row");
            }
            assert!(outbox_count(&rt) >= 1);
        }

        // Session 2: reopen primary; boot recovery hydrates `outbox_tracker`,
        // reconciles all pre-crash rows, and subsequent commits retire old rows
        // in O(1) without leaking unbounded stale outbox rows.
        {
            let rt = open();
            assert!(
                rt.inner.outbox_tracker.lock().seeded,
                "boot recovery must hydrate PrimaryOutboxTracker"
            );
            for i in 11..=50 {
                rt.execute_query(&format!("INSERT INTO t (id, v) VALUES ({i}, {i})"))
                    .expect("post-restart insert");
            }
            // Amortized projection syncs every 32 records, so at most ~33
            // unretired outbox rows can remain live (never leaking all 50+).
            let remaining = outbox_count(&rt);
            assert!(
                remaining <= 40,
                "pre-crash & older outbox rows must retire cleanly (remaining={remaining})"
            );
            assert!(rt.primary_logical_head_lsn() >= 51);
        }
    }

    #[test]
    fn primary_autocommit_single_row_insert_uses_single_wal_fsync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("primary_single_fsync.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_replication(crate::replication::ReplicationConfig::primary());
        let rt = RedDBRuntime::with_options(opts).expect("open paged primary");
        rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, body TEXT)")
            .expect("create table");
        // Warm up once so boot reconciliation and table collection creation settle.
        rt.execute_query("INSERT INTO items (id, body) VALUES (1, 'warmup')")
            .expect("warmup insert");

        let store = rt.db().store();
        let fsyncs_before = store.wal_fsync_count();
        let rows = 8;
        for i in 2..=(1 + rows) {
            rt.execute_query(&format!(
                "INSERT INTO items (id, body) VALUES ({i}, 'payload-{i}')"
            ))
            .expect("fused primary insert");
        }
        let fsyncs_after = store.wal_fsync_count();
        let delta = fsyncs_after.saturating_sub(fsyncs_before);
        assert!(
            delta <= rows as u64,
            "expected <= 1 .rdb WAL fsync per Primary single-row INSERT (got {delta} fsyncs for {rows} inserts)"
        );
        assert!(rt.primary_logical_head_lsn() >= 1 + rows as u64);

        // Reopen to confirm every fused row + outbox survived cleanly.
        drop(store);
        drop(rt);
        let reopened = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("reopen paged primary");
        let res = reopened
            .execute_query("SELECT id FROM items")
            .expect("select items");
        assert_eq!(res.result.records.len(), 1 + rows);
    }

    #[test]
    fn primary_autocommit_multi_row_batch_insert_uses_single_wal_fsync_and_replicates_all_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("primary_fused_batch.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_replication(crate::replication::ReplicationConfig::primary());
        let rt = RedDBRuntime::with_options(opts).expect("open paged primary");
        rt.execute_query(
            "CREATE TABLE accounts (id INT PRIMARY KEY, tenant TEXT, balance INT, payload TEXT)",
        )
        .expect("create table");
        rt.execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
            .expect("create secondary index");
        // Warm up once so boot reconciliation and metadata settle.
        rt.execute_query(
            "INSERT INTO accounts (id, tenant, balance, payload) VALUES (1, 't-01', 100, 'warm')",
        )
        .expect("warmup insert");

        let primary = rt.primary_replication().expect("primary replication");
        let base_lsn = primary.current_logical_lsn();
        let store = rt.db().store();
        let fsyncs_before = store.wal_fsync_count();

        let batch_size = 100usize;
        let vals = (2..=(1 + batch_size))
            .map(|i| format!("({i}, 't-{:02}', {}, 'payload-{i}')", i % 10, i * 13))
            .collect::<Vec<_>>()
            .join(", ");
        let res = rt
            .execute_query(&format!(
                "INSERT INTO accounts (id, tenant, balance, payload) VALUES {vals}"
            ))
            .expect("fused 100-row batch insert");
        assert_eq!(res.affected_rows, batch_size as u64);

        let fsyncs_after = store.wal_fsync_count();
        let delta = fsyncs_after.saturating_sub(fsyncs_before);
        assert!(
            delta <= 1,
            "M-07 Part 6B expected <= 1 .rdb WAL fsync for 100-row Primary batch INSERT (got {delta})"
        );
        assert_eq!(
            primary.current_logical_lsn(),
            base_lsn + batch_size as u64,
            "all 100 rows must publish contiguous logical LSNs"
        );
        primary
            .sync_durable_projections()
            .expect("sync durable projections");
        let spool = primary.logical_wal_spool.as_ref().expect("spool");
        let records = spool.read_since(base_lsn, 200).expect("read spool");
        assert_eq!(records.len(), batch_size);
        for (idx, (lsn, raw)) in records.iter().enumerate() {
            assert_eq!(*lsn, base_lsn + 1 + idx as u64);
            assert!(
                raw.starts_with(
                    &reddb_wire::replication::change_record::CHANGE_RECORD_BINARY_MAGIC
                ),
                "batch records must use RCB1 compact binary encoding"
            );
            let decoded = ChangeRecord::decode(raw).expect("decode batch record");
            assert_eq!(decoded.lsn, *lsn);
            assert_eq!(decoded.collection, "accounts");
        }

        // Duplicate PK inside a subsequent batch must fall back/reject cleanly
        // without corrupting existing rows or advancing logical LSN.
        let lsn_before_dup = primary.current_logical_lsn();
        let dup_err = rt.execute_query(
            "INSERT INTO accounts (id, tenant, balance, payload) VALUES (200, 't-00', 1, 'ok'), (2, 't-02', 2, 'dup')",
        );
        assert!(dup_err.is_err(), "duplicate PK batch must fail");
        assert_eq!(primary.current_logical_lsn(), lsn_before_dup);

        // Reopen to confirm all 101 rows + secondary index survive cleanly.
        drop(store);
        drop(rt);
        let reopened = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("reopen paged primary");
        let all = reopened
            .execute_query("SELECT id FROM accounts")
            .expect("select all after reopen");
        assert_eq!(all.result.records.len(), 1 + batch_size);
        let by_tenant = reopened
            .execute_query("SELECT id FROM accounts WHERE tenant = 't-02'")
            .expect("secondary index query after reopen");
        assert!(!by_tenant.result.records.is_empty());
    }

    #[test]
    fn b39_eight_concurrent_sync_primary_writers_coalesce_fsyncs_and_publish_contiguously() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b39_primary_coalesce.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaProductionHa
                    .selection(),
            )
            .expect("primary-replica-production-ha")
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_replication(crate::replication::ReplicationConfig::primary());
        let rt = RedDBRuntime::with_options(opts).expect("open paged primary");
        rt.execute_query(
            "CREATE TABLE accounts (id INT PRIMARY KEY, tenant TEXT, balance INT, payload TEXT)",
        )
        .expect("create table");
        rt.execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
            .expect("create secondary index");
        rt.execute_query(
            "INSERT INTO accounts (id, tenant, balance, payload) VALUES (1, 't-01', 100, 'warm')",
        )
        .expect("warmup insert");

        let primary = rt.primary_replication().expect("primary replication");
        // Simulate an active streaming replica + single-flight prune gate check.
        let _stream_guard = primary.register_active_wal_stream();
        {
            let prune1 = primary
                .try_begin_background_prune()
                .expect("first prune gate claim");
            assert!(
                primary.try_begin_background_prune().is_none(),
                "background prune gate must be strictly single-flight"
            );
            drop(prune1);
            assert!(
                primary.try_begin_background_prune().is_some(),
                "prune gate must release on drop"
            );
        }

        // Background simulated replica ACKing published LSNs after a ~1 ms
        // remote `wal_stage.bin` sync delay (matching live 1P+2R `ack_n=1`).
        let stop_ack = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_ack_bg = std::sync::Arc::clone(&stop_ack);
        let primary_ack = std::sync::Arc::clone(&primary);
        let ack_thread = std::thread::spawn(move || {
            let mut acked = primary_ack.current_logical_lsn();
            while !stop_ack_bg.load(std::sync::atomic::Ordering::Acquire) {
                let head = primary_ack.current_logical_lsn();
                if head > acked {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    let latest = primary_ack.current_logical_lsn();
                    primary_ack.ack_replica_lsn_from_rpc("sim-r1", latest, latest, 0, 0);
                    acked = latest;
                } else {
                    let _ = primary_ack
                        .wait_for_logical_lsn_after(acked, std::time::Duration::from_millis(5));
                }
            }
        });

        let base_lsn = primary.current_logical_lsn();
        let store = rt.db().store();
        let fsyncs_before = store.wal_fsync_count();

        let workers = 8usize;
        let per_worker = 16usize;
        let total_rows = workers * per_worker;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(workers));
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let rt_w = rt.clone();
            let b = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                for j in 0..per_worker {
                    let id = (100 + w * per_worker + j) as i64;
                    let params = vec![
                        reddb_types::Value::Integer(id),
                        reddb_types::Value::text(format!("t-{:02}", id % 10)),
                        reddb_types::Value::Integer(id * 13),
                        reddb_types::Value::text(format!("payload-{id}")),
                    ];
                    let res = rt_w
                        .execute_query_with_params(
                            "INSERT INTO accounts (id, tenant, balance, payload) VALUES ($1, $2, $3, $4)",
                            &params,
                        )
                        .expect("sync insert");
                    let lsn = res
                        .bookmark
                        .as_deref()
                        .map(|bm| {
                            crate::replication::CausalBookmark::decode(bm)
                                .expect("bookmark")
                                .commit_lsn()
                        })
                        .expect("commit bookmark");
                    rt_w.enforce_commit_policy_for_policy(
                        lsn,
                        crate::replication::CommitPolicy::AckN(1),
                    )
                    .expect("ack_n=1 reached");
                }
            }));
        }
        for h in handles {
            h.join().expect("worker join");
        }
        stop_ack.store(true, std::sync::atomic::Ordering::Release);
        ack_thread.join().expect("ack thread join");

        let fsyncs_after = store.wal_fsync_count();
        let fsync_delta = fsyncs_after.saturating_sub(fsyncs_before);
        assert!(
            fsync_delta <= (total_rows as u64) / 2,
            "B-39 expected >=2x .rdb WAL fsync coalescing across 8 concurrent ack_n=1 writers ({fsync_delta} fsyncs for {total_rows} rows)"
        );
        assert_eq!(
            primary.current_logical_lsn(),
            base_lsn + total_rows as u64,
            "all {total_rows} concurrent commits must publish contiguous logical LSNs without gaps"
        );

        let all = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM accounts")
            .expect("count");
        assert_eq!(
            all.result.records[0].get("cnt"),
            Some(&reddb_types::Value::Integer((1 + total_rows) as i64))
        );
    }

    fn b91_open_primary(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .unwrap()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap()
    }

    fn b91_open_replica(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .unwrap(),
        )
        .unwrap()
    }

    fn b91_apply_spool_to_replica(
        primary_rt: &RedDBRuntime,
        replica_rt: &RedDBRuntime,
        since_lsn: u64,
    ) -> (u64, Vec<ChangeRecord>) {
        let primary = primary_rt.primary_replication().expect("primary");
        primary.sync_durable_projections().expect("sync spool");
        let spool = primary.logical_wal_spool.as_ref().expect("spool");
        let entries = spool.read_since(since_lsn, 1000).expect("read spool");
        let mut applied_lsn = since_lsn;
        let mut decoded = Vec::with_capacity(entries.len());
        for (lsn, bytes) in entries {
            let record = ChangeRecord::decode(&bytes).expect("decode change record");
            crate::replication::logical::LogicalChangeApplier::apply_record(
                &replica_rt.db(),
                &record,
                crate::replication::logical::ApplyMode::Replica,
            )
            .expect("apply record to replica");
            applied_lsn = lsn;
            decoded.push(record);
        }
        (applied_lsn, decoded)
    }

    #[test]
    fn b170b_queue_promotion_is_one_replica_transaction_live_and_reopened() {
        use crate::storage::queue::lifecycle::QueueStore;
        use reddb_types::Value;
        for (durability, expire) in [
            ("DURABLE", false),
            ("VOLATILE", false),
            ("DURABLE", true),
            ("VOLATILE", true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let pp = dir.path().join("primary.rdb");
            let rp = dir.path().join("replica.rdb");
            let verify = |rt: &RedDBRuntime| {
                assert!(rt
                    .execute_query("QUEUE PEEK jobs COUNT 2")
                    .unwrap()
                    .result
                    .records
                    .is_empty());
                let dead = rt.execute_query("QUEUE PEEK dead COUNT 2").unwrap();
                assert_eq!(dead.result.records.len(), 1, "{durability}");
                assert_eq!(
                    dead.result.records[0].get("payload"),
                    Some(&Value::text("poison"))
                );
            };
            {
                let primary = b91_open_primary(&pp);
                let replica = b91_open_replica(&rp);
                primary
                    .execute_query("CREATE QUEUE dead MAX_ATTEMPTS 7")
                    .unwrap();
                primary.execute_query(&format!(
                    "CREATE QUEUE jobs LEASE_DURABILITY {durability} MAX_ATTEMPTS 1 LOCK_DEADLINE_MS 600000 WITH DLQ dead"
                )).unwrap();
                primary
                    .execute_query("QUEUE GROUP CREATE jobs workers")
                    .unwrap();
                primary.execute_query("QUEUE PUSH jobs 'poison'").unwrap();
                let read = primary
                    .execute_query("QUEUE READ jobs GROUP workers CONSUMER c COUNT 1")
                    .unwrap();
                let Some(Value::Text(id)) = read.result.records[0].get("delivery_id") else {
                    panic!("missing delivery")
                };
                if expire {
                    if durability == "VOLATILE" {
                        primary
                            .queue_hot_index()
                            .volatile()
                            .extend_delivery("jobs", id, 1, u64::MIN)
                            .unwrap();
                    } else {
                        let (_, ps, txn) =
                            super::super::impl_queue::runtime_lifecycle(&primary, "jobs");
                        ps.refresh_pending_deadline(&txn, id, std::time::Instant::now())
                            .unwrap();
                    }
                }
                let (cursor, _) = b91_apply_spool_to_replica(&primary, &replica, 0);
                if expire {
                    assert!(primary
                        .execute_query("QUEUE READ jobs GROUP workers CONSUMER c COUNT 1")
                        .unwrap()
                        .result
                        .records
                        .is_empty());
                } else {
                    primary
                        .execute_query(&format!("QUEUE NACK jobs WITH delivery_id = '{id}'"))
                        .unwrap();
                }
                let (end, records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
                assert_eq!(end, cursor + 1, "{durability}");
                assert_eq!(records.len(), 1);
                assert_eq!(records[0].operation, ChangeOperation::Transaction);
                let mutations = records[0]
                    .refresh_records
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|bytes| ChangeRecord::decode(bytes).unwrap())
                    .collect::<Vec<_>>();
                assert!(mutations
                    .iter()
                    .any(|r| r.collection == "jobs" && r.operation == ChangeOperation::Delete));
                assert!(mutations
                    .iter()
                    .any(|r| r.collection == "dead" && r.operation == ChangeOperation::Insert));
                verify(&primary);
                verify(&replica);
                primary.checkpoint().unwrap();
                replica.checkpoint().unwrap();
            }
            verify(&b91_open_primary(&pp));
            verify(&b91_open_replica(&rp));
        }
    }

    fn document_values(last: &str) -> String {
        let values = (1..100)
            .map(|i| format!(r#"({{"doc_id":{i},"score":{}}})"#, i * 10))
            .chain(std::iter::once(last.to_owned()))
            .collect::<Vec<_>>()
            .join(",");
        format!("INSERT INTO docs DOCUMENT VALUES {values}")
    }

    fn assert_documents(rt: &RedDBRuntime, last_id: i64) {
        let result = rt
            .execute_query("SELECT doc_id, score FROM docs ORDER BY doc_id")
            .unwrap();
        let number = |value: Option<&reddb_types::Value>| match value {
            Some(reddb_types::Value::Integer(n)) => *n,
            Some(reddb_types::Value::UnsignedInteger(n)) => *n as i64,
            other => panic!("unexpected document field {other:?}"),
        };
        let actual: Vec<_> = result
            .result
            .records
            .iter()
            .map(|row| (number(row.get("doc_id")), number(row.get("score"))))
            .collect();
        let expected: Vec<_> = (0..=last_id).map(|i| (i, i * 10)).collect();
        assert_eq!(actual, expected);
    }

    // Both stores start with the same document contract. Replicate the seed
    // and all subsequent mutations through the durable logical WAL and applier.
    fn seed_documents(primary: &RedDBRuntime, replica: &RedDBRuntime, unique: bool) -> u64 {
        for rt in [primary, replica] {
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .unwrap();
            rt.execute_query("CREATE COLLECTION docs KIND document")
                .unwrap();
            if unique {
                rt.execute_query("CREATE UNIQUE INDEX doc_score ON docs (score) USING BTREE")
                    .unwrap();
            }
        }
        let before = primary.primary_replication().unwrap().current_logical_lsn();
        primary
            .execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":0,"score":0})"#)
            .unwrap();
        let (cursor, records) = b91_apply_spool_to_replica(primary, replica, before);
        assert_eq!(records.len(), 1);
        assert_documents(primary, 0);
        assert_documents(replica, 0);
        cursor
    }

    /// Every start of a primary sends the rules of its vault again.
    fn assert_only_vault_rules(records: &[ChangeRecord]) {
        let [record] = records else {
            panic!("{records:?}");
        };
        let members = record.refresh_records.as_ref().expect("members");
        let member = ChangeRecord::decode(&members[0]).expect("member");
        assert_eq!(members.len(), 1);
        assert_eq!(member.operation, ChangeOperation::AccessRules);
        assert_eq!(member.collection, "red.vault");
    }

    fn assert_last_document_rejected(last: &str, expected_error: &str, unique: bool) {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");
        let cursor;
        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);
            cursor = seed_documents(&primary, &replica, unique);
            let err = primary.execute_query(&document_values(last)).unwrap_err();
            assert!(err.to_string().contains(expected_error), "{err}");
            assert!(primary.current_xid().is_none());
            let (end, records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            assert_eq!(end, cursor);
            assert!(records.is_empty());
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                cursor
            );
            assert_documents(&primary, 0);
            assert_documents(&replica, 0);
        }
        let primary = b91_open_primary(&primary_path);
        let replica = b91_open_replica(&replica_path);
        let (_, records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
        assert_only_vault_rules(&records);
        assert_documents(&primary, 0);
        assert_documents(&replica, 0);
    }

    #[test]
    fn b150_last_document_reserved_field_does_not_replicate_prefix() {
        assert_last_document_rejected(
            r#"({"doc_id":100,"rid":99})"#,
            "reserved system field",
            false,
        );
    }

    #[test]
    fn b150_last_document_unique_conflict_does_not_replicate_prefix() {
        assert_last_document_rejected(
            r#"({"doc_id":100,"score":0})"#,
            "duplicate key violates unique index",
            true,
        );
    }

    #[test]
    fn b150_documents_share_one_sync_and_one_replication_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");
        let cursor;
        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);
            cursor = seed_documents(&primary, &replica, false);
            let store = primary.db().store();
            let syncs = store.wal_fsync_count();
            let result = primary
                .execute_query(&document_values(r#"({"doc_id":100,"score":1000})"#))
                .unwrap();
            assert_eq!(result.affected_rows, 100);
            assert_eq!(store.wal_fsync_count() - syncs, 1);
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                cursor + 1
            );
            let (end, records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            assert_eq!(end, cursor + 1);
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].operation, ChangeOperation::Transaction);
            assert_eq!(records[0].refresh_records.as_ref().unwrap().len(), 100);
            assert_documents(&primary, 100);
            assert_documents(&replica, 100);
        }
        let primary = b91_open_primary(&primary_path);
        let replica = b91_open_replica(&replica_path);
        let (_, records) = b91_apply_spool_to_replica(&primary, &replica, cursor + 1);
        assert_only_vault_rules(&records);
        assert_documents(&primary, 100);
        assert_documents(&replica, 100);
    }

    #[test]
    fn b150_bare_documents_respect_explicit_transaction_and_autocommit() {
        let dir = tempfile::tempdir().unwrap();
        let primary = b91_open_primary(&dir.path().join("primary.rdb"));
        let replica = b91_open_replica(&dir.path().join("replica.rdb"));
        let cursor = seed_documents(&primary, &replica, false);
        let sql = r#"INSERT INTO docs VALUES ({"doc_id":1,"score":10}),({"doc_id":2,"score":20})"#;
        primary.execute_query("BEGIN").unwrap();
        let xid = primary.current_xid().unwrap();
        primary.execute_query(sql).unwrap();
        assert_eq!(primary.current_xid(), Some(xid));
        assert_eq!(
            primary.primary_replication().unwrap().current_logical_lsn(),
            cursor
        );
        primary.execute_query("ROLLBACK").unwrap();
        assert_documents(&primary, 0);
        primary.execute_query(sql).unwrap();
        let (end, records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
        assert_eq!(end, cursor + 1);
        assert_eq!(records.len(), 1);
        assert_documents(&primary, 2);
        assert_documents(&replica, 2);
    }

    fn b91_assert_kv_state_parity(
        rt: &RedDBRuntime,
        collection: &str,
        expected: &[(&str, reddb_types::Value)],
        absent: &[&str],
        label: &str,
    ) {
        let mut expected_pairs: Vec<(String, reddb_types::Value)> = expected
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        expected_pairs.sort_by(|a, b| a.0.cmp(&b.0));

        for (k, v) in &expected_pairs {
            let got = rt
                .execute_query(&format!("KV GET {collection}.{k}"))
                .expect("kv get");
            let actual = got
                .result
                .records
                .first()
                .and_then(|r| r.get("value"))
                .cloned();
            assert_eq!(
                actual.as_ref(),
                Some(v),
                "{label}: KV GET {collection}.{k} mismatch"
            );
        }
        for k in absent {
            let got = rt
                .execute_query(&format!("KV GET {collection}.{k}"))
                .expect("kv get absent");
            let actual = got
                .result
                .records
                .first()
                .and_then(|r| r.get("value"))
                .cloned();
            assert!(
                matches!(actual, None | Some(reddb_types::Value::Null)),
                "{label}: expected absent KV GET {collection}.{k}, got {actual:?}"
            );
        }

        let list = rt
            .execute_query(&format!("KV LIST {collection}"))
            .expect("kv list");
        let mut list_pairs: Vec<(String, reddb_types::Value)> = list
            .result
            .records
            .iter()
            .map(|r| {
                let k = r
                    .get("key")
                    .and_then(|v| v.as_text())
                    .unwrap_or_default()
                    .to_string();
                let v = r.get("value").cloned().unwrap_or(reddb_types::Value::Null);
                (k, v)
            })
            .collect();
        list_pairs.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(list_pairs, expected_pairs, "{label}: KV LIST mismatch");

        let sql = rt
            .execute_query(&format!("SELECT key, value FROM {collection} ORDER BY key"))
            .expect("sql select");
        let sql_pairs: Vec<(String, reddb_types::Value)> = sql
            .result
            .records
            .iter()
            .map(|r| {
                let k = r
                    .get("key")
                    .and_then(|v| v.as_text())
                    .unwrap_or_default()
                    .to_string();
                let v = r.get("value").cloned().unwrap_or(reddb_types::Value::Null);
                (k, v)
            })
            .collect();
        assert_eq!(sql_pairs, expected_pairs, "{label}: SQL SELECT mismatch");
    }

    #[test]
    fn b91_tx_kv_incr_single_and_double_replicate_predecessor_delete() {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);

            primary.execute_query("CREATE KV sample").unwrap();
            primary.execute_query("KV PUT sample.counter = 10").unwrap();
            let (mut cursor, _) = b91_apply_spool_to_replica(&primary, &replica, 0);
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("counter", reddb_types::Value::Integer(10))],
                &[],
                "seed replica",
            );

            // Single transactional INCR: 10 -> 13.
            primary.execute_query("BEGIN").unwrap();
            primary
                .execute_query("KV INCR sample.counter BY 3")
                .unwrap();
            primary.execute_query("COMMIT").unwrap();
            let (next_cursor, records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            cursor = next_cursor;
            assert_eq!(records.len(), 1, "single tx must emit 1 logical envelope");
            assert_eq!(records[0].operation, ChangeOperation::Transaction);
            let nested: Vec<ChangeRecord> = records[0]
                .refresh_records
                .as_ref()
                .expect("tx members")
                .iter()
                .map(|raw| ChangeRecord::decode(raw).unwrap())
                .collect();
            assert_eq!(
                nested.len(),
                2,
                "single transactional KV overwrite must emit [Delete(old), Insert(new)]"
            );
            assert_eq!(nested[0].operation, ChangeOperation::Delete);
            assert_eq!(nested[1].operation, ChangeOperation::Insert);
            assert_ne!(nested[0].entity_id, nested[1].entity_id);
            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &[("counter", reddb_types::Value::Integer(13))],
                &[],
                "after single tx incr primary",
            );
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("counter", reddb_types::Value::Integer(13))],
                &[],
                "after single tx incr replica",
            );

            // Double transactional INCR in one tx: 13 -> 16 -> 20.
            primary.execute_query("BEGIN").unwrap();
            primary
                .execute_query("KV INCR sample.counter BY 3")
                .unwrap();
            primary
                .execute_query("KV INCR sample.counter BY 4")
                .unwrap();
            primary.execute_query("COMMIT").unwrap();
            let (_, double_records) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            assert_eq!(double_records.len(), 1);
            let double_nested: Vec<ChangeRecord> = double_records[0]
                .refresh_records
                .as_ref()
                .expect("tx members")
                .iter()
                .map(|raw| ChangeRecord::decode(raw).unwrap())
                .collect();
            assert_eq!(
                double_nested
                    .iter()
                    .map(|r| r.operation)
                    .collect::<Vec<_>>(),
                vec![
                    ChangeOperation::Delete,
                    ChangeOperation::Insert,
                    ChangeOperation::Delete,
                    ChangeOperation::Insert,
                ],
                "double INCR must preserve exact [Delete, Insert, Delete, Insert] order"
            );
            assert_eq!(double_nested[1].entity_id, double_nested[2].entity_id);

            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("counter", reddb_types::Value::Integer(20))],
                &[],
                "after double tx incr replica live",
            );

            primary.checkpoint().unwrap();
            replica.checkpoint().unwrap();
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("counter", reddb_types::Value::Integer(20))],
                &[],
                "after double tx incr replica post-checkpoint",
            );
        }

        // Cold reopen of both primary and replica.
        let primary_cold = b91_open_primary(&primary_path);
        let replica_cold = b91_open_replica(&replica_path);
        b91_assert_kv_state_parity(
            &primary_cold,
            "sample",
            &[("counter", reddb_types::Value::Integer(20))],
            &[],
            "primary cold reopen",
        );
        b91_assert_kv_state_parity(
            &replica_cold,
            "sample",
            &[("counter", reddb_types::Value::Integer(20))],
            &[],
            "replica cold reopen",
        );
    }

    #[test]
    fn b91_tx_kv_put_overwrite_cas_and_batch_replicate_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        let cursor = {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);

            primary.execute_query("CREATE KV sample").unwrap();
            primary.execute_query("KV PUT sample.a = 'v1'").unwrap();
            primary.execute_query("KV PUT sample.b = 100").unwrap();
            primary.execute_query("KV PUT sample.c = 'orig'").unwrap();
            let (mut cursor, _) = b91_apply_spool_to_replica(&primary, &replica, 0);

            primary.execute_query("BEGIN").unwrap();
            primary.execute_query("KV PUT sample.a = 'v2'").unwrap();
            primary.execute_query("KV DECR sample.b BY 25").unwrap();
            primary
                .execute_query("KV CAS sample.c EXPECT 'orig' SET 'swapped'")
                .unwrap();
            primary
                .execute_query(
                    "INSERT INTO sample KV (key, value) VALUES ('a', 'v3'), ('d', 'fresh')",
                )
                .unwrap();
            primary.execute_query("COMMIT").unwrap();

            let (next_cursor, _) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            cursor = next_cursor;
            let expected = [
                ("a", reddb_types::Value::text("v3")),
                ("b", reddb_types::Value::Integer(75)),
                ("c", reddb_types::Value::text("swapped")),
                ("d", reddb_types::Value::text("fresh")),
            ];
            b91_assert_kv_state_parity(&primary, "sample", &expected, &[], "primary live");
            b91_assert_kv_state_parity(&replica, "sample", &expected, &[], "replica live");

            primary.checkpoint().unwrap();
            replica.checkpoint().unwrap();
            cursor
        };

        // Reopen cold and run a batch INSERT KV overwrite against paged backing.
        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);
            primary.execute_query("BEGIN").unwrap();
            primary
                .execute_query(
                    "INSERT INTO sample KV (key, value) VALUES ('c', 'post_reopen'), ('e', 'added')",
                )
                .unwrap();
            primary.execute_query("COMMIT").unwrap();
            let _ = b91_apply_spool_to_replica(&primary, &replica, cursor);

            let expected = [
                ("a", reddb_types::Value::text("v3")),
                ("b", reddb_types::Value::Integer(75)),
                ("c", reddb_types::Value::text("post_reopen")),
                ("d", reddb_types::Value::text("fresh")),
                ("e", reddb_types::Value::text("added")),
            ];
            b91_assert_kv_state_parity(&primary, "sample", &expected, &[], "primary post-reopen");
            b91_assert_kv_state_parity(&replica, "sample", &expected, &[], "replica post-reopen");
        }
    }

    /// With an event subscription a statement logs all its rows at its end.
    #[test]
    fn a_replaced_key_has_one_row_on_the_replica_too() {
        for events in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let primary = b91_open_primary(&dir.path().join("primary.rdb"));
            let replica = b91_open_replica(&dir.path().join("replica.rdb"));
            primary.execute_query("CREATE KV sample").unwrap();
            if events {
                primary
                    .execute_query("ALTER TABLE sample ENABLE EVENTS (INSERT) TO sample_events")
                    .unwrap();
            }
            let mut cursor = 0;
            for (statement, expected) in [
                ("('a', 1)", &[("a", 1)][..]),
                ("('a', 2)", &[("a", 2)]),
                ("('a', 3), ('b', 3)", &[("a", 3), ("b", 3)]),
                ("('b', 4), ('b', 5)", &[("a", 3), ("b", 5)]),
            ] {
                let statement = format!("INSERT INTO sample KV (key, value) VALUES {statement}");
                primary.execute_query(&statement).unwrap();
                cursor = b91_apply_spool_to_replica(&primary, &replica, cursor).0;
                let expected: Vec<_> = expected
                    .iter()
                    .map(|(key, value)| (*key, reddb_types::Value::Integer(*value)))
                    .collect();
                for (server, runtime) in [("primary", &primary), ("replica", &replica)] {
                    let place = format!("{server}, events {events}, {statement}");
                    b91_assert_kv_state_parity(runtime, "sample", &expected, &[], &place);
                }
            }
        }
    }

    #[test]
    fn b91_tx_savepoint_rollback_and_versioned_kv_controls() {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);

            primary.execute_query("CREATE KV sample").unwrap();
            primary
                .execute_query("KV PUT sample.item = 'init'")
                .unwrap();
            let (mut cursor, _) = b91_apply_spool_to_replica(&primary, &replica, 0);

            // Savepoint rollback after pre-savepoint overwrite: only 'keep' must replicate.
            primary.execute_query("BEGIN").unwrap();
            primary
                .execute_query("KV PUT sample.item = 'keep'")
                .unwrap();
            primary.execute_query("SAVEPOINT sp1").unwrap();
            primary
                .execute_query("KV PUT sample.item = 'discard'")
                .unwrap();
            primary.execute_query("ROLLBACK TO SAVEPOINT sp1").unwrap();
            primary.execute_query("COMMIT").unwrap();
            let (next_cursor, _) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            cursor = next_cursor;
            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &[("item", reddb_types::Value::text("keep"))],
                &[],
                "savepoint sp1 primary",
            );
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("item", reddb_types::Value::text("keep"))],
                &[],
                "savepoint sp1 replica",
            );

            // Savepoint rollback before replacement write: only 'final' must replicate.
            primary.execute_query("BEGIN").unwrap();
            primary.execute_query("SAVEPOINT sp2").unwrap();
            primary
                .execute_query("KV PUT sample.item = 'aborted'")
                .unwrap();
            primary.execute_query("ROLLBACK TO SAVEPOINT sp2").unwrap();
            primary
                .execute_query("KV PUT sample.item = 'final'")
                .unwrap();
            primary.execute_query("COMMIT").unwrap();
            let (next_cursor, _) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            cursor = next_cursor;
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("item", reddb_types::Value::text("final"))],
                &[],
                "savepoint sp2 replica",
            );

            // Full ROLLBACK must not advance replication head or affect replica.
            let head_before_rb = primary.primary_replication().unwrap().current_logical_lsn();
            primary.execute_query("BEGIN").unwrap();
            primary
                .execute_query("KV PUT sample.item = 'rolled_back'")
                .unwrap();
            primary.execute_query("KV DELETE sample.item").unwrap();
            primary.execute_query("ROLLBACK").unwrap();
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                head_before_rb,
                "ROLLBACK must not advance replication head"
            );
            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &[("item", reddb_types::Value::text("final"))],
                &[],
                "after full rollback primary",
            );
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("item", reddb_types::Value::text("final"))],
                &[],
                "after full rollback replica",
            );

            // VERSIONED = true negative control: transactional overwrite must NOT emit Delete(old_id)
            // so historical physical versions remain preserved.
            primary.execute_query("CREATE KV vkv").unwrap();
            primary
                .execute_query("ALTER TABLE vkv SET VERSIONED = true")
                .unwrap();
            primary.execute_query("KV PUT vkv.vk = 'v1'").unwrap();
            let (next_cursor, _) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            cursor = next_cursor;

            primary.execute_query("BEGIN").unwrap();
            primary.execute_query("KV PUT vkv.vk = 'v2'").unwrap();
            primary.execute_query("COMMIT").unwrap();
            let (next_cursor, versioned_records) =
                b91_apply_spool_to_replica(&primary, &replica, cursor);
            cursor = next_cursor;
            assert_eq!(versioned_records.len(), 1);
            let versioned_nested: Vec<ChangeRecord> = versioned_records[0]
                .refresh_records
                .as_ref()
                .expect("versioned tx members")
                .iter()
                .map(|raw| ChangeRecord::decode(raw).unwrap())
                .collect();
            assert!(
                versioned_nested
                    .iter()
                    .all(|r| r.operation != ChangeOperation::Delete),
                "VERSIONED = true KV overwrite must NOT emit predecessor Delete records"
            );

            // Autocommit KV DELETE on VERSIONED = true still advances head and tombstones on replica.
            let head_before_vdel = primary.primary_replication().unwrap().current_logical_lsn();
            primary.execute_query("KV DELETE vkv.vk").unwrap();
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                head_before_vdel + 1,
                "autocommit VERSIONED KV DELETE must advance replication head"
            );
            let _ = b91_apply_spool_to_replica(&primary, &replica, cursor);
            let vdel_get = primary.execute_query("KV GET vkv.vk").unwrap();
            assert!(matches!(
                vdel_get.result.records.first().and_then(|r| r.get("value")),
                None | Some(reddb_types::Value::Null)
            ));
        }

        // Cold reopen confirms final state persists cleanly.
        let primary_cold = b91_open_primary(&primary_path);
        let replica_cold = b91_open_replica(&replica_path);
        b91_assert_kv_state_parity(
            &primary_cold,
            "sample",
            &[("item", reddb_types::Value::text("final"))],
            &[],
            "savepoint/rollback primary cold",
        );
        b91_assert_kv_state_parity(
            &replica_cold,
            "sample",
            &[("item", reddb_types::Value::text("final"))],
            &[],
            "savepoint/rollback replica cold",
        );
    }

    #[test]
    fn b91b_autocommit_kv_delete_replicates_head_and_survives_cold_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);

            primary.execute_query("CREATE KV sample").unwrap();
            primary
                .execute_query("KV PUT sample.oldkey = 'old'")
                .unwrap();
            primary
                .execute_query("KV PUT sample.keep = 'stay'")
                .unwrap();
            let (cursor, _) = b91_apply_spool_to_replica(&primary, &replica, 0);
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[
                    ("keep", reddb_types::Value::text("stay")),
                    ("oldkey", reddb_types::Value::text("old")),
                ],
                &[],
                "seed replica",
            );

            let head_before = primary.primary_replication().unwrap().current_logical_lsn();
            let del_res = primary.execute_query("KV DELETE sample.oldkey").unwrap();
            let head_after = primary.primary_replication().unwrap().current_logical_lsn();
            assert_eq!(
                head_after,
                head_before + 1,
                "autocommit KV DELETE must advance primary replication head before ACK"
            );
            let bookmark_lsn = del_res
                .bookmark
                .as_deref()
                .map(|bm| {
                    crate::replication::CausalBookmark::decode(bm)
                        .expect("bookmark")
                        .commit_lsn()
                })
                .expect("KV DELETE must return causal commit bookmark");
            assert_eq!(bookmark_lsn, head_after);

            // Follow with witness writes to verify strict causal ordering.
            primary.execute_query("KV PUT sample.w1 = 'one'").unwrap();
            primary.execute_query("KV PUT sample.w2 = 'two'").unwrap();
            let (_, applied) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            assert_eq!(applied.len(), 3);
            assert_eq!(applied[0].operation, ChangeOperation::Delete);
            assert_eq!(applied[0].collection, "sample");

            let expected = [
                ("keep", reddb_types::Value::text("stay")),
                ("w1", reddb_types::Value::text("one")),
                ("w2", reddb_types::Value::text("two")),
            ];
            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &expected,
                &["oldkey"],
                "primary after delete",
            );
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &expected,
                &["oldkey"],
                "replica live after delete",
            );

            primary.checkpoint().unwrap();
            replica.checkpoint().unwrap();
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &expected,
                &["oldkey"],
                "replica post-checkpoint after delete",
            );
        }

        let primary_cold = b91_open_primary(&primary_path);
        let replica_cold = b91_open_replica(&replica_path);
        let expected = [
            ("keep", reddb_types::Value::text("stay")),
            ("w1", reddb_types::Value::text("one")),
            ("w2", reddb_types::Value::text("two")),
        ];
        b91_assert_kv_state_parity(
            &primary_cold,
            "sample",
            &expected,
            &["oldkey"],
            "primary cold reopen after delete",
        );
        b91_assert_kv_state_parity(
            &replica_cold,
            "sample",
            &expected,
            &["oldkey"],
            "replica cold reopen after delete",
        );
    }

    #[test]
    fn b91b_autocommit_kv_invalidate_tags_and_wal_failure_rollback_atomicity() {
        let dir = tempfile::tempdir().unwrap();
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        {
            let primary = b91_open_primary(&primary_path);
            let replica = b91_open_replica(&replica_path);

            primary.execute_query("CREATE KV sample").unwrap();
            primary
                .execute_query("KV PUT sample.t1 = 'v1' TAGS [grp, shared]")
                .unwrap();
            primary
                .execute_query("KV PUT sample.t2 = 'v2' TAGS [grp]")
                .unwrap();
            primary
                .execute_query("KV PUT sample.t3 = 'v3' TAGS [other]")
                .unwrap();
            let (cursor, _) = b91_apply_spool_to_replica(&primary, &replica, 0);

            // Inject a WAL write failure during autocommit KV DELETE:
            // must return Err, NOT advance replication head, and restore t3 in memory.
            let head_before = primary.primary_replication().unwrap().current_logical_lsn();
            primary
                .db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            let err = primary.execute_query("KV DELETE sample.t3");
            assert!(err.is_err(), "injected WAL error must fail KV DELETE");
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                head_before,
                "failed KV DELETE must not advance replication head"
            );
            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &[
                    ("t1", reddb_types::Value::text("v1")),
                    ("t2", reddb_types::Value::text("v2")),
                    ("t3", reddb_types::Value::text("v3")),
                ],
                &[],
                "primary restored after failed KV DELETE",
            );

            // Inject a WAL write failure during autocommit INVALIDATE TAGS:
            // must return Err, NOT advance head, and keep t1 & t2 intact.
            primary
                .db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            let err_tags = primary.execute_query("INVALIDATE TAGS [grp] FROM sample");
            assert!(
                err_tags.is_err(),
                "injected WAL error must fail INVALIDATE TAGS"
            );
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                head_before,
                "failed INVALIDATE TAGS must not advance replication head"
            );
            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &[
                    ("t1", reddb_types::Value::text("v1")),
                    ("t2", reddb_types::Value::text("v2")),
                    ("t3", reddb_types::Value::text("v3")),
                ],
                &[],
                "primary restored after failed INVALIDATE TAGS",
            );

            // Now run INVALIDATE TAGS cleanly: deletes both t1 & t2 under one LSN.
            primary
                .execute_query("INVALIDATE TAGS [grp] FROM sample")
                .unwrap();
            assert_eq!(
                primary.primary_replication().unwrap().current_logical_lsn(),
                head_before + 1,
                "KV INVALIDATE TAGS must replicate atomically under one LSN"
            );
            let (_, applied) = b91_apply_spool_to_replica(&primary, &replica, cursor);
            assert_eq!(applied.len(), 1);
            assert_eq!(applied[0].operation, ChangeOperation::Transaction);
            let members: Vec<ChangeRecord> = applied[0]
                .refresh_records
                .as_ref()
                .expect("invalidate tags tx members")
                .iter()
                .map(|raw| ChangeRecord::decode(raw).unwrap())
                .collect();
            assert_eq!(members.len(), 2);
            assert!(members
                .iter()
                .all(|m| m.operation == ChangeOperation::Delete));

            b91_assert_kv_state_parity(
                &primary,
                "sample",
                &[("t3", reddb_types::Value::text("v3"))],
                &["t1", "t2"],
                "primary after invalidate tags",
            );
            b91_assert_kv_state_parity(
                &replica,
                "sample",
                &[("t3", reddb_types::Value::text("v3"))],
                &["t1", "t2"],
                "replica after invalidate tags",
            );

            primary.checkpoint().unwrap();
            replica.checkpoint().unwrap();
        }

        let primary_cold = b91_open_primary(&primary_path);
        let replica_cold = b91_open_replica(&replica_path);
        b91_assert_kv_state_parity(
            &primary_cold,
            "sample",
            &[("t3", reddb_types::Value::text("v3"))],
            &["t1", "t2"],
            "primary cold reopen after invalidate tags",
        );
        b91_assert_kv_state_parity(
            &replica_cold,
            "sample",
            &[("t3", reddb_types::Value::text("v3"))],
            &["t1", "t2"],
            "replica cold reopen after invalidate tags",
        );
    }
}
