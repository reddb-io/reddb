use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::runtime::execution_context::current_connection_id;
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::{
    PendingResultCacheAppend, PreparedBulkWalAction, StoreWalCaptureGuard, TheseRows,
};
use crate::storage::unified::{DeferredStoreWalActions, EntityData, RowData};
use crate::storage::{Metadata, StoreError};
use reddb_engine::storage::store_wal::StoreWalAction;
use reddb_file::PrimaryReplicaFilePlan;
use reddb_types::Value;
use reddb_wire::replication::ChangeRecordJsonValue;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const OUTBOX_COLLECTION: &str = "red.storage.metadata";
const OUTBOX_KEY: &str = "replication.transaction_outbox";
const OUTBOX_BINARY_MAGIC: &[u8; 4] = b"RBO1";
const OUTBOX_COMPRESSED_MAGIC: &[u8; 4] = b"RBO2";
const OUTBOX_COMPRESS_MIN_RECORDS: usize = 4;
const OUTBOX_COMPRESS_MIN_BYTES: usize = 1_024;
const MAX_OUTBOX_DECOMPRESSED_BYTES: usize = MAX_PENDING_BYTES * 2;
const WAL_BATCH_LIMIT: usize = PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT;
pub(crate) const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_PENDING_RECORDS: usize = 65_536;

#[derive(Default)]
pub(super) struct PrimaryOutboxTracker {
    seeded: bool,
    ready_to_publish: BTreeMap<u64, ReadyOutbox>,
    unretired: VecDeque<(u64, EntityId)>,
    inflight_wal_coords: HashMap<u64, (usize, u64, u64)>,
}

struct ReadyOutbox {
    xid: u64,
    last_lsn: u64,
    records: Vec<DurableLogicalRecord>,
}

impl PrimaryOutboxTracker {
    fn invalidate(&mut self) {
        self.seeded = false;
        self.ready_to_publish.clear();
        self.unretired.clear();
        self.inflight_wal_coords.clear();
    }
    fn seed(&mut self, mut unretired: Vec<(u64, EntityId)>) {
        unretired.sort_unstable_by_key(|&(lsn, id)| (lsn, id.raw()));
        self.ready_to_publish.clear();
        self.unretired = unretired.into();
        self.seeded = true;
    }
    fn record_ready(&mut self, xid: u64, outbox: LoggedOutbox) {
        if self.seeded {
            self.unretired.push_back((outbox.last_lsn, outbox.id));
            self.ready_to_publish.insert(
                outbox.first_lsn,
                ReadyOutbox {
                    xid,
                    last_lsn: outbox.last_lsn,
                    records: outbox.records,
                },
            );
        }
    }
}

fn row_u64(row: &RowData, field: &str) -> Option<u64> {
    match row.get_field(field) {
        Some(Value::UnsignedInteger(v)) => Some(*v),
        _ => None,
    }
}

fn is_outbox_row(row: &RowData) -> bool {
    row.get_field("key").and_then(|v| v.as_text()) == Some(OUTBOX_KEY)
}

fn transport_limit() -> usize {
    crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024)
}

fn exceeds_transport_limit(len: usize) -> bool {
    len.saturating_mul(2).saturating_add(96) > transport_limit()
}

fn within_pending_limits(records: &[ChangeRecord], compact: bool) -> bool {
    let bytes: usize = records
        .iter()
        .map(|r| {
            if compact {
                r.encode_compact().len()
            } else {
                r.encode().len()
            }
        })
        .sum();
    records.len() <= MAX_PENDING_RECORDS && bytes <= MAX_PENDING_BYTES
}

fn outbox_delete_action(id: EntityId) -> StoreWalAction {
    StoreWalAction::DeleteEntityRecord {
        collection: OUTBOX_COLLECTION.into(),
        entity_id: id.raw(),
    }
}

fn apply_retired_deletes(store: &UnifiedStore, deletes: &[StoreWalAction]) {
    for action in deletes {
        let _ = store.apply_replayed_action(action, true);
    }
}

fn queue_entity_kind(collection: &str) -> &'static str {
    if collection == super::queue_storage_index::META_COLLECTION {
        "queue_meta"
    } else {
        "queue_message"
    }
}

fn is_catalog_create(record: &ChangeRecord) -> bool {
    record.operation == ChangeOperation::Transaction
        && record
            .metadata
            .as_ref()
            .and_then(|value| value.as_str())
            .and_then(ChangeOperation::from_wire_str)
            .is_some_and(ChangeOperation::is_catalog_create)
}

fn encode_outbox_payload_rbo1_into(out: &mut Vec<u8>, records: &[DurableLogicalRecord]) {
    let total_len = 8 + records
        .iter()
        .map(|record| 4 + record.bytes.len())
        .sum::<usize>();
    out.clear();
    out.reserve(total_len);
    out.extend_from_slice(OUTBOX_BINARY_MAGIC);
    out.extend_from_slice(&(records.len() as u32).to_le_bytes());
    for record in records {
        out.extend_from_slice(&(record.bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&record.bytes);
    }
}

fn encode_outbox_payload_binary(records: &[DurableLogicalRecord]) -> Vec<u8> {
    let total_len = 8 + records
        .iter()
        .map(|record| 4 + record.bytes.len())
        .sum::<usize>();
    if records.len() >= OUTBOX_COMPRESS_MIN_RECORDS
        && (OUTBOX_COMPRESS_MIN_BYTES..=MAX_OUTBOX_DECOMPRESSED_BYTES).contains(&total_len)
    {
        let mut raw = Vec::new();
        encode_outbox_payload_rbo1_into(&mut raw, records);
        if raw.len() <= MAX_OUTBOX_DECOMPRESSED_BYTES {
            if let Ok(raw_len_u32) = u32::try_from(raw.len()) {
                let compressed = lz4_flex::block::compress(&raw);
                if 12usize.saturating_add(compressed.len())
                    < raw.len().saturating_sub(raw.len() / 5)
                {
                    let crc = crc32fast::hash(&raw);
                    let mut out = Vec::with_capacity(12 + compressed.len());
                    out.extend_from_slice(OUTBOX_COMPRESSED_MAGIC);
                    out.extend_from_slice(&raw_len_u32.to_le_bytes());
                    out.extend_from_slice(&crc.to_le_bytes());
                    out.extend_from_slice(&compressed);
                    return out;
                }
            }
        }
        return raw;
    }
    let mut out = Vec::new();
    encode_outbox_payload_rbo1_into(&mut out, records);
    out
}

fn decode_outbox_payload_rbo1(raw: &[u8]) -> Result<Vec<DurableLogicalRecord>, String> {
    if raw.len() < 8 || &raw[..4] != OUTBOX_BINARY_MAGIC {
        return Err("invalid binary replication outbox header".into());
    }
    let at = |i| u32::from_le_bytes(raw[i..i + 4].try_into().unwrap()) as usize;
    let (count, mut cur) = (at(4), 8usize);
    let mut recs = Vec::with_capacity(count.min(raw.len().saturating_sub(8) / 4));
    for _ in 0..count {
        if raw.len() - cur < 4 {
            return Err("truncated binary replication outbox length".into());
        }
        let len = at(cur);
        cur += 4;
        if len > raw.len() - cur {
            return Err("truncated binary replication outbox record".into());
        }
        recs.push(DurableLogicalRecord::decode_bytes(
            raw[cur..cur + len].to_vec(),
        )?);
        cur += len;
    }
    if cur != raw.len() {
        return Err("trailing bytes in binary replication outbox".into());
    }
    Ok(recs)
}

fn decode_outbox_payload_value(value: Option<&Value>) -> Result<Vec<DurableLogicalRecord>, String> {
    match value {
        Some(Value::Blob(raw)) if raw.len() >= 12 && &raw[..4] == OUTBOX_COMPRESSED_MAGIC => {
            let raw_len = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
            let expected_crc = u32::from_le_bytes(raw[8..12].try_into().unwrap());
            if !(8..=MAX_OUTBOX_DECOMPRESSED_BYTES).contains(&raw_len) {
                return Err("compressed binary replication outbox length out of bounds".into());
            }
            let decompressed = lz4_flex::block::decompress(&raw[12..], raw_len)
                .map_err(|e| format!("invalid compressed binary replication outbox: {e}"))?;
            if decompressed.len() != raw_len {
                return Err("compressed binary replication outbox size mismatch".into());
            }
            if crc32fast::hash(&decompressed) != expected_crc {
                return Err("compressed binary replication outbox checksum mismatch".into());
            }
            decode_outbox_payload_rbo1(&decompressed)
        }
        Some(Value::Blob(raw)) => decode_outbox_payload_rbo1(raw),
        Some(Value::Text(p)) => crate::serde_json::from_str::<Vec<String>>(p)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(DurableLogicalRecord::decode)
            .collect(),
        _ => Err("invalid replication outbox".into()),
    }
}

struct DurableLogicalRecord {
    lsn: u64,
    bytes: Vec<u8>,
    catalog_transaction: Option<ChangeRecord>,
}

impl DurableLogicalRecord {
    fn from_record(record: &ChangeRecord) -> Self {
        Self {
            lsn: record.lsn,
            bytes: record.encode_compact(),
            catalog_transaction: is_catalog_create(record).then(|| record.clone()),
        }
    }
    fn decode(payload: String) -> Result<Self, String> {
        Self::decode_bytes(payload.into_bytes())
    }
    fn decode_bytes(bytes: Vec<u8>) -> Result<Self, String> {
        let record = ChangeRecord::decode(&bytes)?;
        let lsn = record.lsn;
        Ok(Self {
            lsn,
            bytes,
            catalog_transaction: is_catalog_create(&record).then_some(record),
        })
    }
}

thread_local! {
    static COMMIT_RECEIPTS: std::cell::RefCell<Vec<(usize, Option<u64>, bool)>> =
        const { std::cell::RefCell::new(Vec::new()) };
    #[cfg(all(test, debug_assertions))]
    pub(crate) static TEST_REPLICATION_CRASH_AT: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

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
    fn reserve_bytes(&mut self, record: &ChangeRecord) -> RedDBResult<()> {
        let bytes = record.encode_compact().len();
        if self.rejected
            || self.records.len() >= MAX_PENDING_RECORDS
            || self.encoded_bytes.saturating_add(bytes) > MAX_PENDING_BYTES
        {
            self.rejected = true;
            return Err(Self::limit_error());
        }
        self.encoded_bytes += bytes;
        Ok(())
    }
    fn push(&mut self, xid: u64, record: ChangeRecord, rows: Option<TheseRows>) -> RedDBResult<()> {
        self.reserve_bytes(&record)?;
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
        self.reserve_bytes(&record)?;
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
        RedDBError::invalid_op(
            "transaction replication buffer limit exceeded; ROLLBACK is required",
        )
    }
}

pub(crate) struct PendingPrimaryOutbox {
    cdc_lsn: u64,
    logged: LoggedOutbox,
    retired_deletes: Vec<StoreWalAction>,
    wal_coords: Option<(usize, u64, u64)>,
}

struct LoggedOutbox {
    id: EntityId,
    first_lsn: u64,
    last_lsn: u64,
    records: Vec<DurableLogicalRecord>,
}

impl LoggedOutbox {
    fn new(id: EntityId, records: Vec<DurableLogicalRecord>) -> Self {
        let first_lsn = records.first().expect("nonempty outbox").lsn;
        let last_lsn = records.last().expect("nonempty outbox").lsn;
        Self {
            id,
            first_lsn,
            last_lsn,
            records,
        }
    }
    fn row(&self, xid: u64, cdc_lsn: u64) -> (UnifiedEntity, bool) {
        let payload = encode_outbox_payload_binary(&self.records);
        let compressed = payload.starts_with(OUTBOX_COMPRESSED_MAGIC);
        let named = [
            ("key".into(), Value::text(OUTBOX_KEY)),
            ("value".into(), Value::Blob(payload)),
            ("cdc_lsn".into(), Value::UnsignedInteger(cdc_lsn)),
            ("last_lsn".into(), Value::UnsignedInteger(self.last_lsn)),
        ]
        .into_iter()
        .collect();
        let mut row = UnifiedEntity::new(
            self.id,
            EntityKind::TableRow {
                table: Arc::from(OUTBOX_COLLECTION),
                row_id: 0,
            },
            EntityData::Row(RowData {
                named: Some(Box::new(named)),
                ..Default::default()
            }),
        );
        row.set_xmin(xid);
        (row, compressed)
    }
    fn removal(&self) -> StoreWalAction {
        outbox_delete_action(self.id)
    }
}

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

#[derive(Default)]
#[must_use = "the batch may not be on disk yet"]
pub(crate) struct LoggedRecords {
    last_lsn: u64,
    outboxes: Vec<LoggedOutbox>,
    retired_deletes: Vec<StoreWalAction>,
    pending_wal: Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>,
    wal_coords: Option<(usize, u64, u64)>,
}

pub(crate) struct StatementRecords<'a> {
    runtime: &'a RedDBRuntime,
    changes: u64,
    pub(super) last_lsn: u64,
    wal_coords: Option<(usize, u64, u64)>,
    retired_deletes: Vec<StoreWalAction>,
}

impl StatementRecords<'_> {
    pub(crate) fn record_logged(&mut self, logged: (u64, Option<(usize, u64, u64)>)) {
        self.last_lsn = logged.0;
        self.wal_coords = logged.1;
    }
    pub(crate) fn record_logged_with_retired(
        &mut self,
        logged: (u64, Option<(usize, u64, u64)>, Vec<StoreWalAction>),
    ) {
        self.last_lsn = logged.0;
        self.wal_coords = logged.1;
        if !logged.2.is_empty() {
            self.retired_deletes.extend(logged.2);
        }
    }
    pub(crate) fn announce_update(
        self,
        collection: &str,
        entity: &UnifiedEntity,
        changed_columns: Option<Vec<String>>,
    ) -> RedDBResult<u64> {
        self.runtime.invalidate_result_cache();
        let lsn = self.runtime.inner.cdc.emit_with_columns(
            ChangeOperation::Update,
            collection,
            entity.logical_id().raw(),
            "entity",
            changed_columns,
        );
        self.send()?;
        Ok(lsn)
    }
    pub(super) fn ship_now(&mut self) -> RedDBResult<()> {
        self.runtime.send_logged_records_with_coords(
            std::mem::take(&mut self.last_lsn),
            self.wal_coords.take(),
        )
    }
    pub(super) fn finish_retired(&mut self) {
        if !self.retired_deletes.is_empty() {
            let retired = std::mem::take(&mut self.retired_deletes);
            let store = self.runtime.inner.db.snapshot().store();
            self.runtime.apply_retired_under_fence(&store, &retired);
        }
    }
    pub(super) fn send(mut self) -> RedDBResult<()> {
        let res = self.ship_now();
        self.finish_retired();
        res
    }
}

impl Drop for StatementRecords<'_> {
    fn drop(&mut self) {
        self.runtime
            .inner
            .changes_to_announce
            .fetch_sub(self.changes, Ordering::AcqRel);
        let _ = self
            .runtime
            .send_logged_records_with_coords(self.last_lsn, self.wal_coords.take());
        self.finish_retired();
    }
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum StagedPrimaryOutbox {
    PendingFsync {
        wal_pending: PendingResultCacheAppend,
        wal_actions: Vec<StoreWalAction>,
        outbox: PendingPrimaryOutbox,
    },
    AlreadyDurable {
        cdc_lsn: u64,
        last_lsn: u64,
    },
}

impl RedDBRuntime {
    fn append_wal(store: &UnifiedStore, actions: DeferredStoreWalActions) -> RedDBResult<()> {
        store
            .append_deferred_store_wal_actions(actions)
            .map_err(RedDBError::internal)
    }
    fn with_pending_logical<R>(
        &self,
        conn: u64,
        f: impl FnOnce(&mut PendingLogicalChanges) -> R,
    ) -> R {
        f(self
            .inner
            .pending_logical_records
            .lock()
            .entry(conn)
            .or_default())
    }
    fn now_term(&self) -> (u64, u64) {
        (
            self.current_replication_term(),
            crate::utils::now_unix_millis(),
        )
    }
    fn deferred_xid(&self) -> Option<u64> {
        self.current_xid()
            .filter(|_| UnifiedStore::deferred_store_wal_capture_active())
            .map(OpenXid::for_bookkeeping)
    }
    fn min_inflight_lsn(&self) -> u64 {
        self.inner
            .pending_outbox_lsns
            .lock()
            .first()
            .copied()
            .unwrap_or(u64::MAX)
    }
    fn alloc_lsn_range(&self, count: u64) -> RedDBResult<(u64, u64)> {
        let prev = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
        let first = prev
            .checked_add(1)
            .ok_or_else(|| RedDBError::internal("logical replication LSN exhausted"))?;
        let last = prev
            .checked_add(count)
            .ok_or_else(|| RedDBError::internal("logical replication LSN exhausted"))?;
        Ok((first, last))
    }
    fn delete_record(
        &self,
        col: &str,
        id: EntityId,
        kind: &str,
        lsn: u64,
        (term, timestamp): (u64, u64),
        capture: bool,
    ) -> ChangeRecord {
        let mut r = ChangeRecord {
            term,
            lsn,
            timestamp,
            operation: ChangeOperation::Delete,
            collection: col.to_string(),
            entity_id: id.raw(),
            entity_kind: kind.into(),
            ..Default::default()
        };
        if capture {
            self.capture_publication(&mut r);
        }
        r
    }
    fn finish_kv_autocommit(&self, collection: &str) -> RedDBResult<()> {
        self.invalidate_result_cache_for_table(collection);
        if !self.sends_records_later() {
            self.publish_ready_outboxes_fast()
                .map_err(|error| self.stored_but_not_replicated(error))?;
        }
        Ok(())
    }
    fn apply_outboxes_to_store(
        &self,
        store: &UnifiedStore,
        outboxes: &[LoggedOutbox],
        xid: u64,
        actions: &mut DeferredStoreWalActions,
    ) -> RedDBResult<Vec<StoreWalAction>> {
        let cdc_lsn = self.cdc_lsn_to_keep();
        let retired_deletes = self.take_retired_outboxes(store);
        store.get_or_create_collection(OUTBOX_COLLECTION);
        for outbox in outboxes {
            let (row, compressed) = outbox.row(xid, cdc_lsn);
            let action = if compressed {
                StoreWalAction::upsert_entity_uncompressed(
                    OUTBOX_COLLECTION,
                    &row,
                    None,
                    store.format_version(),
                )
            } else {
                StoreWalAction::upsert_entity(OUTBOX_COLLECTION, &row, None, store.format_version())
            };
            let applied = match &action {
                StoreWalAction::UpsertEntityRecord { record, .. } => {
                    store.apply_prepared_upsert_direct(OUTBOX_COLLECTION, row, record, true)
                }
                _ => store.apply_replayed_action(&action, true),
            };
            if let Err(err) = applied {
                self.inner.outbox_tracker.lock().invalidate();
                return Err(RedDBError::Internal(err.to_string()));
            }
            actions.push(action);
        }
        for delete_action in &retired_deletes {
            actions.push(delete_action.clone());
        }
        Ok(retired_deletes)
    }
    fn rollback_failed_outboxes(
        &self,
        store: &UnifiedStore,
        outboxes: &[LoggedOutbox],
        clear_pending: bool,
    ) -> RedDBResult<()> {
        self.inner.outbox_tracker.lock().invalidate();
        if clear_pending {
            self.forget_pending_outboxes(outboxes.iter().map(|o| o.last_lsn));
        }
        for outbox in outboxes {
            store
                .apply_replayed_action(&outbox.removal(), true)
                .map_err(RedDBError::internal)?;
        }
        Ok(())
    }
    pub(crate) fn next_logical_transaction_lsn(&self) -> RedDBResult<Option<u64>> {
        self.primary_replication()
            .map(|_| {
                assert!(self
                    .db()
                    .store()
                    .vault_publication_lock
                    .is_owned_by_current_thread());
                Ok(self.alloc_lsn_range(1)?.0)
            })
            .transpose()
    }
    pub(super) fn stage_or_publish_logical_record(&self, record: ChangeRecord) -> RedDBResult<()> {
        self.stage_logical_records(vec![record], false)
    }
    pub(super) fn stage_or_publish_logical_records(
        &self,
        records: Vec<ChangeRecord>,
    ) -> RedDBResult<()> {
        self.stage_logical_records(records, false)
    }
    fn stage_logical_records(
        &self,
        mut records: Vec<ChangeRecord>,
        defer: bool,
    ) -> RedDBResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        for record in &mut records {
            self.capture_publication(record);
        }
        if let Some(xid) = self.deferred_xid() {
            let rows: Vec<_> = records.iter().map(|r| self.rows_of(r)).collect();
            return self.with_pending_logical(current_connection_id(), |e| {
                for (rec, row) in records.into_iter().zip(rows) {
                    e.push(xid, rec, row)?;
                }
                Ok(())
            });
        }
        if self.primary_replication().is_none() || self.keep_records_for_statement(&mut records) {
            return Ok(());
        }
        let target_lsn =
            self.persist_logical_outbox_grouped(records, 0, DeferredStoreWalActions::default())?;
        if defer {
            return Ok(());
        }
        self.send_logged_records(target_lsn)
    }
    fn queue_record(
        &self,
        store: &UnifiedStore,
        (term, timestamp): (u64, u64),
        op: ChangeOperation,
        col: String,
        id: EntityId,
        row: Option<(&UnifiedEntity, Option<&Metadata>)>,
    ) -> ChangeRecord {
        use crate::application::entity::metadata_to_json;
        use crate::replication::cdc::server_json_to_wire_json;
        let kind = queue_entity_kind(&col);
        let mut r = ChangeRecord {
            term,
            timestamp,
            operation: op,
            collection: col,
            entity_id: id.raw(),
            entity_kind: kind.into(),
            entity_bytes: row
                .map(|(e, _)| UnifiedStore::serialize_entity(e, store.format_version())),
            metadata: row.and_then(|(_, m)| m.map(metadata_to_json).map(server_json_to_wire_json)),
            ..Default::default()
        };
        self.capture_publication(&mut r);
        r
    }
    pub(super) fn publish_queue_retirement(
        &self,
        rows: crate::storage::unified::store::RowPublication,
    ) -> RedDBResult<()> {
        let (store, rep, tt) = (
            self.db().store(),
            self.primary_replication().is_some(),
            self.now_term(),
        );
        let (mut recs, mut changes) = (Vec::new(), Vec::new());
        let mut add =
            |op, col: &str, id: EntityId, row: Option<(&UnifiedEntity, Option<&Metadata>)>| {
                changes.push((op, col.to_owned(), id, queue_entity_kind(col)));
                if rep {
                    recs.push(self.queue_record(&store, tt, op, col.to_owned(), id, row));
                }
            };
        for (col, id) in &rows.deletes {
            add(ChangeOperation::Delete, col, *id, None);
        }
        for (col, e, _) in &rows.replacements {
            add(ChangeOperation::Delete, col, e.id, None);
        }
        for (col, e, m) in rows.replacements.iter().chain(&rows.inserts) {
            add(ChangeOperation::Insert, col, e.id, Some((e, m.as_ref())));
        }
        if rep {
            crate::bail_if!(
                !within_pending_limits(&recs, false),
                PendingLogicalChanges::limit_error()
            );
            let env = ChangeRecord::for_transaction(0, tt.1, recs).with_term(tt.0);
            crate::bail_if!(
                exceeds_transport_limit(env.encode().len()),
                RedDBError::invalid_op("queue promotion exceeds replication transport limit")
            );
            store.publish_rows_with_outbox(rows, |acts| {
                self.persist_logical_outbox(vec![env], 0, acts)
                    .map_err(|e| StoreError::Internal(e.to_string()))
            })?;
        } else {
            store.publish_rows(rows)?;
        }
        for (op, col, id, kind) in changes {
            self.inner.cdc.emit(op, &col, id.raw(), kind);
            self.invalidate_result_cache_for_table(&col);
        }
        Ok(())
    }
    pub(super) fn stage_queue_changes(
        &self,
        changes: super::vcs_queue::Changes,
    ) -> RedDBResult<super::vcs_queue::StagedChanges<'_>> {
        let (store, rep, tt) = (
            self.db().store(),
            self.primary_replication().is_some(),
            self.now_term(),
        );
        let (ins, del): (Vec<_>, Vec<_>) = changes
            .into_iter()
            .partition(|(op, _, _)| *op == ChangeOperation::Insert);
        let (mut staged, mut recs) = (Vec::new(), Vec::new());
        for (op, col, id) in ins.into_iter().chain(del) {
            let kind = queue_entity_kind(&col);
            if !rep && kind == "queue_meta" {
                continue;
            }
            let row = if op == ChangeOperation::Insert {
                let Some(e) = store.get(&col, id) else {
                    continue;
                };
                Some((e, store.get_metadata(&col, id)))
            } else {
                None
            };
            staged.push((op, col.clone(), id, kind));
            if rep {
                let rr = row.as_ref().map(|(e, m)| (e, m.as_ref()));
                recs.push(self.queue_record(&store, tt, op, col, id, rr));
            }
        }
        self.inner
            .changes_to_announce
            .fetch_add(staged.len() as u64, Ordering::AcqRel);
        let out = super::vcs_queue::StagedChanges {
            runtime: self,
            changes: staged,
        };
        if self.current_xid().is_some() {
            self.stage_or_publish_logical_records(recs)?;
            return Ok(out);
        }
        let limit = (transport_limit() / 4).min(MAX_PENDING_BYTES);
        let (mut parts, mut bytes): (Vec<Vec<ChangeRecord>>, usize) = (Vec::new(), 0);
        for rec in recs {
            let sz = rec.encode().len();
            match parts.last_mut() {
                Some(p) if p.len() < MAX_PENDING_RECORDS && bytes + sz <= limit => {
                    bytes += sz;
                    p.push(rec);
                }
                _ => {
                    bytes = sz;
                    parts.push(vec![rec]);
                }
            }
        }
        let grouped = parts
            .into_iter()
            .map(|mut p| match p.len() {
                1 => p.remove(0),
                _ => ChangeRecord::for_transaction(0, tt.1, p).with_term(tt.0),
            })
            .collect();
        self.stage_or_publish_logical_records(grouped)?;
        Ok(out)
    }
    fn sends_records_later(&self) -> bool {
        COMMIT_RECEIPTS.with(|frames| {
            frames.borrow().last().is_some_and(|(owner, _, later)| {
                *later && *owner == Arc::as_ptr(&self.inner) as usize
            })
        })
    }
    pub(super) fn stage_keyed_logical_record(&self, record: ChangeRecord) -> RedDBResult<()> {
        self.stage_logical_records(vec![record], self.sends_records_later())
    }
    #[cfg(target_family = "wasm")]
    pub(crate) fn capture_publication(&self, _record: &mut ChangeRecord) {}
    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn capture_publication(&self, record: &mut ChangeRecord) {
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
                            reddb_wire::postgres::pg_type_oid(&col.data_type),
                            def.primary_key.contains(&col.name),
                        )
                    })
                    .collect(),
            });
        }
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
        let mut r = self.delete_record(collection, id, "entity", 0, self.now_term(), true);
        r.old_key = Some(key);
        let rows = self.rows_of(&r);
        self.with_pending_logical(current_connection_id(), |p| p.push(xid, r, rows))
    }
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
        let r = self.delete_record(collection, old_id, "kv", 0, self.now_term(), true);
        let rows = self.rows_of(&r);
        self.with_pending_logical(current_connection_id(), |p| {
            p.insert_before_matching_insert(xid, collection, new_id, r, rows)
        })
    }
    pub(super) fn delete_kv_entities_autocommit_atomic(
        &self,
        col: &str,
        ids: &[EntityId],
    ) -> RedDBResult<Vec<EntityId>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let store = self.inner.db.snapshot().store();
        let rep = self.primary_replication().is_some();
        if !rep || self.current_xid().is_some() || UnifiedStore::deferred_store_wal_capture_active()
        {
            let mut del = Vec::with_capacity(ids.len());
            for &id in ids {
                if store.delete(col, id).map_err(RedDBError::internal)? {
                    del.push(id);
                }
            }
            if rep && self.current_xid().is_none() {
                self.cdc_emit_batch_no_cache_invalidate(ChangeOperation::Delete, col, &del, "kv")?;
            }
            return Ok(del);
        }
        let deleted_ids = {
            let _storage = store.vault_publication_lock.lock();
            let mut targets = Vec::with_capacity(ids.len());
            for &id in ids {
                if let Some((e, m)) = store
                    .try_get_with_metadata(col, id, usize::MAX)
                    .map_err(RedDBError::internal)?
                {
                    targets.push((id, e, m));
                }
            }
            if targets.is_empty() {
                return Ok(Vec::new());
            }
            let restore = |pre: &[(EntityId, UnifiedEntity, Option<Metadata>)]| {
                for (_, e, m) in pre {
                    let a =
                        StoreWalAction::upsert_entity(col, e, m.as_ref(), store.format_version());
                    let _ = store.apply_replayed_action(&a, true);
                }
            };
            let mut del = Vec::with_capacity(targets.len());
            let cap = StoreWalCaptureGuard::begin(None);
            for (id, e, m) in targets {
                match store.delete(col, id) {
                    Ok(true) => del.push((id, e, m)),
                    Ok(false) => {}
                    Err(err) => {
                        drop(cap);
                        restore(&del);
                        return Err(RedDBError::Internal(err.to_string()));
                    }
                }
            }
            let acts = cap.finish();
            if del.is_empty() {
                return Ok(Vec::new());
            }
            let tt = self.now_term();
            let recs: Vec<_> = del
                .iter()
                .map(|&(id, ..)| {
                    let lsn = self
                        .inner
                        .cdc
                        .emit(ChangeOperation::Delete, col, id.raw(), "kv");
                    self.delete_record(col, id, "kv", lsn, tt, true)
                })
                .collect();
            let outbox = if recs.len() > 1 && within_pending_limits(&recs, false) {
                vec![ChangeRecord::for_transaction(0, tt.1, recs).with_term(tt.0)]
            } else {
                recs
            };
            if let Err(err) = self.persist_logical_outbox(outbox, 0, acts) {
                restore(&del);
                return Err(err);
            }
            del.into_iter().map(|(id, ..)| id).collect()
        };
        self.finish_kv_autocommit(col)?;
        Ok(deleted_ids)
    }
    pub(super) fn tombstone_kv_entity_autocommit_atomic(
        &self,
        col: &str,
        id: EntityId,
        xid: u64,
        prev_xmax: u64,
        epoch: Option<u64>,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        {
            let _storage = store.vault_publication_lock.lock();
            let Some(mgr) = store.get_collection(col) else {
                return Ok(());
            };
            let mut ent = mgr
                .try_get(id, usize::MAX)?
                .ok_or_else(|| RedDBError::NotFound(id.to_string()))?;
            let orig = ent.clone();
            let set_x = |e: &mut UnifiedEntity, x| match epoch {
                Some(ep) => e.set_branch_xmax(ep, x),
                None => e.set_xmax(x),
            };
            set_x(&mut ent, xid);
            let cap = StoreWalCaptureGuard::begin(None);
            mgr.update(ent.clone())
                .map_err(|e| crate::err!(Internal, "{e:?}"))?;
            if let Err(err) = store.persist_entities_to_pager(col, std::slice::from_ref(&ent)) {
                drop(cap);
                let _ = mgr.update(orig);
                return Err(RedDBError::Internal(err.to_string()));
            }
            let acts = cap.finish();
            let lsn = self
                .inner
                .cdc
                .emit(ChangeOperation::Delete, col, id.raw(), "kv");
            let rec = self.delete_record(col, id, "kv", lsn, self.now_term(), true);
            if let Err(err) = self.persist_logical_outbox(vec![rec], 0, acts) {
                let mut restored = orig;
                set_x(&mut restored, prev_xmax);
                let _ = mgr.update(restored);
                return Err(err);
            }
            store.context_index().remove_entity(id);
        }
        self.finish_kv_autocommit(col)
    }
    pub(super) fn commit_transactional_replication(
        &self,
        conn: u64,
        actions: DeferredStoreWalActions,
    ) -> RedDBResult<()> {
        let (store, snaps) = (self.inner.db.snapshot().store(), self.snapshot_manager());
        let pending = self
            .inner
            .pending_logical_records
            .lock()
            .remove(&conn)
            .unwrap_or_default();
        crate::bail_if!(pending.rejected, PendingLogicalChanges::limit_error());
        let retained: Vec<_> = pending
            .records
            .into_iter()
            .filter(|(x, _, rows)| {
                !snaps.is_aborted(*x) && rows.as_ref().is_none_or(|r| r.are_still_there(&store))
            })
            .map(|(x, r, _)| (x, r))
            .collect();
        let mut xid = retained.first().map(|(x, _)| *x).unwrap_or(0);
        let staged_del: HashSet<_> = retained
            .iter()
            .filter(|(_, r)| r.operation == ChangeOperation::Delete && r.old_key.is_some())
            .map(|(x, r)| (*x, r.collection.clone(), r.entity_id))
            .collect();
        let mut recs: Vec<_> = retained.into_iter().map(|(_, r)| r).collect();
        if self.primary_replication().is_some() {
            self.log_transaction_changes(conn);
            for (col, id, tx, ..) in self
                .inner
                .pending_tombstones
                .read()
                .get(&conn)
                .into_iter()
                .flatten()
            {
                if snaps.is_aborted(*tx) {
                    continue;
                }
                if xid == 0 {
                    xid = *tx;
                }
                self.note_deleted_tenants(ChangeOperation::Delete, col, &[*id]);
                let lsn = self
                    .inner
                    .cdc
                    .emit(ChangeOperation::Delete, col, id.raw(), "entity");
                if !staged_del.contains(&(*tx, col.clone(), id.raw())) {
                    recs.push(self.delete_record(col, *id, "entity", lsn, self.now_term(), false));
                }
            }
        }
        if recs.is_empty() {
            return Self::append_wal(&store, actions);
        }
        self.persist_logical_outbox(recs, xid, actions)
    }
    pub(crate) fn can_fuse_autocommit_primary_insert(&self) -> bool {
        self.primary_replication().is_some()
            && self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
    }
    fn begin_autocommit_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        entity_kind: &str,
        entity_bytes: Option<Vec<u8>>,
        metadata: Option<ChangeRecordJsonValue>,
    ) -> (u64, ChangeRecord) {
        let cdc_lsn = self.inner.cdc.emit(
            ChangeOperation::Insert,
            collection,
            entity_id.raw(),
            entity_kind,
        );
        self.invalidate_result_cache_for_table(collection);
        let (term, timestamp) = self.now_term();
        let mut record = ChangeRecord {
            term,
            lsn: cdc_lsn,
            timestamp,
            operation: ChangeOperation::Insert,
            collection: collection.to_string(),
            entity_id: entity_id.raw(),
            entity_kind: entity_kind.to_string(),
            entity_bytes,
            metadata,
            ..Default::default()
        };
        self.capture_publication(&mut record);
        (cdc_lsn, record)
    }
    fn can_pipeline_strict_insert(&self, collection: &str) -> bool {
        use crate::application::collection_contract_enforcer::row_constraint_lock;
        self.db().store().effective_durability_mode() == crate::api::DurabilityMode::Strict
            && row_constraint_lock(self, collection).is_none()
            && !self.needs_constraint_publication(collection)
    }
    pub(crate) fn enqueue_autocommit_primary_outbox_with_actions(
        &self,
        collection: &str,
        entity_id: EntityId,
        entity_kind: &str,
        entity_bytes: Option<Vec<u8>>,
        row_action: Option<StoreWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let (cdc_lsn, record) =
            self.begin_autocommit_insert(collection, entity_id, entity_kind, entity_bytes, None);
        self.enqueue_staged_single_primary_record(
            cdc_lsn,
            record,
            row_action.into_iter().collect(),
            entity_kind == "row" && self.can_pipeline_strict_insert(collection),
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn enqueue_autocommit_primary_keyed_outbox_with_actions(
        &self,
        collection: &str,
        entity_id: EntityId,
        entity_kind: &str,
        entity_bytes: Vec<u8>,
        metadata: Option<ChangeRecordJsonValue>,
        replaced_id: Option<EntityId>,
        staged_actions: Vec<StoreWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let (cdc_lsn, insert_record) = self.begin_autocommit_insert(
            collection,
            entity_id,
            entity_kind,
            Some(entity_bytes),
            metadata,
        );
        let record = if let Some(previous) = replaced_id {
            let tt = (insert_record.term, insert_record.timestamp);
            let del = self.delete_record(collection, previous, entity_kind, cdc_lsn, tt, false);
            let mut env = ChangeRecord::for_refresh(
                cdc_lsn,
                tt.1,
                "",
                vec![del.encode_compact(), insert_record.encode_compact()],
            )
            .with_term(tt.0);
            env.operation = ChangeOperation::Transaction;
            env.entity_kind = "transaction".into();
            env
        } else {
            insert_record
        };
        self.enqueue_staged_single_primary_record(cdc_lsn, record, staged_actions, false)
    }
    fn sync_coalesce_target(&self, staged_count: usize) -> u8 {
        self.primary_replication().map_or(0u8, |primary| {
            u8::try_from(primary.sync_coalesce_target(staged_count)).unwrap_or(u8::MAX)
        })
    }
    fn enqueue_outboxes_to_wal_preframed(
        &self,
        store: &UnifiedStore,
        outboxes: &[LoggedOutbox],
        xid: u64,
        prepared: PreparedBulkWalAction,
        pipeline_strict_insert: bool,
    ) -> RedDBResult<(
        Vec<StoreWalAction>,
        Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>,
    )> {
        let last_lsn = outboxes.last().expect("nonempty outbox").last_lsn;
        let mut extra_actions = DeferredStoreWalActions::default();
        let retired = self.apply_outboxes_to_store(store, outboxes, xid, &mut extra_actions)?;
        replication_crash_point("before_wal");
        let staged_count = {
            let mut pending = self.inner.pending_outbox_lsns.lock();
            let others = pending.len();
            pending.extend(outboxes.iter().map(|o| o.last_lsn));
            others + 1
        };
        let pending_wal = match store.enqueue_preframed_store_wal_actions_with_sync_target(
            prepared,
            extra_actions,
            self.sync_coalesce_target(staged_count),
            pipeline_strict_insert,
        ) {
            Ok(pending) => pending,
            Err(error) => {
                self.rollback_failed_outboxes(store, outboxes, true)?;
                return Err(RedDBError::Internal(error.to_string()));
            }
        };
        self.inner
            .logical_allocated_lsn
            .store(last_lsn, Ordering::Release);
        self.note_commit_receipt(last_lsn);
        Ok((retired, pending_wal))
    }
    fn enqueue_outboxes_to_wal(
        &self,
        store: &UnifiedStore,
        outboxes: &[LoggedOutbox],
        xid: u64,
        mut actions: DeferredStoreWalActions,
        pipeline_strict_insert: bool,
    ) -> RedDBResult<(
        Vec<StoreWalAction>,
        Option<(PendingResultCacheAppend, Vec<StoreWalAction>)>,
    )> {
        let last_lsn = outboxes.last().expect("nonempty outbox").last_lsn;
        let retired = self.apply_outboxes_to_store(store, outboxes, xid, &mut actions)?;
        replication_crash_point("before_wal");
        let staged_count = {
            let mut pending = self.inner.pending_outbox_lsns.lock();
            let others = pending.len();
            pending.extend(outboxes.iter().map(|o| o.last_lsn));
            others + 1
        };
        let pending_wal = match store.enqueue_deferred_store_wal_actions_with_sync_target(
            actions,
            self.sync_coalesce_target(staged_count),
            pipeline_strict_insert,
        ) {
            Ok(pending) => pending,
            Err(error) => {
                self.rollback_failed_outboxes(store, outboxes, true)?;
                return Err(RedDBError::Internal(error.to_string()));
            }
        };
        self.inner
            .logical_allocated_lsn
            .store(last_lsn, Ordering::Release);
        self.note_commit_receipt(last_lsn);
        Ok((retired, pending_wal))
    }
    fn handle_failed_fsync(
        &self,
        store: &UnifiedStore,
        removals: impl IntoIterator<Item = StoreWalAction>,
        last_lsns: impl IntoIterator<Item = u64>,
        error: StoreError,
    ) -> RedDBError {
        self.inner.outbox_tracker.lock().invalidate();
        {
            let _storage = store.vault_publication_lock.lock();
            for removal in removals {
                let _ = store.apply_replayed_action(&removal, true);
            }
        }
        let mut last_lsns = last_lsns.into_iter().peekable();
        let lsn = last_lsns.peek().copied().unwrap_or_default();
        self.forget_pending_outboxes(last_lsns);
        if !super::lock_order::any_topology_held_by_this_thread() {
            let _ = self.publish_ready_outboxes_fast();
        }
        if store.failed_wave_may_replay() {
            tracing::error!(%error, lsn, "could not discard a failed WAL batch");
            return RedDBError::CommitUncertain {
                lsn,
                detail: crate::api::LOCAL_COMMIT_UNCERTAIN.into(),
            };
        }
        RedDBError::Internal(error.to_string())
    }
    pub(crate) fn apply_retired_under_fence_now(&self, retired_deletes: &[StoreWalAction]) {
        if !retired_deletes.is_empty() {
            let store = self.inner.db.snapshot().store();
            self.apply_retired_under_fence(&store, retired_deletes);
        }
    }
    fn apply_retired_under_fence(&self, store: &UnifiedStore, retired_deletes: &[StoreWalAction]) {
        if !retired_deletes.is_empty() {
            let _storage = store.vault_publication_lock.lock();
            apply_retired_deletes(store, retired_deletes);
        }
    }
    fn enqueue_staged_primary_outbox(
        &self,
        store: &UnifiedStore,
        cdc_lsn: u64,
        records: Vec<DurableLogicalRecord>,
        staged_actions: Vec<StoreWalAction>,
        pipeline_strict_insert: bool,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let logged = LoggedOutbox::new(store.next_entity_id(), records);
        let last_lsn = logged.last_lsn;
        let mut actions = DeferredStoreWalActions::default();
        for action in staged_actions {
            actions.push(action);
        }
        let (retired_deletes, pending_wal) = self.enqueue_outboxes_to_wal(
            store,
            std::slice::from_ref(&logged),
            0,
            actions,
            pipeline_strict_insert,
        )?;
        match pending_wal {
            Some((wal_pending, wal_actions)) => {
                let wal_coords = wal_pending.paged_wal_coords();
                if let Some(coords) = wal_coords {
                    self.inner
                        .outbox_tracker
                        .lock()
                        .inflight_wal_coords
                        .insert(last_lsn, coords);
                }
                Ok(StagedPrimaryOutbox::PendingFsync {
                    wal_pending,
                    wal_actions,
                    outbox: PendingPrimaryOutbox {
                        cdc_lsn,
                        logged,
                        retired_deletes,
                        wal_coords,
                    },
                })
            }
            None => {
                apply_retired_deletes(store, &retired_deletes);
                self.inner.outbox_tracker.lock().record_ready(0, logged);
                self.forget_pending_outboxes([last_lsn]);
                replication_crash_point("after_wal");
                Ok(StagedPrimaryOutbox::AlreadyDurable { cdc_lsn, last_lsn })
            }
        }
    }
    fn enqueue_staged_single_primary_record(
        &self,
        cdc_lsn: u64,
        mut record: ChangeRecord,
        staged_actions: Vec<StoreWalAction>,
        pipeline_strict_insert: bool,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        let _publication = self.inner.logical_publication.lock();
        record.lsn = self.alloc_lsn_range(1)?.0;
        let recs = vec![DurableLogicalRecord::from_record(&record)];
        self.enqueue_staged_primary_outbox(
            &store,
            cdc_lsn,
            recs,
            staged_actions,
            pipeline_strict_insert,
        )
    }
    fn enqueue_staged_primary_preframed_outbox(
        &self,
        store: &UnifiedStore,
        cdc_lsn: u64,
        records: Vec<DurableLogicalRecord>,
        prepared: Option<PreparedBulkWalAction>,
        pipeline_strict_insert: bool,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let Some(prepared) = prepared else {
            return self.enqueue_staged_primary_outbox(
                store,
                cdc_lsn,
                records,
                Vec::new(),
                pipeline_strict_insert,
            );
        };
        let logged = LoggedOutbox::new(store.next_entity_id(), records);
        let last_lsn = logged.last_lsn;
        let (retired_deletes, pending_wal) = self.enqueue_outboxes_to_wal_preframed(
            store,
            std::slice::from_ref(&logged),
            0,
            prepared,
            pipeline_strict_insert,
        )?;
        match pending_wal {
            Some((wal_pending, wal_actions)) => {
                let wal_coords = wal_pending.paged_wal_coords();
                if let Some(coords) = wal_coords {
                    self.inner
                        .outbox_tracker
                        .lock()
                        .inflight_wal_coords
                        .insert(last_lsn, coords);
                }
                Ok(StagedPrimaryOutbox::PendingFsync {
                    wal_pending,
                    wal_actions,
                    outbox: PendingPrimaryOutbox {
                        cdc_lsn,
                        logged,
                        retired_deletes,
                        wal_coords,
                    },
                })
            }
            None => {
                apply_retired_deletes(store, &retired_deletes);
                self.inner.outbox_tracker.lock().record_ready(0, logged);
                self.forget_pending_outboxes([last_lsn]);
                replication_crash_point("after_wal");
                Ok(StagedPrimaryOutbox::AlreadyDurable { cdc_lsn, last_lsn })
            }
        }
    }
    pub(crate) fn enqueue_autocommit_primary_preframed_batch_outbox(
        &self,
        col: &str,
        ids: &[EntityId],
        pre_term: u64,
        preencoded_rcb1: Vec<(Vec<u8>, usize)>,
        prepared: Option<PreparedBulkWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let count = ids.len();
        crate::bail_if!(
            count == 0 || count != preencoded_rcb1.len(),
            RedDBError::internal("primary preencoded batch outbox entity count mismatch")
        );
        let limit_err = || {
            RedDBError::internal(format!(
                "transaction exceeds replication buffer limit ({MAX_PENDING_RECORDS} records, {MAX_PENDING_BYTES} bytes)"
            ))
        };
        crate::bail_if!(count > MAX_PENDING_RECORDS, limit_err());
        self.invalidate_result_cache_for_table(col);
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        #[cfg(not(target_family = "wasm"))]
        if self
            .db()
            .collection_contract_arc(col)
            .is_some_and(|c| !c.pg_publications.is_empty())
        {
            drop(_storage);
            let row_action = prepared
                .map(|prep| StoreWalAction::decode(prep.action_bytes()))
                .transpose()
                .map_err(RedDBError::internal)?;
            let bytes_batch = preencoded_rcb1
                .into_iter()
                .map(|(buf, entity_start)| buf[entity_start..].to_vec())
                .collect();
            return self.enqueue_autocommit_primary_batch_outbox_with_actions(
                col,
                ids,
                "row",
                bytes_batch,
                row_action,
            );
        }
        let _publication = self.inner.logical_publication.lock();
        let live_term = self.current_replication_term();
        let (first_lsn, _) = self.alloc_lsn_range(count as u64)?;
        let (mut recs, mut total) = (Vec::with_capacity(count), 0usize);
        for (i, (mut bytes, _)) in preencoded_rcb1.into_iter().enumerate() {
            let lsn = first_lsn + i as u64;
            if live_term != pre_term {
                ChangeRecord::patch_binary_term_and_lsn(&mut bytes, live_term, lsn);
            } else {
                ChangeRecord::patch_binary_lsn(&mut bytes, lsn);
            }
            total = total.saturating_add(bytes.len());
            crate::bail_if!(total > MAX_PENDING_BYTES, limit_err());
            recs.push(DurableLogicalRecord {
                lsn,
                bytes,
                catalog_transaction: None,
            });
        }
        self.enqueue_staged_primary_preframed_outbox(
            &store,
            0,
            recs,
            prepared,
            self.can_pipeline_strict_insert(col),
        )
    }
    pub(crate) fn enqueue_autocommit_primary_batch_outbox_with_actions(
        &self,
        col: &str,
        ids: &[EntityId],
        kind: &str,
        bytes_batch: Vec<Vec<u8>>,
        row_action: Option<StoreWalAction>,
    ) -> RedDBResult<StagedPrimaryOutbox> {
        let count = ids.len();
        crate::bail_if!(
            count == 0 || count != bytes_batch.len(),
            RedDBError::internal("primary batch outbox entity count mismatch")
        );
        let limit_err = || {
            RedDBError::internal(format!(
                "transaction exceeds replication buffer limit ({MAX_PENDING_RECORDS} records, {MAX_PENDING_BYTES} bytes)"
            ))
        };
        crate::bail_if!(count > MAX_PENDING_RECORDS, limit_err());
        let (term, timestamp) = self.now_term();
        self.invalidate_result_cache_for_table(col);
        let mut probe = ChangeRecord {
            term,
            timestamp,
            operation: ChangeOperation::Insert,
            collection: col.into(),
            entity_kind: kind.into(),
            ..Default::default()
        };
        self.capture_publication(&mut probe);
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        let _publication = self.inner.logical_publication.lock();
        let (first_lsn, _) = self.alloc_lsn_range(count as u64)?;
        let (mut recs, mut total) = (Vec::with_capacity(count), 0usize);
        for (i, (&eid, bytes)) in ids.iter().zip(bytes_batch).enumerate() {
            probe.lsn = first_lsn + i as u64;
            probe.entity_id = eid.raw();
            probe.entity_bytes = Some(bytes);
            let d = DurableLogicalRecord::from_record(&probe);
            total = total.saturating_add(d.bytes.len());
            crate::bail_if!(total > MAX_PENDING_BYTES, limit_err());
            recs.push(d);
        }
        self.enqueue_staged_primary_outbox(
            &store,
            0,
            recs,
            row_action.into_iter().collect(),
            kind == "row" && self.can_pipeline_strict_insert(col),
        )
    }
    pub(crate) fn finalize_staged_primary_outbox(
        &self,
        outbox: PendingPrimaryOutbox,
        fsync_result: Result<(), StoreError>,
    ) -> RedDBResult<u64> {
        let store = self.inner.db.snapshot().store();
        let last_lsn = outbox.logged.last_lsn;
        if let Err(error) = fsync_result {
            return Err(self.handle_failed_fsync(
                &store,
                [outbox.logged.removal()],
                [last_lsn],
                error,
            ));
        }
        {
            let mut tracker = self.inner.outbox_tracker.lock();
            tracker.inflight_wal_coords.remove(&last_lsn);
            tracker.record_ready(0, outbox.logged);
        }
        self.forget_pending_outboxes([last_lsn]);
        replication_crash_point("after_wal");
        if self.sends_records_later() {
            self.apply_retired_under_fence(&store, &outbox.retired_deletes);
            return Ok(outbox.cdc_lsn);
        }
        if let Some((lane, gen, _)) = outbox.wal_coords {
            if let Some(durable_lsn) = store.paged_wal_durable_lsn(lane, gen) {
                self.wait_for_same_wave_siblings(lane, gen, durable_lsn);
            }
        }
        let publish_res = self.publish_staged_primary_outbox_already_durable(last_lsn);
        self.apply_retired_under_fence(&store, &outbox.retired_deletes);
        publish_res?;
        Ok(outbox.cdc_lsn)
    }
    fn wait_for_same_wave_siblings(&self, lane: usize, gen: u64, durable_lsn: u64) {
        let siblings: Vec<u64> = {
            let tracker = self.inner.outbox_tracker.lock();
            if tracker.inflight_wal_coords.is_empty() {
                return;
            }
            tracker
                .inflight_wal_coords
                .iter()
                .filter_map(|(&lsn, &(l, g, t))| {
                    (l == lane && g == gen && t <= durable_lsn).then_some(lsn)
                })
                .collect()
        };
        if siblings.is_empty() {
            return;
        }
        let deadline = Instant::now() + Duration::from_micros(100);
        let mut guard = self.inner.pending_outbox_lsns.lock();
        while siblings.iter().any(|lsn| guard.contains(lsn)) && Instant::now() < deadline {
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
    pub(crate) fn abort_staged_primary_outbox(&self, staged: StagedPrimaryOutbox, reason: &str) {
        if let StagedPrimaryOutbox::PendingFsync { outbox, .. } = staged {
            let err = StoreError::Io(std::io::Error::other(reason.to_string()));
            let _ = self.finalize_staged_primary_outbox(outbox, Err(err));
        }
    }
    pub(crate) fn complete_staged_primary_outbox_wal_only(
        &self,
        staged: StagedPrimaryOutbox,
        on_fsync_err: impl FnOnce(bool),
    ) -> RedDBResult<(u64, Option<(usize, u64, u64)>, Vec<StoreWalAction>)> {
        match staged {
            StagedPrimaryOutbox::PendingFsync {
                mut wal_pending,
                wal_actions,
                outbox,
            } => {
                let store = self.inner.db.snapshot().store();
                let last_lsn = outbox.logged.last_lsn;
                let fsync_res = store.complete_grouped_actions_with_resident(
                    &mut wal_pending,
                    &wal_actions,
                    true,
                );
                drop(wal_pending);
                if let Err(error) = fsync_res {
                    on_fsync_err(store.failed_wave_may_replay());
                    return Err(self.handle_failed_fsync(
                        &store,
                        [outbox.logged.removal()],
                        [last_lsn],
                        error,
                    ));
                }
                {
                    let mut tracker = self.inner.outbox_tracker.lock();
                    tracker.inflight_wal_coords.remove(&last_lsn);
                    tracker.record_ready(0, outbox.logged);
                }
                self.forget_pending_outboxes([last_lsn]);
                replication_crash_point("after_wal");
                Ok((last_lsn, outbox.wal_coords, outbox.retired_deletes))
            }
            StagedPrimaryOutbox::AlreadyDurable { last_lsn, .. } => {
                Ok((last_lsn, None, Vec::new()))
            }
        }
    }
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
    pub(crate) fn has_inflight_primary_outboxes(&self) -> bool {
        !self.inner.pending_outbox_lsns.lock().is_empty()
    }
    pub(crate) fn lock_replication_snapshot<'a>(
        &self,
        store: &'a UnifiedStore,
    ) -> RedDBResult<PublicationFenceGuard<'a>> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let publication = store.vault_publication_lock.lock();
            if let Some(error) = store.write_failure() {
                return Err(RedDBError::Internal(error));
            }
            let mut pending = self.inner.pending_outbox_lsns.lock();
            if pending.is_empty() {
                return Ok(publication);
            }
            drop(publication);
            if self
                .inner
                .pending_outbox_cv
                .wait_until(&mut pending, deadline)
                .timed_out()
            {
                return Err(RedDBError::invalid_op(
                    "timed out waiting for pending replication writes",
                ));
            }
        }
    }
    fn wait_for_prior_outboxes_durable(&self, target_lsn: u64) {
        if target_lsn == 0 {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let mut guard = self.inner.pending_outbox_lsns.lock();
        while guard.first().is_some_and(|&min| min <= target_lsn) {
            if store.vault_publication_lock.is_owned_by_current_thread() {
                return;
            }
            self.inner.pending_outbox_cv.wait(&mut guard);
        }
    }
    fn persist_logical_outbox_grouped(
        &self,
        records: Vec<ChangeRecord>,
        outbox_xid: u64,
        actions: DeferredStoreWalActions,
    ) -> RedDBResult<u64> {
        let logged = self.log_rows_and_records(actions, records, outbox_xid)?;
        self.finish_logged_records(logged)
    }
    pub(super) fn change_rows_with_records<T>(
        &self,
        xid: u64,
        outer: Option<PublicationFenceGuard<'_>>,
        change: impl FnOnce() -> RedDBResult<T>,
        records: impl FnOnce(&T) -> RedDBResult<Vec<ChangeRecord>>,
    ) -> RedDBResult<(T, RedDBResult<(u64, Option<(usize, u64, u64)>)>)> {
        let store = self.inner.db.snapshot().store();
        let storage = store.vault_publication_lock.lock();
        let capture = StoreWalCaptureGuard::begin(None);
        let changed = change();
        let actions = capture.finish();
        let changed = changed?;
        let logged = records(&changed)
            .and_then(|records| self.log_changed_rows(actions, records, 0, true))
            .inspect(|_| {
                if xid != 0 {
                    self.snapshot_manager().note_logged(xid);
                }
            });
        drop(storage);
        drop(outer);
        let last_lsn =
            logged.and_then(|logged| self.finish_logged_records_with_coords(logged, xid));
        Ok((changed, last_lsn))
    }
    fn prepare_durable_outbox_records(
        &self,
        mut records: Vec<ChangeRecord>,
        outbox_xid: u64,
        compact_limit: bool,
    ) -> RedDBResult<(u64, Vec<DurableLogicalRecord>)> {
        let first = self.inner.logical_allocated_lsn.load(Ordering::Acquire);
        if outbox_xid != 0 {
            crate::bail_if!(
                !within_pending_limits(&records, compact_limit),
                PendingLogicalChanges::limit_error()
            );
            let (term, now) = self.now_term();
            records = vec![ChangeRecord::for_transaction(0, now, records).with_term(term)];
        }
        for (i, r) in records.iter_mut().enumerate() {
            r.lsn = first
                .checked_add(i as u64 + 1)
                .ok_or_else(|| RedDBError::internal("logical replication LSN exhausted"))?;
        }
        let recs: Vec<_> = records
            .iter()
            .map(DurableLogicalRecord::from_record)
            .collect();
        crate::bail_if!(
            outbox_xid != 0 && recs.iter().any(|r| exceeds_transport_limit(r.bytes.len())),
            RedDBError::invalid_op(
                "transaction exceeds replication transport limit; ROLLBACK is required"
            )
        );
        Ok((recs.last().expect("nonempty outbox").lsn, recs))
    }
    pub(crate) fn log_rows_and_records(
        &self,
        actions: DeferredStoreWalActions,
        records: Vec<ChangeRecord>,
        outbox_xid: u64,
    ) -> RedDBResult<LoggedRecords> {
        self.log_changed_rows(actions, records, outbox_xid, false)
    }
    fn log_changed_rows(
        &self,
        mut actions: DeferredStoreWalActions,
        mut records: Vec<ChangeRecord>,
        outbox_xid: u64,
        autocommit_rows: bool,
    ) -> RedDBResult<LoggedRecords> {
        let store = self.inner.db.snapshot().store();
        let _storage = store.vault_publication_lock.lock();
        let gone = actions.leave_out_rows_that_are_gone(&store);
        records.retain(|r| !changes_rows(r) || !gone.contains(&r.collection));
        forget_outdated_rows(&store, &mut records)?;
        if records.is_empty() {
            Self::append_wal(&store, actions)?;
            return Ok(LoggedRecords::default());
        }
        let pipeline_strict = autocommit_rows
            && outbox_xid == 0
            && records.iter().all(|record| {
                matches!(
                    record.operation,
                    ChangeOperation::Insert | ChangeOperation::Update
                ) && record.entity_kind == "row"
                    && record.collection == records[0].collection
            })
            && self.can_pipeline_strict_insert(&records[0].collection);
        let _publication = self.inner.logical_publication.lock();
        let (last_lsn, recs) = self.prepare_durable_outbox_records(records, outbox_xid, true)?;
        let outboxes: Vec<_> = split_outbox(recs)
            .into_iter()
            .map(|r| LoggedOutbox::new(store.next_entity_id(), r))
            .collect();
        let (retired_deletes, pending_wal) =
            self.enqueue_outboxes_to_wal(&store, &outboxes, outbox_xid, actions, pipeline_strict)?;
        let wal_coords = pending_wal
            .as_ref()
            .and_then(|(pending, _)| pending.paged_wal_coords());
        if let Some(coords) = wal_coords {
            let mut tracker = self.inner.outbox_tracker.lock();
            for outbox in &outboxes {
                tracker.inflight_wal_coords.insert(outbox.last_lsn, coords);
            }
        }
        let mut logged = LoggedRecords {
            last_lsn,
            outboxes,
            retired_deletes,
            pending_wal,
            wal_coords,
        };
        if logged.pending_wal.is_none() {
            apply_retired_deletes(&store, &logged.retired_deletes);
            self.note_durable_records(&mut logged);
        }
        Ok(logged)
    }
    pub(super) fn note_commit_receipt(&self, last: u64) {
        COMMIT_RECEIPTS.with(|frames| {
            for (runtime, receipt, _) in frames.borrow_mut().iter_mut() {
                if *runtime == Arc::as_ptr(&self.inner) as usize {
                    *receipt = Some(last);
                }
            }
        });
    }
    pub(crate) fn finish_logged_records(&self, logged: LoggedRecords) -> RedDBResult<u64> {
        self.finish_logged_records_with_coords(logged, 0)
            .map(|(last, _)| last)
    }
    fn finish_logged_records_with_coords(
        &self,
        mut logged: LoggedRecords,
        xid: u64,
    ) -> RedDBResult<(u64, Option<(usize, u64, u64)>)> {
        let last = logged.last_lsn;
        if last == 0 {
            return Ok((0, None));
        }
        let wal_coords = logged.wal_coords.take();
        if let Some((mut pending, fallback_actions)) = logged.pending_wal.take() {
            let store = self.inner.db.snapshot().store();
            if let Err(error) = store.complete_grouped_actions(&mut pending, &fallback_actions) {
                if xid != 0 && !store.failed_wave_may_replay() {
                    self.snapshot_manager().note_undoing(xid);
                }
                return Err(self.handle_failed_fsync(
                    &store,
                    logged.outboxes.iter().map(LoggedOutbox::removal),
                    logged.outboxes.iter().map(|o| o.last_lsn),
                    error,
                ));
            }
            self.note_durable_records(&mut logged);
            self.apply_retired_under_fence(&store, &logged.retired_deletes);
        }
        replication_crash_point("after_wal");
        Ok((last, wal_coords))
    }
    fn note_durable_records(&self, logged: &mut LoggedRecords) {
        let outboxes = std::mem::take(&mut logged.outboxes);
        let written: Vec<u64> = outboxes.iter().map(|o| o.last_lsn).collect();
        {
            let mut tracker = self.inner.outbox_tracker.lock();
            for outbox in outboxes {
                tracker.inflight_wal_coords.remove(&outbox.last_lsn);
                tracker.record_ready(0, outbox);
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
    pub(crate) fn send_logged_records(&self, last_lsn: u64) -> RedDBResult<()> {
        self.send_logged_records_with_coords(last_lsn, None)
    }
    fn send_logged_records_with_coords(
        &self,
        last_lsn: u64,
        wal_coords: Option<(usize, u64, u64)>,
    ) -> RedDBResult<()> {
        if last_lsn == 0 {
            return Ok(());
        }
        let already_projected = || {
            self.primary_replication().is_some_and(|p| {
                !p.is_demoted()
                    && !p.needs_boot_projection_reconcile()
                    && p.projected_enqueued_lsn() >= last_lsn
            })
        };
        if already_projected() {
            return Ok(());
        }
        if let Some((lane, gen, _)) = wal_coords {
            let store = self.inner.db.snapshot().store();
            if let Some(durable_lsn) = store.paged_wal_durable_lsn(lane, gen) {
                self.wait_for_same_wave_siblings(lane, gen, durable_lsn);
            }
            if already_projected() {
                return Ok(());
            }
        }
        self.wait_for_prior_outboxes_durable(last_lsn);
        if already_projected() {
            return Ok(());
        }
        self.publish_ready_outboxes_fast()
            .map_err(|error| self.stored_but_not_replicated(error))
    }
    fn cdc_lsn_to_keep(&self) -> u64 {
        let announced_later = self.inner.changes_to_announce.load(Ordering::Acquire);
        self.inner.cdc.current_lsn().saturating_add(announced_later)
    }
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
            wal_coords: None,
            retired_deletes: Vec::new(),
        })
    }
    fn take_retired_outboxes(&self, store: &UnifiedStore) -> Vec<StoreWalAction> {
        let mut out = Vec::new();
        let Some(p) = self.primary_replication() else {
            return out;
        };
        let head = p.durable_projection_lsn();
        let mut t = self.inner.outbox_tracker.lock();
        if t.seeded {
            while out.len() < 64 {
                match t.unretired.front() {
                    Some(&(lsn, id)) if lsn <= head => out.push(outbox_delete_action(id)),
                    _ => break,
                }
                t.unretired.pop_front();
            }
            return out;
        }
        drop(t);
        if let Some(m) = store.get_collection(OUTBOX_COLLECTION) {
            let snaps = self.snapshot_manager();
            let _ = m.try_for_each_entity(usize::MAX, &mut |e: &UnifiedEntity| {
                if !snaps.is_active(e.xmin) {
                    if let EntityData::Row(r) = &e.data {
                        if is_outbox_row(r) && row_u64(r, "last_lsn").is_some_and(|l| l <= head) {
                            out.push(outbox_delete_action(e.id));
                        }
                    }
                }
                true
            });
        }
        out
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
            return Self::append_wal(&store, actions);
        }
        let _publication = self.inner.logical_publication.lock();
        let (last, recs) = self.prepare_durable_outbox_records(records, outbox_xid, false)?;
        let outbox = LoggedOutbox::new(store.next_entity_id(), recs);
        if outbox
            .records
            .iter()
            .any(|r| r.catalog_transaction.is_some())
        {
            self.inner.outbox_tracker.lock().invalidate();
        }
        let slice = std::slice::from_ref(&outbox);
        let retired = self.apply_outboxes_to_store(&store, slice, outbox_xid, &mut actions)?;
        replication_crash_point("before_wal");
        if let Err(err) = Self::append_wal(&store, actions) {
            self.rollback_failed_outboxes(&store, slice, false)?;
            return Err(err);
        }
        apply_retired_deletes(&store, &retired);
        self.inner
            .logical_allocated_lsn
            .store(last, Ordering::Release);
        self.inner
            .outbox_tracker
            .lock()
            .record_ready(outbox_xid, outbox);
        self.note_commit_receipt(last);
        replication_crash_point("after_wal");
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
        let metadata = ::serde_json::to_value(options).map_err(RedDBError::internal)?;
        self.create_replicated_catalog(ChangeOperation::CreateTenantTable, contract, Some(metadata))
    }
    pub(super) fn create_replicated_table(
        &self,
        contract: crate::physical::CollectionContract,
        options: crate::replication::logical::CatalogCreateOptions,
    ) -> RedDBResult<()> {
        let metadata = ::serde_json::to_value(options).map_err(RedDBError::internal)?;
        self.create_replicated_catalog(ChangeOperation::CreateTable, contract, Some(metadata))
    }
    fn commit_catalog_record(&self, record: &ChangeRecord) -> RedDBResult<()> {
        crate::bail_if!(
            record.encode().len() > MAX_PENDING_BYTES,
            InvalidOperation,
            "{} exceeds replication size limit",
            record.operation.as_wire_str()
        );
        crate::replication::logical::validate_catalog_create(&self.inner.db.snapshot(), record)?;
        let mut envelope = ChangeRecord::for_transaction(0, record.timestamp, vec![record.clone()])
            .with_term(record.term);
        envelope.metadata = Some(record.operation.as_wire_str().into());
        self.persist_logical_outbox(vec![envelope], 0, DeferredStoreWalActions::default())?;
        self.recover_transactional_replication()
    }
    pub(super) fn replicate_create_index(
        &self,
        spec: crate::replication::logical::ReplicatedIndexSpec,
    ) -> RedDBResult<()> {
        if self.primary_replication().is_none() {
            return Ok(());
        }
        let metadata = ::serde_json::to_value(&spec).map_err(RedDBError::internal)?;
        let record = ChangeRecord {
            term: self.current_replication_term(),
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::CreateIndex,
            collection: spec.table,
            entity_kind: "index".into(),
            metadata: Some(metadata),
            ..Default::default()
        };
        self.commit_catalog_record(&record)
    }
    pub(super) fn publish_access_records(&self, records: Vec<ChangeRecord>) -> RedDBResult<()> {
        let envelopes: Vec<_> = records
            .iter()
            .map(Self::catalog_envelope)
            .collect::<RedDBResult<_>>()?;
        self.persist_logical_outbox(envelopes, 0, DeferredStoreWalActions::default())?;
        self.recover_transactional_replication()
    }
    pub(super) fn catalog_envelope(record: &ChangeRecord) -> RedDBResult<ChangeRecord> {
        let member = record.encode_compact();
        crate::bail_if!(
            member.len() > crate::transport::max_replicated_entity_bytes(),
            InvalidOperation,
            "{} exceeds replication size limit",
            record.operation.as_wire_str()
        );
        let mut envelope =
            ChangeRecord::for_transaction(0, record.timestamp, Vec::new()).with_term(record.term);
        envelope.refresh_records = Some(vec![member]);
        envelope.metadata = Some(record.operation.as_wire_str().into());
        Ok(envelope)
    }
    pub(super) fn stage_commit_record(
        &self,
        conn: u64,
        xid: u64,
        record: ChangeRecord,
    ) -> RedDBResult<()> {
        self.with_pending_logical(conn, |p| p.push(xid, record, None))
    }
    fn rows_of(&self, record: &ChangeRecord) -> Option<TheseRows> {
        changes_rows(record)
            .then(|| TheseRows::now(&self.inner.db.snapshot().store(), &record.collection))
            .flatten()
    }
    fn create_replicated_catalog(
        &self,
        operation: ChangeOperation,
        contract: crate::physical::CollectionContract,
        metadata: Option<ChangeRecordJsonValue>,
    ) -> RedDBResult<()> {
        let entity_kind = if operation == ChangeOperation::CreateKv {
            "kv"
        } else {
            "table_row"
        };
        let (term, timestamp) = self.now_term();
        let record = ChangeRecord {
            term,
            timestamp,
            operation,
            collection: contract.name.clone(),
            entity_kind: entity_kind.into(),
            entity_bytes: Some(crate::physical::serialize_collection_contracts(&[contract])),
            metadata,
            ..Default::default()
        };
        self.commit_catalog_record(&record)?;
        if self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection(&record.collection)
            .is_none()
        {
            crate::replication::logical::apply_catalog_create(&self.inner.db.snapshot(), &record)?;
        }
        Ok(())
    }
    fn publish_transaction_outbox(
        &self,
        records: impl Iterator<Item = DurableLogicalRecord>,
        sync_now: bool,
    ) -> RedDBResult<()> {
        let Some(p) = self.primary_replication() else {
            return Ok(());
        };
        let (head, mut new, mut pend) = (
            p.current_logical_lsn(),
            false,
            Vec::with_capacity(WAL_BATCH_LIMIT),
        );
        let flush = |pend: &mut Vec<(u64, Vec<u8>)>, force: bool| -> RedDBResult<()> {
            if pend.is_empty() {
                return Ok(());
            }
            let res = if force || sync_now {
                p.try_append_logical_records(pend)
            } else {
                p.try_append_logical_records_outbox_backed(pend)
            };
            res.map_err(RedDBError::internal)?;
            pend.clear();
            Ok(())
        };
        for r in records {
            new |= r.lsn > head;
            let is_cat = r.catalog_transaction.is_some();
            if let Some(cat) = &r.catalog_transaction {
                flush(&mut pend, false)?;
                if r.lsn > p.current_logical_lsn() {
                    LogicalChangeApplier::apply_record(
                        &self.inner.db.snapshot(),
                        cat,
                        ApplyMode::Restore,
                    )?;
                }
            }
            pend.push((r.lsn, r.bytes));
            if pend.len() == WAL_BATCH_LIMIT || is_cat {
                flush(&mut pend, is_cat)?;
            }
        }
        flush(&mut pend, false)?;
        if new {
            replication_crash_point("after_projection");
        }
        Ok(())
    }
    pub(crate) fn publish_ready_outboxes_fast(&self) -> RedDBResult<()> {
        let Some(p) = self.primary_replication() else {
            return Ok(());
        };
        if p.needs_boot_projection_reconcile() {
            return self.recover_transactional_replication();
        }
        let (sending, head) = (self.inner.logical_sending.lock(), p.current_logical_lsn());
        let mut ready = {
            let mut t = self.inner.outbox_tracker.lock();
            if !t.seeded {
                drop((t, sending));
                return self.recover_transactional_replication();
            }
            let (min, snaps, mut out) =
                (self.min_inflight_lsn(), self.snapshot_manager(), Vec::new());
            while let Some((&first, next)) = t.ready_to_publish.first_key_value() {
                if next.last_lsn >= min || snaps.is_active(next.xid) {
                    break;
                }
                if next.records.iter().any(|r| r.catalog_transaction.is_some()) {
                    t.invalidate();
                    drop((t, sending));
                    return self.recover_transactional_replication();
                }
                let e = t.ready_to_publish.remove(&first).expect("checked");
                if e.last_lsn > head {
                    out.push(e);
                }
            }
            out
        };
        if ready.is_empty() {
            return Ok(());
        }
        let batches = ready.iter().filter(|o| o.xid == 0).count();
        for g in ready.chunks_mut(WAL_BATCH_LIMIT) {
            let it = g.iter_mut().flat_map(|o| o.records.drain(..));
            if let Err(err) = self.publish_transaction_outbox(it, false) {
                self.inner.outbox_tracker.lock().invalidate();
                return Err(err);
            }
        }
        if batches > 0 {
            p.note_primary_wave_outcome(batches);
        }
        Ok(())
    }
    pub(crate) fn recover_transactional_replication(&self) -> RedDBResult<()> {
        let Some(p) = self.primary_replication() else {
            return Ok(());
        };
        let store = self.inner.db.snapshot().store();
        let storage = store.vault_publication_lock.lock();
        let pub_lock = self.inner.logical_publication.lock();
        let sending = self.inner.logical_sending.lock();
        let (tracker, alloc, snaps) = (
            &self.inner.outbox_tracker,
            &self.inner.logical_allocated_lsn,
            self.snapshot_manager(),
        );
        let rec = p.needs_boot_projection_reconcile();
        if rec {
            p.begin_projection_repair();
        }
        let seed = |unret| {
            if rec {
                p.mark_boot_projection_reconciled();
            }
            tracker.lock().seed(unret);
        };
        let Some(mgr) = store.get_collection(OUTBOX_COLLECTION) else {
            seed(Vec::new());
            return Ok(());
        };
        let (head, min) = (p.current_logical_lsn(), self.min_inflight_lsn());
        let (mut batches, mut unret) = (Vec::new(), Vec::new());
        mgr.try_for_each_entity(usize::MAX, &mut |e: &UnifiedEntity| {
            let EntityData::Row(row) = &e.data else {
                return true;
            };
            if !is_outbox_row(row) {
                return true;
            }
            let (last, cdc) = (
                row_u64(row, "last_lsn"),
                row_u64(row, "cdc_lsn").unwrap_or(0),
            );
            if cdc > 0 {
                self.inner.cdc.set_current_lsn(cdc);
            }
            if let Some(lsn) = last {
                alloc.fetch_max(lsn, Ordering::AcqRel);
                if !snaps.is_active(e.xmin) {
                    unret.push((lsn, e.id));
                }
                if !rec && lsn <= head {
                    return true;
                }
            }
            batches.push((e.id, e.xmin, row.get_field("value").cloned(), cdc));
            true
        })
        .map_err(RedDBError::internal)?;
        if batches.is_empty() {
            seed(unret);
            return Ok(());
        }
        let mut dec = Vec::with_capacity(batches.len());
        for (id, xid, val, cdc) in batches {
            self.inner.cdc.set_current_lsn(cdc);
            let recs = decode_outbox_payload_value(val.as_ref()).map_err(RedDBError::Internal)?;
            if let Some(last) = recs.last() {
                alloc.fetch_max(last.lsn, Ordering::AcqRel);
            }
            dec.push((id, xid, recs));
        }
        dec.sort_by_key(|(_, _, r)| r.first().map(|x| x.lsn));
        let dec_len = dec.len();
        let mut ready: Vec<_> = dec
            .into_iter()
            .take_while(|(_, x, r)| !snaps.is_active(*x) && r.last().is_none_or(|v| v.lsn < min))
            .collect();
        let all_drained = ready.len() == dec_len;
        let has_cat = ready
            .iter()
            .any(|(_, _, r)| r.iter().any(|x| x.catalog_transaction.is_some()));
        let _storage = has_cat.then_some(storage);
        let (mut prev, mut retire) = (None, Vec::new());
        for g in ready.chunks_mut(WAL_BATCH_LIMIT) {
            self.publish_transaction_outbox(g.iter_mut().flat_map(|(_, _, r)| r.drain(..)), rec)?;
            for (id, _, _) in g.iter() {
                if let Some(pr) = prev.replace(*id) {
                    retire.push(pr);
                }
            }
        }
        let sync = || p.sync_durable_projections().map_err(RedDBError::internal);
        if rec {
            sync()?;
            p.mark_boot_projection_reconciled();
        }
        let retire_now = retire.len() >= 64;
        if all_drained && !retire_now {
            tracker.lock().seed(unret);
        }
        drop((sending, pub_lock));
        if retire_now {
            sync()?;
            if p.needs_boot_projection_reconcile() {
                tracker.lock().invalidate();
                return Ok(());
            }
            let _rs = store.vault_publication_lock.lock();
            let cap = StoreWalCaptureGuard::begin(None);
            for id in retire {
                store
                    .delete(OUTBOX_COLLECTION, id)
                    .map_err(RedDBError::internal)?;
            }
            Self::append_wal(&store, cap.finish())?;
            tracker.lock().invalidate();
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

pub(super) fn forget_outdated_rows(
    store: &UnifiedStore,
    records: &mut Vec<ChangeRecord>,
) -> RedDBResult<()> {
    use super::continuous_materialized_view::{load, of_refresh};
    let is_current = |record: &ChangeRecord| -> RedDBResult<bool> {
        if !changes_rows(record) && record.operation != ChangeOperation::Refresh {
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
    let crash = std::env::var("REDDB_TRANSACTION_REPLICATION_CRASH_AT")
        .ok()
        .as_deref()
        == Some(point);
    #[cfg(all(test, debug_assertions))]
    let crash = crash || TEST_REPLICATION_CRASH_AT.with_borrow(|at| at.as_deref() == Some(point));
    #[cfg(debug_assertions)]
    if crash {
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
    use crate::api::DurabilityMode;
    use crate::replication::{CausalBookmark, CommitPolicy, ReplicationConfig};
    use crate::storage::profile::StorageDeployPreset::{
        self, PrimaryReplicaDev as Dev, PrimaryReplicaProductionHa as Ha,
    };
    use reddb_wire::replication::change_record::CHANGE_RECORD_BINARY_MAGIC;
    use std::path::{Path, PathBuf};
    use ChangeOperation as Op;
    trait RtExt {
        fn run(&self, sqls: &[&str]);
        fn lsn(&self) -> u64;
        fn head(&self) -> u64;
        fn alloc_lsn(&self) -> u64;
        fn fsyncs(&self) -> u64;
        fn sync_proj(&self);
    }
    impl RtExt for RedDBRuntime {
        fn run(&self, sqls: &[&str]) {
            for sql in sqls {
                self.exec(sql);
            }
        }
        fn lsn(&self) -> u64 {
            self.primary_replication().unwrap().current_logical_lsn()
        }
        fn head(&self) -> u64 {
            self.primary_logical_head_lsn()
        }
        fn alloc_lsn(&self) -> u64 {
            self.inner.logical_allocated_lsn.load(Ordering::Acquire)
        }
        fn fsyncs(&self) -> u64 {
            self.db().store().wal_fsync_count()
        }
        fn sync_proj(&self) {
            self.primary_replication()
                .unwrap()
                .sync_durable_projections()
                .unwrap();
        }
    }
    fn ms(v: u64) -> Duration {
        Duration::from_millis(v)
    }
    fn secs(v: u64) -> Duration {
        Duration::from_secs(v)
    }
    fn vt(s: &str) -> Value {
        Value::text(s)
    }
    fn vi(n: i64) -> Value {
        Value::Integer(n)
    }
    fn ops(recs: &[ChangeRecord]) -> Vec<Op> {
        recs.iter().map(|r| r.operation).collect()
    }
    fn open_primary_opts(
        path: &Path,
        preset: Option<StorageDeployPreset>,
        grouped: bool,
    ) -> RedDBRuntime {
        let mut opts = RedDBOptions::persistent(path);
        if let Some(p) = preset {
            opts = opts.with_storage_profile(p.selection()).unwrap();
        }
        if grouped {
            opts = opts.with_durability_mode(DurabilityMode::WalDurableGrouped);
        }
        let opts = opts.with_replication(ReplicationConfig::primary());
        RedDBRuntime::with_options(opts).unwrap()
    }
    fn temp_primary(
        name: &str,
        preset: Option<StorageDeployPreset>,
        grouped: bool,
    ) -> (tempfile::TempDir, PathBuf, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        let rt = open_primary_opts(&path, preset, grouped);
        (dir, path, rt)
    }
    fn b406_open_primary(path: &Path) -> RedDBRuntime {
        open_primary_opts(path, Some(Ha), true)
    }
    fn b91_open_primary(path: &Path) -> RedDBRuntime {
        open_primary_opts(path, Some(Dev), false)
    }
    fn b91_open_replica(path: &Path) -> RedDBRuntime {
        let opts = RedDBOptions::persistent(path)
            .with_storage_profile(Dev.selection())
            .unwrap();
        RedDBRuntime::with_options(opts).unwrap()
    }
    fn open_ha_items(name: &str) -> (tempfile::TempDir, RedDBRuntime) {
        let (dir, _, rt) = temp_primary(name, Some(Ha), true);
        rt.exec("CREATE TABLE items (id INTEGER)");
        (dir, rt)
    }
    fn bookmark_lsn(res: &RuntimeQueryResult) -> u64 {
        let raw = res.bookmark.as_deref().unwrap();
        CausalBookmark::decode(raw).unwrap().commit_lsn()
    }
    fn decode_nested(rec: &ChangeRecord) -> Vec<ChangeRecord> {
        let raw = rec.refresh_records.as_ref().unwrap();
        raw.iter()
            .map(|b| ChangeRecord::decode(b).unwrap())
            .collect()
    }
    fn assert_single_tx(recs: &[ChangeRecord]) -> Vec<ChangeRecord> {
        assert_eq!((recs.len(), recs[0].operation), (1, Op::Transaction));
        decode_nested(&recs[0])
    }
    fn spool_since(rt: &RedDBRuntime, since: u64, limit: usize) -> Vec<(u64, Vec<u8>)> {
        let p = rt.primary_replication().unwrap();
        p.sync_durable_projections().unwrap();
        p.logical_wal_spool
            .as_ref()
            .unwrap()
            .read_since(since, limit)
            .unwrap()
    }
    fn b406_published(rt: &RedDBRuntime, since: u64) -> Vec<u64> {
        spool_since(rt, since, 10)
            .into_iter()
            .map(|(l, _)| l)
            .collect()
    }
    fn records_since(rt: &RedDBRuntime, since: u64) -> Vec<ChangeRecord> {
        spool_since(rt, since, 100)
            .into_iter()
            .map(|(_, b)| ChangeRecord::decode(&b).unwrap())
            .collect()
    }
    fn apply_spool(p: &RedDBRuntime, r: &RedDBRuntime, since: u64) -> (u64, Vec<ChangeRecord>) {
        let (mut applied, mut decoded) = (since, Vec::new());
        for (lsn, bytes) in spool_since(p, since, 1000) {
            let rec = ChangeRecord::decode(&bytes).unwrap();
            LogicalChangeApplier::apply_record(&r.db(), &rec, ApplyMode::Replica).unwrap();
            applied = lsn;
            decoded.push(rec);
        }
        (applied, decoded)
    }
    fn run_workers(n: usize, f: impl Fn(usize) + Send + Sync) {
        let barrier = std::sync::Barrier::new(n);
        std::thread::scope(|s| {
            for w in 0..n {
                let (b, f) = (&barrier, &f);
                s.spawn(move || {
                    b.wait();
                    f(w);
                });
            }
        });
    }
    fn b406_copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let e = entry.unwrap();
            let target = to.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                b406_copy(&e.path(), &target);
            } else {
                std::fs::copy(e.path(), target).unwrap();
            }
        }
    }
    fn stage_dummy_item(rt: &RedDBRuntime) -> StagedPrimaryOutbox {
        let id = rt.db().store().next_entity_id();
        rt.enqueue_autocommit_primary_outbox_with_actions("items", id, "table", None, None)
            .unwrap()
    }
    fn one_row_update_table(rt: &RedDBRuntime) {
        rt.run(&[
            "CREATE TABLE counted (id INTEGER PRIMARY KEY, grp INTEGER, n INTEGER)",
            "CREATE INDEX counted_grp ON counted (grp) USING BTREE",
            "INSERT INTO counted (id, grp, n) VALUES (1, 10, 0), (2, 20, 0)",
        ]);
    }
    fn open_counted(name: &str) -> (tempfile::TempDir, PathBuf, RedDBRuntime, u64) {
        let (dir, path, rt) = temp_primary(name, Some(Ha), true);
        one_row_update_table(&rt);
        let base = rt.head();
        (dir, path, rt, base)
    }
    fn fast_update(rt: &RedDBRuntime, n: i64, id: i64) -> Option<RedDBResult<RuntimeQueryResult>> {
        rt.try_fast_param_update("UPDATE counted SET n = $1 WHERE id = $2", &[vi(n), vi(id)])
    }
    fn counted(rt: &RedDBRuntime, cond: &str) -> Vec<Value> {
        let rows = rt.rows(&format!("SELECT n FROM counted WHERE {cond}"));
        rows.iter().map(|r| r.get("n").unwrap().clone()).collect()
    }
    fn assert_vault_rule(record: &ChangeRecord) {
        let m = decode_nested(record);
        assert_eq!(m.len(), 1);
        assert_eq!(
            (m[0].operation, m[0].collection.as_str()),
            (Op::AccessRules, "red.vault")
        );
    }
    fn seed_accounts(rt: &RedDBRuntime) {
        rt.run(&[
            "CREATE TABLE accounts (id INT PRIMARY KEY, tenant TEXT, balance INT, payload TEXT)",
            "CREATE INDEX idx_accounts_tenant ON accounts (tenant)",
            "INSERT INTO accounts (id, tenant, balance, payload) VALUES (1, 't-01', 100, 'warm')",
        ]);
    }
    struct ReplPair {
        _dir: tempfile::TempDir,
        pp: PathBuf,
        rp: PathBuf,
        p: RedDBRuntime,
        r: RedDBRuntime,
        cursor: u64,
    }
    impl ReplPair {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let (pp, rp) = (
                dir.path().join("primary.rdb"),
                dir.path().join("replica.rdb"),
            );
            let (p, r) = (b91_open_primary(&pp), b91_open_replica(&rp));
            Self {
                _dir: dir,
                pp,
                rp,
                p,
                r,
                cursor: 0,
            }
        }
        fn run(&self, sqls: &[&str]) {
            self.p.run(sqls);
        }
        fn sync(&mut self) -> Vec<ChangeRecord> {
            let (next, recs) = apply_spool(&self.p, &self.r, self.cursor);
            self.cursor = next;
            recs
        }
        fn tx(&mut self, sqls: &[&str]) -> Vec<ChangeRecord> {
            self.p.exec("BEGIN");
            self.p.run(sqls);
            self.p.exec("COMMIT");
            self.sync()
        }
        fn checkpoint(&self) {
            self.p.checkpoint().unwrap();
            self.r.checkpoint().unwrap();
        }
        fn reopen(&mut self) {
            self.p = RedDBRuntime::mem();
            self.r = RedDBRuntime::mem();
            self.p = b91_open_primary(&self.pp);
            self.r = b91_open_replica(&self.rp);
        }
        fn kv(&self, expected: &[(&str, Value)], absent: &[&str]) {
            assert_kv(&self.p, "sample", expected, absent);
            assert_kv(&self.r, "sample", expected, absent);
        }
        fn rkv(&self, expected: &[(&str, Value)], absent: &[&str]) {
            assert_kv(&self.r, "sample", expected, absent);
        }
        fn seed_docs(&mut self, unique: bool) {
            for rt in [&self.p, &self.r] {
                rt.run(&[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE COLLECTION docs KIND document",
                ]);
                if unique {
                    rt.exec("CREATE UNIQUE INDEX doc_score ON docs (score) USING BTREE");
                }
            }
            self.cursor = self.p.lsn();
            self.p
                .exec(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":0,"score":0})"#);
            assert_eq!(self.sync().len(), 1);
            self.assert_docs(0);
        }
        fn assert_docs(&self, last_id: i64) {
            assert_documents(&self.p, last_id);
            assert_documents(&self.r, last_id);
        }
    }
    #[test]
    fn published_keys_survive_reopen_and_private_updates_keep_the_legacy_shape() {
        let (_dir, path, rt) = temp_primary("keys.rdb", Some(Dev), false);
        for t in ["items", "private_items"] {
            rt.exec(&format!(
                "CREATE TABLE {t} (tenant_id TEXT, id INT, PRIMARY KEY (tenant_id,id))"
            ));
        }
        rt.db()
            .change_pg_publication("p", Some(&["items".into()]))
            .unwrap();
        for t in ["items", "private_items"] {
            rt.exec(&format!(
                "INSERT INTO {t} (tenant_id,id) VALUES ('a',1),('b',1)"
            ));
        }
        rt.run(&[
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
        ]);
        drop(rt);
        let rt = b91_open_primary(&path);
        assert_eq!(
            rt.db()
                .collection_contract_arc("items")
                .unwrap()
                .pg_publications,
            ["p"]
        );
        let (mut keys, mut priv_n) = (Vec::new(), 0);
        for rec in records_since(&rt, 0)
            .iter()
            .filter(|r| r.operation == Op::Transaction)
        {
            for m in decode_nested(rec)
                .into_iter()
                .filter(|m| !m.operation.is_catalog_create())
            {
                let is_mut = matches!(m.operation, Op::Update | Op::Delete);
                if m.collection == "items" {
                    assert_eq!(m.publication.unwrap().names, ["p"]);
                    if is_mut {
                        keys.push(m.old_key.unwrap());
                    } else {
                        assert!(m.old_key.is_none());
                    }
                } else if m.collection == "private_items" {
                    priv_n += usize::from(is_mut);
                    assert!(m.old_key.is_none() && m.publication.is_none());
                }
            }
        }
        let key =
            |t: &str, id: &str| vec![("tenant_id".into(), t.into()), ("id".into(), id.into())];
        assert_eq!(keys, [key("a", "1"), key("a", "2"), key("c", "2")]);
        assert_eq!(priv_n, 2);
    }
    #[test]
    fn writers_log_their_rows_while_records_are_sent() {
        let (_dir, _, rt) = temp_primary("data.rdb", None, false);
        for t in 0..3 {
            rt.exec(&format!("CREATE TABLE items{t} (n INTEGER)"));
            rt.exec(&format!("INSERT INTO items{t} (n) VALUES (0)"));
        }
        let (p, store) = (rt.primary_replication().unwrap(), rt.db().store());
        let (first, sent) = (rt.alloc_lsn(), p.current_logical_lsn());
        std::thread::scope(|s| {
            let sending = rt.inner.logical_sending.lock();
            let ws: Vec<_> = (0..3)
                .map(|t| {
                    let rt = &rt;
                    s.spawn(move || {
                        rt.exec(&format!("UPDATE items{t} SET n = 1"));
                    })
                })
                .collect();
            let deadline = Instant::now() + secs(20);
            while rt.alloc_lsn() < first + 3 && Instant::now() < deadline {
                std::thread::sleep(ms(5));
            }
            let (all, still) = (rt.alloc_lsn(), p.current_logical_lsn());
            let free = store
                .vault_publication_lock
                .try_lock_for(secs(20))
                .is_some();
            let waiting = ws.iter().all(|w| !w.is_finished());
            drop(sending);
            assert_eq!((all, still), (first + 3, sent));
            assert!(free && waiting);
        });
        assert_eq!(p.current_logical_lsn(), first + 3);
        let pos: Vec<_> = p
            .wal_buffer
            .read_since(first, usize::MAX)
            .into_iter()
            .map(|(l, _)| l)
            .collect();
        assert_eq!(pos, [first + 1, first + 2, first + 3]);
    }
    #[test]
    fn concurrent_grouped_primary_outbox_publishes_contiguous_lsns_without_gaps() {
        let (_dir, _, rt) = temp_primary("grouped_primary.rdb", Some(Ha), false);
        rt.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)");
        let base = rt.lsn();
        run_workers(8, |w| {
            for j in 0..10usize {
                let id = (w * 10 + j + 1) as i64;
                rt.exec(&format!(
                    "INSERT INTO items (id, val) VALUES ({id}, 'v-{id}')"
                ));
            }
        });
        assert_eq!(rt.lsn(), base + 80);
        let recs = spool_since(&rt, base, 200);
        assert_eq!(recs.len(), 80);
        for (i, (lsn, _)) in recs.iter().enumerate() {
            assert_eq!(*lsn, base + i as u64 + 1);
        }
    }
    #[test]
    fn a_fence_holder_leaves_its_record_to_the_earlier_writer() {
        for fails in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let files = dir.path().join("primary");
            std::fs::create_dir(&files).unwrap();
            let rt = b406_open_primary(&files.join("fence.rdb"));
            rt.exec("CREATE TABLE items (id INTEGER)");
            let base = rt.lsn();
            let earlier = stage_dummy_item(&rt);
            assert!(matches!(earlier, StagedPrimaryOutbox::PendingFsync { .. }));
            let (tx, rx) = std::sync::mpsc::channel();
            let later = rt.clone();
            std::thread::spawn(move || {
                let st = later.db().store();
                let _fence = st.vault_publication_lock.lock();
                let id = st.next_entity_id().raw();
                tx.send(later.with_commit_lsn(|| later.cdc_emit(Op::Delete, "items", id, "table")))
            });
            let (written, wait_for) = rx.recv_timeout(secs(20)).unwrap();
            written.unwrap();
            assert_eq!((rt.lsn(), wait_for), (base, base + 2));
            let crashed = dir.path().join("crashed");
            b406_copy(&files, &crashed);
            let restarted = b406_open_primary(&crashed.join("fence.rdb"));
            assert_eq!(b406_published(&restarted, base)[..2], [base + 1, base + 2]);
            records_since(&restarted, base + 2)
                .iter()
                .for_each(assert_vault_rule);
            if fails {
                rt.abort_staged_primary_outbox(earlier, "injected");
            } else {
                rt.complete_staged_primary_outbox_with_rollback(earlier, || {})
                    .unwrap();
            }
            let pubd = b406_published(&rt, base);
            assert_eq!(pubd.last(), Some(&(base + 2)));
            assert_eq!(pubd.first() == Some(&(base + 1)), !fails);
        }
    }
    #[test]
    fn a_primary_updates_one_row_the_short_way_and_a_replica_gets_the_same() {
        let (dir, path, rt, base) = open_counted("primary.rdb");
        let rep = b91_open_replica(&dir.path().join("replica.rdb"));
        let (applied, _) = apply_spool(&rt, &rep, 0);
        assert_eq!(applied, base);
        let (store, fsyncs) = (rt.db().store(), rt.fsyncs());
        assert_eq!(fast_update(&rt, 5, 1).unwrap().unwrap().affected_rows, 1);
        assert_eq!(
            rt.exec("UPDATE counted SET n = n + 1 WHERE id = 1").engine,
            "runtime-dml-fast"
        );
        assert!(rt.fsyncs() - fsyncs <= 2);
        assert_eq!(
            rt.exec("UPDATE counted SET n = 6 WHERE grp = 20").engine,
            "runtime-dml"
        );
        let recs = records_since(&rt, base);
        let lsns: Vec<_> = recs.iter().map(|r| r.lsn).collect();
        assert_eq!(lsns, [base + 1, base + 2, base + 3]);
        let want = (
            Op::Update,
            "counted",
            "row",
            recs[2].term,
            &recs[2].metadata,
        );
        for r in &recs {
            let got = (
                r.operation,
                r.collection.as_str(),
                r.entity_kind.as_str(),
                r.term,
                &r.metadata,
            );
            assert_eq!(got, want);
            assert!(r.entity_bytes.is_some() && r.old_key.is_none());
            assert!(r.publication.is_none() && r.refresh_records.is_none());
        }
        let ver = store.format_version();
        let row = |r: &ChangeRecord| {
            UnifiedStore::deserialize_entity(r.entity_bytes.as_ref().unwrap(), ver).unwrap()
        };
        assert_eq!(row(&recs[0]).logical_id(), row(&recs[1]).logical_id());
        assert_ne!(row(&recs[0]).id, row(&recs[1]).id);
        apply_spool(&rt, &rep, applied);
        let check = |rt: &RedDBRuntime| {
            for c in ["id = 1", "id = 2", "grp = 10", "grp = 20"] {
                assert_eq!(counted(rt, c), [vi(6)]);
            }
            assert_eq!(counted(rt, "id > 0").len(), 2);
        };
        check(&rt);
        check(&rep);
        drop((store, rt));
        check(&b406_open_primary(&path));
    }
    #[test]
    fn a_kill_after_the_short_way_keeps_the_row_and_its_record() {
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join("files");
        std::fs::create_dir(&files).unwrap();
        let rt = b406_open_primary(&files.join("killed.rdb"));
        one_row_update_table(&rt);
        rt.sync_proj();
        let base = rt.head();
        let crashed = dir.path().join("crashed");
        let (from, to) = (files.clone(), crashed.clone());
        crate::runtime::FAST_UPDATE_LOGGED.set(Some(Box::new(move || b406_copy(&from, &to))));
        rt.exec("UPDATE counted SET n = n + 1 WHERE id = 1");
        assert!(crashed.exists());
        let restarted = b406_open_primary(&crashed.join("killed.rdb"));
        assert_eq!(counted(&restarted, "id = 1"), [vi(1)]);
        let r = &records_since(&restarted, base)[0];
        assert_eq!(
            (r.lsn, r.operation, r.collection.as_str()),
            (base + 1, Op::Update, "counted")
        );
    }
    #[test]
    fn a_failed_update_the_short_way_leaves_no_record() {
        for phase in [1, 2] {
            let (_dir, _, rt, base) = open_counted("failed.rdb");
            let update = || rt.execute_query("UPDATE counted SET n = n + 1 WHERE id = 1");
            rt.db()
                .store()
                .test_fail_versioned_update_phase
                .store(phase, Ordering::SeqCst);
            update().expect_err("injected");
            assert_eq!(rt.head(), base);
            for cond in ["id = 1", "grp = 10"] {
                assert_eq!(counted(&rt, cond), [vi(0)]);
            }
            assert_eq!(update().unwrap().engine, "runtime-dml-fast");
            assert_eq!(counted(&rt, "id = 1"), [vi(1)]);
            let recs = records_since(&rt, base);
            assert_eq!((recs.len(), recs[0].lsn), (1, base + 1));
        }
    }
    #[test]
    fn the_short_way_waits_for_the_replicas_of_the_commit_policy() {
        let (_dir, _, rt, base) = open_counted("waits.rdb");
        let (ans, lsn) =
            rt.with_commit_lsn(|| rt.exec("UPDATE counted SET n = n + 1 WHERE id = 1"));
        assert_eq!((ans.engine, lsn), ("runtime-dml-fast", base + 1));
        let waiter = &rt.primary_replication().unwrap().commit_waiter;
        waiter.record_replica_ack("replica", base);
        std::thread::scope(|s| {
            let (tx, rx) = std::sync::mpsc::channel();
            let rt = &rt;
            s.spawn(move || {
                let ok = rt
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .is_ok();
                tx.send(ok).unwrap();
            });
            assert!(rx.recv_timeout(ms(100)).is_err());
            waiter.record_replica_ack("replica", lsn);
            assert!(rx.recv().unwrap());
        });
    }
    #[test]
    fn the_short_way_asks_for_memory_on_a_primary() {
        let (_dir, _, rt, base) = open_counted("memory.rdb");
        let (mut full, mut bytes) = (Vec::new(), rt.memory_accounting().budget().resolved_bytes);
        while bytes > 0 {
            match rt.try_reserve_memory_growth(bytes) {
                Some(part) => full.push(part),
                None => bytes /= 2,
            }
        }
        assert!(fast_update(&rt, 5, 1).is_none() && rt.head() == base);
        drop(full);
        fast_update(&rt, 5, 1).unwrap().unwrap();
        assert_eq!((counted(&rt, "id = 1"), rt.head()), (vec![vi(5)], base + 1));
    }
    #[test]
    fn a_primary_without_its_lease_refuses_the_short_way() {
        use crate::runtime::write_gate::LeaseGateState;
        let (_dir, _, rt, base) = open_counted("lease.rdb");
        rt.write_gate().set_lease_state(LeaseGateState::NotHeld);
        fast_update(&rt, 5, 1).unwrap().expect_err("no lease");
        assert_eq!((counted(&rt, "id = 1"), rt.head()), (vec![vi(0)], base));
        rt.write_gate()
            .grant_lease_until(Instant::now() + secs(600));
        fast_update(&rt, 5, 1).unwrap().unwrap();
        assert_eq!((counted(&rt, "id = 1"), rt.head()), (vec![vi(5)], base + 1));
    }
    #[test]
    fn a_write_that_a_scan_published_is_not_published_again() {
        let (_dir, rt) = open_ha_items("twice.rdb");
        let p = rt.primary_replication().unwrap();
        let _stream = p.register_active_wal_stream();
        rt.exec("INSERT INTO items (id) VALUES (1)");
        rt.sync_proj();
        assert!(rt.inner.outbox_tracker.lock().seeded);
        let (base, written) = (p.current_logical_lsn(), p.projection_stats().3);
        let StagedPrimaryOutbox::PendingFsync {
            mut wal_pending,
            wal_actions,
            outbox,
        } = stage_dummy_item(&rt)
        else {
            panic!();
        };
        let later = stage_dummy_item(&rt);
        let st = rt.db().store();
        st.complete_grouped_actions_with_resident(&mut wal_pending, &wal_actions, true)
            .unwrap();
        let last = outbox.logged.last_lsn;
        {
            let mut t = rt.inner.outbox_tracker.lock();
            t.inflight_wal_coords.remove(&last);
            let ready = ReadyOutbox {
                xid: 0,
                last_lsn: last,
                records: outbox.logged.records,
            };
            t.ready_to_publish.insert(outbox.logged.first_lsn, ready);
        }
        rt.inner.pending_outbox_lsns.lock().remove(&last);
        rt.recover_transactional_replication().unwrap();
        let len = rt.inner.outbox_tracker.lock().ready_to_publish.len();
        assert_eq!((p.current_logical_lsn(), len), (base + 1, 1));
        rt.publish_ready_outboxes_fast().unwrap();
        rt.sync_proj();
        assert_eq!(p.projection_stats().3 - written, 1);
        rt.complete_staged_primary_outbox_with_rollback(later, || {})
            .unwrap();
        assert_eq!(
            (b406_published(&rt, base), p.projection_stats().3 - written),
            (vec![base + 1, base + 2], 2)
        );
    }
    #[test]
    fn a_transaction_does_not_go_through_the_waiting_records() {
        let (_dir, _, rt) = temp_primary("walk.rdb", Some(Ha), true);
        rt.run(&[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, n INTEGER)",
            "CREATE KV cache",
        ]);
        for id in 0..200 {
            rt.exec(&format!("INSERT INTO items (id, n) VALUES ({id}, 0)"));
        }
        let waiting = || rt.inner.outbox_tracker.lock().unretired.len();
        let (base, mark) = (rt.lsn(), (u64::MAX, EntityId::new(u64::MAX)));
        rt.inner.outbox_tracker.lock().unretired.push_back(mark);
        for id in 0..10 {
            rt.run(&[
                "BEGIN",
                &format!("UPDATE items SET n = 1 WHERE id = {id}"),
                &format!("UPDATE items SET n = 1 WHERE id = {}", id + 100),
                "COMMIT",
                &format!("KV PUT cache.k{id} = 'v'"),
                &format!("KV DELETE cache.k{id}"),
                "KV INCR cache.counted",
            ]);
        }
        {
            let mut t = rt.inner.outbox_tracker.lock();
            assert_eq!(t.unretired.iter().filter(|r| **r == mark).count(), 1);
            t.unretired.retain(|r| *r != mark);
        }
        assert_eq!(rt.lsn(), base + 40);
        rt.sync_proj();
        for id in 0..10 {
            rt.run(&[
                "BEGIN",
                &format!("DELETE FROM items WHERE id = {id}"),
                "COMMIT",
            ]);
        }
        assert!(waiting() <= 10, "{}", waiting());
        assert_eq!(rt.lsn(), base + 50);
        let listed = waiting();
        rt.inner.outbox_tracker.lock().invalidate();
        rt.recover_transactional_replication().unwrap();
        assert_eq!(waiting(), listed);
    }
    #[test]
    fn records_of_an_open_transaction_are_not_sent() {
        use crate::runtime::index_store::MutationTestPhase;
        let (_dir, rt) = open_ha_items("open.rdb");
        rt.exec("INSERT INTO items (id) VALUES (1)");
        let (base, seen) = (rt.lsn(), Arc::new(parking_lot::Mutex::new(Vec::new())));
        let (rt2, seen2) = (rt.clone(), Arc::clone(&seen));
        let hook = move |_: &str, phase| {
            if phase == MutationTestPhase::TransactionWalCommitted {
                rt2.publish_ready_outboxes_fast().unwrap();
                seen2.lock().push((rt2.alloc_lsn(), rt2.lsn()));
            }
        };
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(hook)));
        rt.run(&["BEGIN", "INSERT INTO items (id) VALUES (2)", "COMMIT"]);
        rt.index_store_ref().set_mutation_test_hook(None);
        assert_eq!(*seen.lock(), [(base + 1, base)]);
        rt.exec("INSERT INTO items (id) VALUES (3)");
        assert_eq!(b406_published(&rt, base), [base + 1, base + 2]);
    }
    #[test]
    fn records_that_the_background_left_out_are_written_with_the_next_change() {
        let (_dir, rt) = open_ha_items("left_out.rdb");
        let p = rt.primary_replication().unwrap();
        let _stream = p.register_active_wal_stream();
        rt.sync_proj();
        let base = p.current_logical_lsn();
        p.break_projection_for_test(false);
        rt.run(&[
            "INSERT INTO items (id) VALUES (1)",
            "INSERT INTO items (id) VALUES (2)",
        ]);
        assert_eq!(
            (p.current_logical_lsn(), p.durable_projection_lsn()),
            (base + 2, base)
        );
        assert!(b406_published(&rt, base).is_empty());
        p.break_projection_for_test(true);
        rt.exec("INSERT INTO items (id) VALUES (3)");
        assert!(!p.needs_boot_projection_reconcile());
        assert_eq!(
            (b406_published(&rt, base), p.durable_projection_lsn()),
            (vec![base + 1, base + 2, base + 3], base + 3)
        );
    }
    #[test]
    fn a_number_that_was_never_used_does_not_hold_up_other_writes() {
        let (_dir, rt) = open_ha_items("skipped.rdb");
        let p = rt.primary_replication().unwrap();
        let (_, wait_for) = rt.with_commit_lsn(|| {
            rt.exec("INSERT INTO items (id) VALUES (1)");
            std::thread::scope(|s| {
                s.spawn(|| rt.abort_staged_primary_outbox(stage_dummy_item(&rt), "injected"));
            });
        });
        let (head, given) = (p.current_logical_lsn(), rt.alloc_lsn());
        assert_eq!(given, head + 1);
        p.register_replica("replica".into());
        p.ack_replica_lsn("replica", head, head);
        let wait = |lsn| rt.await_replica_acks(lsn, 1, ms(200));
        assert!(matches!(
            wait(wait_for),
            crate::replication::AwaitOutcome::Reached(1)
        ));
        assert!(matches!(
            wait(given),
            crate::replication::AwaitOutcome::TimedOut { .. }
        ));
    }
    #[test]
    fn concurrent_queue_commands_on_a_primary_always_finish() {
        const WORKERS: usize = 4;
        const MESSAGES: usize = 60;
        let (_dir, rt) = open_ha_items("queues.rdb");
        rt.run(&[
            "CREATE QUEUE jobs LOCK_DEADLINE_MS 600000",
            "QUEUE GROUP CREATE jobs workers",
            "CREATE QUEUE history LOCK_DEADLINE_MS 600000",
            "QUEUE GROUP CREATE history workers",
        ]);
        rt.vcs_set_versioned("history", true).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        for w in 0..WORKERS {
            for q in ["jobs", "history"] {
                let (rt, tx) = (rt.clone(), tx.clone());
                std::thread::spawn(move || {
                    let conn = 40_600 + w * 2 + usize::from(q == "jobs");
                    crate::runtime::execution_context::set_current_connection_id(conn as u64);
                    let run = |sql: String| rt.execute_query(&sql).expect(&sql);
                    let mut taken = Vec::new();
                    for n in 0..MESSAGES {
                        rt.sync_proj();
                        let id = w * MESSAGES + n;
                        run(format!("QUEUE PUSH {q} '{q}-{id}'"));
                        run(format!("INSERT INTO items (id) VALUES ({id})"));
                        let read = run(format!(
                            "QUEUE READ {q} GROUP workers CONSUMER c{w} COUNT 1"
                        ));
                        for row in &read.result.records {
                            let f = |k| match row.get(k) {
                                Some(Value::Text(t)) => t.to_string(),
                                other => panic!("{k}: {other:?}"),
                            };
                            taken.push(f("payload"));
                            run(format!("QUEUE ACK {q} GROUP workers '{}'", f("message_id")));
                        }
                    }
                    tx.send(taken).unwrap();
                });
            }
        }
        let mut taken = Vec::new();
        for _ in 0..WORKERS * 2 {
            taken.extend(rx.recv_timeout(secs(120)).unwrap());
        }
        for q in ["jobs", "history"] {
            for row in rt.rows(&format!("QUEUE PEEK {q} 1000")) {
                let Some(Value::Text(t)) = row.get("payload") else {
                    panic!("{row:?}")
                };
                taken.push(t.to_string());
            }
        }
        let mut exp: Vec<_> = (0..WORKERS * MESSAGES)
            .flat_map(|id| [format!("jobs-{id}"), format!("history-{id}")])
            .collect();
        taken.sort();
        exp.sort();
        assert_eq!(taken, exp);
        assert!(!rt.has_inflight_primary_outboxes() && rt.lsn() == rt.alloc_lsn());
    }
    #[test]
    fn retained_outbox_keeps_the_original_wire_encoding() {
        let payload = r#"{ "lsn": 1, "operation":"delete", "collection":"keys", "rid":12, "kind":"kv", "timestamp":7, "term":1 }"#;
        let rec = DurableLogicalRecord::decode(payload.to_string()).unwrap();
        assert_eq!((rec.lsn, rec.bytes.as_slice()), (1, payload.as_bytes()));
        assert!(rec.catalog_transaction.is_none());
    }
    #[test]
    fn commit_receipt_ignores_other_connections_and_other_runtimes() {
        let mem_primary = || {
            RedDBRuntime::with_options(
                RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
            )
            .unwrap()
        };
        let rt = mem_primary();
        rt.exec("CREATE TABLE receipts (id INT)");
        let outer = CommitReceiptScope::begin(&rt);
        let first_lsn = bookmark_lsn(&rt.exec("INSERT INTO receipts (id) VALUES (1)"));
        assert_eq!(outer.lsn(), Some(first_lsn));
        std::thread::scope(|s| {
            s.spawn(|| {
                rt.exec("INSERT INTO receipts (id) VALUES (2)");
            })
            .join()
            .unwrap();
        });
        assert!(rt.primary_logical_head_lsn() > first_lsn && outer.lsn() == Some(first_lsn));
        let other = mem_primary();
        other.run(&[
            "CREATE TABLE unrelated (id INT)",
            "INSERT INTO unrelated (id) VALUES (1), (2), (3)",
        ]);
        assert_eq!(outer.lsn(), Some(first_lsn));
    }
    #[test]
    fn binary_outbox_round_trips_byte_for_byte_and_reads_legacy_json() {
        let rec = ChangeRecord {
            term: 2,
            lsn: 42,
            timestamp: 1_700_000_000_000,
            operation: Op::Insert,
            collection: "accounts".into(),
            entity_id: 99,
            entity_kind: "table_row".into(),
            entity_bytes: Some(vec![1, 2, 3, 4, 255]),
            ..Default::default()
        };
        let orig = DurableLogicalRecord::from_record(&rec);
        assert!(orig.bytes.starts_with(&CHANGE_RECORD_BINARY_MAGIC));
        let check = |val: Value, exp: &[u8]| {
            let dec = decode_outbox_payload_value(Some(&val)).unwrap();
            assert_eq!(
                (dec.len(), dec[0].lsn, dec[0].bytes.as_slice()),
                (1, 42, exp)
            );
            let drec = ChangeRecord::decode(&dec[0].bytes).unwrap();
            assert_eq!(
                (drec.lsn, drec.entity_bytes),
                (42, rec.entity_bytes.clone())
            );
        };
        let bin = Value::Blob(encode_outbox_payload_binary(std::slice::from_ref(&orig)));
        check(bin, &orig.bytes);
        let legacy = rec.encode();
        let json = crate::serde_json::to_string(&vec![String::from_utf8(legacy.clone()).unwrap()])
            .unwrap();
        check(vt(&json), &legacy);
    }
    #[test]
    fn primary_outbox_tracker_hydrates_on_restart_and_retires_precrash_rows_without_leaks() {
        let (_dir, path, rt) = temp_primary("outbox_restart.rdb", None, false);
        let count_outbox = |rt: &RedDBRuntime| -> usize {
            let Some(m) = rt.db().store().get_collection(OUTBOX_COLLECTION) else {
                return 0;
            };
            let mut n = 0usize;
            let _ = m.try_for_each_entity(usize::MAX, &mut |e: &UnifiedEntity| {
                if let EntityData::Row(r) = &e.data {
                    n += usize::from(is_outbox_row(r));
                }
                true
            });
            n
        };
        rt.exec("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
        for i in 1..=10 {
            rt.exec(&format!("INSERT INTO t (id, v) VALUES ({i}, {i})"));
        }
        assert!(count_outbox(&rt) >= 1);
        drop(rt);
        let rt = open_primary_opts(&path, None, false);
        assert!(rt.inner.outbox_tracker.lock().seeded);
        for i in 11..=50 {
            rt.exec(&format!("INSERT INTO t (id, v) VALUES ({i}, {i})"));
        }
        assert!(count_outbox(&rt) <= 40 && rt.head() >= 51);
    }
    fn strict_primary() -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("strict.rdb"))
            .with_storage_profile(Dev.selection())
            .unwrap()
            .with_durability_mode(DurabilityMode::Strict)
            .with_replication(ReplicationConfig::primary());
        let rt = RedDBRuntime::with_options(options).unwrap();
        rt.exec("CREATE TABLE items (id INT)");
        (dir, rt)
    }
    fn enqueue_strict_item(rt: &RedDBRuntime, value: i64) -> LoggedRecords {
        let store = rt.db().store();
        let _publication = store.vault_publication_lock.lock();
        let id = store.next_entity_id();
        let row = UnifiedEntity::table_row(id, "items", id.raw(), vec![vi(value)]);
        let record = ChangeRecord {
            operation: Op::Insert,
            collection: "items".into(),
            entity_kind: "row".into(),
            entity_id: id.raw(),
            entity_bytes: Some(UnifiedStore::serialize_entity(&row, store.format_version())),
            ..Default::default()
        };
        let capture = StoreWalCaptureGuard::begin(None);
        store.insert("items", row).unwrap();
        rt.log_changed_rows(capture.finish(), vec![record], 0, true)
            .unwrap()
    }
    #[test]
    fn strict_unique_inserts_are_durable_before_releasing_the_key() {
        let (_dir, rt) = strict_primary();
        rt.run(&[
            "CREATE TABLE keyed (id INT PRIMARY KEY)",
            "CREATE TABLE indexed (id INT)",
            "CREATE UNIQUE INDEX indexed_id ON indexed (id)",
        ]);
        let store = rt.db().store();
        for collection in ["keyed", "indexed"] {
            let row = UnifiedEntity::table_row(EntityId::new(0), collection, 0, vec![vi(1)]);
            let (id, action, bytes) = store.insert_auto_staged(collection, row).unwrap();
            let before = rt.fsyncs();
            let staged = rt
                .enqueue_autocommit_primary_outbox_with_actions(
                    collection, id, "row", bytes, action,
                )
                .unwrap();
            assert!(matches!(staged, StagedPrimaryOutbox::AlreadyDurable { .. }));
            assert!(rt.fsyncs() > before);
            rt.complete_staged_primary_outbox_with_rollback(staged, || {
                panic!("unexpected rollback")
            })
            .unwrap();
        }
    }
    #[test]
    fn strict_primary_later_failure_does_not_reject_a_durable_insert() {
        let (_dir, rt) = strict_primary();
        let base = rt.lsn();
        let first = enqueue_strict_item(&rt, 1);
        let second = enqueue_strict_item(&rt, 2);
        let last = rt.finish_logged_records(second).unwrap();
        let third = enqueue_strict_item(&rt, 3);
        rt.db().store().test_fail_wal_flush_after(1);
        assert!(rt.finish_logged_records(third).is_err());
        rt.finish_logged_records(first).unwrap();
        rt.send_logged_records(last).unwrap();
        assert_eq!(rt.lsn(), base + 2);
        assert!(!rt.has_inflight_primary_outboxes());
    }
    #[test]
    fn strict_primary_disk_full_discards_the_complete_prefix_on_reopen() {
        let (dir, rt) = strict_primary();
        rt.exec("INSERT INTO items (id) VALUES (0)");
        let base = rt.lsn();
        let first = enqueue_strict_item(&rt, 1);
        let second = enqueue_strict_item(&rt, 2);
        let (lane, generation, first_end) = first
            .pending_wal
            .as_ref()
            .unwrap()
            .0
            .paged_wal_coords()
            .unwrap();
        let store = rt.db().store();
        let start = store.paged_wal_durable_lsn(lane, generation).unwrap();
        store.test_fail_wal_flush_after((first_end - start) as usize + 1);
        assert!(rt.finish_logged_records(second).is_err());
        assert!(rt.finish_logged_records(first).is_err());
        assert_eq!(rt.lsn(), base);
        drop(store);
        drop(rt);
        let reopened = b91_open_primary(&dir.path().join("strict.rdb"));
        assert_eq!(reopened.rows("SELECT id FROM items").len(), 1);
        let after_recovery = reopened.lsn();
        for (_, raw) in spool_since(&reopened, base, 32) {
            let record = ChangeRecord::decode(&raw).unwrap();
            assert_ne!(record.collection, "items", "{record:?}");
        }
        reopened.exec("INSERT INTO items (id) VALUES (3)");
        assert_eq!(reopened.lsn(), after_recovery + 1);
    }
    #[test]
    fn strict_primary_inserts_share_a_flush_before_publication() {
        let (_dir, rt) = strict_primary();
        let store = rt.db().store();
        let (base, before) = (rt.lsn(), rt.fsyncs());
        let first = enqueue_strict_item(&rt, 1);
        let second = enqueue_strict_item(&rt, 2);
        let (lane, generation, target) = second
            .pending_wal
            .as_ref()
            .unwrap()
            .0
            .paged_wal_coords()
            .unwrap();
        assert_eq!(
            (rt.fsyncs(), rt.lsn(), rt.alloc_lsn()),
            (before, base, base + 2)
        );
        assert!(rt.has_inflight_primary_outboxes());

        let scope = store.begin_deferred_fsync_scope();
        store
            .set_live_durability(DurabilityMode::Async, Some(1000))
            .unwrap();
        let last = rt.finish_logged_records(second).unwrap();
        assert!(store.paged_wal_durable_lsn(lane, generation).unwrap() >= target);
        assert_eq!(rt.lsn(), base);
        rt.finish_logged_records(first).unwrap();
        assert_eq!(scope.finish().len(), 0);
        rt.send_logged_records(last).unwrap();
        assert_eq!((rt.fsyncs(), rt.lsn()), (before + 1, base + 2));
        assert!(!rt.has_inflight_primary_outboxes());
    }
    #[test]
    fn strict_primary_snapshot_waits_for_queued_inserts() {
        let (_dir, rt) = strict_primary();
        let base = rt.lsn();
        let insert = enqueue_strict_item(&rt, 1);
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let rt = &rt;
            let snapshot = scope.spawn(move || {
                let store = rt.db().store();
                tx.send(()).unwrap();
                let _guard = rt.lock_replication_snapshot(&store).unwrap();
                rt.recover_transactional_replication().unwrap();
                rt.lsn()
            });
            rx.recv().unwrap();
            let last = rt.finish_logged_records(insert).unwrap();
            rt.send_logged_records(last).unwrap();
            assert_eq!(snapshot.join().unwrap(), base + 1);
        });
    }
    #[test]
    fn strict_primary_concurrent_indexed_inserts_reopen_without_a_gap() {
        let (dir, rt) = strict_primary();
        rt.exec("CREATE INDEX items_id ON items USING HASH (id)");
        let base = rt.lsn();
        let primary = rt.primary_replication().unwrap();
        let stream = primary.register_active_wal_stream();
        run_workers(8, |worker| {
            for i in 0..16 {
                rt.exec(&format!(
                    "INSERT INTO items (id) VALUES ({})",
                    worker * 16 + i
                ));
            }
        });
        assert!(!rt.has_inflight_primary_outboxes());
        assert_eq!(rt.lsn(), base + 128);
        assert_eq!(
            spool_since(&rt, base, 256)
                .into_iter()
                .map(|(lsn, _)| lsn)
                .collect::<Vec<_>>(),
            (base + 1..=base + 128).collect::<Vec<_>>()
        );
        drop(stream);
        drop(primary);
        drop(rt);
        let reopened = b91_open_primary(&dir.path().join("strict.rdb"));
        assert_eq!(reopened.rows("SELECT id FROM items").len(), 128);
        assert_eq!(
            reopened.rows("SELECT id FROM items WHERE id = 127").len(),
            1
        );
    }
    #[test]
    fn strict_primary_insert_flush_failure_never_publishes() {
        let (_dir, rt) = strict_primary();
        let base = rt.lsn();
        rt.db().store().test_fail_wal_flush_after(1);
        assert!(rt
            .execute_query("INSERT INTO items (id) VALUES (1), (2)")
            .is_err());
        assert_eq!(rt.lsn(), base);
        assert!(!rt.has_inflight_primary_outboxes());
        assert!(rt.rows("SELECT id FROM items").is_empty());
    }
    #[test]
    fn primary_autocommit_single_row_insert_uses_single_wal_fsync() {
        let (_dir, path, rt) = temp_primary("primary_single_fsync.rdb", None, true);
        let rows = 8;
        rt.run(&[
            "CREATE TABLE items (id INT PRIMARY KEY, body TEXT)",
            "INSERT INTO items (id, body) VALUES (1, 'warmup')",
        ]);
        let before = rt.fsyncs();
        for i in 2..=(1 + rows) {
            rt.exec(&format!(
                "INSERT INTO items (id, body) VALUES ({i}, 'payload-{i}')"
            ));
        }
        assert!(rt.fsyncs().saturating_sub(before) <= rows as u64 && rt.head() >= 1 + rows as u64);
        drop(rt);
        let reopened = open_primary_opts(&path, None, true);
        assert_eq!(reopened.rows("SELECT id FROM items").len(), 1 + rows);
    }
    #[test]
    fn primary_autocommit_multi_row_batch_insert_uses_single_wal_fsync_and_replicates_all_rows() {
        let (_dir, path, rt) = temp_primary("primary_fused_batch.rdb", None, true);
        let batch = 100usize;
        seed_accounts(&rt);
        let (base, before) = (rt.lsn(), rt.fsyncs());
        let vals = (2..=(1 + batch))
            .map(|i| format!("({i}, 't-{:02}', {}, 'payload-{i}')", i % 10, i * 13))
            .collect::<Vec<_>>()
            .join(", ");
        let res = rt.exec(&format!(
            "INSERT INTO accounts (id, tenant, balance, payload) VALUES {vals}"
        ));
        assert_eq!(res.affected_rows, batch as u64);
        assert!(rt.fsyncs().saturating_sub(before) <= 1 && rt.lsn() == base + batch as u64);
        let recs = spool_since(&rt, base, 200);
        assert_eq!(recs.len(), batch);
        for (i, (lsn, raw)) in recs.iter().enumerate() {
            assert_eq!(*lsn, base + 1 + i as u64);
            assert!(raw.starts_with(&CHANGE_RECORD_BINARY_MAGIC));
            let dec = ChangeRecord::decode(raw).unwrap();
            assert_eq!((dec.lsn, dec.collection.as_str()), (*lsn, "accounts"));
        }
        let prev = rt.lsn();
        let dup = "INSERT INTO accounts (id, tenant, balance, payload) VALUES (200, 't-00', 1, 'ok'), (2, 't-02', 2, 'dup')";
        assert!(rt.execute_query(dup).is_err() && rt.lsn() == prev);
        drop(rt);
        let reopened = open_primary_opts(&path, None, true);
        assert_eq!(reopened.rows("SELECT id FROM accounts").len(), 1 + batch);
        assert!(!reopened
            .rows("SELECT id FROM accounts WHERE tenant = 't-02'")
            .is_empty());
    }
    #[test]
    fn b39_eight_concurrent_sync_primary_writers_coalesce_fsyncs_and_publish_contiguously() {
        let (_dir, _, rt) = temp_primary("b39_primary_coalesce.rdb", Some(Ha), true);
        seed_accounts(&rt);
        let p = rt.primary_replication().unwrap();
        let _stream = p.register_active_wal_stream();
        {
            let pr = p.try_begin_background_prune().unwrap();
            assert!(p.try_begin_background_prune().is_none());
            drop(pr);
            assert!(p.try_begin_background_prune().is_some());
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (stop_bg, p_ack) = (Arc::clone(&stop), Arc::clone(&p));
        let ack_t = std::thread::spawn(move || {
            let mut acked = p_ack.current_logical_lsn();
            while !stop_bg.load(Ordering::Acquire) {
                let latest = p_ack.current_logical_lsn();
                if latest > acked {
                    std::thread::sleep(ms(1));
                    let latest = p_ack.current_logical_lsn();
                    p_ack.ack_replica_lsn_from_rpc("sim-r1", latest, latest, 0, 0);
                    acked = latest;
                } else {
                    let _ = p_ack.wait_for_logical_lsn_after(acked, ms(5));
                }
            }
        });
        let (base, before, workers, per) = (p.current_logical_lsn(), rt.fsyncs(), 8usize, 16usize);
        let total = workers * per;
        let sql = "INSERT INTO accounts (id, tenant, balance, payload) VALUES ($1, $2, $3, $4)";
        run_workers(workers, |w| {
            for j in 0..per {
                let id = (100 + w * per + j) as i64;
                let (t, pay) = (format!("t-{:02}", id % 10), format!("payload-{id}"));
                let lsn =
                    bookmark_lsn(&rt.exec_params(sql, &[vi(id), vt(&t), vi(id * 13), vt(&pay)]));
                rt.enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .unwrap();
            }
        });
        stop.store(true, Ordering::Release);
        ack_t.join().unwrap();
        assert!(rt.fsyncs().saturating_sub(before) <= (total as u64) / 2);
        assert_eq!(p.current_logical_lsn(), base + total as u64);
        let cnt = rt.rows("SELECT COUNT(*) AS cnt FROM accounts")[0]
            .get("cnt")
            .cloned();
        assert_eq!(cnt, Some(vi((1 + total) as i64)));
    }
    #[test]
    fn b170b_queue_promotion_is_one_replica_transaction_live_and_reopened() {
        use crate::storage::queue::lifecycle::QueueStore;
        let verify = |rt: &RedDBRuntime| {
            assert!(rt.rows("QUEUE PEEK jobs COUNT 2").is_empty());
            let d = rt.rows("QUEUE PEEK dead COUNT 2");
            assert_eq!((d.len(), d[0].get("payload")), (1, Some(&vt("poison"))));
        };
        let read_sql = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1";
        for (dur, expire) in [
            ("DURABLE", false),
            ("VOLATILE", false),
            ("DURABLE", true),
            ("VOLATILE", true),
        ] {
            let mut t = ReplPair::new();
            t.run(&[
                "CREATE QUEUE dead MAX_ATTEMPTS 7",
                &format!("CREATE QUEUE jobs LEASE_DURABILITY {dur} MAX_ATTEMPTS 1 LOCK_DEADLINE_MS 600000 WITH DLQ dead"),
                "QUEUE GROUP CREATE jobs workers",
                "QUEUE PUSH jobs 'poison'",
            ]);
            let read = t.p.rows(read_sql);
            let Some(Value::Text(id)) = read[0].get("delivery_id") else {
                panic!()
            };
            if expire {
                if dur == "VOLATILE" {
                    t.p.queue_hot_index()
                        .volatile()
                        .extend_delivery("jobs", id, 1, u64::MIN)
                        .unwrap();
                } else {
                    let (_, ps, txn) = super::super::impl_queue::runtime_lifecycle(&t.p, "jobs");
                    ps.refresh_pending_deadline(&txn, id, Instant::now())
                        .unwrap();
                }
            }
            t.sync();
            let before = t.cursor;
            if expire {
                assert!(t.p.rows(read_sql).is_empty());
            } else {
                t.p.exec(&format!("QUEUE NACK jobs WITH delivery_id = '{id}'"));
            }
            let recs = t.sync();
            assert_eq!(t.cursor, before + 1);
            let m = assert_single_tx(&recs);
            assert!(m
                .iter()
                .any(|r| r.collection == "jobs" && r.operation == Op::Delete));
            assert!(m
                .iter()
                .any(|r| r.collection == "dead" && r.operation == Op::Insert));
            verify(&t.p);
            verify(&t.r);
            t.checkpoint();
            t.reopen();
            verify(&t.p);
            verify(&t.r);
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
        let num = |v: Option<&Value>| match v {
            Some(Value::Integer(n)) => *n,
            Some(Value::UnsignedInteger(n)) => *n as i64,
            other => panic!("{other:?}"),
        };
        let actual: Vec<_> = rt
            .rows("SELECT doc_id, score FROM docs ORDER BY doc_id")
            .iter()
            .map(|row| (num(row.get("doc_id")), num(row.get("score"))))
            .collect();
        assert_eq!(
            actual,
            (0..=last_id).map(|i| (i, i * 10)).collect::<Vec<_>>()
        );
    }
    fn assert_only_vault_rules(records: &[ChangeRecord]) {
        let [record] = records else {
            panic!("{records:?}")
        };
        assert_vault_rule(record);
    }
    fn assert_last_document_rejected(last: &str, expected_error: &str, unique: bool) {
        let mut t = ReplPair::new();
        t.seed_docs(unique);
        let cursor = t.cursor;
        assert!(t
            .p
            .exec_err(&document_values(last))
            .to_string()
            .contains(expected_error));
        assert!(t.p.current_xid().is_none());
        let recs = t.sync();
        assert_eq!((t.cursor, t.p.lsn(), recs.len()), (cursor, cursor, 0));
        t.assert_docs(0);
        t.reopen();
        assert_only_vault_rules(&t.sync());
        t.assert_docs(0);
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
        let mut t = ReplPair::new();
        t.seed_docs(false);
        let (cursor, syncs) = (t.cursor, t.p.fsyncs());
        let res =
            t.p.exec(&document_values(r#"({"doc_id":100,"score":1000})"#));
        assert_eq!(
            (res.affected_rows, t.p.fsyncs() - syncs, t.p.lsn()),
            (100, 1, cursor + 1)
        );
        let recs = t.sync();
        assert_eq!(t.cursor, cursor + 1);
        assert_eq!(assert_single_tx(&recs).len(), 100);
        t.assert_docs(100);
        t.reopen();
        assert_only_vault_rules(&t.sync());
        t.assert_docs(100);
    }
    #[test]
    fn b150_bare_documents_respect_explicit_transaction_and_autocommit() {
        let mut t = ReplPair::new();
        t.seed_docs(false);
        let cursor = t.cursor;
        let sql = r#"INSERT INTO docs VALUES ({"doc_id":1,"score":10}),({"doc_id":2,"score":20})"#;
        t.p.exec("BEGIN");
        let xid = t.p.current_xid().unwrap();
        t.p.exec(sql);
        assert_eq!((t.p.current_xid(), t.p.lsn()), (Some(xid), cursor));
        t.p.exec("ROLLBACK");
        assert_documents(&t.p, 0);
        t.p.exec(sql);
        let recs = t.sync();
        assert_eq!((t.cursor, recs.len()), (cursor + 1, 1));
        t.assert_docs(2);
    }
    fn assert_kv(rt: &RedDBRuntime, col: &str, expected: &[(&str, Value)], absent: &[&str]) {
        let mut want: Vec<(String, Value)> = expected
            .iter()
            .map(|(k, v)| ((*k).into(), v.clone()))
            .collect();
        want.sort_by(|a, b| a.0.cmp(&b.0));
        let get = |k: &str| {
            rt.rows(&format!("KV GET {col}.{k}"))
                .first()
                .and_then(|r| r.get("value"))
                .cloned()
        };
        for (k, v) in &want {
            assert_eq!(get(k).as_ref(), Some(v));
        }
        for k in absent {
            assert!(matches!(get(k), None | Some(Value::Null)));
        }
        let pairs = |sql: String, sort: bool| -> Vec<(String, Value)> {
            let mut p: Vec<(String, Value)> = rt
                .rows(&sql)
                .iter()
                .map(|r| {
                    let k = r
                        .get("key")
                        .and_then(|v| v.as_text())
                        .unwrap_or_default()
                        .into();
                    (k, r.get("value").cloned().unwrap_or(Value::Null))
                })
                .collect();
            if sort {
                p.sort_by(|a, b| a.0.cmp(&b.0));
            }
            p
        };
        assert_eq!(pairs(format!("KV LIST {col}"), true), want);
        assert_eq!(
            pairs(format!("SELECT key, value FROM {col} ORDER BY key"), false),
            want
        );
    }
    #[test]
    fn b91_tx_kv_incr_single_and_double_replicate_predecessor_delete() {
        let mut t = ReplPair::new();
        t.run(&["CREATE KV sample", "KV PUT sample.counter = 10"]);
        t.sync();
        t.rkv(&[("counter", vi(10))], &[]);
        let n1 = assert_single_tx(&t.tx(&["KV INCR sample.counter BY 3"]));
        assert_eq!(ops(&n1), [Op::Delete, Op::Insert]);
        assert_ne!(n1[0].entity_id, n1[1].entity_id);
        t.kv(&[("counter", vi(13))], &[]);
        let recs = t.tx(&["KV INCR sample.counter BY 3", "KV INCR sample.counter BY 4"]);
        assert_eq!(recs.len(), 1);
        let n2 = decode_nested(&recs[0]);
        assert_eq!(ops(&n2), [Op::Delete, Op::Insert, Op::Delete, Op::Insert]);
        assert_eq!(n2[1].entity_id, n2[2].entity_id);
        let final_kv = [("counter", vi(20))];
        t.rkv(&final_kv, &[]);
        t.checkpoint();
        t.rkv(&final_kv, &[]);
        t.reopen();
        t.kv(&final_kv, &[]);
    }
    #[test]
    fn b91_tx_kv_put_overwrite_cas_and_batch_replicate_cleanly() {
        let mut t = ReplPair::new();
        t.run(&[
            "CREATE KV sample",
            "KV PUT sample.a = 'v1'",
            "KV PUT sample.b = 100",
            "KV PUT sample.c = 'orig'",
        ]);
        t.sync();
        t.tx(&[
            "KV PUT sample.a = 'v2'",
            "KV DECR sample.b BY 25",
            "KV CAS sample.c EXPECT 'orig' SET 'swapped'",
            "INSERT INTO sample KV (key, value) VALUES ('a', 'v3'), ('d', 'fresh')",
        ]);
        t.kv(
            &[
                ("a", vt("v3")),
                ("b", vi(75)),
                ("c", vt("swapped")),
                ("d", vt("fresh")),
            ],
            &[],
        );
        t.checkpoint();
        t.reopen();
        t.tx(&["INSERT INTO sample KV (key, value) VALUES ('c', 'post_reopen'), ('e', 'added')"]);
        let after = [
            ("a", vt("v3")),
            ("b", vi(75)),
            ("c", vt("post_reopen")),
            ("d", vt("fresh")),
            ("e", vt("added")),
        ];
        t.kv(&after, &[]);
    }
    #[test]
    fn a_replaced_key_has_one_row_on_the_replica_too() {
        for events in [false, true] {
            let mut t = ReplPair::new();
            t.p.exec("CREATE KV sample");
            if events {
                t.p.exec("ALTER TABLE sample ENABLE EVENTS (INSERT) TO sample_events");
            }
            for (stmt, exp) in [
                ("('a', 1)", &[("a", 1)][..]),
                ("('a', 2)", &[("a", 2)]),
                ("('a', 3), ('b', 3)", &[("a", 3), ("b", 3)]),
                ("('b', 4), ('b', 5)", &[("a", 3), ("b", 5)]),
            ] {
                t.p.exec(&format!("INSERT INTO sample KV (key, value) VALUES {stmt}"));
                t.sync();
                let exp: Vec<_> = exp.iter().map(|(k, v)| (*k, vi(*v))).collect();
                t.kv(&exp, &[]);
            }
        }
    }
    #[test]
    fn b91_tx_savepoint_rollback_and_versioned_kv_controls() {
        let mut t = ReplPair::new();
        t.run(&["CREATE KV sample", "KV PUT sample.item = 'init'"]);
        t.sync();
        t.tx(&[
            "KV PUT sample.item = 'keep'",
            "SAVEPOINT sp1",
            "KV PUT sample.item = 'discard'",
            "ROLLBACK TO SAVEPOINT sp1",
        ]);
        t.kv(&[("item", vt("keep"))], &[]);
        t.tx(&[
            "SAVEPOINT sp2",
            "KV PUT sample.item = 'aborted'",
            "ROLLBACK TO SAVEPOINT sp2",
            "KV PUT sample.item = 'final'",
        ]);
        let final_kv = [("item", vt("final"))];
        t.rkv(&final_kv, &[]);
        let before = t.p.lsn();
        t.run(&[
            "BEGIN",
            "KV PUT sample.item = 'rolled_back'",
            "KV DELETE sample.item",
            "ROLLBACK",
        ]);
        assert_eq!(t.p.lsn(), before);
        t.kv(&final_kv, &[]);
        t.run(&[
            "CREATE KV vkv",
            "ALTER TABLE vkv SET VERSIONED = true",
            "KV PUT vkv.vk = 'v1'",
        ]);
        t.sync();
        let vr = t.tx(&["KV PUT vkv.vk = 'v2'"]);
        assert_eq!(vr.len(), 1);
        assert!(decode_nested(&vr[0])
            .iter()
            .all(|r| r.operation != Op::Delete));
        let bdel = t.p.lsn();
        t.p.exec("KV DELETE vkv.vk");
        assert_eq!(t.p.lsn(), bdel + 1);
        t.sync();
        let got =
            t.p.rows("KV GET vkv.vk")
                .first()
                .and_then(|r| r.get("value"))
                .cloned();
        assert!(matches!(got, None | Some(Value::Null)));
        t.reopen();
        t.kv(&final_kv, &[]);
    }
    #[test]
    fn b91b_autocommit_kv_delete_replicates_head_and_survives_cold_reopen() {
        let mut t = ReplPair::new();
        let exp = [("keep", vt("stay")), ("w1", vt("one")), ("w2", vt("two"))];
        t.run(&[
            "CREATE KV sample",
            "KV PUT sample.oldkey = 'old'",
            "KV PUT sample.keep = 'stay'",
        ]);
        t.sync();
        t.rkv(&[("keep", vt("stay")), ("oldkey", vt("old"))], &[]);
        let (before, del) = (t.p.lsn(), t.p.exec("KV DELETE sample.oldkey"));
        let after = t.p.lsn();
        assert_eq!((after, bookmark_lsn(&del)), (before + 1, after));
        t.run(&["KV PUT sample.w1 = 'one'", "KV PUT sample.w2 = 'two'"]);
        let app = t.sync();
        assert_eq!(
            (app.len(), app[0].operation, app[0].collection.as_str()),
            (3, Op::Delete, "sample")
        );
        t.kv(&exp, &["oldkey"]);
        t.checkpoint();
        t.rkv(&exp, &["oldkey"]);
        t.reopen();
        t.kv(&exp, &["oldkey"]);
    }
    #[test]
    fn b91b_autocommit_kv_invalidate_tags_and_wal_failure_rollback_atomicity() {
        let mut t = ReplPair::new();
        let (init, rem) = (
            [("t1", vt("v1")), ("t2", vt("v2")), ("t3", vt("v3"))],
            [("t3", vt("v3"))],
        );
        t.run(&[
            "CREATE KV sample",
            "KV PUT sample.t1 = 'v1' TAGS [grp, shared]",
            "KV PUT sample.t2 = 'v2' TAGS [grp]",
            "KV PUT sample.t3 = 'v3' TAGS [other]",
        ]);
        t.sync();
        let before = t.p.lsn();
        for sql in ["KV DELETE sample.t3", "INVALIDATE TAGS [grp] FROM sample"] {
            t.p.db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            assert!(t.p.execute_query(sql).is_err() && t.p.lsn() == before);
            assert_kv(&t.p, "sample", &init, &[]);
        }
        t.p.exec("INVALIDATE TAGS [grp] FROM sample");
        assert_eq!(t.p.lsn(), before + 1);
        let m = assert_single_tx(&t.sync());
        assert!(m.len() == 2 && m.iter().all(|x| x.operation == Op::Delete));
        t.kv(&rem, &["t1", "t2"]);
        t.checkpoint();
        t.reopen();
        t.kv(&rem, &["t1", "t2"]);
    }
    #[test]
    fn strict_primary_updates_share_flush_and_reopen_without_a_gap() {
        let (dir, rt) = strict_primary();
        rt.exec("CREATE TABLE orders (id INT, customer INT, state TEXT, amount INT, note TEXT)");
        rt.exec("CREATE INDEX orders_id ON orders USING HASH (id)");
        let seed_values = (1..=64)
            .map(|i| format!("({i}, {i}, 'open', 100, 'row-{i}')"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.exec(&format!(
            "INSERT INTO orders (id, customer, state, amount, note) VALUES {seed_values}"
        ));
        let store = rt.db().store();
        let base = rt.lsn();
        let before_fsyncs = rt.fsyncs();
        // Verify two autocommit row updates on an unconstrained table pipeline into one strict WAL flush.
        let stage_update = |id: i64, amount: i64| -> LoggedRecords {
            let _pub = store.vault_publication_lock.lock();
            let row_id = store.next_entity_id();
            let row = UnifiedEntity::table_row(
                row_id,
                "orders",
                row_id.raw(),
                vec![vi(id), vi(id), vt("open"), vi(amount), vt("staged")],
            );
            let record = ChangeRecord {
                operation: Op::Update,
                collection: "orders".into(),
                entity_kind: "row".into(),
                entity_id: row_id.raw(),
                entity_bytes: Some(UnifiedStore::serialize_entity(&row, store.format_version())),
                ..Default::default()
            };
            let capture = StoreWalCaptureGuard::begin(None);
            store.insert("orders", row).unwrap();
            rt.log_changed_rows(capture.finish(), vec![record], 0, true)
                .unwrap()
        };
        let u1 = stage_update(1001, 1);
        let u2 = stage_update(1002, 2);
        assert!(u1.pending_wal.is_some() && u2.pending_wal.is_some());
        assert_eq!(rt.fsyncs(), before_fsyncs);
        let (last, coords) = rt.finish_logged_records_with_coords(u2, 0).unwrap();
        assert!(coords.is_some());
        rt.finish_logged_records(u1).unwrap();
        rt.send_logged_records_with_coords(last, coords).unwrap();
        assert_eq!(rt.fsyncs(), before_fsyncs + 1);
        assert_eq!(rt.lsn(), base + 2);
        assert!(!rt.has_inflight_primary_outboxes());
        // Clean up the two synthetic staged rows before concurrent SQL fast-update test.
        rt.exec("DELETE FROM orders WHERE id >= 1001");
        let sql_base = rt.lsn();
        let before_hits = rt.inner.short_ways.updates.load(Ordering::Relaxed);
        let primary = rt.primary_replication().unwrap();
        let stream = primary.register_active_wal_stream();
        run_workers(8, |worker| {
            for round in 0..4 {
                for offset in 0..8 {
                    let id = (worker * 8 + offset + 1) as i64;
                    let _ = round;
                    rt.exec(&format!(
                        "UPDATE orders SET amount = amount + 1 WHERE id = {id}"
                    ));
                }
            }
        });
        assert!(!rt.has_inflight_primary_outboxes());
        assert_eq!(
            rt.inner.short_ways.updates.load(Ordering::Relaxed) - before_hits,
            256
        );
        assert_eq!(rt.lsn(), sql_base + 256);
        assert_eq!(
            spool_since(&rt, sql_base, 512)
                .into_iter()
                .map(|(lsn, _)| lsn)
                .collect::<Vec<_>>(),
            (sql_base + 1..=sql_base + 256).collect::<Vec<_>>()
        );
        drop(stream);
        drop(primary);
        drop(store);
        drop(rt);
        let reopened = b91_open_primary(&dir.path().join("strict.rdb"));
        let rows = reopened.rows("SELECT id, amount FROM orders");
        assert_eq!(rows.len(), 64);
        for id in 1..=64_i64 {
            let found = reopened.rows(&format!("SELECT amount FROM orders WHERE id = {id}"));
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].get("amount"), Some(&vi(104)));
        }
    }
    #[test]
    fn strict_primary_update_wal_failure_rolls_back_and_keeps_prior_version() {
        let (dir, rt) = strict_primary();
        rt.exec("CREATE TABLE orders (id INT, amount INT, note TEXT)");
        rt.exec("CREATE INDEX orders_id ON orders USING HASH (id)");
        rt.exec("INSERT INTO orders (id, amount, note) VALUES (1, 10, 'init')");
        let base = rt.lsn();
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        assert!(rt
            .execute_query("UPDATE orders SET amount = amount + 1 WHERE id = 1")
            .is_err());
        assert_eq!(rt.lsn(), base);
        assert!(!rt.has_inflight_primary_outboxes());
        let rows = rt.rows("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("amount"), Some(&vi(10)));
        rt.exec("UPDATE orders SET amount = amount + 2 WHERE id = 1");
        assert_eq!(rt.lsn(), base + 1);
        let after_ok = rt.lsn();
        rt.db().store().test_fail_wal_flush_after(1);
        assert!(rt
            .execute_query("UPDATE orders SET amount = amount + 99 WHERE id = 1")
            .is_err());
        assert_eq!(rt.lsn(), after_ok);
        assert!(!rt.has_inflight_primary_outboxes());
        let rows = rt.rows("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("amount"), Some(&vi(12)));
        drop(rt);
        let reopened = b91_open_primary(&dir.path().join("strict.rdb"));
        let rows = reopened.rows("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("amount"), Some(&vi(12)));
        reopened.exec("UPDATE orders SET amount = amount + 3 WHERE id = 1");
        let rows = reopened.rows("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("amount"), Some(&vi(15)));
    }
    #[test]
    fn strict_primary_unconstrained_parallel_bulk_insert_replicates_and_rolls_back_on_wal_failure()
    {
        let (dir, rt) = strict_primary();
        rt.exec("CREATE TABLE orders (id INT, customer INT, state TEXT, amount INT, note TEXT)");
        rt.exec("CREATE INDEX orders_id ON orders USING HASH (id)");
        let base = rt.lsn();
        let ok_vals = (1..=12)
            .map(|i| format!("({i}, {i}, 'open', {}, 'ok-{i}')", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        rt.exec(&format!(
            "INSERT INTO orders (id, customer, state, amount, note) VALUES {ok_vals}"
        ));
        assert_eq!(rt.lsn(), base + 12);
        assert!(!rt.has_inflight_primary_outboxes());
        let after_ok = rt.lsn();
        rt.db().store().test_fail_wal_flush_after(1);
        let bad_vals = (101..=112)
            .map(|i| format!("({i}, {i}, 'open', {}, 'bad-{i}')", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        assert!(rt
            .execute_query(&format!(
                "INSERT INTO orders (id, customer, state, amount, note) VALUES {bad_vals}"
            ))
            .is_err());
        assert_eq!(rt.lsn(), after_ok);
        assert!(!rt.has_inflight_primary_outboxes());
        assert_eq!(rt.rows("SELECT id FROM orders").len(), 12);
        assert!(rt.rows("SELECT id FROM orders WHERE id = 105").is_empty());
        drop(rt);
        let reopened = b91_open_primary(&dir.path().join("strict.rdb"));
        assert_eq!(reopened.rows("SELECT id FROM orders").len(), 12);
        for i in 1..=12_i64 {
            let found = reopened.rows(&format!("SELECT amount FROM orders WHERE id = {i}"));
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].get("amount"), Some(&vi(i * 10)));
        }
        assert!(reopened
            .rows("SELECT id FROM orders WHERE id = 105")
            .is_empty());
    }
    #[test]
    fn compressed_outbox_rbo2_roundtrips_rejects_corrupt_and_recovers_primary_bulk() {
        let recs: Vec<DurableLogicalRecord> = (1..=32u64)
            .map(|lsn| {
                let rec = ChangeRecord {
                    term: 1,
                    lsn,
                    timestamp: 1_700_000_000_000,
                    operation: ChangeOperation::Insert,
                    collection: "orders".into(),
                    entity_id: 100 + lsn,
                    entity_kind: "row".into(),
                    entity_bytes: Some(
                        format!("orders-row-payload-repeating-schema-field-{lsn}").into_bytes(),
                    ),
                    ..Default::default()
                };
                DurableLogicalRecord::from_record(&rec)
            })
            .collect();
        let encoded = encode_outbox_payload_binary(&recs);
        assert_eq!(&encoded[..4], OUTBOX_COMPRESSED_MAGIC);
        let decoded = decode_outbox_payload_value(Some(&Value::Blob(encoded.clone()))).unwrap();
        assert_eq!(decoded.len(), recs.len());
        for (got, exp) in decoded.iter().zip(&recs) {
            assert_eq!(got.lsn, exp.lsn);
            assert_eq!(got.bytes, exp.bytes);
        }
        // Corrupt/truncated/oversized RBO2 must fail closed.
        let mut corrupt = encoded.clone();
        *corrupt.last_mut().unwrap() ^= 0xff;
        assert!(decode_outbox_payload_value(Some(&Value::Blob(corrupt))).is_err());
        assert!(decode_outbox_payload_value(Some(&Value::Blob(encoded[..10].to_vec()))).is_err());
        let mut huge = OUTBOX_COMPRESSED_MAGIC.to_vec();
        huge.extend_from_slice(&((MAX_OUTBOX_DECOMPRESSED_BYTES as u32) + 1).to_le_bytes());
        huge.extend_from_slice(&0u32.to_le_bytes());
        huge.extend_from_slice(&[0u8; 8]);
        assert!(decode_outbox_payload_value(Some(&Value::Blob(huge))).is_err());
        // Single-record outbox stays uncompressed RBO1.
        let small = encode_outbox_payload_binary(&recs[..1]);
        assert_eq!(&small[..4], OUTBOX_BINARY_MAGIC);
        assert_eq!(
            decode_outbox_payload_value(Some(&Value::Blob(small)))
                .unwrap()
                .len(),
            1
        );
        // RBO2 outbox row serialized via upsert_entity_uncompressed must embed literal
        // RBO2 bytes (skipping double ZSTD compression even above the 2 KiB native
        // blob threshold) and deserialize identically.
        let large_recs: Vec<DurableLogicalRecord> = (1..=256u64)
            .map(|lsn| {
                let mut payload = Vec::with_capacity(64);
                let mut state = lsn.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                for _ in 0..8 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    payload.extend_from_slice(&state.to_le_bytes());
                }
                let rec = ChangeRecord {
                    term: 1,
                    lsn,
                    timestamp: 1_700_000_000_000,
                    operation: ChangeOperation::Insert,
                    collection: "orders".into(),
                    entity_id: 100 + lsn,
                    entity_kind: "row".into(),
                    entity_bytes: Some(payload),
                    ..Default::default()
                };
                DurableLogicalRecord::from_record(&rec)
            })
            .collect();
        let outbox = LoggedOutbox::new(EntityId::new(77), large_recs);
        let (row, compressed) = outbox.row(0, 42);
        assert!(compressed);
        let EntityData::Row(raw_row) = &row.data else {
            panic!("expected row");
        };
        let Some(Value::Blob(raw_blob)) = raw_row.get_field("value") else {
            panic!("expected blob");
        };
        assert!(
            raw_blob.len() >= 2048,
            "expected RBO2 payload above native ZSTD threshold, got {}",
            raw_blob.len()
        );
        let action = StoreWalAction::upsert_entity_uncompressed(
            OUTBOX_COLLECTION,
            &row,
            None,
            reddb_file::STORE_VERSION_CURRENT,
        );
        let StoreWalAction::UpsertEntityRecord { record, .. } = action else {
            panic!("expected UpsertEntityRecord");
        };
        assert!(
            record
                .windows(OUTBOX_COMPRESSED_MAGIC.len())
                .any(|w| w == OUTBOX_COMPRESSED_MAGIC),
            "RBO2 outbox record should not be double-compressed with ZSTD"
        );
        let (rt_entity, _) =
            UnifiedStore::deserialize_entity_record(&record, reddb_file::STORE_VERSION_CURRENT)
                .unwrap();
        let EntityData::Row(rt_row) = &rt_entity.data else {
            panic!("expected row");
        };
        let rt_decoded = decode_outbox_payload_value(rt_row.get_field("value")).unwrap();
        assert_eq!(rt_decoded.len(), 256);
    }
    #[test]
    fn strict_primary_preframed_concurrent_bulk_insert_replicates_retires_and_recovers() {
        let (dir, rt) = strict_primary();
        rt.exec("CREATE TABLE orders (id BIGINT PRIMARY KEY, amount INT, note TEXT)");
        let base = rt.lsn();
        let primary = rt.primary_replication().unwrap();
        let stream = primary.register_active_wal_stream();
        // Seed one batch and sync durable projections so subsequent batches carry retired_deletes.
        let seed_vals = (1..=10)
            .map(|i| format!("({i}, {}, 'seed-{i}')", i * 5))
            .collect::<Vec<_>>()
            .join(", ");
        rt.exec(&format!(
            "INSERT INTO orders (id, amount, note) VALUES {seed_vals}"
        ));
        primary.sync_durable_projections().unwrap();
        run_workers(8, |worker| {
            let start = (worker as i64) * 100 + 100;
            let vals = (start..start + 100)
                .map(|i| format!("({i}, {}, 'w{worker}-{i}')", i % 50))
                .collect::<Vec<_>>()
                .join(", ");
            rt.exec(&format!(
                "INSERT INTO orders (id, amount, note) VALUES {vals}"
            ));
        });
        assert!(!rt.has_inflight_primary_outboxes());
        let expected_lsn = base + 810;
        assert_eq!(rt.lsn(), expected_lsn);
        assert!(primary.projected_enqueued_lsn() >= expected_lsn);
        let records = spool_since(&rt, base, 1_024);
        assert_eq!(
            records.into_iter().map(|(l, _)| l).collect::<Vec<_>>(),
            (base + 1..=expected_lsn).collect::<Vec<_>>()
        );
        drop(stream);
        drop(primary);
        drop(rt);
        let reopened = b91_open_primary(&dir.path().join("strict.rdb"));
        let res = reopened.rows("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
        assert_eq!(res[0].get("n"), Some(&vi(810)));
        let expected_seed: i64 = (1..=10).map(|i| i * 5).sum();
        let expected_workers: i64 = (0..8)
            .flat_map(|w| {
                let s = w * 100 + 100;
                (s..s + 100).map(|i| i % 50)
            })
            .sum();
        assert_eq!(res[0].get("s"), Some(&vi(expected_seed + expected_workers)));
    }
}
