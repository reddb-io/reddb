//! Change Data Capture (CDC) — stream of database change events.
//!
//! Exposes entity mutations (insert, update, delete) as a pollable event stream.
//! Consumers poll with a cursor (LSN) to receive new events since their last position.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

use crate::json::{Map, Value as JsonValue};

pub use reddb_wire::replication::{public_item_kind, ChangeOperation, ChangeRecord};
// Issue #991 — range-authority fence types travel with the ChangeRecord
// contract; re-exported separately to keep the pinned contract line above
// byte-for-byte (see `protocol_authority` reddb-wire test).
pub use reddb_wire::replication::{RangeAdmitError, RangeAuthority};
// Issue #992 — range-indexed WAL streaming / per-range catch-up primitives.
// The filtering and per-range progress contract lives in reddb-wire; the
// server drives them over the single physical WAL's derived stream.
pub use reddb_wire::replication::{
    classify_range_record, plan_range_catchup, RangeCatchupPlan, RangeProgressTracker,
    RangeStreamDecision, RangeStreamPosition, RangeStreamProgress, RangeStreamReject,
};

/// A single change event.
#[derive(Debug, Clone)]
pub struct ChangeEvent {
    /// Monotonically increasing sequence number
    pub lsn: u64,
    /// When the change occurred (unix ms)
    pub timestamp: u64,
    /// Type of operation
    pub operation: ChangeOperation,
    /// Collection name
    pub collection: String,
    /// Entity ID affected
    pub entity_id: u64,
    /// Entity kind (table, graph_node, graph_edge, vector, etc.)
    pub entity_kind: String,
    /// For `Update` events, the list of column names whose values
    /// changed (including added/removed columns). `None` when the
    /// emitter didn't compute a damage vector (inserts, deletes, and
    /// coarse-grained update paths that haven't been rewired yet).
    /// Downstream CDC consumers can use this to skip replaying
    /// updates that touched columns they don't care about.
    pub changed_columns: Option<Vec<String>>,
    /// Optional KV-specific payload for WATCH subscribers. Boxed so non-KV
    /// table/graph/vector events do not carry 144 bytes of inline KV fields.
    pub kv: Option<Box<KvWatchEvent>>,
}

impl ChangeEvent {
    pub fn rid(&self) -> u64 {
        self.entity_id
    }

    pub fn kind(&self) -> &'static str {
        public_item_kind(&self.entity_kind)
    }
}

/// A committed single-key KV change surfaced by WATCH.
#[derive(Debug, Clone, PartialEq)]
pub struct KvWatchEvent {
    pub collection: String,
    pub key: String,
    pub op: ChangeOperation,
    pub before: Option<JsonValue>,
    pub after: Option<JsonValue>,
    pub lsn: u64,
    pub committed_at: u64,
    pub dropped_event_count: u64,
}

impl KvWatchEvent {
    pub fn to_json_value(&self) -> JsonValue {
        JsonValue::Object(Map::from([
            ("key".to_string(), JsonValue::String(self.key.clone())),
            (
                "op".to_string(),
                JsonValue::String(self.op.as_str().to_string()),
            ),
            (
                "before".to_string(),
                self.before.clone().unwrap_or(JsonValue::Null),
            ),
            (
                "after".to_string(),
                self.after.clone().unwrap_or(JsonValue::Null),
            ),
            ("lsn".to_string(), JsonValue::Number(self.lsn as f64)),
            (
                "committed_at".to_string(),
                JsonValue::Number(self.committed_at as f64),
            ),
            (
                "dropped_event_count".to_string(),
                JsonValue::Number(self.dropped_event_count as f64),
            ),
        ]))
    }
}

pub fn change_record_from_entity(
    lsn: u64,
    timestamp: u64,
    operation: ChangeOperation,
    collection: impl Into<String>,
    entity_kind: impl Into<String>,
    entity: &crate::storage::UnifiedEntity,
    format_version: u32,
    metadata: Option<JsonValue>,
) -> ChangeRecord {
    let entity_bytes = match operation {
        ChangeOperation::Delete
        | ChangeOperation::Refresh
        | ChangeOperation::Transaction
        | ChangeOperation::CreateKv
        | ChangeOperation::CreateTenantTable => None,
        ChangeOperation::Insert | ChangeOperation::Update => Some(
            crate::storage::UnifiedStore::serialize_entity(entity, format_version),
        ),
    };

    ChangeRecord {
        term: crate::replication::DEFAULT_REPLICATION_TERM,
        lsn,
        timestamp,
        operation,
        collection: collection.into(),
        entity_id: entity.id.raw(),
        entity_kind: entity_kind.into(),
        entity_bytes,
        metadata: metadata.map(server_json_to_wire_json),
        publication: None,
        old_key: None,
        refresh_records: None,
        // Issue #991 — range authority is stamped by callers that route the
        // change through the ownership catalog via `with_range_authority`;
        // the base builder leaves it unset so non-range paths are unaffected.
        range_id: None,
        ownership_epoch: None,
    }
}

pub fn server_json_to_wire_json(
    value: JsonValue,
) -> reddb_wire::replication::ChangeRecordJsonValue {
    reddb_wire::replication::parse_change_record_json_value(&value.to_string_compact())
        .unwrap_or(reddb_wire::replication::ChangeRecordJsonValue::Null)
}

pub fn wire_json_to_server_json(
    value: &reddb_wire::replication::ChangeRecordJsonValue,
) -> JsonValue {
    crate::json::from_str(&reddb_wire::replication::change_record_json_value_to_string(value))
        .unwrap_or(JsonValue::Null)
}

/// CDC event buffer — circular buffer of change events.
///
/// Splits the "next LSN" counter (write-contended on every emit)
/// from the event ring (short-hold push/pop) so that concurrent
/// emitters don't serialise on a single RwLock. The previous
/// design used one `RwLock<CdcState>` that turned every insert
/// into a write-lock acquire, capping 16-way concurrent writes
/// at ~1000 ops/s (each writer paid ~1ms queueing for the same
/// mutex even though the work it guarded was a one-line VecDeque
/// push).
///
/// New layout:
///   - LSN is an `AtomicU64`, assigned with `fetch_add(1)`.
///     Zero contention.
///   - Events are guarded by a `parking_lot::Mutex<VecDeque>`.
///     The critical section is `pop_front (if full) + push_back`
///     — microseconds at most, parking-free at low contention.
///
/// Readers (`poll`, `current_lsn`, `stats`) take the same mutex
/// briefly; they're cold paths compared to the write hot path.
/// Sentinel index stored in `StoredChangeEvent::{collection_id, entity_kind_id}`
/// when the intern table has reached [`MAX_INTERNED_CDC_STRINGS`].
const CDC_STR_OVERFLOW: u16 = u16::MAX;

/// Optional cold fields for a [`StoredChangeEvent`], allocated only when an
/// event carries `changed_columns`, a `KvWatchEvent`, or an un-interned string.
struct StoredChangeEventAux {
    changed_columns: Option<Box<[String]>>,
    kv: Option<Box<KvWatchEvent>>,
    overflow_collection: Option<Arc<str>>,
    overflow_entity_kind: Option<Arc<str>>,
}

/// Compact ring-resident representation of a [`ChangeEvent`] (40 bytes inline,
/// down from 88 bytes).
///
/// Stores `collection` and `entity_kind` as `u16` indices into the ring's
/// string intern table (falling back to `aux.overflow_*` beyond
/// `MAX_INTERNED_CDC_STRINGS`) and packs rare `changed_columns` / `kv` fields
/// behind a single `Option<Box<StoredChangeEventAux>>`. `poll()` materializes
/// the public [`ChangeEvent`] shape on the cold read path.
struct StoredChangeEvent {
    lsn: u64,
    timestamp: u64,
    entity_id: u64,
    aux: Option<Box<StoredChangeEventAux>>,
    collection_id: u16,
    entity_kind_id: u16,
    operation: ChangeOperation,
}

impl StoredChangeEvent {
    fn to_public(&self, state: &CdcRingState) -> ChangeEvent {
        let aux = self.aux.as_deref();
        let collection = state.resolve_str(
            self.collection_id,
            aux.and_then(|a| a.overflow_collection.as_ref()),
        );
        let entity_kind = state.resolve_str(
            self.entity_kind_id,
            aux.and_then(|a| a.overflow_entity_kind.as_ref()),
        );
        ChangeEvent {
            lsn: self.lsn,
            timestamp: self.timestamp,
            operation: self.operation,
            collection,
            entity_id: self.entity_id,
            entity_kind,
            changed_columns: aux
                .and_then(|a| a.changed_columns.as_ref())
                .map(|cols| cols.to_vec()),
            kv: aux.and_then(|a| a.kv.clone()),
        }
    }
}

const MAX_INTERNED_CDC_STRINGS: usize = 256;

struct CdcRingState {
    events: VecDeque<StoredChangeEvent>,
    intern_vec: Vec<Arc<str>>,
    intern_map: std::collections::HashMap<Arc<str>, u16>,
}

impl CdcRingState {
    fn new() -> Self {
        Self {
            events: VecDeque::new(),
            intern_vec: Vec::new(),
            intern_map: std::collections::HashMap::new(),
        }
    }

    fn intern_slot(&mut self, value: &str) -> (u16, Option<Arc<str>>) {
        if let Some(&id) = self.intern_map.get(value) {
            return (id, None);
        }
        let shared: Arc<str> = Arc::from(value);
        if self.intern_vec.len() < MAX_INTERNED_CDC_STRINGS {
            let id = self.intern_vec.len() as u16;
            self.intern_vec.push(Arc::clone(&shared));
            self.intern_map.insert(shared, id);
            return (id, None);
        }
        (CDC_STR_OVERFLOW, Some(shared))
    }

    fn push_bounded(&mut self, max_size: usize, event: StoredChangeEvent) {
        if self.events.len() >= max_size {
            self.events.pop_front();
        }
        self.events.push_back(event);
    }

    fn resolve_str(&self, id: u16, overflow: Option<&Arc<str>>) -> String {
        if id != CDC_STR_OVERFLOW {
            if let Some(s) = self.intern_vec.get(usize::from(id)) {
                return s.as_ref().to_string();
            }
        }
        overflow.map(|s| s.as_ref().to_string()).unwrap_or_default()
    }
}

pub struct CdcBuffer {
    next_lsn: AtomicU64,
    state: parking_lot::Mutex<CdcRingState>,
    max_size: usize,
}

impl CdcBuffer {
    /// Create a new CDC buffer with maximum capacity.
    pub fn new(max_size: usize) -> Self {
        Self {
            next_lsn: AtomicU64::new(0),
            state: parking_lot::Mutex::new(CdcRingState::new()),
            max_size,
        }
    }

    /// Configured maximum number of events retained in the ring buffer.
    pub fn max_size(&self) -> usize {
        self.max_size
    }

    /// Emit a change event into the buffer. `changed_columns`
    /// defaults to `None` for backwards compatibility; call sites
    /// that have a damage vector available should use
    /// [`Self::emit_with_columns`] instead.
    pub fn emit(
        &self,
        operation: ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
    ) -> u64 {
        self.emit_with_columns(operation, collection, entity_id, entity_kind, None)
    }

    /// Emit a change event with an optional list of column names
    /// that were affected. Use from update paths that have already
    /// computed a [`RowDamageVector`](crate::application::entity::RowDamageVector)
    /// so CDC consumers can filter by touched column without re-diffing.
    pub fn emit_with_columns(
        &self,
        operation: ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
        changed_columns: Option<Vec<String>>,
    ) -> u64 {
        if self.max_size == 0 {
            return self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        }

        let timestamp = now_unix_ms();
        let changed_columns = changed_columns.map(Vec::into_boxed_slice);

        // Allocate the LSN under the ring mutex so `state.events` is strictly
        // sorted by `lsn` even under concurrent writers, enabling O(log N)
        // binary-search `poll()` instead of scanning the entire ring buffer.
        let mut state = self.state.lock();
        let event_lsn = self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        let (collection_id, overflow_collection) = state.intern_slot(collection);
        let (entity_kind_id, overflow_entity_kind) = state.intern_slot(entity_kind);
        let aux = (changed_columns.is_some()
            || overflow_collection.is_some()
            || overflow_entity_kind.is_some())
        .then(|| {
            Box::new(StoredChangeEventAux {
                changed_columns,
                kv: None,
                overflow_collection,
                overflow_entity_kind,
            })
        });
        state.push_bounded(
            self.max_size,
            StoredChangeEvent {
                lsn: event_lsn,
                timestamp,
                entity_id,
                aux,
                collection_id,
                entity_kind_id,
                operation,
            },
        );

        event_lsn
    }

    /// Emit many same-collection events with one LSN reservation and one
    /// ring-buffer lock. This is used by bulk insert paths that do not need
    /// per-row logical-WAL records.
    pub fn emit_batch_same_collection<I>(
        &self,
        operation: ChangeOperation,
        collection: &str,
        entity_kind: &str,
        entity_ids: I,
    ) -> Vec<u64>
    where
        I: IntoIterator<Item = u64>,
        I::IntoIter: ExactSizeIterator,
    {
        let iter = entity_ids.into_iter();
        let count = iter.len();
        if count == 0 {
            return Vec::new();
        }

        if self.max_size == 0 {
            let first_lsn = self.next_lsn.fetch_add(count as u64, Ordering::AcqRel) + 1;
            return (0..count).map(|idx| first_lsn + idx as u64).collect();
        }

        let timestamp = now_unix_ms();
        let skip = count.saturating_sub(self.max_size);
        let kept = count - skip;
        let mut state = self.state.lock();
        let first_lsn = self.next_lsn.fetch_add(count as u64, Ordering::AcqRel) + 1;
        let lsns = (0..count)
            .map(|idx| first_lsn + idx as u64)
            .collect::<Vec<_>>();
        let (collection_id, overflow_collection) = state.intern_slot(collection);
        let (entity_kind_id, overflow_entity_kind) = state.intern_slot(entity_kind);
        let has_overflow = overflow_collection.is_some() || overflow_entity_kind.is_some();
        let overflow = state
            .events
            .len()
            .saturating_add(kept)
            .saturating_sub(self.max_size);
        for _ in 0..overflow {
            state.events.pop_front();
        }

        for (idx, entity_id) in iter.enumerate().skip(skip) {
            let aux = has_overflow.then(|| {
                Box::new(StoredChangeEventAux {
                    changed_columns: None,
                    kv: None,
                    overflow_collection: overflow_collection.clone(),
                    overflow_entity_kind: overflow_entity_kind.clone(),
                })
            });
            state.events.push_back(StoredChangeEvent {
                lsn: first_lsn + idx as u64,
                timestamp,
                entity_id,
                aux,
                collection_id,
                entity_kind_id,
                operation,
            });
        }
        lsns
    }

    /// Emit a committed logical KV event into the same CDC ring used by
    /// result-cache invalidation and `/changes` consumers.
    pub fn emit_kv(
        &self,
        operation: ChangeOperation,
        collection: &str,
        key: &str,
        entity_id: u64,
        before: Option<JsonValue>,
        after: Option<JsonValue>,
    ) -> u64 {
        if self.max_size == 0 {
            return self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        }
        let timestamp = now_unix_ms();
        let mut kv = KvWatchEvent {
            collection: collection.to_string(),
            key: key.to_string(),
            op: operation,
            before,
            after,
            lsn: 0,
            committed_at: timestamp,
            dropped_event_count: 0,
        };

        let mut state = self.state.lock();
        let event_lsn = self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        kv.lsn = event_lsn;
        let (collection_id, overflow_collection) = state.intern_slot(collection);
        let (entity_kind_id, overflow_entity_kind) = state.intern_slot("kv");
        state.push_bounded(
            self.max_size,
            StoredChangeEvent {
                lsn: event_lsn,
                timestamp,
                entity_id,
                aux: Some(Box::new(StoredChangeEventAux {
                    changed_columns: Some(vec!["value".to_string()].into_boxed_slice()),
                    kv: Some(Box::new(kv)),
                    overflow_collection,
                    overflow_entity_kind,
                })),
                collection_id,
                entity_kind_id,
                operation,
            },
        );
        event_lsn
    }

    /// Poll for events since a given LSN in O(log N) via binary search over
    /// the strictly LSN-ordered ring slices (O(1) fast path when already caught up).
    pub fn poll(&self, since_lsn: u64, max_count: usize) -> Vec<ChangeEvent> {
        if max_count == 0 {
            return Vec::new();
        }
        let state = self.state.lock();
        if state.events.is_empty()
            || state
                .events
                .back()
                .is_some_and(|last| last.lsn <= since_lsn)
        {
            return Vec::new();
        }
        let (front, back) = state.events.as_slices();
        let start_idx = if front.last().is_some_and(|e| e.lsn <= since_lsn) {
            front.len() + back.partition_point(|e| e.lsn <= since_lsn)
        } else {
            front.partition_point(|e| e.lsn <= since_lsn)
        };
        let available = state.events.len().saturating_sub(start_idx);
        let take = available.min(max_count);
        let mut out = Vec::with_capacity(take);
        for event in state.events.iter().skip(start_idx).take(take) {
            out.push(event.to_public(&state));
        }
        out
    }

    /// Get the current (latest) LSN.
    pub fn current_lsn(&self) -> u64 {
        self.next_lsn.load(Ordering::Acquire)
    }

    /// Restore the LSN cursor after process restart. Only advances;
    /// never rewinds. Under concurrent emit this is guarded by a
    /// compare-exchange loop.
    pub fn set_current_lsn(&self, lsn: u64) {
        let mut current = self.next_lsn.load(Ordering::Acquire);
        while lsn > current {
            match self
                .next_lsn
                .compare_exchange(current, lsn, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    /// Get the oldest available LSN (or None if empty).
    pub fn oldest_lsn(&self) -> Option<u64> {
        self.state.lock().events.front().map(|e| e.lsn)
    }

    /// Get buffer stats (single lock acquisition — no deadlock risk).
    pub fn stats(&self) -> CdcStats {
        let state = self.state.lock();
        CdcStats {
            buffered_events: state.events.len(),
            current_lsn: self.next_lsn.load(Ordering::Acquire),
            oldest_lsn: state.events.front().map(|e| e.lsn),
            newest_lsn: state.events.back().map(|e| e.lsn),
        }
    }
}

/// CDC buffer statistics.
#[derive(Debug, Clone)]
pub struct CdcStats {
    pub buffered_events: usize,
    pub current_lsn: u64,
    pub oldest_lsn: Option<u64>,
    pub newest_lsn: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_emit_poll_damage_cursor_eviction_and_stats() {
        // Basic emit + poll + default changed_columns = None.
        let buf = CdcBuffer::new(100);
        for op in [
            ChangeOperation::Insert,
            ChangeOperation::Update,
            ChangeOperation::Delete,
        ] {
            buf.emit(op, "users", 1, "table");
        }
        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 3);
        assert_eq!(
            events.iter().map(|e| e.operation).collect::<Vec<_>>(),
            vec![
                ChangeOperation::Insert,
                ChangeOperation::Update,
                ChangeOperation::Delete
            ]
        );
        assert!(events[0].changed_columns.is_none() && events[1].changed_columns.is_none());

        // emit_with_columns propagates damage vector.
        let buf = CdcBuffer::new(100);
        buf.emit_with_columns(
            ChangeOperation::Update,
            "users",
            7,
            "table",
            Some(vec!["email".to_string(), "age".to_string()]),
        );
        buf.emit(ChangeOperation::Update, "users", 8, "table");
        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0].changed_columns.as_deref(),
            Some(&["email".to_string(), "age".to_string()][..])
        );
        assert!(events[1].changed_columns.is_none());

        // Cursor polling & stats.
        let buf = CdcBuffer::new(100);
        for (c, id) in [("a", 1), ("b", 2), ("c", 3)] {
            buf.emit(ChangeOperation::Insert, c, id, "table");
        }
        let polled = buf.poll(1, 10);
        assert_eq!(
            polled
                .iter()
                .map(|e| e.collection.as_str())
                .collect::<Vec<_>>(),
            vec!["b", "c"]
        );

        let buf = CdcBuffer::new(100);
        buf.emit(ChangeOperation::Insert, "x", 1, "table");
        buf.emit(ChangeOperation::Insert, "y", 2, "table");
        let stats = buf.stats();
        assert_eq!(
            (
                stats.buffered_events,
                stats.current_lsn,
                stats.oldest_lsn,
                stats.newest_lsn
            ),
            (2, 2, Some(1), Some(2))
        );

        // Circular eviction.
        let buf = CdcBuffer::new(3);
        for (c, id) in [("a", 1), ("b", 2), ("c", 3), ("d", 4)] {
            buf.emit(ChangeOperation::Insert, c, id, "table");
        }
        let evicted = buf.poll(0, 10);
        assert_eq!(evicted.len(), 3);
        assert_eq!(evicted[0].collection, "b");
    }

    #[test]
    fn test_emit_batch_same_collection_lsns_and_ring_bound() {
        let buf = CdcBuffer::new(100);
        buf.emit(ChangeOperation::Insert, "users", 10, "table");
        buf.emit_batch_same_collection(ChangeOperation::Insert, "users", "table", [11, 12, 13]);
        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 4);
        assert_eq!(
            events[1..].iter().map(|e| e.lsn).collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        assert_eq!((events[3].entity_id, buf.current_lsn()), (13, 4));

        let small = CdcBuffer::new(3);
        small.emit_batch_same_collection(
            ChangeOperation::Insert,
            "users",
            "table",
            [1, 2, 3, 4, 5],
        );
        let events = small.poll(0, 10);
        assert_eq!(
            events.iter().map(|e| e.entity_id).collect::<Vec<_>>(),
            vec![3, 4, 5]
        );
        assert_eq!(
            (events[0].lsn, events[2].lsn, small.current_lsn()),
            (3, 5, 5)
        );
    }

    #[test]
    fn test_change_record_roundtrips_and_legacy_term_default() {
        let record = ChangeRecord {
            term: 3,
            lsn: 7,
            timestamp: 1234,
            operation: ChangeOperation::Update,
            collection: "users".to_string(),
            entity_id: 42,
            entity_kind: "row".to_string(),
            entity_bytes: Some(vec![1, 2, 3]),
            metadata: Some(server_json_to_wire_json(crate::json!({"role": "admin"}))),
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        };
        let decoded = ChangeRecord::decode(&record.encode()).expect("decode");
        assert_eq!(
            (
                decoded.term,
                decoded.lsn,
                decoded.collection,
                decoded.entity_id,
                decoded.entity_bytes
            ),
            (
                record.term,
                record.lsn,
                record.collection,
                record.entity_id,
                record.entity_bytes
            )
        );

        let records = vec![vec![0x10, 0x20, 0x30], vec![0xAA, 0xBB], Vec::new()];
        let refresh =
            ChangeRecord::for_refresh(11, 99, "mv_orders_summary", records.clone()).with_term(4);
        let decoded = ChangeRecord::decode(&refresh.encode()).expect("decode");
        assert_eq!(
            (decoded.term, decoded.operation, decoded.collection.as_str()),
            (4, ChangeOperation::Refresh, "mv_orders_summary")
        );
        assert_eq!(decoded.refresh_records.as_deref(), Some(&records[..]));

        let legacy = br#"{"lsn":9,"timestamp":1,"operation":"delete","collection":"users","rid":5,"kind":"row"}"#;
        let decoded = ChangeRecord::decode(legacy).expect("decode legacy record");
        assert_eq!(
            (decoded.term, decoded.lsn),
            (crate::replication::DEFAULT_REPLICATION_TERM, 9)
        );
    }

    #[test]
    fn test_cdc_poll_binary_search_wrapped_ring_and_concurrent_monotonicity() {
        let buf = Arc::new(CdcBuffer::new(4096));
        for batch in 0..500u64 {
            let ids = (0usize..50).map(|j| batch * 50 + j as u64);
            buf.emit_batch_same_collection(ChangeOperation::Insert, "metrics", "table", ids);
        }
        assert_eq!(buf.current_lsn(), 25_000);
        assert!(buf.poll(25_000, 100).is_empty());
        assert_eq!(
            buf.poll(24_995, 100)
                .iter()
                .map(|e| e.lsn)
                .collect::<Vec<_>>(),
            vec![24_996, 24_997, 24_998, 24_999, 25_000]
        );
        let oldest = buf.oldest_lsn().expect("oldest");
        assert_eq!(oldest, 25_000 - 4096 + 1);
        let head = buf.poll(oldest - 1, 10);
        assert_eq!(
            (head.len(), head[0].lsn, head[9].lsn),
            (10, oldest, oldest + 9)
        );

        let conc = Arc::new(CdcBuffer::new(10_000));
        let handles: Vec<_> = (0..8u64)
            .map(|t| {
                let b = Arc::clone(&conc);
                std::thread::spawn(move || {
                    for i in 0..200u64 {
                        b.emit(ChangeOperation::Insert, "t", t * 1000 + i, "table");
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().expect("join emitter");
        }
        let all = conc.poll(0, 10_000);
        assert_eq!(all.len(), 1600);
        for win in all.windows(2) {
            assert_eq!(
                win[0].lsn + 1,
                win[1].lsn,
                "ring buffer must stay strictly LSN-ordered under concurrent emitters"
            );
        }
    }
}
