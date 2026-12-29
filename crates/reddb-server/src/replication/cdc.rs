use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::json::{Map, Value as JsonValue};

pub use reddb_wire::replication::{
    classify_range_record, plan_range_catchup, RangeCatchupPlan, RangeProgressTracker,
    RangeStreamDecision, RangeStreamPosition, RangeStreamProgress, RangeStreamReject,
};
pub use reddb_wire::replication::{public_item_kind, ChangeOperation, ChangeRecord};
pub use reddb_wire::replication::{RangeAdmitError, RangeAuthority};

#[derive(Debug, Clone)]
pub struct ChangeEvent {
    pub lsn: u64,
    pub timestamp: u64,
    pub operation: ChangeOperation,
    pub collection: String,
    pub entity_id: u64,
    pub entity_kind: String,
    pub changed_columns: Option<Vec<String>>,
    pub kv: Option<Box<KvWatchEvent>>,
    pub tenant: Option<Arc<str>>,
}

impl ChangeEvent {
    pub fn rid(&self) -> u64 {
        self.entity_id
    }

    pub fn kind(&self) -> &'static str {
        public_item_kind(&self.entity_kind)
    }
}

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
        let mut object = Map::new();
        object.insert("key".to_string(), JsonValue::String(self.key.clone()));
        object.insert(
            "op".to_string(),
            JsonValue::String(self.op.as_str().to_string()),
        );
        object.insert(
            "before".to_string(),
            self.before.clone().unwrap_or(JsonValue::Null),
        );
        object.insert(
            "after".to_string(),
            self.after.clone().unwrap_or(JsonValue::Null),
        );
        object.insert("lsn".to_string(), JsonValue::Number(self.lsn as f64));
        object.insert(
            "committed_at".to_string(),
            JsonValue::Number(self.committed_at as f64),
        );
        object.insert(
            "dropped_event_count".to_string(),
            JsonValue::Number(self.dropped_event_count as f64),
        );
        JsonValue::Object(object)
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
        | ChangeOperation::CreateTenantTable
        | ChangeOperation::CreateTable
        | ChangeOperation::CreateIndex
        | ChangeOperation::AccessRules => None,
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

const CDC_STR_OVERFLOW: u16 = u16::MAX;

struct StoredChangeEventAux {
    changed_columns: Option<Box<[String]>>,
    kv: Option<Box<KvWatchEvent>>,
    overflow_collection: Option<Arc<str>>,
    overflow_entity_kind: Option<Arc<str>>,
    tenant: Option<Arc<str>>,
}

pub const DEFAULT_MAX_KV_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

fn json_value_heap_bytes(value: &JsonValue) -> usize {
    match value {
        JsonValue::Null | JsonValue::Bool(_) | JsonValue::Integer(_) | JsonValue::Number(_) => 0,
        JsonValue::Decimal(s) | JsonValue::String(s) => s.capacity(),
        JsonValue::Array(items) => {
            let mut total = items
                .capacity()
                .saturating_mul(std::mem::size_of::<JsonValue>());
            for item in items {
                total = total.saturating_add(json_value_heap_bytes(item));
            }
            total
        }
        JsonValue::Object(map) => {
            let mut total = map
                .len()
                .saturating_mul(std::mem::size_of::<(String, JsonValue)>().saturating_add(24));
            for (k, v) in map {
                total = total
                    .saturating_add(k.capacity())
                    .saturating_add(json_value_heap_bytes(v));
            }
            total
        }
    }
}

fn kv_watch_event_bytes(kv: &KvWatchEvent) -> usize {
    std::mem::size_of::<StoredChangeEventAux>()
        .saturating_add(std::mem::size_of::<KvWatchEvent>())
        .saturating_add(kv.collection.capacity())
        .saturating_add(kv.key.capacity())
        .saturating_add(kv.before.as_ref().map_or(0, json_value_heap_bytes))
        .saturating_add(kv.after.as_ref().map_or(0, json_value_heap_bytes))
}

struct StoredChangeEvent {
    lsn: u64,
    timestamp: u64,
    entity_id: u64,
    aux: Option<Box<StoredChangeEventAux>>,
    kv_payload_bytes: usize,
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
            tenant: aux.and_then(|a| a.tenant.clone()),
        }
    }
}

const MAX_INTERNED_CDC_STRINGS: usize = 256;

struct CdcRingState {
    events: VecDeque<StoredChangeEvent>,
    kv_payload_bytes: usize,
    intern_vec: Vec<Arc<str>>,
    intern_map: std::collections::HashMap<Arc<str>, u16>,
    deleted_tenants: std::collections::HashMap<u64, (Arc<str>, Arc<str>)>,
}

impl CdcRingState {
    fn new() -> Self {
        Self {
            events: VecDeque::new(),
            kv_payload_bytes: 0,
            intern_vec: Vec::new(),
            intern_map: std::collections::HashMap::new(),
            deleted_tenants: std::collections::HashMap::new(),
        }
    }

    #[inline]
    fn take_tenant(
        &mut self,
        operation: ChangeOperation,
        collection: &str,
        entity_id: u64,
    ) -> Option<Arc<str>> {
        if operation != ChangeOperation::Delete || self.deleted_tenants.is_empty() {
            return None;
        }
        let (noted, tenant) = self.deleted_tenants.remove(&entity_id)?;
        (*noted == *collection).then_some(tenant)
    }

    #[inline]
    fn pop_front_event(&mut self) {
        if let Some(evicted) = self.events.pop_front() {
            self.kv_payload_bytes = self
                .kv_payload_bytes
                .saturating_sub(evicted.kv_payload_bytes);
        }
    }

    fn intern_id(&mut self, value: &str) -> Result<u16, Arc<str>> {
        if let Some(&id) = self.intern_map.get(value) {
            return Ok(id);
        }
        let shared: Arc<str> = Arc::from(value);
        if self.intern_vec.len() < MAX_INTERNED_CDC_STRINGS {
            let id = self.intern_vec.len() as u16;
            self.intern_vec.push(Arc::clone(&shared));
            self.intern_map.insert(shared, id);
            return Ok(id);
        }
        Err(shared)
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
    max_payload_bytes: AtomicUsize,
    payload_budget_configured: AtomicBool,
}

impl CdcBuffer {
    pub fn new(max_size: usize) -> Self {
        Self::with_max_payload_bytes(max_size, DEFAULT_MAX_KV_PAYLOAD_BYTES)
    }

    pub fn with_max_payload_bytes(max_size: usize, max_payload_bytes: usize) -> Self {
        Self {
            next_lsn: AtomicU64::new(0),
            state: parking_lot::Mutex::new(CdcRingState::new()),
            max_size,
            max_payload_bytes: AtomicUsize::new(max_payload_bytes),
            payload_budget_configured: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn ensure_payload_budget(&self, max_payload_bytes: usize) {
        if !self.payload_budget_configured.load(Ordering::Relaxed)
            && !self.payload_budget_configured.swap(true, Ordering::AcqRel)
        {
            self.set_max_payload_bytes(max_payload_bytes);
        }
    }

    pub fn set_max_payload_bytes(&self, max_payload_bytes: usize) {
        self.payload_budget_configured
            .store(true, Ordering::Release);
        self.max_payload_bytes
            .store(max_payload_bytes, Ordering::Relaxed);
        if max_payload_bytes == 0 {
            return;
        }
        let mut state = self.state.lock();
        while !state.events.is_empty() && state.kv_payload_bytes > max_payload_bytes {
            state.pop_front_event();
        }
    }

    pub fn kv_payload_bytes(&self) -> usize {
        self.state.lock().kv_payload_bytes
    }

    pub fn max_payload_bytes(&self) -> usize {
        self.max_payload_bytes.load(Ordering::Relaxed)
    }

    pub fn max_size(&self) -> usize {
        self.max_size
    }

    pub(crate) fn note_deleted_tenants(
        &self,
        collection: &str,
        rows: Vec<(u64, Option<Arc<str>>)>,
    ) {
        if self.max_size == 0 || rows.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        if state.deleted_tenants.len() >= self.max_size {
            state.deleted_tenants.clear();
        }
        let collection: Arc<str> = Arc::from(collection);
        for (id, tenant) in rows {
            match tenant {
                Some(tenant) => state
                    .deleted_tenants
                    .insert(id, (Arc::clone(&collection), tenant)),
                None => state.deleted_tenants.remove(&id),
            };
        }
    }

    pub fn emit(
        &self,
        operation: ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
    ) -> u64 {
        self.emit_with_columns(operation, collection, entity_id, entity_kind, None)
    }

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

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let changed_columns = changed_columns.map(Vec::into_boxed_slice);

        let mut state = self.state.lock();
        let event_lsn = self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        let (collection_id, overflow_collection) = match state.intern_id(collection) {
            Ok(id) => (id, None),
            Err(s) => (CDC_STR_OVERFLOW, Some(s)),
        };
        let (entity_kind_id, overflow_entity_kind) = match state.intern_id(entity_kind) {
            Ok(id) => (id, None),
            Err(s) => (CDC_STR_OVERFLOW, Some(s)),
        };
        let tenant = state.take_tenant(operation, collection, entity_id);
        let aux = if changed_columns.is_some()
            || tenant.is_some()
            || overflow_collection.is_some()
            || overflow_entity_kind.is_some()
        {
            Some(Box::new(StoredChangeEventAux {
                changed_columns,
                kv: None,
                overflow_collection,
                overflow_entity_kind,
                tenant,
            }))
        } else {
            None
        };
        if state.events.len() >= self.max_size {
            state.pop_front_event();
        }
        state.events.push_back(StoredChangeEvent {
            lsn: event_lsn,
            timestamp,
            entity_id,
            aux,
            kv_payload_bytes: 0,
            collection_id,
            entity_kind_id,
            operation,
        });

        event_lsn
    }

    pub(crate) fn reserve(&self, count: usize) -> u64 {
        self.next_lsn.fetch_add(count as u64, Ordering::AcqRel) + 1
    }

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

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let skip = count.saturating_sub(self.max_size);
        let kept = count - skip;
        let mut state = self.state.lock();
        let first_lsn = self.next_lsn.fetch_add(count as u64, Ordering::AcqRel) + 1;
        let lsns = (0..count)
            .map(|idx| first_lsn + idx as u64)
            .collect::<Vec<_>>();
        let (collection_id, overflow_collection) = match state.intern_id(collection) {
            Ok(id) => (id, None),
            Err(s) => (CDC_STR_OVERFLOW, Some(s)),
        };
        let (entity_kind_id, overflow_entity_kind) = match state.intern_id(entity_kind) {
            Ok(id) => (id, None),
            Err(s) => (CDC_STR_OVERFLOW, Some(s)),
        };
        let has_overflow = overflow_collection.is_some() || overflow_entity_kind.is_some();
        let overflow = state
            .events
            .len()
            .saturating_add(kept)
            .saturating_sub(self.max_size);
        for _ in 0..overflow {
            state.pop_front_event();
        }

        for (idx, entity_id) in iter.enumerate().skip(skip) {
            let tenant = state.take_tenant(operation, collection, entity_id);
            let aux = if has_overflow || tenant.is_some() {
                Some(Box::new(StoredChangeEventAux {
                    changed_columns: None,
                    kv: None,
                    overflow_collection: overflow_collection.clone(),
                    overflow_entity_kind: overflow_entity_kind.clone(),
                    tenant,
                }))
            } else {
                None
            };
            state.events.push_back(StoredChangeEvent {
                lsn: first_lsn + idx as u64,
                timestamp,
                entity_id,
                aux,
                kv_payload_bytes: 0,
                collection_id,
                entity_kind_id,
                operation,
            });
        }
        lsns
    }

    pub fn emit_kv(
        &self,
        operation: ChangeOperation,
        collection: &str,
        key: &str,
        entity_id: u64,
        before: Option<JsonValue>,
        after: Option<JsonValue>,
    ) -> u64 {
        self.emit_kv_with_watchers(operation, collection, key, entity_id, before, after, true)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn emit_kv_with_watchers(
        &self,
        operation: ChangeOperation,
        collection: &str,
        key: &str,
        entity_id: u64,
        before: Option<JsonValue>,
        after: Option<JsonValue>,
        has_active_watchers: bool,
    ) -> u64 {
        if self.max_size == 0 {
            return self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        }
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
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
        let max_payload_bytes = self.max_payload_bytes.load(Ordering::Relaxed);
        let mut incoming_bytes = kv_watch_event_bytes(&kv);
        if max_payload_bytes > 0 && incoming_bytes > max_payload_bytes && !has_active_watchers {
            kv.before = None;
            kv.after = None;
            incoming_bytes = kv_watch_event_bytes(&kv);
        }

        let mut state = self.state.lock();
        let event_lsn = self.next_lsn.fetch_add(1, Ordering::AcqRel) + 1;
        kv.lsn = event_lsn;
        let (collection_id, overflow_collection) = match state.intern_id(collection) {
            Ok(id) => (id, None),
            Err(s) => (CDC_STR_OVERFLOW, Some(s)),
        };
        let (entity_kind_id, overflow_entity_kind) = match state.intern_id("kv") {
            Ok(id) => (id, None),
            Err(s) => (CDC_STR_OVERFLOW, Some(s)),
        };
        while state.events.len() >= self.max_size
            || (max_payload_bytes > 0
                && !state.events.is_empty()
                && state.kv_payload_bytes.saturating_add(incoming_bytes) > max_payload_bytes)
        {
            state.pop_front_event();
        }
        state.kv_payload_bytes = state.kv_payload_bytes.saturating_add(incoming_bytes);
        state.events.push_back(StoredChangeEvent {
            lsn: event_lsn,
            timestamp,
            entity_id,
            aux: Some(Box::new(StoredChangeEventAux {
                changed_columns: Some(vec!["value".to_string()].into_boxed_slice()),
                kv: Some(Box::new(kv)),
                overflow_collection,
                overflow_entity_kind,
                tenant: None,
            })),
            kv_payload_bytes: incoming_bytes,
            collection_id,
            entity_kind_id,
            operation,
        });
        event_lsn
    }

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

    pub fn current_lsn(&self) -> u64 {
        self.next_lsn.load(Ordering::Acquire)
    }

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

    pub fn oldest_lsn(&self) -> Option<u64> {
        self.state.lock().events.front().map(|e| e.lsn)
    }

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
    fn test_emit_and_poll() {
        let buf = CdcBuffer::new(100);
        buf.emit(ChangeOperation::Insert, "users", 1, "table");
        buf.emit(ChangeOperation::Update, "users", 1, "table");
        buf.emit(ChangeOperation::Delete, "users", 1, "table");

        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].operation, ChangeOperation::Insert);
        assert_eq!(events[1].operation, ChangeOperation::Update);
        assert_eq!(events[2].operation, ChangeOperation::Delete);
        assert!(events[0].changed_columns.is_none());
        assert!(events[1].changed_columns.is_none());
    }

    #[test]
    fn test_emit_with_columns_propagates_damage_vector() {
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
            Some(vec!["email".to_string(), "age".to_string()].as_slice())
        );
        assert!(events[1].changed_columns.is_none());
    }

    #[test]
    fn test_poll_with_cursor() {
        let buf = CdcBuffer::new(100);
        buf.emit(ChangeOperation::Insert, "a", 1, "table");
        buf.emit(ChangeOperation::Insert, "b", 2, "table");
        buf.emit(ChangeOperation::Insert, "c", 3, "table");

        let events = buf.poll(1, 10);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].collection, "b");
        assert_eq!(events[1].collection, "c");
    }

    #[test]
    fn test_emit_batch_same_collection_assigns_contiguous_lsns() {
        let buf = CdcBuffer::new(100);
        buf.emit(ChangeOperation::Insert, "users", 10, "table");
        buf.emit_batch_same_collection(ChangeOperation::Insert, "users", "table", [11, 12, 13]);

        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 4);
        assert_eq!(events[1].lsn, 2);
        assert_eq!(events[2].lsn, 3);
        assert_eq!(events[3].lsn, 4);
        assert_eq!(events[3].entity_id, 13);
        assert_eq!(buf.current_lsn(), 4);
    }

    #[test]
    fn test_emit_batch_same_collection_respects_ring_size() {
        let buf = CdcBuffer::new(3);
        buf.emit_batch_same_collection(ChangeOperation::Insert, "users", "table", [1, 2, 3, 4, 5]);

        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 3);
        assert_eq!(
            events
                .iter()
                .map(|event| event.entity_id)
                .collect::<Vec<_>>(),
            vec![3, 4, 5]
        );
        assert_eq!(events[0].lsn, 3);
        assert_eq!(events[2].lsn, 5);
        assert_eq!(buf.current_lsn(), 5);
    }

    #[test]
    fn test_circular_eviction() {
        let buf = CdcBuffer::new(3);
        buf.emit(ChangeOperation::Insert, "a", 1, "table");
        buf.emit(ChangeOperation::Insert, "b", 2, "table");
        buf.emit(ChangeOperation::Insert, "c", 3, "table");
        buf.emit(ChangeOperation::Insert, "d", 4, "table");

        let events = buf.poll(0, 10);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].collection, "b");
    }

    #[test]
    fn test_stats() {
        let buf = CdcBuffer::new(100);
        buf.emit(ChangeOperation::Insert, "x", 1, "table");
        buf.emit(ChangeOperation::Insert, "y", 2, "table");

        let stats = buf.stats();
        assert_eq!(stats.buffered_events, 2);
        assert_eq!(stats.current_lsn, 2);
        assert_eq!(stats.oldest_lsn, Some(1));
        assert_eq!(stats.newest_lsn, Some(2));
    }

    #[test]
    fn test_change_record_roundtrip() {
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
        assert_eq!(decoded.term, record.term);
        assert_eq!(decoded.lsn, record.lsn);
        assert_eq!(decoded.collection, record.collection);
        assert_eq!(decoded.entity_id, record.entity_id);
        assert_eq!(decoded.entity_bytes, record.entity_bytes);
    }

    #[test]
    fn test_change_record_refresh_roundtrip() {
        let records = vec![vec![0x10, 0x20, 0x30], vec![0xAA, 0xBB], Vec::new()];
        let record =
            ChangeRecord::for_refresh(11, 99, "mv_orders_summary", records.clone()).with_term(4);

        let decoded = ChangeRecord::decode(&record.encode()).expect("decode");
        assert_eq!(decoded.term, 4);
        assert_eq!(decoded.operation, ChangeOperation::Refresh);
        assert_eq!(decoded.collection, "mv_orders_summary");
        assert_eq!(decoded.refresh_records.as_deref(), Some(&records[..]));
    }

    #[test]
    fn test_change_record_legacy_payload_defaults_term() {
        let legacy = br#"{"lsn":9,"timestamp":1,"operation":"delete","collection":"users","rid":5,"kind":"row"}"#;
        let decoded = ChangeRecord::decode(legacy).expect("decode legacy record");
        assert_eq!(decoded.term, crate::replication::DEFAULT_REPLICATION_TERM);
        assert_eq!(decoded.lsn, 9);
    }

    #[test]
    fn test_cdc_poll_binary_search_wrapped_ring_and_concurrent_monotonicity() {
        use std::sync::Arc;
        use std::thread;

        let buf = Arc::new(CdcBuffer::new(4096));
        for batch in 0..500u64 {
            let ids = (0usize..50).map(|j| batch * 50 + j as u64);
            buf.emit_batch_same_collection(ChangeOperation::Insert, "metrics", "table", ids);
        }
        assert_eq!(buf.current_lsn(), 25_000);
        assert!(buf.poll(25_000, 100).is_empty());
        let tail = buf.poll(24_995, 100);
        assert_eq!(
            tail.iter().map(|e| e.lsn).collect::<Vec<_>>(),
            vec![24_996, 24_997, 24_998, 24_999, 25_000]
        );
        let oldest = buf.oldest_lsn().expect("oldest");
        assert_eq!(oldest, 25_000 - 4096 + 1);
        let head = buf.poll(oldest - 1, 10);
        assert_eq!(head.len(), 10);
        assert_eq!(head[0].lsn, oldest);
        assert_eq!(head[9].lsn, oldest + 9);

        let conc = Arc::new(CdcBuffer::new(10_000));
        let mut handles = Vec::new();
        for t in 0..8u64 {
            let b = Arc::clone(&conc);
            handles.push(thread::spawn(move || {
                for i in 0..200u64 {
                    b.emit(ChangeOperation::Insert, "t", t * 1000 + i, "table");
                }
            }));
        }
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

    #[test]
    fn a_noted_tenant_goes_to_the_deletion_of_the_same_collection() {
        let buf = CdcBuffer::new(4);
        let acme: Arc<str> = Arc::from("acme");
        let note = |collection: &str, id: u64, tenant: Option<&Arc<str>>| {
            buf.note_deleted_tenants(collection, vec![(id, tenant.cloned())]);
        };
        let last_tenant = || {
            let event = buf.poll(0, 10).pop().expect("event");
            event.tenant.as_deref().map(str::to_string)
        };

        note("notes", 1, Some(&acme));
        buf.emit(ChangeOperation::Update, "notes", 1, "entity");
        assert_eq!(last_tenant(), None);
        buf.emit(ChangeOperation::Delete, "notes", 1, "entity");
        assert_eq!(last_tenant().as_deref(), Some("acme"));
        buf.emit(ChangeOperation::Delete, "notes", 1, "entity");
        assert_eq!(last_tenant(), None);

        note("notes", 2, Some(&acme));
        buf.emit(ChangeOperation::Delete, "others", 2, "entity");
        assert_eq!(last_tenant(), None);

        note("notes", 3, Some(&acme));
        note("notes", 3, None);
        buf.emit_batch_same_collection(
            ChangeOperation::Delete,
            "notes",
            "entity",
            std::iter::once(3),
        );
        assert_eq!(last_tenant(), None);
        note("notes", 4, Some(&acme));
        buf.emit_batch_same_collection(
            ChangeOperation::Delete,
            "notes",
            "entity",
            std::iter::once(4),
        );
        assert_eq!(last_tenant().as_deref(), Some("acme"));
    }

    #[test]
    fn test_cdc_kv_payload_byte_budget_bounds_untracked_memory() {
        let cap_bytes = 32 * 1024;
        let buf = CdcBuffer::with_max_payload_bytes(10_000, cap_bytes);
        let payload = "x".repeat(4096);
        for i in 0..200u64 {
            buf.emit_kv_with_watchers(
                ChangeOperation::Insert,
                "bench_kv",
                &format!("k{i:04}"),
                i + 1,
                None,
                Some(JsonValue::String(payload.clone())),
                false,
            );
            assert!(
                buf.kv_payload_bytes() <= cap_bytes,
                "retained KV payload bytes {} must not exceed budget {cap_bytes}",
                buf.kv_payload_bytes()
            );
        }
        let retained = buf.poll(0, 10_000);
        assert!(
            retained.len() <= 8,
            "only events within byte budget stay retained"
        );
        assert_eq!(
            retained
                .last()
                .and_then(|e| e.kv.as_ref())
                .map(|kv| kv.key.as_str()),
            Some("k0199")
        );

        buf.set_max_payload_bytes(8 * 1024);
        assert!(buf.kv_payload_bytes() <= 8 * 1024);

        let huge = "h".repeat(16 * 1024);
        buf.emit_kv_with_watchers(
            ChangeOperation::Insert,
            "bench_kv",
            "oversized_idle",
            900,
            None,
            Some(JsonValue::String(huge.clone())),
            false,
        );
        assert!(buf.kv_payload_bytes() <= 8 * 1024);
        let last = buf.poll(0, 100).pop().expect("oversized event metadata");
        let kv = last.kv.expect("kv metadata");
        assert_eq!(kv.key, "oversized_idle");
        assert!(kv.after.is_none());

        buf.emit_kv_with_watchers(
            ChangeOperation::Insert,
            "bench_kv",
            "oversized_watched",
            901,
            None,
            Some(JsonValue::String(huge)),
            true,
        );
        let watched = buf.poll(0, 100).pop().expect("watched oversized event");
        assert!(watched.kv.expect("kv").after.is_some());
    }
}
