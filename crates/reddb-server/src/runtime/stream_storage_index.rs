//! Durable paged secondary indexes and metadata storage for Durable Streams (ADR 0090).
//!
//! Mirrors `queue_storage_index.rs`:
//! - Per-stream secondary B-Tree indexes (`offset`, `timestamp`, `key`) accelerate
//!   range reads, timestamp seeks, head/tail inspection, and key compaction when
//!   paged storage is active, with an exact fallback over `SegmentManager` scans
//!   for in-memory / unpaged stores.
//! - `red.stream.meta` persists consumer group definitions, monotonic committed
//!   offsets, and producer deduplication windows inside `UnifiedStore` so all
//!   stream state survives crashes, checkpoints, and replication.

use super::execution_context::SnapshotContext;
use super::RedDBRuntime;
use crate::catalog::CollectionModel;
use crate::storage::unified::store::secondary_index::{
    SecondaryIndexIdentity, SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX,
};
use crate::storage::{
    EntityData, EntityId, EntityKind, RowData, SegmentManager, StoreError, UnifiedEntity,
    UnifiedStore,
};
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

/// Canonical 7-column alphabetical schema for durable stream events appended via
/// `STREAM APPEND`, RedWire `StreamAppend`, or CDC `TARGET STREAM`.
///
/// Alphabetical order matches `entity_codec.rs`'s zero-allocation stack-sorted
/// `<= 16` column fast path (zero TimSort heap allocation and zero swaps), and
/// avoids `SegmentManager::bulk_insert`'s `named -> columnar` payload cloning.
pub(crate) const COL_CREATED_AT: usize = 0;
pub(crate) const COL_HEADERS: usize = 1;
pub(crate) const COL_KEY: usize = 2;
pub(crate) const COL_OFFSET: usize = 3;
pub(crate) const COL_PARTITION: usize = 4;
pub(crate) const COL_PAYLOAD: usize = 5;
pub(crate) const COL_TIMESTAMP_MS: usize = 6;

pub(crate) fn canonical_stream_schema() -> Arc<Vec<String>> {
    static SCHEMA: OnceLock<Arc<Vec<String>>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(vec![
            "created_at".to_string(),
            "headers".to_string(),
            "key".to_string(),
            "offset".to_string(),
            "partition".to_string(),
            "payload".to_string(),
            "timestamp_ms".to_string(),
        ])
    }))
}

#[inline]
fn value_as_u64(v: &Value) -> Option<u64> {
    match v {
        Value::UnsignedInteger(value) => Some(*value),
        Value::Integer(value) => u64::try_from(*value).ok(),
        Value::TimestampMs(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

#[inline]
fn is_canonical_stream_row(row: &RowData, shared_schema: Option<&[String]>) -> bool {
    if row.named.is_some() || row.columns.len() != 7 {
        return false;
    }
    let canonical = canonical_stream_schema();
    if let Some(ref schema) = row.schema {
        if Arc::ptr_eq(schema, &canonical) {
            return true;
        }
    }
    let Some(schema) = row.schema.as_deref().map(Vec::as_slice).or(shared_schema) else {
        return false;
    };
    schema.len() == 7
        && schema[COL_CREATED_AT] == "created_at"
        && schema[COL_HEADERS] == "headers"
        && schema[COL_KEY] == "key"
        && schema[COL_OFFSET] == "offset"
        && schema[COL_PARTITION] == "partition"
        && schema[COL_PAYLOAD] == "payload"
        && schema[COL_TIMESTAMP_MS] == "timestamp_ms"
}

/// Durable system collection holding stream consumer group offsets, group
/// declarations, and producer idempotency dedup entries (ADR 0090).
pub(crate) const STREAM_META_COLLECTION: &str = "red.stream.meta";

pub(crate) const META_KIND_OFFSET: &str = "stream_offset";
pub(crate) const META_KIND_GROUP: &str = "stream_group";
pub(crate) const META_KIND_DEDUP: &str = "stream_dedup";

const OFFSET_INDEX_NAME: &str = "\0reddb/stream-offset-v1";
const OFFSET_INDEX_DEFINITION: &[u8] = b"stream-offset-v1:partition-be32:offset-be64";

const TIMESTAMP_INDEX_NAME: &str = "\0reddb/stream-timestamp-v1";
const TIMESTAMP_INDEX_DEFINITION: &[u8] =
    b"stream-timestamp-v1:partition-be32:timestamp-ms-be64:offset-be64";

const KEY_INDEX_NAME: &str = "\0reddb/stream-key-v1";
const KEY_INDEX_DEFINITION: &[u8] = b"stream-key-v1:partition-be32:key-sha256:offset-be64";

const META_STREAM_INDEX_NAME: &str = "\0reddb/stream-meta-v1";
const META_STREAM_INDEX_DEFINITION: &[u8] = b"stream-meta-v1:kind-sha256:stream-sha256";

fn identity(definition: &[u8]) -> SecondaryIndexIdentity {
    SecondaryIndexIdentity {
        codec_version: 1,
        definition: Sha256::digest(definition).into(),
    }
}

fn digest(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

pub(crate) fn row_get_field<'a>(
    row: &'a RowData,
    shared_schema: Option<&[String]>,
    field: &str,
) -> Option<&'a Value> {
    if let Some(ref named) = row.named {
        return named.get(field).or_else(|| {
            named
                .iter()
                .find_map(|(k, v)| k.eq_ignore_ascii_case(field).then_some(v))
        });
    }
    let schema = row.schema.as_deref().map(Vec::as_slice).or(shared_schema)?;
    let idx = schema
        .iter()
        .position(|s| s == field)
        .or_else(|| schema.iter().position(|s| s.eq_ignore_ascii_case(field)))?;
    row.columns.get(idx)
}

pub(crate) fn row_text(row: &RowData, field: &str) -> Option<String> {
    row_text_with_schema(row, None, field)
}

fn row_text_with_schema(
    row: &RowData,
    shared_schema: Option<&[String]>,
    field: &str,
) -> Option<String> {
    match row_get_field(row, shared_schema, field)? {
        Value::Text(value) => Some(value.to_string()),
        _ => None,
    }
}

pub(crate) fn row_u64(row: &RowData, field: &str) -> Option<u64> {
    row_u64_with_schema(row, None, field)
}

fn row_u64_with_schema(
    row: &RowData,
    shared_schema: Option<&[String]>,
    field: &str,
) -> Option<u64> {
    match row_get_field(row, shared_schema, field)? {
        Value::UnsignedInteger(value) => Some(*value),
        Value::Integer(value) => u64::try_from(*value).ok(),
        Value::TimestampMs(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

pub(crate) fn row_u32(row: &RowData, field: &str) -> Option<u32> {
    row_u32_with_schema(row, None, field)
}

fn row_u32_with_schema(
    row: &RowData,
    shared_schema: Option<&[String]>,
    field: &str,
) -> Option<u32> {
    row_u64_with_schema(row, shared_schema, field).and_then(|value| u32::try_from(value).ok())
}

/// Decoded canonical fields of one durable stream event row.
#[derive(Debug, Clone)]
pub(crate) struct StreamEventRow {
    pub(crate) entity_id: EntityId,
    pub(crate) partition: u32,
    pub(crate) offset: u64,
    pub(crate) timestamp_ms: u64,
    pub(crate) key: Option<String>,
    pub(crate) headers: Value,
    pub(crate) payload: Value,
    pub(crate) estimated_bytes: u64,
}

/// Summary bounds of one stream partition derived from durable storage.
#[derive(Debug, Clone, Default)]
pub(crate) struct PartitionBounds {
    pub(crate) head_offset: u64,
    pub(crate) tail_offset: u64,
    pub(crate) event_count: u64,
    pub(crate) bytes_estimated: u64,
    pub(crate) oldest_timestamp_ms: Option<u64>,
    pub(crate) newest_timestamp_ms: Option<u64>,
}

/// Durable consumer-group committed offset entry from `red.stream.meta`.
#[derive(Debug, Clone)]
pub(crate) struct StreamOffsetEntry {
    pub(crate) entity_id: EntityId,
    pub(crate) stream: String,
    pub(crate) group: String,
    pub(crate) partition: u32,
    pub(crate) committed_offset: u64,
    pub(crate) updated_at_ms: u64,
}

/// Durable consumer-group declaration entry from `red.stream.meta`.
#[derive(Debug, Clone)]
pub(crate) struct StreamGroupEntry {
    pub(crate) entity_id: EntityId,
    pub(crate) stream: String,
    pub(crate) group: String,
    pub(crate) created_at_ms: u64,
}

struct StreamOffsetProjection;

impl SecondaryIndexProjector for StreamOffsetProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        let Some(row) = entity.data.as_row() else {
            return Ok(None);
        };
        let Some(offset) = row_u64(row, "offset") else {
            return Ok(None);
        };
        let partition = row_u32(row, "partition").unwrap_or(0);
        key[0] = 1;
        key[1..5].copy_from_slice(&partition.to_be_bytes());
        key[5..13].copy_from_slice(&offset.to_be_bytes());
        Ok(Some(13))
    }
}

struct StreamTimestampProjection;

impl SecondaryIndexProjector for StreamTimestampProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        let Some(row) = entity.data.as_row() else {
            return Ok(None);
        };
        let Some(offset) = row_u64(row, "offset") else {
            return Ok(None);
        };
        let partition = row_u32(row, "partition").unwrap_or(0);
        let timestamp_ms = row_u64(row, "timestamp_ms")
            .or_else(|| row_u64(row, "created_at"))
            .unwrap_or_else(|| entity.created_at.saturating_mul(1_000));
        key[0] = 1;
        key[1..5].copy_from_slice(&partition.to_be_bytes());
        key[5..13].copy_from_slice(&timestamp_ms.to_be_bytes());
        key[13..21].copy_from_slice(&offset.to_be_bytes());
        Ok(Some(21))
    }
}

struct StreamKeyProjection;

impl SecondaryIndexProjector for StreamKeyProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        let Some(row) = entity.data.as_row() else {
            return Ok(None);
        };
        let (Some(offset), Some(event_key)) = (row_u64(row, "offset"), row_text(row, "key")) else {
            return Ok(None);
        };
        let partition = row_u32(row, "partition").unwrap_or(0);
        key[0] = 1;
        key[1..5].copy_from_slice(&partition.to_be_bytes());
        key[5..37].copy_from_slice(&digest(&event_key));
        key[37..45].copy_from_slice(&offset.to_be_bytes());
        Ok(Some(45))
    }
}

struct StreamMetaProjection;

impl SecondaryIndexProjector for StreamMetaProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        let Some(row) = entity.data.as_row() else {
            return Ok(None);
        };
        let (Some(kind), Some(stream)) = (row_text(row, "kind"), row_text(row, "stream")) else {
            return Ok(None);
        };
        key[0] = 1;
        key[1..33].copy_from_slice(&digest(&kind));
        key[33..65].copy_from_slice(&digest(&stream));
        Ok(Some(65))
    }
}

fn store_enabled(store: &UnifiedStore) -> bool {
    store.config().resident_memory_bytes_max.is_some() && store.pager().is_some()
}

/// Register paged secondary indexes for `red.stream.meta` and every existing
/// `CollectionModel::Stream` collection at runtime boot.
pub(crate) fn prepare(runtime: &RedDBRuntime) -> RedDBResult<()> {
    let store = runtime.db().store();
    if !store_enabled(store.as_ref()) {
        return Ok(());
    }
    if store.get_collection(STREAM_META_COLLECTION).is_some() {
        prepare_meta_store(store.as_ref())?;
    }
    for collection in runtime.db().catalog_model_snapshot().collections {
        if collection.model == CollectionModel::Stream {
            prepare_stream_store(store.as_ref(), &collection.name)?;
        }
    }
    Ok(())
}

pub(crate) fn prepare_stream_store(store: &UnifiedStore, stream: &str) -> RedDBResult<()> {
    if !store_enabled(store) || store.get_collection(stream).is_none() {
        return Ok(());
    }
    store.register_secondary_index(
        stream,
        OFFSET_INDEX_NAME,
        identity(OFFSET_INDEX_DEFINITION),
        Arc::new(StreamOffsetProjection),
    )?;
    store.register_secondary_index(
        stream,
        TIMESTAMP_INDEX_NAME,
        identity(TIMESTAMP_INDEX_DEFINITION),
        Arc::new(StreamTimestampProjection),
    )?;
    store.register_secondary_index(
        stream,
        KEY_INDEX_NAME,
        identity(KEY_INDEX_DEFINITION),
        Arc::new(StreamKeyProjection),
    )?;
    Ok(())
}

pub(crate) fn prepare_meta_store(store: &UnifiedStore) -> RedDBResult<()> {
    if !store_enabled(store) || store.get_collection(STREAM_META_COLLECTION).is_none() {
        return Ok(());
    }
    store.register_secondary_index(
        STREAM_META_COLLECTION,
        META_STREAM_INDEX_NAME,
        identity(META_STREAM_INDEX_DEFINITION),
        Arc::new(StreamMetaProjection),
    )?;
    Ok(())
}

/// Ensure the durable `red.stream.meta` collection exists in `store`.
pub(crate) fn ensure_meta_collection(store: &UnifiedStore) -> RedDBResult<()> {
    if store.get_collection(STREAM_META_COLLECTION).is_none() {
        store
            .create_collection(STREAM_META_COLLECTION)
            .map_err(|err| {
                RedDBError::Internal(format!("create {STREAM_META_COLLECTION}: {err}"))
            })?;
    }
    prepare_meta_store(store)?;
    Ok(())
}

/// Estimate byte size of a stream event row for `MAX_BYTES` budgeting.
pub(crate) fn estimate_value_bytes(value: &Value) -> u64 {
    match value {
        Value::Null | Value::Boolean(_) | Value::EnumValue(_) => 1,
        Value::Integer(_)
        | Value::UnsignedInteger(_)
        | Value::BigInt(_)
        | Value::Float(_)
        | Value::Timestamp(_)
        | Value::TimestampMs(_)
        | Value::Duration(_)
        | Value::Date(_)
        | Value::Time(_)
        | Value::Decimal(_) => 8,
        Value::Uuid(_) | Value::GeoPoint(_, _) => 16,
        Value::Text(s) => s.len() as u64,
        Value::Blob(b) | Value::Secret(b) => b.len() as u64,
        Value::Json(bytes) => bytes.len() as u64,
        Value::Array(items) => items.iter().map(estimate_value_bytes).sum::<u64>() + 8,
        Value::Vector(v) => (v.len() as u64).saturating_mul(4),
        Value::DecimalText(s)
        | Value::Email(s)
        | Value::Url(s)
        | Value::AssetCode(s)
        | Value::NodeRef(s)
        | Value::EdgeRef(s)
        | Value::TableRef(s)
        | Value::Password(s) => s.len() as u64,
        _ => 16,
    }
}

/// Decode a `UnifiedEntity` from a stream collection into a `StreamEventRow`.
///
/// Passes `shared_schema` (from `SegmentManager::column_schema()`) because
/// borrowed segment scans (`try_scan_for_each` / `for_each_entity`) store
/// columnar SQL rows with `row.schema == None` to save memory per row.
///
/// Legacy rows inserted via plain SQL `INSERT` without an explicit `offset`
/// column fall back to `entity.id.raw()` on partition `0` and assemble any
/// non-system columns into a JSON payload object so `STREAM READ` works
/// uniformly across both `STREAM APPEND` and SQL `INSERT`.
pub(crate) fn decode_stream_entity(
    entity: &UnifiedEntity,
    shared_schema: Option<&[String]>,
) -> Option<StreamEventRow> {
    let row = entity.data.as_row()?;
    if is_canonical_stream_row(row, shared_schema) {
        let partition = value_as_u64(&row.columns[COL_PARTITION])
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);
        let offset = value_as_u64(&row.columns[COL_OFFSET]).unwrap_or_else(|| entity.id.raw());
        let timestamp_ms = value_as_u64(&row.columns[COL_TIMESTAMP_MS])
            .or_else(|| value_as_u64(&row.columns[COL_CREATED_AT]))
            .unwrap_or_else(|| entity.created_at.saturating_mul(1_000));
        let key = match &row.columns[COL_KEY] {
            Value::Text(s) => Some(s.to_string()),
            _ => None,
        };
        let headers = row.columns[COL_HEADERS].clone();
        let payload = row.columns[COL_PAYLOAD].clone();
        let estimated_bytes = 32u64
            .saturating_add(key.as_deref().map_or(0, |k| k.len() as u64))
            .saturating_add(estimate_value_bytes(&headers))
            .saturating_add(estimate_value_bytes(&payload));
        return Some(StreamEventRow {
            entity_id: entity.id,
            partition,
            offset,
            timestamp_ms,
            key,
            headers,
            payload,
            estimated_bytes,
        });
    }
    let partition = row_u32_with_schema(row, shared_schema, "partition").unwrap_or(0);
    let offset =
        row_u64_with_schema(row, shared_schema, "offset").unwrap_or_else(|| entity.id.raw());
    let timestamp_ms = row_u64_with_schema(row, shared_schema, "timestamp_ms")
        .or_else(|| row_u64_with_schema(row, shared_schema, "created_at"))
        .unwrap_or_else(|| entity.created_at.saturating_mul(1_000));
    let key = row_text_with_schema(row, shared_schema, "key");
    let headers = row_get_field(row, shared_schema, "headers")
        .cloned()
        .unwrap_or(Value::Null);
    let payload = if let Some(value) = row_get_field(row, shared_schema, "payload") {
        value.clone()
    } else {
        // Plain SQL `INSERT INTO stream (col1, col2) VALUES (...)` compatibility:
        // project user columns into a JSON object payload.
        let mut map = crate::json::Map::new();
        let is_stream_system_field = |name: &str| {
            name.eq_ignore_ascii_case("offset")
                || name.eq_ignore_ascii_case("partition")
                || name.eq_ignore_ascii_case("timestamp_ms")
                || name.eq_ignore_ascii_case("created_at")
                || name.eq_ignore_ascii_case("updated_at")
                || name.eq_ignore_ascii_case("key")
                || name.eq_ignore_ascii_case("headers")
        };
        if let Some(named) = &row.named {
            for (name, value) in named.iter() {
                if is_stream_system_field(name) {
                    continue;
                }
                map.insert(name.clone(), value.to_json());
            }
        } else if let Some(schema) = row.schema.as_deref().map(Vec::as_slice).or(shared_schema) {
            for (idx, name) in schema.iter().enumerate() {
                if is_stream_system_field(name) {
                    continue;
                }
                if let Some(value) = row.columns.get(idx) {
                    map.insert(name.clone(), value.to_json());
                }
            }
        }
        let encoded = crate::json::to_vec(&crate::json::Value::Object(map)).unwrap_or_default();
        Value::Json(encoded)
    };
    let estimated_bytes = 32u64
        .saturating_add(key.as_deref().map_or(0, |k| k.len() as u64))
        .saturating_add(estimate_value_bytes(&headers))
        .saturating_add(estimate_value_bytes(&payload));
    Some(StreamEventRow {
        entity_id: entity.id,
        partition,
        offset,
        timestamp_ms,
        key,
        headers,
        payload,
        estimated_bytes,
    })
}

fn entity_visible(snap_ctx: Option<&SnapshotContext>, entity: &UnifiedEntity) -> bool {
    SegmentManager::scan_entity_visible(snap_ctx, entity)
}

fn read_limit(manager: &SegmentManager) -> usize {
    manager.backing_read_bytes_max().unwrap_or(usize::MAX)
}

fn visit_visible_entities(
    manager: &SegmentManager,
    snap_ctx: Option<&SnapshotContext>,
    mut visit: impl FnMut(&UnifiedEntity),
) {
    let _ = manager.try_scan_for_each(snap_ctx, read_limit(manager), |entity| {
        visit(entity);
        true
    });
}

/// Load the highest persisted (non-aborted) offset AND a resident
/// `offset -> EntityId` index for `(stream, partition)` on first access.
///
/// - On paged stores with a disk secondary index, cold checkpointed rows are
///   read via `OFFSET_INDEX_NAME` (not loaded into RAM), while uncheckpointed
///   resident rows populate the in-memory `offset_index` once.
/// - On in-memory / unbacked stores, every resident row populates `offset_index`
///   once so all subsequent range reads and live `StreamSubscribe` polls run in
///   O(log N + batch) with zero full-segment scans.
pub(crate) fn load_partition_tail_and_resident_index(
    store: &UnifiedStore,
    stream: &str,
    partition: u32,
) -> (u64, BTreeMap<u64, EntityId>) {
    let Some(manager) = store.get_collection(stream) else {
        return (0, BTreeMap::new());
    };
    let shared_schema = manager.column_schema();
    let mut resident_index = BTreeMap::new();
    if let Some(index) = store.secondary_index(
        stream,
        OFFSET_INDEX_NAME,
        &identity(OFFSET_INDEX_DEFINITION),
    ) {
        let mut lower = [0u8; 13];
        lower[0] = 1;
        lower[1..5].copy_from_slice(&partition.to_be_bytes());
        lower[5..13].copy_from_slice(&0u64.to_be_bytes());

        let mut upper = [0u8; 13];
        upper[0] = 1;
        upper[1..5].copy_from_slice(&partition.to_be_bytes());
        upper[5..13].copy_from_slice(&u64::MAX.to_be_bytes());

        if let Ok(mut cursor) = index.ordered_range(
            Bound::Included(lower.as_slice()),
            Bound::Included(upper.as_slice()),
        ) {
            let mut posting = [0u8; SECONDARY_KEY_BYTES_MAX];
            let mut max_off = 0u64;
            let limit = read_limit(&manager);
            while let Ok(Some((len, id))) = cursor.next_posting(&mut posting) {
                if len < 13 || manager.backing_row_is_shadowed(id) {
                    continue;
                }
                let off = u64::from_be_bytes([
                    posting[5],
                    posting[6],
                    posting[7],
                    posting[8],
                    posting[9],
                    posting[10],
                    posting[11],
                    posting[12],
                ]);
                if off > max_off {
                    if let Ok(Some(entity)) = manager.try_get(id, limit) {
                        if entity_visible(None, &entity) {
                            max_off = off;
                        }
                    }
                }
            }
            // Seed resident index from uncheckpointed resident rows once.
            manager.for_each_entity(|entity| {
                if entity_visible(None, entity) {
                    if let Some(decoded) =
                        decode_stream_entity(entity, shared_schema.as_deref().map(Vec::as_slice))
                    {
                        if decoded.partition == partition {
                            if decoded.offset > max_off {
                                max_off = decoded.offset;
                            }
                            resident_index.insert(decoded.offset, entity.id);
                        }
                    }
                }
                true
            });
            return (max_off, resident_index);
        }
    }

    let mut max_off = 0u64;
    let record_resident = !manager.has_backing();
    visit_visible_entities(&manager, None, |entity| {
        if let Some(decoded) =
            decode_stream_entity(entity, shared_schema.as_deref().map(Vec::as_slice))
        {
            if decoded.partition == partition {
                if decoded.offset > max_off {
                    max_off = decoded.offset;
                }
                if record_resident {
                    resident_index.insert(decoded.offset, entity.id);
                }
            }
        }
    });
    (max_off, resident_index)
}

fn fetch_stream_event_by_id(
    manager: &SegmentManager,
    id: EntityId,
    snap_ctx: Option<&SnapshotContext>,
    shared_schema: Option<&[String]>,
    budget_limit: usize,
) -> RedDBResult<Option<StreamEventRow>> {
    // Fast borrowed resident lookup avoids cloning `UnifiedEntity` + payload twice.
    if let Some(decoded) = manager.get_with(id, |entity| {
        if !entity_visible(snap_ctx, entity) {
            return None;
        }
        decode_stream_entity(entity, shared_schema)
    }) {
        return Ok(decoded);
    }
    // Evicted to paged backing: fall back to bounded cold point-get.
    if !manager.has_backing() {
        return Ok(None);
    }
    let Some(entity) = manager.try_get(id, budget_limit)? else {
        return Ok(None);
    };
    if !entity_visible(snap_ctx, &entity) {
        return Ok(None);
    }
    Ok(decode_stream_entity(&entity, shared_schema))
}

/// Read visible events in `(stream, partition)` with
/// `from_offset <= offset <= max_offset`, ordered strictly by ascending `offset`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_partition_range(
    store: &UnifiedStore,
    coordinator: &super::stream_coordinator::StreamCoordinator,
    snap_ctx: Option<&SnapshotContext>,
    stream: &str,
    partition: u32,
    from_offset: u64,
    max_offset: u64,
    limit: usize,
    max_bytes: Option<u64>,
) -> RedDBResult<Vec<StreamEventRow>> {
    if limit == 0 || from_offset > max_offset {
        return Ok(Vec::new());
    }
    let Some(manager) = store.get_collection(stream) else {
        return Ok(Vec::new());
    };
    let shared_schema = manager.column_schema();
    let shared_slice = shared_schema.as_deref().map(Vec::as_slice);
    let budget_limit = read_limit(&manager);

    if let Some(index) = store.secondary_index(
        stream,
        OFFSET_INDEX_NAME,
        &identity(OFFSET_INDEX_DEFINITION),
    ) {
        let mut lower = [0u8; 13];
        lower[0] = 1;
        lower[1..5].copy_from_slice(&partition.to_be_bytes());
        lower[5..13].copy_from_slice(&from_offset.to_be_bytes());

        let mut upper = [0u8; 13];
        upper[0] = 1;
        upper[1..5].copy_from_slice(&partition.to_be_bytes());
        upper[5..13].copy_from_slice(&max_offset.to_be_bytes());

        let mut cursor = index.ordered_range(
            Bound::Included(lower.as_slice()),
            Bound::Included(upper.as_slice()),
        )?;
        let mut posting = [0u8; SECONDARY_KEY_BYTES_MAX];
        let mut rows = Vec::with_capacity(limit.min(512));
        let mut seen_ids = HashSet::new();
        // 1. Fetch up to `limit` checkpointed rows from disk-backed secondary index (O(log N + limit)).
        while rows.len() < limit {
            let Some((_, id)) = cursor.next_posting(&mut posting)? else {
                break;
            };
            if manager.backing_row_is_shadowed(id) {
                continue;
            }
            let Some(entity) = manager.try_get(id, budget_limit)? else {
                continue;
            };
            if !entity_visible(snap_ctx, &entity) {
                continue;
            }
            let Some(event) = decode_stream_entity(&entity, shared_slice) else {
                continue;
            };
            if event.partition != partition
                || event.offset < from_offset
                || event.offset > max_offset
            {
                continue;
            }
            seen_ids.insert(id);
            rows.push(event);
        }
        // 2. Merge up to `limit` uncheckpointed resident rows via O(log N + limit) offset index.
        let mut cursor_off = from_offset;
        let mut resident_added = 0usize;
        while resident_added < limit && cursor_off <= max_offset {
            let window = (limit - resident_added).max(32);
            let candidates = coordinator.collect_indexed_offsets_window(
                store, stream, partition, cursor_off, max_offset, window,
            );
            if candidates.is_empty() {
                break;
            }
            let batch_len = candidates.len();
            let last_off = candidates[batch_len - 1].0;
            for (_, id) in candidates {
                if seen_ids.contains(&id) {
                    continue;
                }
                if let Some(event) =
                    fetch_stream_event_by_id(&manager, id, snap_ctx, shared_slice, budget_limit)?
                {
                    if event.partition == partition
                        && event.offset >= from_offset
                        && event.offset <= max_offset
                    {
                        seen_ids.insert(id);
                        rows.push(event);
                        resident_added += 1;
                        if resident_added >= limit {
                            break;
                        }
                    }
                }
            }
            if batch_len < window || last_off == u64::MAX {
                break;
            }
            cursor_off = last_off.saturating_add(1);
        }
        rows.sort_by_key(|event| event.offset);
        let mut out = Vec::with_capacity(rows.len().min(limit));
        let mut bytes_acc = 0u64;
        for event in rows {
            if out.len() >= limit {
                break;
            }
            if let Some(budget) = max_bytes {
                if !out.is_empty() && bytes_acc.saturating_add(event.estimated_bytes) > budget {
                    break;
                }
            }
            bytes_acc = bytes_acc.saturating_add(event.estimated_bytes);
            out.push(event);
        }
        return Ok(out);
    }

    // Fast path for in-memory / unbacked collections: every live row is tracked
    // in `StreamCoordinator`'s per-partition O(log N) BTreeMap offset index.
    if !manager.has_backing() {
        let mut out = Vec::with_capacity(limit.min(512));
        let mut bytes_acc = 0u64;
        let mut cursor_off = from_offset;
        while out.len() < limit && cursor_off <= max_offset {
            let window = (limit - out.len()).max(32);
            let candidates = coordinator.collect_indexed_offsets_window(
                store, stream, partition, cursor_off, max_offset, window,
            );
            if candidates.is_empty() {
                break;
            }
            let batch_len = candidates.len();
            let last_off = candidates[batch_len - 1].0;
            for (_, id) in candidates {
                if let Some(event) =
                    fetch_stream_event_by_id(&manager, id, snap_ctx, shared_slice, budget_limit)?
                {
                    if event.partition != partition
                        || event.offset < from_offset
                        || event.offset > max_offset
                    {
                        continue;
                    }
                    if let Some(budget) = max_bytes {
                        if !out.is_empty()
                            && bytes_acc.saturating_add(event.estimated_bytes) > budget
                        {
                            return Ok(out);
                        }
                    }
                    bytes_acc = bytes_acc.saturating_add(event.estimated_bytes);
                    out.push(event);
                    if out.len() >= limit {
                        return Ok(out);
                    }
                }
            }
            if batch_len < window || last_off == u64::MAX {
                break;
            }
            cursor_off = last_off.saturating_add(1);
        }
        return Ok(out);
    }

    // Defensive fallback for backed collections without secondary indexes.
    let mut rows: Vec<StreamEventRow> = Vec::new();
    visit_visible_entities(&manager, snap_ctx, |entity| {
        if let Some(event) = decode_stream_entity(entity, shared_slice) {
            if event.partition == partition
                && event.offset >= from_offset
                && event.offset <= max_offset
            {
                rows.push(event);
            }
        }
    });
    rows.sort_by_key(|event| event.offset);
    let mut out = Vec::with_capacity(rows.len().min(limit));
    let mut bytes_acc = 0u64;
    for event in rows {
        if out.len() >= limit {
            break;
        }
        if let Some(budget) = max_bytes {
            if !out.is_empty() && bytes_acc.saturating_add(event.estimated_bytes) > budget {
                break;
            }
        }
        bytes_acc = bytes_acc.saturating_add(event.estimated_bytes);
        out.push(event);
    }
    Ok(out)
}

fn entity_with_shared_schema<'a>(
    entity: &'a UnifiedEntity,
    shared_schema: Option<&std::sync::Arc<Vec<String>>>,
) -> std::borrow::Cow<'a, UnifiedEntity> {
    if let (crate::storage::unified::entity::EntityData::Row(row), Some(schema)) =
        (&entity.data, shared_schema)
    {
        if row.named.is_none() && row.schema.is_none() {
            let mut hydrated = entity.clone();
            if let crate::storage::unified::entity::EntityData::Row(ref mut r) = hydrated.data {
                r.schema = Some(std::sync::Arc::clone(schema));
            }
            return std::borrow::Cow::Owned(hydrated);
        }
    }
    std::borrow::Cow::Borrowed(entity)
}

/// Read visible events in `(stream, partition)` with
/// `from_offset <= offset <= max_offset`, ordered strictly by ascending `offset`,
/// filtering each candidate entity through `allow` (used when RLS / tenancy is
/// active on `stream`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_partition_range_filtered(
    store: &UnifiedStore,
    snap_ctx: Option<&SnapshotContext>,
    stream: &str,
    partition: u32,
    from_offset: u64,
    max_offset: u64,
    limit: usize,
    max_bytes: Option<u64>,
    mut allow: impl FnMut(&UnifiedEntity) -> bool,
) -> RedDBResult<Vec<StreamEventRow>> {
    if limit == 0 || from_offset > max_offset {
        return Ok(Vec::new());
    }
    let Some(manager) = store.get_collection(stream) else {
        return Ok(Vec::new());
    };
    let shared_schema = manager.column_schema();
    let shared_slice = shared_schema.as_deref().map(Vec::as_slice);
    let mut rows: Vec<StreamEventRow> = Vec::new();
    visit_visible_entities(&manager, snap_ctx, |entity| {
        let eval_entity = entity_with_shared_schema(entity, shared_schema.as_ref());
        if !allow(eval_entity.as_ref()) {
            return;
        }
        if let Some(event) = decode_stream_entity(entity, shared_slice) {
            if event.partition == partition
                && event.offset >= from_offset
                && event.offset <= max_offset
            {
                rows.push(event);
            }
        }
    });
    rows.sort_by_key(|event| event.offset);
    let mut out = Vec::with_capacity(rows.len().min(limit));
    let mut bytes_acc = 0u64;
    for event in rows {
        if out.len() >= limit {
            break;
        }
        if let Some(budget) = max_bytes {
            if !out.is_empty() && bytes_acc.saturating_add(event.estimated_bytes) > budget {
                break;
            }
        }
        bytes_acc = bytes_acc.saturating_add(event.estimated_bytes);
        out.push(event);
    }
    Ok(out)
}

/// Find the first visible offset in `(stream, partition)` whose
/// `timestamp_ms >= target_timestamp_ms` (Kafka `.timeindex` semantics).
pub(crate) fn first_offset_at_or_after_timestamp(
    store: &UnifiedStore,
    snap_ctx: Option<&SnapshotContext>,
    stream: &str,
    partition: u32,
    target_timestamp_ms: u64,
    max_offset: u64,
) -> RedDBResult<Option<u64>> {
    let Some(manager) = store.get_collection(stream) else {
        return Ok(None);
    };
    let shared_schema = manager.column_schema();
    if let Some(index) = store.secondary_index(
        stream,
        TIMESTAMP_INDEX_NAME,
        &identity(TIMESTAMP_INDEX_DEFINITION),
    ) {
        let mut lower = [0u8; 21];
        lower[0] = 1;
        lower[1..5].copy_from_slice(&partition.to_be_bytes());
        lower[5..13].copy_from_slice(&target_timestamp_ms.to_be_bytes());
        lower[13..21].copy_from_slice(&0u64.to_be_bytes());

        let mut upper = [0u8; 21];
        upper[0] = 1;
        upper[1..5].copy_from_slice(&partition.to_be_bytes());
        upper[5..13].copy_from_slice(&u64::MAX.to_be_bytes());
        upper[13..21].copy_from_slice(&u64::MAX.to_be_bytes());

        let mut cursor = index.ordered_range(
            Bound::Included(lower.as_slice()),
            Bound::Included(upper.as_slice()),
        )?;
        let mut posting = [0u8; SECONDARY_KEY_BYTES_MAX];
        let mut best: Option<u64> = None;
        let budget_limit = read_limit(&manager);
        while let Some((_, id)) = cursor.next_posting(&mut posting)? {
            if manager.backing_row_is_shadowed(id) {
                continue;
            }
            let Some(entity) = manager.try_get(id, budget_limit)? else {
                continue;
            };
            if !entity_visible(snap_ctx, &entity) {
                continue;
            }
            let Some(event) =
                decode_stream_entity(&entity, shared_schema.as_deref().map(Vec::as_slice))
            else {
                continue;
            };
            if event.partition == partition
                && event.timestamp_ms >= target_timestamp_ms
                && event.offset <= max_offset
            {
                best = Some(best.map_or(event.offset, |cur| cur.min(event.offset)));
            }
        }
        manager.for_each_entity(|entity| {
            if entity_visible(snap_ctx, entity) {
                if let Some(event) =
                    decode_stream_entity(entity, shared_schema.as_deref().map(Vec::as_slice))
                {
                    if event.partition == partition
                        && event.timestamp_ms >= target_timestamp_ms
                        && event.offset <= max_offset
                    {
                        best = Some(best.map_or(event.offset, |cur| cur.min(event.offset)));
                    }
                }
            }
            true
        });
        return Ok(best);
    }

    let mut best: Option<u64> = None;
    visit_visible_entities(&manager, snap_ctx, |entity| {
        if let Some(event) =
            decode_stream_entity(entity, shared_schema.as_deref().map(Vec::as_slice))
        {
            if event.partition == partition
                && event.timestamp_ms >= target_timestamp_ms
                && event.offset <= max_offset
            {
                best = Some(best.map_or(event.offset, |cur| cur.min(event.offset)));
            }
        }
    });
    Ok(best)
}

/// Compute per-partition head/tail/count/bytes/timestamp bounds across all
/// partitions of `stream` in a single pass.
pub(crate) fn all_partition_bounds(
    store: &UnifiedStore,
    snap_ctx: Option<&SnapshotContext>,
    stream: &str,
    partitions: u32,
) -> BTreeMap<u32, PartitionBounds> {
    all_partition_bounds_filtered(store, snap_ctx, stream, partitions, |_| true)
}

/// Compute per-partition bounds across all partitions of `stream`, counting
/// only entities admitted by `allow` (used when RLS / tenancy is active).
pub(crate) fn all_partition_bounds_filtered(
    store: &UnifiedStore,
    snap_ctx: Option<&SnapshotContext>,
    stream: &str,
    partitions: u32,
    mut allow: impl FnMut(&UnifiedEntity) -> bool,
) -> BTreeMap<u32, PartitionBounds> {
    let mut map: BTreeMap<u32, PartitionBounds> = (0..partitions)
        .map(|p| (p, PartitionBounds::default()))
        .collect();
    let Some(manager) = store.get_collection(stream) else {
        return map;
    };
    let shared_schema = manager.column_schema();
    visit_visible_entities(&manager, snap_ctx, |entity| {
        let eval_entity = entity_with_shared_schema(entity, shared_schema.as_ref());
        if !allow(eval_entity.as_ref()) {
            return;
        }
        let Some(event) = decode_stream_entity(entity, shared_schema.as_deref().map(Vec::as_slice))
        else {
            return;
        };
        let entry = map.entry(event.partition).or_default();
        if entry.head_offset == 0 || event.offset < entry.head_offset {
            entry.head_offset = event.offset;
        }
        if event.offset > entry.tail_offset {
            entry.tail_offset = event.offset;
        }
        entry.event_count = entry.event_count.saturating_add(1);
        entry.bytes_estimated = entry.bytes_estimated.saturating_add(event.estimated_bytes);
        entry.oldest_timestamp_ms = Some(
            entry
                .oldest_timestamp_ms
                .map_or(event.timestamp_ms, |old| old.min(event.timestamp_ms)),
        );
        entry.newest_timestamp_ms = Some(
            entry
                .newest_timestamp_ms
                .map_or(event.timestamp_ms, |cur| cur.max(event.timestamp_ms)),
        );
    });
    map
}

/// Scan all visible events for a single partition ordered by ascending offset.
pub(crate) fn scan_partition_events_ordered(
    store: &UnifiedStore,
    snap_ctx: Option<&SnapshotContext>,
    stream: &str,
    partition: u32,
) -> Vec<StreamEventRow> {
    let Some(manager) = store.get_collection(stream) else {
        return Vec::new();
    };
    let shared_schema = manager.column_schema();
    let mut rows: Vec<StreamEventRow> = Vec::new();
    visit_visible_entities(&manager, snap_ctx, |entity| {
        if let Some(event) =
            decode_stream_entity(entity, shared_schema.as_deref().map(Vec::as_slice))
        {
            if event.partition == partition {
                rows.push(event);
            }
        }
    });
    rows.sort_by_key(|event| event.offset);
    rows
}

fn meta_rows_for_stream(
    store: &UnifiedStore,
    kind: &str,
    stream: Option<&str>,
) -> Vec<(EntityId, RowData)> {
    let Some(manager) = store.get_collection(STREAM_META_COLLECTION) else {
        return Vec::new();
    };
    if let (Some(stream_name), Some(index)) = (
        stream,
        store.secondary_index(
            STREAM_META_COLLECTION,
            META_STREAM_INDEX_NAME,
            &identity(META_STREAM_INDEX_DEFINITION),
        ),
    ) {
        let mut key = [0u8; 65];
        key[0] = 1;
        key[1..33].copy_from_slice(&digest(kind));
        key[33..65].copy_from_slice(&digest(stream_name));
        if let Ok(mut cursor) = index.candidates(&key) {
            let mut out = Vec::new();
            let mut seen_ids = HashSet::new();
            let budget_limit = read_limit(&manager);
            while let Ok(Some(id)) = cursor.next_id() {
                if manager.backing_row_is_shadowed(id) {
                    continue;
                }
                if let Ok(Some(entity)) = manager.try_get(id, budget_limit) {
                    if !entity_visible(None, &entity) {
                        continue;
                    }
                    if let Some(row) = entity.data.as_row() {
                        if row_text(row, "kind").as_deref() == Some(kind)
                            && row_text(row, "stream").as_deref() == Some(stream_name)
                        {
                            seen_ids.insert(id);
                            out.push((entity.id, row.clone()));
                        }
                    }
                }
            }
            // Merge uncheckpointed resident metadata rows.
            manager.for_each_entity(|entity| {
                if seen_ids.contains(&entity.id) || !entity_visible(None, entity) {
                    return true;
                }
                if let Some(row) = entity.data.as_row() {
                    if row_text(row, "kind").as_deref() == Some(kind)
                        && row_text(row, "stream").as_deref() == Some(stream_name)
                    {
                        out.push((entity.id, row.clone()));
                    }
                }
                true
            });
            return out;
        }
    }

    let mut out = Vec::new();
    visit_visible_entities(&manager, None, |entity| {
        if let Some(row) = entity.data.as_row() {
            if row_text(row, "kind").as_deref() != Some(kind) {
                return;
            }
            if let Some(stream_name) = stream {
                if row_text(row, "stream").as_deref() != Some(stream_name) {
                    return;
                }
            }
            out.push((entity.id, row.clone()));
        }
    });
    out
}

/// Read all durable consumer group offset entries (optionally filtered to one stream).
pub(crate) fn meta_list_offsets(
    store: &UnifiedStore,
    stream: Option<&str>,
) -> Vec<StreamOffsetEntry> {
    meta_rows_for_stream(store, META_KIND_OFFSET, stream)
        .into_iter()
        .filter_map(|(entity_id, row)| {
            Some(StreamOffsetEntry {
                entity_id,
                stream: row_text(&row, "stream")?,
                group: row_text(&row, "group")?,
                partition: row_u32(&row, "partition")?,
                committed_offset: row_u64(&row, "committed_offset")?,
                updated_at_ms: row_u64(&row, "updated_at_ms").unwrap_or(0),
            })
        })
        .collect()
}

/// Read all durable consumer group declarations (optionally filtered to one stream).
pub(crate) fn meta_list_groups(
    store: &UnifiedStore,
    stream: Option<&str>,
) -> Vec<StreamGroupEntry> {
    meta_rows_for_stream(store, META_KIND_GROUP, stream)
        .into_iter()
        .filter_map(|(entity_id, row)| {
            Some(StreamGroupEntry {
                entity_id,
                stream: row_text(&row, "stream")?,
                group: row_text(&row, "group")?,
                created_at_ms: row_u64(&row, "created_at_ms").unwrap_or(0),
            })
        })
        .collect()
}

/// Look up one durable consumer-group offset entry.
pub(crate) fn meta_get_offset(
    store: &UnifiedStore,
    stream: &str,
    group: &str,
    partition: u32,
) -> Option<StreamOffsetEntry> {
    meta_list_offsets(store, Some(stream))
        .into_iter()
        .find(|entry| entry.group == group && entry.partition == partition)
}

/// Persist (upsert) a consumer group's offset for `(stream, group, partition)`.
pub(crate) fn meta_upsert_offset(
    store: &UnifiedStore,
    stream: &str,
    group: &str,
    partition: u32,
    committed_offset: u64,
    now_ms: u64,
) -> RedDBResult<()> {
    ensure_meta_collection(store)?;
    if let Some(existing) = meta_get_offset(store, stream, group, partition) {
        let _ = store.delete(STREAM_META_COLLECTION, existing.entity_id);
    }
    let mut named = HashMap::new();
    named.insert("kind".to_string(), Value::text(META_KIND_OFFSET));
    named.insert("stream".to_string(), Value::text(stream));
    named.insert("group".to_string(), Value::text(group));
    named.insert(
        "partition".to_string(),
        Value::UnsignedInteger(u64::from(partition)),
    );
    named.insert(
        "committed_offset".to_string(),
        Value::UnsignedInteger(committed_offset),
    );
    named.insert("updated_at_ms".to_string(), Value::UnsignedInteger(now_ms));

    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from(STREAM_META_COLLECTION),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(named)),
            schema: None,
        }),
    );
    store
        .insert_auto(STREAM_META_COLLECTION, entity)
        .map_err(|err| RedDBError::Internal(format!("persist stream offset: {err}")))?;
    Ok(())
}

/// Ensure a durable group declaration row exists in `red.stream.meta`.
pub(crate) fn meta_ensure_group(
    store: &UnifiedStore,
    stream: &str,
    group: &str,
    now_ms: u64,
) -> RedDBResult<bool> {
    ensure_meta_collection(store)?;
    if meta_list_groups(store, Some(stream))
        .iter()
        .any(|entry| entry.group == group)
    {
        return Ok(false);
    }
    let mut named = HashMap::new();
    named.insert("kind".to_string(), Value::text(META_KIND_GROUP));
    named.insert("stream".to_string(), Value::text(stream));
    named.insert("group".to_string(), Value::text(group));
    named.insert("created_at_ms".to_string(), Value::UnsignedInteger(now_ms));
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from(STREAM_META_COLLECTION),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(named)),
            schema: None,
        }),
    );
    store
        .insert_auto(STREAM_META_COLLECTION, entity)
        .map_err(|err| RedDBError::Internal(format!("persist stream group: {err}")))?;
    Ok(true)
}

/// Delete a consumer group declaration and all its per-partition offsets.
pub(crate) fn meta_delete_group(
    store: &UnifiedStore,
    stream: &str,
    group: &str,
) -> RedDBResult<usize> {
    let mut removed = 0usize;
    for entry in meta_list_groups(store, Some(stream)) {
        if entry.group == group {
            let _ = store.delete(STREAM_META_COLLECTION, entry.entity_id);
            removed += 1;
        }
    }
    for entry in meta_list_offsets(store, Some(stream)) {
        if entry.group == group {
            let _ = store.delete(STREAM_META_COLLECTION, entry.entity_id);
            removed += 1;
        }
    }
    Ok(removed)
}

/// Look up an active producer idempotency dedup entry for `(stream, partition, dedup_key)`.
/// Lazily cleans expired entries belonging to the same key.
pub(crate) fn meta_lookup_dedup(
    store: &UnifiedStore,
    stream: &str,
    partition: u32,
    dedup_key: &str,
    now_ms: u64,
) -> Option<u64> {
    let rows = meta_rows_for_stream(store, META_KIND_DEDUP, Some(stream));
    for (id, row) in rows {
        if row_u32(&row, "partition") != Some(partition) {
            continue;
        }
        if row_text(&row, "dedup_key").as_deref() != Some(dedup_key) {
            continue;
        }
        let expires_at_ms = row_u64(&row, "expires_at_ms").unwrap_or(0);
        if expires_at_ms <= now_ms {
            let _ = store.delete(STREAM_META_COLLECTION, id);
            continue;
        }
        return row_u64(&row, "offset");
    }
    None
}

/// Persist a producer idempotency dedup entry in `red.stream.meta`.
pub(crate) fn meta_record_dedup(
    store: &UnifiedStore,
    stream: &str,
    partition: u32,
    dedup_key: &str,
    offset: u64,
    expires_at_ms: u64,
) -> RedDBResult<()> {
    ensure_meta_collection(store)?;
    let mut named = HashMap::new();
    named.insert("kind".to_string(), Value::text(META_KIND_DEDUP));
    named.insert("stream".to_string(), Value::text(stream));
    named.insert(
        "partition".to_string(),
        Value::UnsignedInteger(u64::from(partition)),
    );
    named.insert("dedup_key".to_string(), Value::text(dedup_key));
    named.insert("offset".to_string(), Value::UnsignedInteger(offset));
    named.insert(
        "expires_at_ms".to_string(),
        Value::UnsignedInteger(expires_at_ms),
    );
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from(STREAM_META_COLLECTION),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(named)),
            schema: None,
        }),
    );
    store
        .insert_auto(STREAM_META_COLLECTION, entity)
        .map_err(|err| RedDBError::Internal(format!("persist stream dedup: {err}")))?;
    Ok(())
}

/// Remove every metadata row belonging to `stream` on `DROP STREAM`.
pub(crate) fn meta_delete_all_for_stream(store: &UnifiedStore, stream: &str) -> RedDBResult<()> {
    for kind in [META_KIND_OFFSET, META_KIND_GROUP, META_KIND_DEDUP] {
        for (id, _) in meta_rows_for_stream(store, kind, Some(stream)) {
            let _ = store.delete(STREAM_META_COLLECTION, id);
        }
    }
    Ok(())
}
