//! Canonical native metadata bytes and entity-record adapter, shared with WASM.
#[path = "metadata_codec/budget.rs"]
mod budget;
#[path = "metadata_codec/sealed_series.rs"]
mod sealed_series;
use super::entity::{EntityId, UnifiedEntity};
use super::metadata::{Metadata, MetadataValue};
use reddb_file::native_value::ReplicaCompression;
pub(super) use sealed_series::SealedBlockCache;
pub use sealed_series::{
    pack_checkpoint_records, sealed_record_outside_time_range, AppendOnlyBlockPolicy,
    SealedTimeFilter,
};

fn read_entity(data: &[u8], version: u32) -> Result<UnifiedEntity, String> {
    super::entity_codec::read_entity_binary(data, &mut 0, version).map_err(invalid)
}

fn invalid(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn read_count(data: &[u8], position: &mut usize, bytes_min: usize) -> Result<usize, String> {
    let count = usize::try_from(read_u32(data, position)?).map_err(invalid)?;
    if count > data.len().saturating_sub(*position) / bytes_min {
        return Err(invalid("metadata count exceeds the remaining payload"));
    }
    Ok(count)
}

/// Maximum capacity retained by the per-thread entity serialization scratch
/// buffer so oversized blob rows never pin memory on worker threads.
const ENTITY_ENCODE_SCRATCH_RETAIN_MAX: usize = 64 * 1024;

std::thread_local! {
    static ENTITY_ENCODE_SCRATCH: std::cell::RefCell<Vec<u8>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn with_encode_scratch<R>(f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    ENTITY_ENCODE_SCRATCH.with(|cell| match cell.try_borrow_mut() {
        Ok(mut scratch) => {
            scratch.clear();
            let result = f(&mut scratch);
            if scratch.capacity() > ENTITY_ENCODE_SCRATCH_RETAIN_MAX {
                *scratch = Vec::new();
            }
            result
        }
        Err(_) => {
            let mut fallback = Vec::with_capacity(256);
            f(&mut fallback)
        }
    })
}

/// Preserve native entity/value and optional typed metadata framing.
pub fn serialize_entity_record(
    entity: &UnifiedEntity,
    metadata: Option<&Metadata>,
    version: u32,
) -> Vec<u8> {
    with_encode_scratch(|bytes| {
        super::entity_codec::write_entity_binary(bytes, entity, version);
        if metadata.is_some_and(|metadata| !metadata.fields.is_empty()) {
            reddb_file::encode_native_entity_record_frame(
                bytes,
                Some(&serialize_metadata(metadata)),
            )
        } else {
            reddb_file::encode_native_entity_record_frame(bytes, None)
        }
    })
}

/// A portable record for the paged tree and its logical redo. Only the leaf
/// representation shares its vocabulary across records.
pub fn serialize_paged_entity_record(
    entity: &UnifiedEntity,
    metadata: Option<&Metadata>,
    version: u32,
) -> Vec<u8> {
    serialize_paged_entity_record_with_compression(entity, metadata, version, None)
}

/// Whether a checkpoint may write a changed entity of this kind over the
/// published one. A queue message has index entries that this does not
/// maintain. Points are packed into blocks only when the whole collection is
/// written.
fn changes_in_place(kind: &super::entity::EntityKind) -> bool {
    use super::entity::EntityKind;
    match kind {
        EntityKind::TableRow { .. }
        | EntityKind::GraphNode(_)
        | EntityKind::GraphEdge(_)
        | EntityKind::Vector { .. } => true,
        EntityKind::TimeSeriesPoint(_) | EntityKind::QueueMessage { .. } => false,
    }
}

/// Relative span of one serialized native entity record inside a flat
/// `BulkUpsertEntityRecords` WAL action buffer (`M-15` Slice 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlatSerializedEntityRecordRef {
    pub entity_id: super::entity::EntityId,
    pub offset: usize,
    pub length: u32,
    pub plain_record: bool,
    /// Whether a checkpoint may write this record over the published one.
    pub changes_in_place: bool,
}

/// Serialize `entities` directly into a single flat `BulkUpsertEntityRecords`
/// store-WAL action buffer, eliminating `N` per-row `Vec<u8>` heap allocations
/// and returning each record's relative byte offset and length (`M-15` Slice 2).
pub fn append_paged_entity_records_bulk_action(
    out: &mut Vec<u8>,
    collection: &str,
    entities: &[UnifiedEntity],
    version: u32,
) -> std::io::Result<Vec<FlatSerializedEntityRecordRef>> {
    use reddb_file::native_value::StorageValueWriter;
    let start_len = out.len();
    reddb_file::write_bulk_upsert_action_header(out, collection, entities.len())?;
    let mut refs = Vec::with_capacity(entities.len());
    if entities.is_empty() {
        return Ok(refs);
    }
    let mut writer = StorageValueWriter::default();
    let mut overflow = false;
    with_encode_scratch(|body| {
        for entity in entities {
            body.clear();
            writer.reset();
            super::entity_codec::write_entity_paged(body, entity, version, &mut writer);
            let len_pos = out.len();
            out.extend_from_slice(&0u32.to_le_bytes());
            let rec_start = out.len();
            let names = writer.names();
            reddb_file::native_store::encode_native_record_with_names_into(out, body, None, names);
            let rec_len = out.len() - rec_start;
            let Ok(rec_len_u32) = u32::try_from(rec_len) else {
                overflow = true;
                break;
            };
            out[len_pos..len_pos + 4].copy_from_slice(&rec_len_u32.to_le_bytes());
            refs.push(FlatSerializedEntityRecordRef {
                entity_id: entity.id,
                offset: rec_start - start_len,
                length: rec_len_u32,
                plain_record: names.is_empty(),
                changes_in_place: changes_in_place(&entity.kind),
            });
        }
    });
    if overflow {
        out.truncate(start_len);
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "serialized entity record length exceeds u32",
        ));
    }
    Ok(refs)
}

/// Batch counterpart to [`serialize_paged_entity_record`] that reuses a single
/// [`reddb_file::native_value::StorageValueWriter`] and the thread-local encode
/// scratch buffer across all entities in the slice (eliminating per-row
/// 512-byte stack zeroing and per-row TLS borrow overhead on bulk inserts).
pub fn serialize_paged_entity_records_batch(
    entities: &[UnifiedEntity],
    version: u32,
) -> Vec<Vec<u8>> {
    use reddb_file::native_value::StorageValueWriter;
    let mut out = Vec::with_capacity(entities.len());
    if entities.is_empty() {
        return out;
    }
    let mut writer = StorageValueWriter::default();
    with_encode_scratch(|body| {
        for entity in entities {
            body.clear();
            writer.reset();
            super::entity_codec::write_entity_paged(body, entity, version, &mut writer);
            out.push(reddb_file::native_store::encode_native_record_with_names(
                body,
                None,
                writer.names(),
            ));
        }
    });
    out
}

pub type DenseCheckpointRows =
    Box<dyn Fn(&UnifiedEntity) -> Option<ReplicaCompression> + Send + Sync>;

/// Select the native value writer without changing entity or metadata framing.
pub fn serialize_paged_entity_record_with_compression(
    entity: &UnifiedEntity,
    metadata: Option<&Metadata>,
    version: u32,
    compression: Option<ReplicaCompression>,
) -> Vec<u8> {
    use reddb_file::native_value::StorageValueWriter;
    let mut writer = compression
        .map(StorageValueWriter::for_replica)
        .unwrap_or_default();
    with_encode_scratch(|body| {
        super::entity_codec::write_entity_paged(body, entity, version, &mut writer);
        let metadata = metadata
            .filter(|m| !m.is_empty())
            .map(|m| serialize_metadata(Some(m)));
        reddb_file::native_store::encode_native_record_with_names(
            body,
            metadata.as_deref(),
            writer.names(),
        )
    })
}

/// Decode the existing framed record, retaining the pre-V7 entity-only fallback.
pub fn deserialize_entity_record(
    data: &[u8],
    version: u32,
) -> Result<(UnifiedEntity, Option<Metadata>), String> {
    let Some(frame) = reddb_file::decode_native_entity_record_frame(data).map_err(invalid)? else {
        return read_entity(data, version).map(|entity| (entity, None));
    };
    if sealed_series::is_sealed(&frame) {
        let block = sealed_series::decompress(
            frame,
            &mut reddb_file::native_value::DecodeBudget::new(usize::MAX),
        )
        .map_err(invalid)?;
        let selected = sealed_series::select_record(&block, sealed_series::record_selector(&frame))
            .map_err(invalid)?;
        return deserialize_entity_frame(selected, version);
    }
    deserialize_entity_frame(frame, version)
}

pub(super) fn deserialize_entity_frame(
    frame: reddb_file::NativeEntityRecordFrame<'_>,
    version: u32,
) -> Result<(UnifiedEntity, Option<Metadata>), String> {
    let entity = super::entity_codec::read_entity_from_reader(
        &mut reddb_file::native_value::NativeReader::new(frame.entity, &mut 0)
            .with_reference_names(frame.reference_names),
        version,
    )
    .map_err(invalid)?;
    let metadata = if frame.metadata.is_empty() {
        None
    } else {
        let metadata = deserialize_metadata(frame.metadata)?;
        (!metadata.is_empty()).then_some(metadata)
    };
    Ok((entity, metadata))
}

#[cfg(feature = "full")]
pub(super) fn deserialize_entity_record_with_context(
    data: &[u8],
    version: u32,
    ctx: &mut super::entity_codec::SnapshotRowDecodeContext,
) -> Result<(UnifiedEntity, Option<Metadata>), String> {
    let Some(frame) = reddb_file::decode_native_entity_record_frame(data).map_err(invalid)? else {
        let entity = super::entity_codec::read_entity_from_reader_with_context(
            &mut reddb_file::native_value::NativeReader::new(data, &mut 0),
            version,
            ctx,
        )
        .map_err(invalid)?;
        return Ok((entity, None));
    };
    if sealed_series::is_sealed(&frame) {
        let block = sealed_series::decompress(
            frame,
            &mut reddb_file::native_value::DecodeBudget::new(usize::MAX),
        )
        .map_err(invalid)?;
        let selected = sealed_series::select_record(&block, sealed_series::record_selector(&frame))
            .map_err(invalid)?;
        return deserialize_entity_frame_with_context(selected, version, ctx);
    }
    deserialize_entity_frame_with_context(frame, version, ctx)
}

#[cfg(feature = "full")]
pub(super) fn deserialize_entity_frame_with_context(
    frame: reddb_file::NativeEntityRecordFrame<'_>,
    version: u32,
    ctx: &mut super::entity_codec::SnapshotRowDecodeContext,
) -> Result<(UnifiedEntity, Option<Metadata>), String> {
    let entity = super::entity_codec::read_entity_from_reader_with_context(
        &mut reddb_file::native_value::NativeReader::new(frame.entity, &mut 0)
            .with_reference_names(frame.reference_names),
        version,
        ctx,
    )
    .map_err(invalid)?;
    let metadata = if frame.metadata.is_empty() {
        None
    } else {
        let metadata = deserialize_metadata(frame.metadata)?;
        (!metadata.is_empty()).then_some(metadata)
    };
    Ok((entity, metadata))
}

pub fn serialize_metadata(metadata: Option<&Metadata>) -> Vec<u8> {
    let Some(metadata) = metadata else {
        return Vec::new();
    };
    if metadata.is_empty() {
        return Vec::new();
    }

    let mut entries: Vec<_> = metadata.iter().collect();
    entries.sort_by_key(|(a, _)| *a);

    let mut buf = Vec::new();
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for (key, value) in entries {
        write_string(&mut buf, key);
        write_metadata_value(&mut buf, value);
    }
    buf
}

pub fn deserialize_metadata(data: &[u8]) -> Result<Metadata, String> {
    let mut pos = 0usize;
    let count = read_count(data, &mut pos, 5)?;
    let mut metadata = Metadata::new();
    for _ in 0..count {
        let key = read_string(data, &mut pos)?;
        let value = read_metadata_value(data, &mut pos, 0)?;
        metadata.set(key, value);
    }
    Ok(metadata)
}

fn write_string(buf: &mut Vec<u8>, value: &str) {
    reddb_file::encode_native_len_prefixed_str(buf, value);
}

fn write_collection_name(buf: &mut Vec<u8>, value: &str) {
    write_string(
        buf,
        super::system_collection_names::canonical_or_self(value),
    );
}

fn write_bytes(buf: &mut Vec<u8>, value: &[u8]) {
    reddb_file::encode_native_len_prefixed_bytes(buf, value);
}

fn write_ref_target(buf: &mut Vec<u8>, target: &super::metadata::RefTarget) {
    use super::metadata::RefTarget;

    match target {
        RefTarget::TableRow { table, row_id } => {
            buf.push(0);
            write_collection_name(buf, table);
            buf.extend_from_slice(&row_id.to_le_bytes());
        }
        RefTarget::Node {
            collection,
            node_id,
        } => {
            buf.push(1);
            write_collection_name(buf, collection);
            buf.extend_from_slice(&node_id.raw().to_le_bytes());
        }
        RefTarget::Edge {
            collection,
            edge_id,
        } => {
            buf.push(2);
            write_collection_name(buf, collection);
            buf.extend_from_slice(&edge_id.raw().to_le_bytes());
        }
        RefTarget::Vector {
            collection,
            vector_id,
        } => {
            buf.push(3);
            write_collection_name(buf, collection);
            buf.extend_from_slice(&vector_id.raw().to_le_bytes());
        }
        RefTarget::Entity {
            collection,
            entity_id,
        } => {
            buf.push(4);
            write_collection_name(buf, collection);
            buf.extend_from_slice(&entity_id.raw().to_le_bytes());
        }
    }
}

fn write_metadata_value(buf: &mut Vec<u8>, value: &MetadataValue) {
    match value {
        MetadataValue::Null => buf.push(0),
        MetadataValue::Bool(v) => {
            buf.push(1);
            buf.push(u8::from(*v));
        }
        MetadataValue::Int(v) => {
            buf.push(2);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        MetadataValue::Float(v) => {
            buf.push(3);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        MetadataValue::String(v) => {
            buf.push(4);
            write_string(buf, v);
        }
        MetadataValue::Bytes(v) => {
            buf.push(5);
            write_bytes(buf, v);
        }
        MetadataValue::Array(values) => {
            buf.push(6);
            buf.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for value in values {
                write_metadata_value(buf, value);
            }
        }
        MetadataValue::Object(values) => {
            buf.push(7);
            let mut entries: Vec<_> = values.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for (key, value) in entries {
                write_string(buf, key);
                write_metadata_value(buf, value);
            }
        }
        MetadataValue::Timestamp(v) => {
            buf.push(8);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        MetadataValue::Geo { lat, lon } => {
            buf.push(9);
            buf.extend_from_slice(&lat.to_le_bytes());
            buf.extend_from_slice(&lon.to_le_bytes());
        }
        MetadataValue::Reference(target) => {
            buf.push(10);
            write_ref_target(buf, target);
        }
        MetadataValue::References(targets) => {
            buf.push(11);
            buf.extend_from_slice(&(targets.len() as u32).to_le_bytes());
            for target in targets {
                write_ref_target(buf, target);
            }
        }
    }
}

fn read_exact_slice<'a>(data: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], String> {
    if *pos > data.len() || len > data.len() - *pos {
        return Err(invalid("truncated metadata payload".to_string()));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

fn read_u32(data: &[u8], pos: &mut usize) -> Result<u32, String> {
    let bytes = read_exact_slice(data, pos, 4)?;
    let mut raw = [0u8; 4];
    raw.copy_from_slice(bytes);
    Ok(u32::from_le_bytes(raw))
}

fn read_u64(data: &[u8], pos: &mut usize) -> Result<u64, String> {
    let bytes = read_exact_slice(data, pos, 8)?;
    let mut raw = [0u8; 8];
    raw.copy_from_slice(bytes);
    Ok(u64::from_le_bytes(raw))
}

fn read_i64(data: &[u8], pos: &mut usize) -> Result<i64, String> {
    let bytes = read_exact_slice(data, pos, 8)?;
    let mut raw = [0u8; 8];
    raw.copy_from_slice(bytes);
    Ok(i64::from_le_bytes(raw))
}

fn read_f64(data: &[u8], pos: &mut usize) -> Result<f64, String> {
    let bytes = read_exact_slice(data, pos, 8)?;
    let mut raw = [0u8; 8];
    raw.copy_from_slice(bytes);
    Ok(f64::from_le_bytes(raw))
}

fn read_u8(data: &[u8], pos: &mut usize) -> Result<u8, String> {
    let bytes = read_exact_slice(data, pos, 1)?;
    Ok(bytes[0])
}

fn read_string(data: &[u8], pos: &mut usize) -> Result<String, String> {
    reddb_file::decode_native_len_prefixed_string(data, pos).map_err(|err| invalid(err.to_string()))
}

fn read_bytes(data: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
    reddb_file::decode_native_len_prefixed_bytes(data, pos)
        .map(|bytes| bytes.to_vec())
        .map_err(|err| invalid(err.to_string()))
}

fn read_ref_target(data: &[u8], pos: &mut usize) -> Result<super::metadata::RefTarget, String> {
    use super::metadata::RefTarget;

    match read_u8(data, pos)? {
        0 => Ok(RefTarget::TableRow {
            table: super::system_collection_names::canonical_owned(read_string(data, pos)?),
            row_id: read_u64(data, pos)?,
        }),
        1 => Ok(RefTarget::Node {
            collection: super::system_collection_names::canonical_owned(read_string(data, pos)?),
            node_id: EntityId::new(read_u64(data, pos)?),
        }),
        2 => Ok(RefTarget::Edge {
            collection: super::system_collection_names::canonical_owned(read_string(data, pos)?),
            edge_id: EntityId::new(read_u64(data, pos)?),
        }),
        3 => Ok(RefTarget::Vector {
            collection: super::system_collection_names::canonical_owned(read_string(data, pos)?),
            vector_id: EntityId::new(read_u64(data, pos)?),
        }),
        4 => Ok(RefTarget::Entity {
            collection: super::system_collection_names::canonical_owned(read_string(data, pos)?),
            entity_id: EntityId::new(read_u64(data, pos)?),
        }),
        tag => Err(invalid(format!("unknown metadata ref target tag {tag}"))),
    }
}

fn read_metadata_value(data: &[u8], pos: &mut usize, depth: u32) -> Result<MetadataValue, String> {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return Err(invalid("metadata nesting exceeds the maximum depth"));
    }
    match read_u8(data, pos)? {
        0 => Ok(MetadataValue::Null),
        1 => Ok(MetadataValue::Bool(read_u8(data, pos)? != 0)),
        2 => Ok(MetadataValue::Int(read_i64(data, pos)?)),
        3 => Ok(MetadataValue::Float(read_f64(data, pos)?)),
        4 => Ok(MetadataValue::String(read_string(data, pos)?)),
        5 => Ok(MetadataValue::Bytes(read_bytes(data, pos)?)),
        6 => {
            let count = read_count(data, pos, 1)?;
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                values.push(read_metadata_value(data, pos, depth + 1)?);
            }
            Ok(MetadataValue::Array(values))
        }
        7 => {
            let count = read_count(data, pos, 5)?;
            let mut values = std::collections::HashMap::with_capacity(count);
            for _ in 0..count {
                let key = read_string(data, pos)?;
                let value = read_metadata_value(data, pos, depth + 1)?;
                values.insert(key, value);
            }
            Ok(MetadataValue::Object(values))
        }
        8 => Ok(MetadataValue::Timestamp(read_u64(data, pos)?)),
        9 => Ok(MetadataValue::Geo {
            lat: read_f64(data, pos)?,
            lon: read_f64(data, pos)?,
        }),
        10 => Ok(MetadataValue::Reference(read_ref_target(data, pos)?)),
        11 => {
            let count = read_count(data, pos, 13)?;
            let mut targets = Vec::with_capacity(count);
            for _ in 0..count {
                targets.push(read_ref_target(data, pos)?);
            }
            Ok(MetadataValue::References(targets))
        }
        tag => Err(invalid(format!("unknown metadata value tag {tag}"))),
    }
}

/// Admit native value expansion and metadata containers before allocation.
pub fn deserialize_entity_record_with_budget(
    data: &[u8],
    version: u32,
    budget: &mut reddb_file::native_value::DecodeBudget,
) -> Result<(UnifiedEntity, Option<Metadata>), super::error::StoreError> {
    deserialize_entity_record_with_sealed_cache(data, version, budget, None)
}

pub(super) fn deserialize_entity_record_with_sealed_cache(
    data: &[u8],
    version: u32,
    budget: &mut reddb_file::native_value::DecodeBudget,
    cache: Option<&mut SealedBlockCache>,
) -> Result<(UnifiedEntity, Option<Metadata>), super::error::StoreError> {
    use super::error::StoreError;
    let frame = reddb_file::decode_native_entity_record_frame(data).map_err(decode_error)?;
    let unpacked;
    let frame = if let Some(frame) = frame.filter(sealed_series::is_sealed) {
        let block = if let Some(cache) = cache {
            cache.decode(frame, budget)?
        } else {
            unpacked = sealed_series::decompress(frame, budget)?;
            &unpacked
        };
        Some(sealed_series::select_record(
            block,
            sealed_series::record_selector(&frame),
        )?)
    } else {
        frame
    };
    let (entity_bytes, metadata_bytes, names) = frame.map_or((data, &[][..], &[][..]), |f| {
        (f.entity, f.metadata, f.reference_names)
    });
    budget.elements::<UnifiedEntity>(1).map_err(decode_error)?;
    let entity = super::entity_codec::read_entity_from_reader(
        &mut reddb_file::native_value::NativeReader::with_budget(entity_bytes, &mut 0, budget)
            .with_reference_names(names),
        version,
    )
    .map_err(decode_error)?;
    let metadata = if metadata_bytes.is_empty() {
        None
    } else {
        self::budget::admit(metadata_bytes, budget).map_err(decode_error)?;
        Some(deserialize_metadata(metadata_bytes).map_err(StoreError::Serialization)?)
    };
    Ok((entity, metadata))
}

/// Zero-allocation projected decode for streaming backed `GROUP BY` scans
/// (`B-35c`), operating directly on a leaf-borrowed record payload without
/// materializing `RER2` bytes, `UnifiedEntity`, `HashMap`, or unused columns.
#[cfg(feature = "full")]
pub(super) fn project_borrowed_entity_record<'a>(
    payload: &'a super::collection_read::BorrowedRecordPayload<'a>,
    expected_id: EntityId,
    format_version: u32,
    limit_bytes: usize,
    spec: &super::entity_codec::GroupAggProjectionSpec<'_>,
    vocab_cache: &mut super::entity_codec::LeafVocabCache,
) -> Result<super::entity_codec::ProjectedRowOutcome<'a>, super::error::StoreError> {
    let encoded_len = payload.encoded_len();
    if encoded_len > limit_bytes {
        return Err(super::error::StoreError::ReadLimitExceeded {
            required_bytes: encoded_len,
            limit_bytes,
        });
    }
    let (entity_bytes, names) = match payload {
        super::collection_read::BorrowedRecordPayload::Framed(data) => {
            let frame =
                reddb_file::decode_native_entity_record_frame(data).map_err(decode_error)?;
            if let Some(frame) = frame {
                if sealed_series::is_sealed(&frame) {
                    return Ok(super::entity_codec::ProjectedRowOutcome::NeedFullDecode);
                }
                (frame.entity, frame.reference_names)
            } else {
                (*data, &[][..])
            }
        }
        super::collection_read::BorrowedRecordPayload::SharedVocab {
            names_with_len,
            body,
        } => {
            let frame =
                reddb_file::decode_native_entity_record_body_with_vocab(names_with_len, body)
                    .map_err(decode_error)?;
            if sealed_series::is_sealed(&frame) {
                return Ok(super::entity_codec::ProjectedRowOutcome::NeedFullDecode);
            }
            (frame.entity, frame.reference_names)
        }
    };
    super::entity_codec::project_table_row_for_group_agg(
        entity_bytes,
        names,
        expected_id,
        format_version,
        spec,
        vocab_cache,
    )
}

/// Zero-allocation borrowed V14 document envelope decode for streaming paged
/// `DOCUMENT` scans, filters, and aggregates (`B-42`).
#[cfg(feature = "full")]
pub(super) fn project_borrowed_document_record<'a>(
    payload: &'a super::collection_read::BorrowedRecordPayload<'a>,
    expected_id: EntityId,
    format_version: u32,
    limit_bytes: usize,
    vocab_cache: &mut super::entity_codec::DocLeafVocabCache,
) -> Result<super::entity_codec::BorrowedDocumentOutcome<'a>, super::error::StoreError> {
    let encoded_len = payload.encoded_len();
    if encoded_len > limit_bytes {
        return Err(super::error::StoreError::ReadLimitExceeded {
            required_bytes: encoded_len,
            limit_bytes,
        });
    }
    let (entity_bytes, names) = match payload {
        super::collection_read::BorrowedRecordPayload::Framed(data) => {
            let frame =
                reddb_file::decode_native_entity_record_frame(data).map_err(decode_error)?;
            if let Some(frame) = frame {
                if sealed_series::is_sealed(&frame) || !frame.metadata.is_empty() {
                    return Ok(super::entity_codec::BorrowedDocumentOutcome::NeedFullDecode);
                }
                (frame.entity, frame.reference_names)
            } else {
                (*data, &[][..])
            }
        }
        super::collection_read::BorrowedRecordPayload::SharedVocab {
            names_with_len,
            body,
        } => {
            let frame =
                reddb_file::decode_native_entity_record_body_with_vocab(names_with_len, body)
                    .map_err(decode_error)?;
            if sealed_series::is_sealed(&frame) || !frame.metadata.is_empty() {
                return Ok(super::entity_codec::BorrowedDocumentOutcome::NeedFullDecode);
            }
            (frame.entity, frame.reference_names)
        }
    };
    super::entity_codec::project_document_row_borrowed(
        entity_bytes,
        names,
        expected_id,
        format_version,
        vocab_cache,
    )
}

pub(super) fn decode_error(error: reddb_file::RdbFileError) -> super::error::StoreError {
    match error {
        reddb_file::RdbFileError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        } => super::error::StoreError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        },
        other => super::error::StoreError::Serialization(other.to_string()),
    }
}

#[cfg(test)]
mod m15_flat_bulk_tests {
    use super::*;
    use crate::storage::entity::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use reddb_types::Value;
    use std::sync::Arc;

    #[test]
    fn m15_flat_bulk_action_matches_per_row_store_wal_encoding() {
        let schema = Arc::new(vec![
            "id".to_string(),
            "tenant".to_string(),
            "balance".to_string(),
            "active".to_string(),
            "payload".to_string(),
        ]);
        let mut entities = Vec::new();
        for i in 1u64..=64 {
            let mut row = RowData::new(vec![
                Value::Integer(i as i64),
                Value::Text(format!("t-{:02}", i % 16).into()),
                Value::Integer((i * 17) as i64),
                if i % 5 == 0 {
                    Value::Null
                } else {
                    Value::Boolean(i % 2 == 0)
                },
                Value::Text("x".repeat((i as usize) * 3).into()),
            ]);
            row.schema = Some(Arc::clone(&schema));
            let mut entity = UnifiedEntity::new(
                EntityId::new(1000 + i),
                EntityKind::TableRow {
                    table: Arc::from("accounts"),
                    row_id: i,
                },
                EntityData::Row(row),
            );
            entity.set_xmin(42);
            entities.push(entity);
        }

        let format_version = reddb_file::native_store::STORE_VERSION_CURRENT;
        let per_row = serialize_paged_entity_records_batch(&entities, format_version);
        let expected = reddb_file::encode_store_wal_action_frame_ref(
            &reddb_file::StoreWalActionFrameRef::BulkUpsertEntityRecords {
                collection: "accounts",
                records: &per_row,
            },
        )
        .expect("reference store wal encode");

        let mut flat = Vec::new();
        let refs = append_paged_entity_records_bulk_action(
            &mut flat,
            "accounts",
            &entities,
            format_version,
        )
        .expect("flat bulk encode");

        assert_eq!(flat, expected, "flat bulk action bytes must match exactly");
        assert_eq!(refs.len(), entities.len());

        // Cross-check every offset, length, and plain-header flag against the file visitor.
        let mut visited = Vec::new();
        reddb_file::visit_store_wal_entity_records(&flat, |coll, offset, rec| {
            visited.push((
                coll.to_string(),
                offset,
                rec.len(),
                reddb_file::NativeEntityRecordFrame::has_plain_header(rec),
            ));
            Ok(())
        })
        .expect("visit flat action");
        assert_eq!(visited.len(), refs.len());
        for ((r, entity), (coll, off, len, plain)) in
            refs.iter().zip(entities.iter()).zip(visited.into_iter())
        {
            assert_eq!(coll, "accounts");
            assert_eq!(r.entity_id, entity.id);
            assert_eq!(r.offset, off);
            assert_eq!(r.length as usize, len);
            assert_eq!(r.plain_record, plain);
            assert!(r.changes_in_place);
        }
    }
}
