use super::entity::*;
use crate::catalog::CollectionContract;
use reddb_file::native_store::{
    write_native_varu32 as write_varu32, write_native_varu64 as write_varu64,
};
use reddb_file::{
    embedded::{RdbFileError, RdbFileResult},
    native_store::*,
    native_value::{write_native_value, write_native_value_uncompressed, NativeReader},
};
use std::collections::HashMap;

pub fn required_file_capabilities_for_contract(contract: &CollectionContract) -> u64 {
    let foreign_keys = if contract
        .table_def
        .iter()
        .flat_map(|t| &t.constraints)
        .any(|c| c.constraint_type.is_foreign_key())
    {
        reddb_file::file_format::FILE_CAPABILITY_FOREIGN_KEYS
    } else {
        0
    };
    contract
        .declared_columns
        .iter()
        .fold(foreign_keys, |required, column| {
            required
                | reddb_types::DataType::from_sql_name(&column.data_type).map_or(0, |data_type| {
                    reddb_file::native_value::required_file_capabilities_for_data_type(data_type)
                })
        })
}

fn persistent_name(name: &str) -> &str {
    super::system_collection_names::canonical_or_self(name)
}

pub fn required_file_capabilities(entity: &UnifiedEntity) -> u64 {
    fn values<'a>(values: impl Iterator<Item = &'a reddb_types::Value>) -> u64 {
        values.fold(0, |required, value| {
            required | reddb_file::native_value::required_file_capabilities(value)
        })
    }
    match &entity.data {
        EntityData::Row(row) => row.named.as_ref().map_or_else(
            || values(row.columns.iter()),
            |named| values(named.values()),
        ),
        EntityData::Node(node) => values(node.properties.values()),
        EntityData::Edge(edge) => values(edge.properties.values()),
        EntityData::TimeSeries(series) => values(series.fields.values()),
        EntityData::QueueMessage(message) => {
            reddb_file::native_value::required_file_capabilities(&message.payload)
        }
        EntityData::Vector(_) => 0,
    }
}

pub fn required_format_version(entity: &UnifiedEntity) -> u32 {
    match &entity.data {
        EntityData::TimeSeries(series) if !series.fields.is_empty() => STORE_VERSION_V12,
        _ => STORE_VERSION_V1,
    }
}

const COMPACT_NAME_VOCAB_BUDGET: usize = 127;
const V14_AUX_FLAG_BRANCH: u8 = 1 << 0;
const V14_AUX_FLAG_COMMIT_HLC: u8 = 1 << 1;
const V14_AUX_FLAG_DELETE_HLC: u8 = 1 << 2;
const V14_AUX_FLAGS_KNOWN: u8 =
    V14_AUX_FLAG_BRANCH | V14_AUX_FLAG_COMMIT_HLC | V14_AUX_FLAG_DELETE_HLC;

const _: () = assert!(V14_AUX_FLAG_BRANCH == 0x01);
const _: () = assert!(V14_AUX_FLAG_COMMIT_HLC == 0x02);
const _: () = assert!(V14_AUX_FLAG_DELETE_HLC == 0x04);
const _: () = assert!(V14_AUX_FLAGS_KNOWN == 0x07);

fn varu32_encoded_len(n: usize) -> usize {
    if n < 128 {
        1
    } else if n < 16_384 {
        2
    } else {
        3
    }
}

fn names_fit_compact_vocab<'a>(
    extra: Option<&str>,
    keys: impl Iterator<Item = &'a str>,
    budget: usize,
) -> bool {
    let mut total = extra.map_or(0, |s| varu32_encoded_len(s.len()) + s.len());
    let mut count = 0usize;
    for key in keys {
        count += 1;
        total = total.saturating_add(varu32_encoded_len(key.len()) + key.len());
        if total > budget {
            return false;
        }
    }
    count > 0 && total <= budget
}

pub fn write_entity_binary(buf: &mut Vec<u8>, entity: &UnifiedEntity, format_version: u32) {
    write_entity_impl(buf, entity, format_version, None, write_native_value)
}

pub fn write_entity_binary_uncompressed(
    buf: &mut Vec<u8>,
    entity: &UnifiedEntity,
    format_version: u32,
) {
    write_entity_impl(
        buf,
        entity,
        format_version,
        None,
        write_native_value_uncompressed,
    )
}

pub(super) fn write_entity_paged(
    buf: &mut Vec<u8>,
    entity: &UnifiedEntity,
    format_version: u32,
    writer: &mut reddb_file::native_value::StorageValueWriter,
) {
    write_entity_impl(buf, entity, format_version, Some(writer), |_, _| {
        unreachable!("paged path writes via StorageValueWriter")
    })
}

fn write_entity_impl(
    buf: &mut Vec<u8>,
    entity: &UnifiedEntity,
    format_version: u32,
    mut paged_writer: Option<&mut reddb_file::native_value::StorageValueWriter>,
    mut legacy_write_value: impl FnMut(&mut Vec<u8>, &reddb_types::Value),
) {
    macro_rules! write_val {
        ($out:expr, $val:expr) => {
            if let Some(writer) = paged_writer.as_deref_mut() {
                writer.write($out, $val);
            } else {
                legacy_write_value($out, $val);
            }
        };
    }
    let intern_table_row_names = paged_writer.is_some()
        && matches!(&entity.kind, EntityKind::TableRow { .. })
        && match &entity.data {
            EntityData::Row(row) => {
                let table = match &entity.kind {
                    EntityKind::TableRow { table, .. } => persistent_name(table),
                    _ => "",
                };
                if let Some(named) = &row.named {
                    names_fit_compact_vocab(
                        Some(table),
                        named.keys().map(String::as_str),
                        COMPACT_NAME_VOCAB_BUDGET,
                    )
                } else if let Some(schema) = &row.schema {
                    schema.len() == row.columns.len()
                        && names_fit_compact_vocab(
                            Some(table),
                            schema.iter().map(String::as_str),
                            COMPACT_NAME_VOCAB_BUDGET,
                        )
                } else {
                    false
                }
            }
            _ => false,
        };
    write_varu64(buf, entity.id.raw());
    match &entity.kind {
        EntityKind::TableRow { table, row_id } => {
            let table = persistent_name(table);
            if intern_table_row_names {
                if let Some(offset) = paged_writer
                    .as_deref_mut()
                    .and_then(|w| w.intern_name_bounded(table, COMPACT_NAME_VOCAB_BUDGET))
                {
                    buf.push(6);
                    write_varu32(buf, offset);
                    write_varu64(buf, *row_id);
                } else {
                    buf.push(0);
                    write_varu32(buf, table.len() as u32);
                    buf.extend_from_slice(table.as_bytes());
                    write_varu64(buf, *row_id);
                }
            } else {
                buf.push(0);
                write_varu32(buf, table.len() as u32);
                buf.extend_from_slice(table.as_bytes());
                write_varu64(buf, *row_id);
            }
        }
        EntityKind::GraphNode(ref node) => {
            buf.push(1);
            write_varu32(buf, node.label.len() as u32);
            buf.extend_from_slice(node.label.as_bytes());
            write_varu32(buf, node.node_type.len() as u32);
            buf.extend_from_slice(node.node_type.as_bytes());
        }
        EntityKind::GraphEdge(ref edge) => {
            buf.push(2);
            write_varu32(buf, edge.label.len() as u32);
            buf.extend_from_slice(edge.label.as_bytes());
            write_varu32(buf, edge.from_node.len() as u32);
            buf.extend_from_slice(edge.from_node.as_bytes());
            write_varu32(buf, edge.to_node.len() as u32);
            buf.extend_from_slice(edge.to_node.as_bytes());
            buf.extend_from_slice(&edge.weight.to_le_bytes());
        }
        EntityKind::Vector { collection } => {
            let collection = persistent_name(collection);
            buf.push(3);
            write_varu32(buf, collection.len() as u32);
            buf.extend_from_slice(collection.as_bytes());
        }
        EntityKind::TimeSeriesPoint(ref ts) => {
            let series = persistent_name(&ts.series);
            buf.push(4);
            write_varu32(buf, series.len() as u32);
            buf.extend_from_slice(series.as_bytes());
            write_varu32(buf, ts.metric.len() as u32);
            buf.extend_from_slice(ts.metric.as_bytes());
        }
        EntityKind::QueueMessage { queue, position } => {
            let queue = persistent_name(queue);
            buf.push(5);
            write_varu32(buf, queue.len() as u32);
            buf.extend_from_slice(queue.as_bytes());
            write_varu64(buf, *position);
        }
    }
    match &entity.data {
        EntityData::Row(row) => {
            if row.named.is_some()
                || row
                    .schema
                    .as_ref()
                    .is_some_and(|schema| schema.len() == row.columns.len())
            {
                if row.named.is_none() && row.columns.len() <= 16 {
                    let schema = row.schema.as_ref().expect("validated schema");
                    let len = row.columns.len();
                    let mut order = [0usize; 16];
                    for (slot, dst) in order[..len].iter_mut().enumerate() {
                        *dst = slot;
                    }
                    for i in 1..len {
                        let key_idx = order[i];
                        let key_name = schema[key_idx].as_str();
                        let mut j = i;
                        while j > 0 && schema[order[j - 1]].as_str() > key_name {
                            order[j] = order[j - 1];
                            j -= 1;
                        }
                        order[j] = key_idx;
                    }
                    let can_intern = paged_writer.as_deref().is_some_and(|w| {
                        let remaining = COMPACT_NAME_VOCAB_BUDGET.saturating_sub(w.names().len());
                        names_fit_compact_vocab(
                            None,
                            order[..len].iter().map(|&idx| schema[idx].as_str()),
                            remaining,
                        )
                    });
                    if can_intern {
                        let writer = paged_writer.as_deref_mut().expect("checked writer");
                        buf.push(7);
                        write_varu32(buf, len as u32);
                        for &idx in &order[..len] {
                            let offset = writer
                                .intern_name_bounded(
                                    schema[idx].as_str(),
                                    COMPACT_NAME_VOCAB_BUDGET,
                                )
                                .expect("pre-checked compact vocabulary budget");
                            write_varu32(buf, offset);
                            writer.write(buf, &row.columns[idx]);
                        }
                    } else {
                        buf.push(6);
                        write_varu32(buf, len as u32);
                        for &idx in &order[..len] {
                            let key = schema[idx].as_str();
                            write_varu32(buf, key.len() as u32);
                            buf.extend_from_slice(key.as_bytes());
                            write_val!(buf, &row.columns[idx]);
                        }
                    }
                } else {
                    let mut entries: Vec<_> = if let Some(named) = &row.named {
                        named
                            .iter()
                            .map(|(name, value)| (name.as_str(), value))
                            .collect()
                    } else {
                        row.schema
                            .as_ref()
                            .expect("validated schema")
                            .iter()
                            .map(String::as_str)
                            .zip(&row.columns)
                            .collect()
                    };
                    entries.sort_by(|a, b| a.0.cmp(b.0));
                    let can_intern = paged_writer.as_deref().is_some_and(|w| {
                        let remaining = COMPACT_NAME_VOCAB_BUDGET.saturating_sub(w.names().len());
                        names_fit_compact_vocab(None, entries.iter().map(|(k, _)| *k), remaining)
                    });
                    if can_intern {
                        let writer = paged_writer.as_deref_mut().expect("checked writer");
                        buf.push(7);
                        write_varu32(buf, entries.len() as u32);
                        for (key, value) in entries {
                            let offset = writer
                                .intern_name_bounded(key, COMPACT_NAME_VOCAB_BUDGET)
                                .expect("pre-checked compact vocabulary budget");
                            write_varu32(buf, offset);
                            writer.write(buf, value);
                        }
                    } else {
                        buf.push(6);
                        write_varu32(buf, entries.len() as u32);
                        for (key, value) in entries {
                            write_varu32(buf, key.len() as u32);
                            buf.extend_from_slice(key.as_bytes());
                            write_val!(buf, value);
                        }
                    }
                }
            } else {
                buf.push(0);
                write_varu32(buf, row.columns.len() as u32);
                for col in &row.columns {
                    write_val!(buf, col);
                }
            }
        }
        EntityData::Node(node) => {
            let mut entries: Vec<_> = node.properties.iter().collect();
            entries.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
            let can_intern = paged_writer.as_deref().is_some_and(|w| {
                let remaining = COMPACT_NAME_VOCAB_BUDGET.saturating_sub(w.names().len());
                names_fit_compact_vocab(None, entries.iter().map(|(k, _)| k.as_str()), remaining)
            });
            if can_intern {
                let writer = paged_writer.as_deref_mut().expect("checked writer");
                buf.push(8);
                write_varu32(buf, entries.len() as u32);
                for (key, value) in entries {
                    let offset = writer
                        .intern_name_bounded(key, COMPACT_NAME_VOCAB_BUDGET)
                        .expect("pre-checked compact vocabulary budget");
                    write_varu32(buf, offset);
                    writer.write(buf, value);
                }
            } else {
                buf.push(1);
                write_varu32(buf, entries.len() as u32);
                for (key, value) in entries {
                    write_varu32(buf, key.len() as u32);
                    buf.extend_from_slice(key.as_bytes());
                    write_val!(buf, value);
                }
            }
        }
        EntityData::Edge(edge) => {
            let mut entries: Vec<_> = edge.properties.iter().collect();
            entries.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
            let can_intern = paged_writer.as_deref().is_some_and(|w| {
                let remaining = COMPACT_NAME_VOCAB_BUDGET.saturating_sub(w.names().len());
                names_fit_compact_vocab(None, entries.iter().map(|(k, _)| k.as_str()), remaining)
            });
            if can_intern {
                let writer = paged_writer.as_deref_mut().expect("checked writer");
                buf.push(9);
                buf.extend_from_slice(&edge.weight.to_le_bytes());
                write_varu32(buf, entries.len() as u32);
                for (key, value) in entries {
                    let offset = writer
                        .intern_name_bounded(key, COMPACT_NAME_VOCAB_BUDGET)
                        .expect("pre-checked compact vocabulary budget");
                    write_varu32(buf, offset);
                    writer.write(buf, value);
                }
            } else {
                buf.push(2);
                buf.extend_from_slice(&edge.weight.to_le_bytes());
                write_varu32(buf, entries.len() as u32);
                for (key, value) in entries {
                    write_varu32(buf, key.len() as u32);
                    buf.extend_from_slice(key.as_bytes());
                    write_val!(buf, value);
                }
            }
        }
        EntityData::Vector(vec) => {
            buf.push(3);
            write_varu32(buf, vec.dense.len() as u32);
            for f in &vec.dense {
                buf.extend_from_slice(&f.to_le_bytes());
            }
            if format_version >= STORE_VERSION_V6 {
                buf.push(u8::from(vec.content.is_some()));
                if let Some(content) = &vec.content {
                    write_varu32(buf, content.len() as u32);
                    buf.extend_from_slice(content.as_bytes());
                }
            }
        }
        EntityData::TimeSeries(ts) => {
            buf.push(4);
            write_varu32(buf, ts.metric.len() as u32);
            buf.extend_from_slice(ts.metric.as_bytes());
            write_varu64(buf, ts.timestamp_ns);
            buf.extend_from_slice(&ts.value.to_le_bytes());
            if format_version >= STORE_VERSION_V11 {
                match ts.series_id {
                    Some(series_id) => {
                        write_varu32(buf, 1);
                        write_varu64(buf, series_id);
                    }
                    None => {
                        write_varu32(buf, 0);
                        write_varu32(buf, ts.tags.len() as u32);
                        let mut tag_entries: Vec<_> = ts.tags.iter().collect();
                        tag_entries.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
                        for (key, value) in tag_entries {
                            write_varu32(buf, key.len() as u32);
                            buf.extend_from_slice(key.as_bytes());
                            write_varu32(buf, value.len() as u32);
                            buf.extend_from_slice(value.as_bytes());
                        }
                    }
                }
            } else if format_version >= STORE_VERSION_V5 {
                write_varu32(buf, ts.tags.len() as u32);
                let mut tag_entries: Vec<_> = ts.tags.iter().collect();
                tag_entries.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
                for (key, value) in tag_entries {
                    write_varu32(buf, key.len() as u32);
                    buf.extend_from_slice(key.as_bytes());
                    write_varu32(buf, value.len() as u32);
                    buf.extend_from_slice(value.as_bytes());
                }
            }
            if format_version >= STORE_VERSION_V12 {
                write_varu32(buf, ts.fields.len() as u32);
                let mut field_entries: Vec<_> = ts.fields.iter().collect();
                field_entries.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
                for (key, value) in field_entries {
                    write_varu32(buf, key.len() as u32);
                    buf.extend_from_slice(key.as_bytes());
                    write_val!(buf, value);
                }
            }
        }
        EntityData::QueueMessage(msg) => {
            buf.push(5);
            write_val!(buf, &msg.payload);
            write_varu64(buf, msg.enqueued_at_ns);
            write_varu32(buf, msg.attempts);
        }
    }
    write_varu64(buf, entity.created_at);
    write_varu64(buf, entity.updated_at);
    write_varu32(buf, entity.embeddings().len() as u32);
    for emb in entity.embeddings() {
        write_varu32(buf, emb.name.len() as u32);
        buf.extend_from_slice(emb.name.as_bytes());
        write_varu32(buf, emb.vector.len() as u32);
        for f in &emb.vector {
            buf.extend_from_slice(&f.to_le_bytes());
        }
        write_varu32(buf, emb.model.len() as u32);
        buf.extend_from_slice(emb.model.as_bytes());
    }
    write_varu32(buf, entity.cross_refs().len() as u32);
    for cross_ref in entity.cross_refs() {
        write_varu64(buf, cross_ref.source.raw());
        write_varu64(buf, cross_ref.target.raw());
        buf.push(cross_ref.ref_type.to_byte());
        if format_version >= STORE_VERSION_V2 {
            let target_collection = persistent_name(&cross_ref.target_collection);
            write_varu32(buf, target_collection.len() as u32);
            buf.extend_from_slice(target_collection.as_bytes());
            buf.extend_from_slice(&cross_ref.weight.to_le_bytes());
            write_varu64(buf, cross_ref.created_at);
        }
    }
    write_varu64(buf, entity.sequence_id);
    if format_version >= STORE_VERSION_V4 {
        if let EntityData::QueueMessage(message) = &entity.data {
            buf.push(u8::from(message.priority.is_some()));
            if let Some(priority) = message.priority {
                buf.extend_from_slice(&priority.to_le_bytes());
            }
            write_varu32(buf, message.max_attempts);
            buf.push(u8::from(message.acked));
        }
    }
    if format_version >= STORE_VERSION_V8 {
        buf.push(u8::from(entity.has_explicit_logical_id()));
        if entity.has_explicit_logical_id() {
            write_varu64(buf, entity.logical_id().raw());
        }
    }
    if format_version >= STORE_VERSION_V9 {
        write_varu64(buf, entity.xmin);
        write_varu64(buf, entity.xmax);
    }
    if format_version >= STORE_VERSION_V14 {
        let mut aux_flags = 0u8;
        if entity.branch_version().is_some() {
            aux_flags |= V14_AUX_FLAG_BRANCH;
        }
        if entity.commit_hlc().is_some() {
            aux_flags |= V14_AUX_FLAG_COMMIT_HLC;
        }
        if entity.delete_hlc().is_some() {
            aux_flags |= V14_AUX_FLAG_DELETE_HLC;
        }
        buf.push(aux_flags);
        if let Some(branch) = entity.branch_version() {
            write_varu64(buf, branch.origin);
            write_varu32(buf, branch.deletions.len() as u32);
            for &(epoch, xid) in &branch.deletions {
                write_varu64(buf, epoch);
                write_varu64(buf, xid);
            }
        }
        if let Some(commit_hlc) = entity.commit_hlc() {
            buf.extend_from_slice(&commit_hlc.to_be_bytes());
        }
        if let Some(delete_hlc) = entity.delete_hlc() {
            buf.extend_from_slice(&delete_hlc.to_be_bytes());
        }
    }
}

pub fn read_entity_binary(
    bytes: &[u8],
    position: &mut usize,
    format_version: u32,
) -> RdbFileResult<UnifiedEntity> {
    read_entity_from_reader(&mut NativeReader::new(bytes, position), format_version)
}

#[cfg(feature = "full")]
pub fn table_row_batch_decoder(
    table: &str,
    schema: std::sync::Arc<Vec<String>>,
    format_version: u32,
) -> impl FnMut(&[u8]) -> RdbFileResult<UnifiedEntity> {
    let mut dec = table_row_batch_decoder_with_xmin_offset(table, schema, format_version);
    move |bytes| dec(bytes).map(|(entity, _)| entity)
}

#[cfg(feature = "full")]
pub fn table_row_batch_decoder_with_xmin_offset(
    table: &str,
    schema: std::sync::Arc<Vec<String>>,
    format_version: u32,
) -> impl FnMut(&[u8]) -> RdbFileResult<(UnifiedEntity, Option<usize>)> {
    let mut context = SnapshotRowDecodeContext::default();
    context.reset_collection(table, Some(std::sync::Arc::clone(&schema)));
    move |bytes| {
        let mut position = 0;
        let mut reader = NativeReader::new(bytes, &mut position);
        if schema.len() > 64 {
            let (mut entity, xmin_offset) =
                read_entity_from_reader_inner(&mut reader, format_version, None)?;
            if let EntityData::Row(row) = &mut entity.data {
                row.compact_with_schema(&schema);
            }
            let usable = xmin_offset.filter(|_| {
                reader.remaining() == 0
                    && entity.xmax == 0
                    && entity.branch_version().is_none()
                    && entity.commit_hlc().is_none()
                    && entity.embeddings().is_empty()
                    && entity.cross_refs().is_empty()
            });
            return Ok((entity, usable));
        }
        let (entity, xmin_offset) =
            read_entity_from_reader_inner(&mut reader, format_version, Some(&mut context))?;
        let usable = xmin_offset.filter(|_| {
            reader.remaining() == 0
                && entity.xmax == 0
                && entity.branch_version().is_none()
                && entity.commit_hlc().is_none()
                && entity.embeddings().is_empty()
                && entity.cross_refs().is_empty()
        });
        Ok((entity, usable))
    }
}

pub fn read_entity_binary_with_budget(
    bytes: &[u8],
    position: &mut usize,
    format_version: u32,
    budget: &mut reddb_file::native_value::DecodeBudget,
) -> RdbFileResult<UnifiedEntity> {
    budget.elements::<UnifiedEntity>(1)?;
    read_entity_from_reader(
        &mut NativeReader::with_budget(bytes, position, budget),
        format_version,
    )
}

#[cfg(feature = "full")]
const MAX_SNAPSHOT_DECODE_SCHEMAS: usize = 16;

#[cfg(feature = "full")]
struct CachedInternedRowSchema {
    ref_names_ptr: *const u8,
    ref_names_len: usize,
    wire_offsets: Vec<u32>,
    dst_slots: Vec<usize>,
    schema: std::sync::Arc<Vec<String>>,
}

#[cfg(feature = "full")]
#[derive(Default)]
pub(super) struct SnapshotRowDecodeContext {
    preserve_named_rows: bool,
    cached_table: Option<(String, std::sync::Arc<str>)>,
    declared_schema: Option<std::sync::Arc<Vec<String>>>,
    cached_interned_schemas: Vec<CachedInternedRowSchema>,
    fallback_named_schemas: Vec<std::sync::Arc<Vec<String>>>,
}

#[cfg(not(feature = "full"))]
#[derive(Default)]
pub(super) struct SnapshotRowDecodeContext;

#[cfg(feature = "full")]
impl SnapshotRowDecodeContext {
    pub(super) fn reset_collection(
        &mut self,
        canonical_collection: &str,
        declared_schema: Option<std::sync::Arc<Vec<String>>>,
    ) {
        self.preserve_named_rows =
            canonical_collection.starts_with("red_") || canonical_collection.starts_with("red.");
        self.cached_table = Some((
            canonical_collection.to_owned(),
            std::sync::Arc::<str>::from(canonical_collection),
        ));
        self.declared_schema = declared_schema;
        self.cached_interned_schemas.clear();
        self.fallback_named_schemas.clear();
    }
    #[inline]
    fn table_name_arc(&mut self, canonical: &str) -> std::sync::Arc<str> {
        if let Some((ref cached_name, ref arc)) = self.cached_table {
            if cached_name == canonical {
                return std::sync::Arc::clone(arc);
            }
        }
        let arc: std::sync::Arc<str> = canonical.into();
        self.cached_table = Some((canonical.to_owned(), std::sync::Arc::clone(&arc)));
        arc
    }
    fn resolve_schema_and_dst_slots(
        &mut self,
        names: &[&str],
    ) -> Option<(std::sync::Arc<Vec<String>>, Vec<usize>)> {
        let count = names.len();
        if count == 0 {
            return None;
        }
        for i in 0..count {
            for j in (i + 1)..count {
                if names[i] == names[j] {
                    return None;
                }
            }
        }
        if let Some(ref declared) = self.declared_schema {
            if declared.len() == count {
                let mut dst_slots = Vec::with_capacity(count);
                let mut matched = true;
                for &name in names {
                    if let Some(slot) = declared.iter().position(|col| col == name) {
                        dst_slots.push(slot);
                    } else {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    return Some((std::sync::Arc::clone(declared), dst_slots));
                }
            }
        }
        for existing in &self.fallback_named_schemas {
            if existing.len() != count {
                continue;
            }
            let mut dst_slots = Vec::with_capacity(count);
            let mut matched = true;
            for &name in names {
                if let Some(slot) = existing.iter().position(|col| col == name) {
                    dst_slots.push(slot);
                } else {
                    matched = false;
                    break;
                }
            }
            if matched {
                return Some((std::sync::Arc::clone(existing), dst_slots));
            }
        }
        if self.fallback_named_schemas.len() >= MAX_SNAPSHOT_DECODE_SCHEMAS {
            return None;
        }
        let mut sorted: Vec<String> = names.iter().map(|&s| s.to_owned()).collect();
        sorted.sort_unstable();
        let mut dst_slots = Vec::with_capacity(count);
        for &name in names {
            let slot = sorted
                .binary_search_by(|candidate| candidate.as_str().cmp(name))
                .ok()?;
            dst_slots.push(slot);
        }
        let schema = std::sync::Arc::new(sorted);
        self.fallback_named_schemas
            .push(std::sync::Arc::clone(&schema));
        Some((schema, dst_slots))
    }
    fn compact_fallback_named_row(
        &mut self,
        mut props: HashMap<String, reddb_types::Value>,
    ) -> RowData {
        if self.preserve_named_rows || props.is_empty() {
            return RowData {
                named: Some(Box::new(props)),
                ..Default::default()
            };
        }
        let count = props.len();
        let target_schema = self
            .declared_schema
            .as_ref()
            .filter(|s| s.len() == count && s.iter().all(|col| props.contains_key(col)))
            .cloned()
            .or_else(|| {
                self.fallback_named_schemas
                    .iter()
                    .find(|s| s.len() == count && s.iter().all(|col| props.contains_key(col)))
                    .cloned()
            })
            .or_else(|| {
                if self.fallback_named_schemas.len() >= MAX_SNAPSHOT_DECODE_SCHEMAS {
                    return None;
                }
                let mut names: Vec<String> = props.keys().cloned().collect();
                names.sort_unstable();
                let schema = std::sync::Arc::new(names);
                self.fallback_named_schemas
                    .push(std::sync::Arc::clone(&schema));
                Some(schema)
            });
        if let Some(schema) = target_schema {
            let mut columns = Vec::with_capacity(count);
            for col in schema.iter() {
                if let Some(value) = props.remove(col) {
                    columns.push(value);
                } else {
                    return RowData {
                        named: Some(Box::new(props)),
                        ..Default::default()
                    };
                }
            }
            return RowData {
                columns,
                named: None,
                schema: Some(schema),
            };
        }
        RowData {
            named: Some(Box::new(props)),
            ..Default::default()
        }
    }
}

#[cfg(feature = "full")]
#[inline]
fn reference_name_at(ref_names: &[u8], offset: u32) -> RdbFileResult<&str> {
    let mut at = offset as usize;
    let bytes = NativeReader::new(ref_names, &mut at).bytes()?;
    std::str::from_utf8(bytes).map_err(invalid)
}

#[cfg(feature = "full")]
fn read_interned_row_data_with_context(
    reader: &mut NativeReader<'_, '_>,
    ctx: &mut SnapshotRowDecodeContext,
) -> RdbFileResult<RowData> {
    if ctx.preserve_named_rows {
        return Ok(RowData {
            named: Some(Box::new(read_interned_properties(reader)?)),
            ..Default::default()
        });
    }
    let count = reader.count(2)?;
    if count == 0 {
        return Ok(RowData {
            named: Some(Box::new(HashMap::new())),
            ..Default::default()
        });
    }
    let ref_names = reader.reference_names();
    let ref_ptr = ref_names.as_ptr();
    let ref_len = ref_names.len();
    if let Some(cached_idx) = ctx.cached_interned_schemas.iter().position(|entry| {
        entry.ref_names_ptr == ref_ptr
            && entry.ref_names_len == ref_len
            && entry.wire_offsets.len() == count
    }) {
        let mut columns = vec![reddb_types::Value::Null; count];
        for i in 0..count {
            let offset = reader.variable_u32()?;
            let cached = &ctx.cached_interned_schemas[cached_idx];
            if offset == cached.wire_offsets[i] {
                columns[cached.dst_slots[i]] = reader.value()?;
            } else {
                let mut props = HashMap::with_capacity(count);
                for prev in 0..i {
                    let dst = cached.dst_slots[prev];
                    let name = cached.schema[dst].clone();
                    let val = std::mem::replace(&mut columns[dst], reddb_types::Value::Null);
                    props.insert(name, val);
                }
                let cur_name = reference_name_at(ref_names, offset)?.to_owned();
                let cur_val = reader.value()?;
                props.insert(cur_name, cur_val);
                for _ in (i + 1)..count {
                    let key = reader.reference_name()?.to_owned();
                    let val = reader.value()?;
                    props.insert(key, val);
                }
                return Ok(ctx.compact_fallback_named_row(props));
            }
        }
        let schema = std::sync::Arc::clone(&ctx.cached_interned_schemas[cached_idx].schema);
        return Ok(RowData {
            columns,
            named: None,
            schema: Some(schema),
        });
    }
    let mut offsets = Vec::with_capacity(count);
    let mut names = Vec::with_capacity(count);
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let offset = reader.variable_u32()?;
        let name = reference_name_at(ref_names, offset)?;
        let value = reader.value()?;
        offsets.push(offset);
        names.push(name);
        values.push(value);
    }
    if let Some((schema, dst_slots)) = ctx.resolve_schema_and_dst_slots(&names) {
        let mut columns = vec![reddb_types::Value::Null; count];
        for (i, value) in values.into_iter().enumerate() {
            columns[dst_slots[i]] = value;
        }
        if ctx.cached_interned_schemas.len() < MAX_SNAPSHOT_DECODE_SCHEMAS {
            ctx.cached_interned_schemas.push(CachedInternedRowSchema {
                ref_names_ptr: ref_ptr,
                ref_names_len: ref_len,
                wire_offsets: offsets,
                dst_slots,
                schema: std::sync::Arc::clone(&schema),
            });
        }
        return Ok(RowData {
            columns,
            named: None,
            schema: Some(schema),
        });
    }
    let mut props = HashMap::with_capacity(count);
    for (name, value) in names.into_iter().zip(values) {
        props.insert(name.to_owned(), value);
    }
    Ok(RowData {
        named: Some(Box::new(props)),
        ..Default::default()
    })
}

#[cfg(feature = "full")]
fn read_named_row_data_with_context(
    reader: &mut NativeReader<'_, '_>,
    ctx: &mut SnapshotRowDecodeContext,
) -> RdbFileResult<RowData> {
    if ctx.preserve_named_rows {
        return Ok(RowData {
            named: Some(Box::new(read_properties(reader)?)),
            ..Default::default()
        });
    }
    let count = reader.count(2)?;
    if count == 0 {
        return Ok(RowData {
            named: Some(Box::new(HashMap::new())),
            ..Default::default()
        });
    }
    if let Some(declared) = ctx.declared_schema.as_ref().filter(|s| s.len() == count) {
        let mut columns = vec![reddb_types::Value::Null; count];
        let mut filled = vec![false; count];
        let mut mismatch = None;
        for i in 0..count {
            let raw = reader.bytes()?;
            let name = std::str::from_utf8(raw).map_err(invalid)?;
            let value = reader.value()?;
            if let Some(slot) = declared.iter().position(|col| col == name) {
                if !filled[slot] {
                    filled[slot] = true;
                    columns[slot] = value;
                    continue;
                }
            }
            mismatch = Some((i, name.to_owned(), value));
            break;
        }
        if let Some((i, cur_name, cur_val)) = mismatch {
            let mut props = HashMap::with_capacity(count);
            for (slot, was_filled) in filled.into_iter().enumerate() {
                if was_filled {
                    let val = std::mem::replace(&mut columns[slot], reddb_types::Value::Null);
                    props.insert(declared[slot].clone(), val);
                }
            }
            props.insert(cur_name, cur_val);
            for _ in (i + 1)..count {
                props.insert(reader.string()?, reader.value()?);
            }
            return Ok(ctx.compact_fallback_named_row(props));
        }
        return Ok(RowData {
            columns,
            named: None,
            schema: Some(std::sync::Arc::clone(declared)),
        });
    }
    let props = read_property_entries(reader, count)?;
    Ok(ctx.compact_fallback_named_row(props))
}

pub(super) fn read_entity_from_reader(
    reader: &mut NativeReader<'_, '_>,
    format_version: u32,
) -> RdbFileResult<UnifiedEntity> {
    read_entity_from_reader_inner(reader, format_version, None).map(|(entity, _)| entity)
}

#[cfg(feature = "full")]
pub(super) fn read_entity_from_reader_with_context(
    reader: &mut NativeReader<'_, '_>,
    format_version: u32,
    ctx: &mut SnapshotRowDecodeContext,
) -> RdbFileResult<UnifiedEntity> {
    read_entity_from_reader_inner(reader, format_version, Some(ctx)).map(|(entity, _)| entity)
}

fn read_entity_from_reader_inner(
    reader: &mut NativeReader<'_, '_>,
    format_version: u32,
    mut snapshot_ctx: Option<&mut SnapshotRowDecodeContext>,
) -> RdbFileResult<(UnifiedEntity, Option<usize>)> {
    let total_len = reader.remaining();
    let id = EntityId::new(reader.variable_u64()?);
    let kind = match reader.byte()? {
        0 => {
            let bytes = reader.bytes()?;
            reader.reserve_bytes(bytes.len())?;
            let name = std::str::from_utf8(bytes).map_err(invalid)?;
            let table = super::system_collection_names::canonical_or_self(name);
            reader.reserve_bytes(table.len().saturating_add(2 * std::mem::size_of::<usize>()))?;
            #[cfg(feature = "full")]
            let table_arc = if let Some(ctx) = snapshot_ctx.as_deref_mut() {
                ctx.table_name_arc(table)
            } else {
                table.into()
            };
            #[cfg(not(feature = "full"))]
            let table_arc: std::sync::Arc<str> = table.into();
            EntityKind::TableRow {
                table: table_arc,
                row_id: reader.variable_u64()?,
            }
        }
        1 => {
            reader.reserve_elements::<GraphNodeKind>(1)?;
            EntityKind::GraphNode(Box::new(GraphNodeKind {
                label: reader.string()?,
                node_type: reader.string()?,
            }))
        }
        2 => {
            reader.reserve_elements::<GraphEdgeKind>(1)?;
            EntityKind::GraphEdge(Box::new(GraphEdgeKind {
                label: reader.string()?,
                from_node: reader.string()?,
                to_node: reader.string()?,
                weight: u32::from_le_bytes(reader.fixed()?),
            }))
        }
        3 => EntityKind::Vector {
            collection: super::system_collection_names::canonical_owned(reader.string()?),
        },
        4 => {
            reader.reserve_elements::<TimeSeriesPointKind>(1)?;
            EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
                series: super::system_collection_names::canonical_owned(reader.string()?),
                metric: reader.string()?,
            }))
        }
        5 => EntityKind::QueueMessage {
            queue: super::system_collection_names::canonical_owned(reader.string()?),
            position: reader.variable_u64()?,
        },
        6 => {
            let name = reader.reference_name()?;
            let table = super::system_collection_names::canonical_or_self(name);
            reader.reserve_bytes(table.len().saturating_add(2 * std::mem::size_of::<usize>()))?;
            #[cfg(feature = "full")]
            let table_arc = if let Some(ctx) = snapshot_ctx.as_deref_mut() {
                ctx.table_name_arc(table)
            } else {
                table.into()
            };
            #[cfg(not(feature = "full"))]
            let table_arc: std::sync::Arc<str> = table.into();
            EntityKind::TableRow {
                table: table_arc,
                row_id: reader.variable_u64()?,
            }
        }
        tag => return Err(invalid(format!("Unknown EntityKind type: {tag}"))),
    };
    let mut data = match reader.byte()? {
        0 => {
            let count = reader.count(1)?;
            reader.reserve_elements::<reddb_types::Value>(count)?;
            let mut columns = Vec::with_capacity(count);
            for _ in 0..count {
                columns.push(reader.value()?);
            }
            EntityData::Row(RowData::new(columns))
        }
        1 => EntityData::Node(Box::new(NodeData::with_properties(read_properties(
            reader,
        )?))),
        2 => {
            let mut edge = EdgeData::new(f32::from_le_bytes(reader.fixed()?));
            edge.properties = read_properties(reader)?;
            EntityData::Edge(Box::new(edge))
        }
        3 => {
            let mut vector = VectorData::new(reader.f32_vector()?);
            if format_version >= STORE_VERSION_V6 && reader.byte()? != 0 {
                vector.content = Some(reader.string()?);
            }
            EntityData::Vector(Box::new(vector))
        }
        4 => {
            let metric = reader.string()?;
            let timestamp_ns = reader.variable_u64()?;
            let value = f64::from_le_bytes(reader.fixed()?);
            let mut tags = HashMap::new();
            let series_id = if format_version >= STORE_VERSION_V11 && reader.variable_u32()? == 1 {
                Some(reader.variable_u64()?)
            } else {
                if format_version >= STORE_VERSION_V5 {
                    let count = reader.count(2)?;
                    reader.reserve_map::<String, String>(count)?;
                    tags = HashMap::with_capacity(count);
                    for _ in 0..count {
                        tags.insert(reader.string()?, reader.string()?);
                    }
                }
                None
            };
            let fields = if format_version >= STORE_VERSION_V12 {
                read_properties(reader)?
            } else {
                HashMap::new()
            };
            EntityData::TimeSeries(Box::new(TimeSeriesData {
                metric,
                timestamp_ns,
                value,
                series_id,
                tags,
                fields,
            }))
        }
        5 => EntityData::QueueMessage(Box::new(QueueMessageData {
            payload: reader.value()?,
            priority: None,
            enqueued_at_ns: reader.variable_u64()?,
            attempts: reader.variable_u32()?,
            max_attempts: 3,
            acked: false,
        })),
        6 => {
            #[cfg(feature = "full")]
            if let Some(ctx) = snapshot_ctx {
                EntityData::Row(read_named_row_data_with_context(reader, ctx)?)
            } else {
                EntityData::Row(RowData {
                    named: Some(Box::new(read_properties(reader)?)),
                    ..Default::default()
                })
            }
            #[cfg(not(feature = "full"))]
            {
                let _ = &mut snapshot_ctx;
                EntityData::Row(RowData {
                    named: Some(Box::new(read_properties(reader)?)),
                    ..Default::default()
                })
            }
        }
        7 => {
            #[cfg(feature = "full")]
            if let Some(ctx) = snapshot_ctx {
                EntityData::Row(read_interned_row_data_with_context(reader, ctx)?)
            } else {
                EntityData::Row(RowData {
                    named: Some(Box::new(read_interned_properties(reader)?)),
                    ..Default::default()
                })
            }
            #[cfg(not(feature = "full"))]
            {
                let _ = &mut snapshot_ctx;
                EntityData::Row(RowData {
                    named: Some(Box::new(read_interned_properties(reader)?)),
                    ..Default::default()
                })
            }
        }
        8 => EntityData::Node(Box::new(NodeData::with_properties(
            read_interned_properties(reader)?,
        ))),
        9 => {
            let mut edge = EdgeData::new(f32::from_le_bytes(reader.fixed()?));
            edge.properties = read_interned_properties(reader)?;
            EntityData::Edge(Box::new(edge))
        }
        tag => return Err(invalid(format!("Unknown EntityData type: {tag}"))),
    };
    let created_at = reader.variable_u64()?;
    let updated_at = reader.variable_u64()?;
    let count = reader.count(3)?;
    reader.reserve_elements::<EmbeddingSlot>(count)?;
    reader.reserve_elements::<EmbeddingSlot>(count)?;
    let mut embeddings = Vec::with_capacity(count);
    for _ in 0..count {
        let name = reader.string()?;
        let vector = reader.f32_vector()?;
        let model = reader.string()?;
        embeddings.push(EmbeddingSlot::new(name, vector, model));
    }
    let count = reader.count(3)?;
    reader.reserve_elements::<CrossRef>(count)?;
    reader.reserve_elements::<CrossRef>(count)?;
    let mut cross_refs = Vec::with_capacity(count);
    for _ in 0..count {
        let source = EntityId::new(reader.variable_u64()?);
        let target = EntityId::new(reader.variable_u64()?);
        let ref_type = RefType::from_byte(reader.byte()?);
        let (collection, weight, created_at) = if format_version >= STORE_VERSION_V2 {
            (
                super::system_collection_names::canonical_owned(reader.string()?),
                f32::from_le_bytes(reader.fixed()?),
                reader.variable_u64()?,
            )
        } else {
            (String::new(), 1.0, 0)
        };
        let mut cross_ref = CrossRef::new(source, target, collection, ref_type);
        cross_ref.weight = weight;
        cross_ref.created_at = created_at;
        cross_refs.push(cross_ref);
    }
    let sequence_id = reader.variable_u64()?;
    if format_version >= STORE_VERSION_V4 {
        if let EntityData::QueueMessage(message) = &mut data {
            if reader.remaining() != 0 {
                message.priority = if reader.byte()? != 0 {
                    Some(i32::from_le_bytes(reader.fixed()?))
                } else {
                    None
                };
                message.max_attempts = reader.variable_u32()?;
                message.acked = reader.byte()? != 0;
            }
        }
    }
    let mut entity =
        UnifiedEntity::from_decoded(id, kind, data, created_at, updated_at, sequence_id);
    if format_version >= STORE_VERSION_V8 && reader.remaining() != 0 && reader.byte()? != 0 {
        entity.set_logical_id(EntityId::new(reader.variable_u64()?));
    }
    let xmin_offset = if format_version >= STORE_VERSION_V9 && reader.remaining() != 0 {
        let offset = total_len.saturating_sub(reader.remaining());
        entity.set_xmin(reader.variable_u64()?);
        entity.set_xmax(reader.variable_u64()?);
        Some(offset)
    } else {
        None
    };
    if format_version >= STORE_VERSION_V14 && reader.remaining() != 0 {
        read_v14_aux_tail(reader, &mut entity)?;
    }
    if !embeddings.is_empty() || !cross_refs.is_empty() {
        reader.reserve_elements::<EntityAux>(1)?;
        entity.embeddings_mut().extend(embeddings);
        entity.cross_refs_mut().extend(cross_refs);
    }
    Ok((entity, xmin_offset))
}

fn read_v14_aux_tail(
    reader: &mut NativeReader<'_, '_>,
    entity: &mut UnifiedEntity,
) -> RdbFileResult<()> {
    let aux_flags = reader.byte()?;
    if (aux_flags & !V14_AUX_FLAGS_KNOWN) != 0 {
        return Err(invalid("invalid branch provenance flag"));
    }
    if (aux_flags & V14_AUX_FLAG_BRANCH) != 0 {
        let origin = reader.variable_u64()?;
        reader.reserve_elements::<EntityAux>(1)?;
        entity.set_branch_origin(origin);
        let count = reader.count(2)?;
        reader.reserve_elements::<(u64, u64)>(count)?;
        let mut previous = None;
        for _ in 0..count {
            let epoch = reader.variable_u64()?;
            let xid = reader.variable_u64()?;
            if epoch == origin || xid == 0 || previous.is_some_and(|old| old >= epoch) {
                return Err(invalid("invalid branch deletion stamp"));
            }
            entity.set_branch_xmax(epoch, xid);
            previous = Some(epoch);
        }
    }
    if (aux_flags & V14_AUX_FLAG_COMMIT_HLC) != 0 {
        let bytes = reader.fixed::<{ crate::hlc::HlcTimestamp::BYTE_LEN }>()?;
        if !entity.has_aux() {
            reader.reserve_elements::<EntityAux>(1)?;
        }
        entity.set_commit_hlc(crate::hlc::HlcTimestamp::from_be_bytes(bytes));
    }
    if (aux_flags & V14_AUX_FLAG_DELETE_HLC) != 0 {
        let bytes = reader.fixed::<{ crate::hlc::HlcTimestamp::BYTE_LEN }>()?;
        if !entity.has_aux() {
            reader.reserve_elements::<EntityAux>(1)?;
        }
        entity.set_delete_hlc(crate::hlc::HlcTimestamp::from_be_bytes(bytes));
    }
    Ok(())
}

fn read_properties(
    reader: &mut NativeReader<'_, '_>,
) -> RdbFileResult<HashMap<String, reddb_types::Value>> {
    let count = reader.count(2)?;
    read_property_entries(reader, count)
}

fn read_property_entries(
    reader: &mut NativeReader<'_, '_>,
    count: usize,
) -> RdbFileResult<HashMap<String, reddb_types::Value>> {
    reader.reserve_map::<String, reddb_types::Value>(count)?;
    let mut properties = HashMap::with_capacity(count);
    for _ in 0..count {
        properties.insert(reader.string()?, reader.value()?);
    }
    Ok(properties)
}

fn read_interned_properties(
    reader: &mut NativeReader<'_, '_>,
) -> RdbFileResult<HashMap<String, reddb_types::Value>> {
    let count = reader.count(2)?;
    reader.reserve_map::<String, reddb_types::Value>(count)?;
    let mut properties = HashMap::with_capacity(count);
    for _ in 0..count {
        let key = reader.reference_name()?.to_owned();
        let value = reader.value()?;
        properties.insert(key, value);
    }
    Ok(properties)
}

fn invalid(error: impl std::fmt::Display) -> RdbFileError {
    RdbFileError::InvalidOperation(error.to_string())
}

#[cfg(feature = "full")]
const PROJECTED_MODERATION_STATUS_FIELD: &str = super::visibility::MODERATION_STATUS_FIELD;
#[cfg(not(feature = "full"))]
const PROJECTED_MODERATION_STATUS_FIELD: &str = "__moderation_status";

#[derive(Debug)]
pub enum ProjectedEntityOutcome {
    Decoded(UnifiedEntity),
    NeedFullDecode,
}

#[derive(Clone, Copy)]
enum VocabSchemaAction {
    Decode(usize),
    Skip { slot: usize, is_body: bool },
    Fallback,
}

#[derive(Clone, Copy)]
struct VocabEntry {
    offset: u32,
    schema_action: VocabSchemaAction,
    needed_idx: Option<usize>,
    is_body: bool,
    is_moderation: bool,
}

const PROJECTED_VOCAB_INLINE_MAX: usize = 160;
const PROJECTED_VOCAB_HEAP_CACHE_MAX: usize = 4096;

struct ProjectedTableVocabCache {
    cached_inline: [u8; PROJECTED_VOCAB_INLINE_MAX],
    cached_inline_len: usize,
    cached_heap: Vec<u8>,
    cached_valid: bool,
    entries: Vec<VocabEntry>,
    expected_offsets: Vec<u32>,
    expected_actions: Vec<VocabSchemaAction>,
}

impl Default for ProjectedTableVocabCache {
    fn default() -> Self {
        Self {
            cached_inline: [0u8; PROJECTED_VOCAB_INLINE_MAX],
            cached_inline_len: 0,
            cached_heap: Vec::new(),
            cached_valid: false,
            entries: Vec::new(),
            expected_offsets: Vec::new(),
            expected_actions: Vec::new(),
        }
    }
}

impl ProjectedTableVocabCache {
    fn matches(&self, names: &[u8]) -> bool {
        if !self.cached_valid {
            return false;
        }
        if self.cached_heap.is_empty() {
            self.cached_inline_len == names.len()
                && &self.cached_inline[..self.cached_inline_len] == names
        } else {
            self.cached_heap.as_slice() == names
        }
    }
    fn resolve(
        &mut self,
        names: &[u8],
        schema: Option<&[String]>,
        sorted_schema_order: &[usize],
        needed_in_schema: &[bool],
        needed_columns: &[String],
    ) {
        if self.matches(names) {
            return;
        }
        self.entries.clear();
        self.expected_offsets.clear();
        self.expected_actions.clear();
        let mut slot_offsets = schema.map(|s| vec![None::<(u32, VocabSchemaAction)>; s.len()]);
        let mut slot_duplicate = false;
        let mut pos = 0usize;
        while pos < names.len() {
            let Ok(offset) = u32::try_from(pos) else {
                break;
            };
            let Ok(name) = NativeReader::new(names, &mut pos).str_slice() else {
                break;
            };
            let is_body = name == "body";
            let is_moderation = name == PROJECTED_MODERATION_STATUS_FIELD;
            let needed_idx = needed_columns
                .binary_search_by(|candidate| candidate.as_str().cmp(name))
                .ok();
            let schema_action = if is_moderation {
                VocabSchemaAction::Fallback
            } else if let Some(schema_cols) = schema {
                match sorted_schema_order
                    .binary_search_by(|&slot| schema_cols[slot].as_str().cmp(name))
                {
                    Ok(sorted_pos) => {
                        let slot = sorted_schema_order[sorted_pos];
                        let action = if needed_in_schema[slot] {
                            VocabSchemaAction::Decode(slot)
                        } else {
                            VocabSchemaAction::Skip { slot, is_body }
                        };
                        if let Some(ref mut map) = slot_offsets {
                            if map[slot].replace((offset, action)).is_some() {
                                slot_duplicate = true;
                            }
                        }
                        action
                    }
                    Err(_) => VocabSchemaAction::Fallback,
                }
            } else {
                VocabSchemaAction::Fallback
            };
            self.entries.push(VocabEntry {
                offset,
                schema_action,
                needed_idx,
                is_body,
                is_moderation,
            });
        }
        if let (Some(map), false) = (slot_offsets, slot_duplicate) {
            if map.iter().all(Option::is_some) {
                self.expected_offsets.reserve(sorted_schema_order.len());
                self.expected_actions.reserve(sorted_schema_order.len());
                for &slot in sorted_schema_order {
                    let (offset, action) =
                        map[slot].expect("invariant: validated all schema slots present");
                    self.expected_offsets.push(offset);
                    self.expected_actions.push(action);
                }
            }
        }
        if names.len() <= PROJECTED_VOCAB_INLINE_MAX {
            self.cached_heap.clear();
            self.cached_inline[..names.len()].copy_from_slice(names);
            self.cached_inline_len = names.len();
            self.cached_valid = true;
        } else if names.len() <= PROJECTED_VOCAB_HEAP_CACHE_MAX {
            self.cached_inline_len = 0;
            self.cached_heap.clear();
            self.cached_heap.extend_from_slice(names);
            self.cached_valid = true;
        } else {
            self.cached_inline_len = 0;
            self.cached_heap.clear();
            self.cached_valid = false;
        }
    }
    #[inline]
    fn lookup(&self, offset: u32) -> Option<VocabEntry> {
        self.entries
            .binary_search_by_key(&offset, |entry| entry.offset)
            .ok()
            .map(|idx| self.entries[idx])
    }
}

pub struct TableRowProjectionPlan {
    table_schema: Option<std::sync::Arc<Vec<String>>>,
    table_name_arc: Option<std::sync::Arc<str>>,
    needed_columns: Vec<String>,
    sorted_schema_order: Vec<usize>,
    needed_in_schema: Vec<bool>,
    needed_len_mask: u64,
    vocab_cache: ProjectedTableVocabCache,
    dynamic_schema_cache: Option<(Vec<usize>, std::sync::Arc<Vec<String>>)>,
}

impl TableRowProjectionPlan {
    pub fn new(needed_columns: &[&str], table_schema: Option<std::sync::Arc<Vec<String>>>) -> Self {
        let mut needed: Vec<String> = needed_columns.iter().map(|&name| name.to_owned()).collect();
        needed.sort_unstable();
        needed.dedup();
        let mut needed_len_mask = 0u64;
        for col in &needed {
            needed_len_mask |= 1u64 << col.len().min(63);
        }
        let mut validated_schema = None;
        let mut sorted_schema_order = Vec::new();
        let mut needed_in_schema = Vec::new();
        if let Some(schema) = table_schema {
            if !schema.is_empty() {
                let mut order: Vec<usize> = (0..schema.len()).collect();
                order.sort_unstable_by(|&a, &b| schema[a].as_str().cmp(schema[b].as_str()));
                let unique = order
                    .windows(2)
                    .all(|pair| schema[pair[0]].as_str() != schema[pair[1]].as_str());
                if unique {
                    needed_in_schema = schema
                        .iter()
                        .map(|col| {
                            needed
                                .binary_search_by(|candidate| candidate.as_str().cmp(col.as_str()))
                                .is_ok()
                        })
                        .collect();
                    sorted_schema_order = order;
                    validated_schema = Some(schema);
                }
            }
        }
        Self {
            table_schema: validated_schema,
            table_name_arc: None,
            needed_columns: needed,
            sorted_schema_order,
            needed_in_schema,
            needed_len_mask,
            vocab_cache: ProjectedTableVocabCache::default(),
            dynamic_schema_cache: None,
        }
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.needed_columns.is_empty()
    }
    #[inline]
    fn table_name_arc(&mut self, canonical: &str) -> std::sync::Arc<str> {
        if let Some(ref cached) = self.table_name_arc {
            if cached.as_ref() == canonical {
                return std::sync::Arc::clone(cached);
            }
        }
        let arc: std::sync::Arc<str> = canonical.into();
        self.table_name_arc = Some(std::sync::Arc::clone(&arc));
        arc
    }
    #[inline]
    fn find_needed_index(&self, raw_name: &[u8]) -> Option<usize> {
        let bit = 1u64 << raw_name.len().min(63);
        if (self.needed_len_mask & bit) == 0 {
            return None;
        }
        self.needed_columns
            .binary_search_by(|candidate| candidate.as_bytes().cmp(raw_name))
            .ok()
    }
    fn dynamic_schema_arc(&mut self, needed_indices: &[usize]) -> std::sync::Arc<Vec<String>> {
        if let Some((ref cached_indices, ref cached_schema)) = self.dynamic_schema_cache {
            if cached_indices.as_slice() == needed_indices {
                return std::sync::Arc::clone(cached_schema);
            }
        }
        let names: Vec<String> = needed_indices
            .iter()
            .map(|&idx| self.needed_columns[idx].clone())
            .collect();
        let schema = std::sync::Arc::new(names);
        self.dynamic_schema_cache = Some((needed_indices.to_vec(), std::sync::Arc::clone(&schema)));
        schema
    }
}

#[inline]
fn skipped_placeholder(tag: u8) -> reddb_types::Value {
    if matches!(tag, 6 | 12 | 0x86) {
        reddb_types::Value::Blob(Vec::new())
    } else {
        reddb_types::Value::Null
    }
}

pub fn decode_projected_table_entity(
    reader: &mut NativeReader<'_, '_>,
    format_version: u32,
    plan: &mut TableRowProjectionPlan,
) -> RdbFileResult<ProjectedEntityOutcome> {
    if plan.is_empty() {
        return Ok(ProjectedEntityOutcome::NeedFullDecode);
    }
    let id = EntityId::new(reader.variable_u64()?);
    let Some(kind) = decode_projected_table_kind(reader, plan)? else {
        return Ok(ProjectedEntityOutcome::NeedFullDecode);
    };
    let data_tag = reader.byte()?;
    let row = match data_tag {
        0 => decode_projected_positional_row(reader, plan)?,
        6 => decode_projected_named_row(reader, plan)?,
        7 => decode_projected_interned_row(reader, plan)?,
        1..=5 | 8 | 9 => None,
        tag => return Err(invalid(format!("Unknown EntityData type: {tag}"))),
    };
    let Some(row_data) = row else {
        return Ok(ProjectedEntityOutcome::NeedFullDecode);
    };
    let entity = read_projected_entity_trailer(reader, format_version, id, kind, row_data)?;
    Ok(ProjectedEntityOutcome::Decoded(entity))
}

fn decode_projected_table_kind(
    reader: &mut NativeReader<'_, '_>,
    plan: &mut TableRowProjectionPlan,
) -> RdbFileResult<Option<EntityKind>> {
    match reader.byte()? {
        0 => {
            let bytes = reader.bytes()?;
            reader.reserve_bytes(bytes.len())?;
            let name = std::str::from_utf8(bytes).map_err(invalid)?;
            let canonical = super::system_collection_names::canonical_or_self(name);
            let table = plan.table_name_arc(canonical);
            let row_id = reader.variable_u64()?;
            Ok(Some(EntityKind::TableRow { table, row_id }))
        }
        6 => {
            let name = reader.reference_name()?;
            let canonical = super::system_collection_names::canonical_or_self(name);
            let table = plan.table_name_arc(canonical);
            let row_id = reader.variable_u64()?;
            Ok(Some(EntityKind::TableRow { table, row_id }))
        }
        1..=5 => Ok(None),
        tag => Err(invalid(format!("Unknown EntityKind type: {tag}"))),
    }
}

fn decode_projected_positional_row(
    reader: &mut NativeReader<'_, '_>,
    plan: &TableRowProjectionPlan,
) -> RdbFileResult<Option<RowData>> {
    let Some(schema) = plan.table_schema.as_ref() else {
        return Ok(None);
    };
    let count = reader.count(1)?;
    if count == 0 || count != schema.len() {
        return Ok(None);
    }
    reader.reserve_elements::<reddb_types::Value>(count)?;
    let mut columns = Vec::with_capacity(count);
    for slot in 0..count {
        if plan.needed_in_schema[slot] {
            columns.push(reader.value()?);
        } else {
            let col_name = schema[slot].as_str();
            if col_name == PROJECTED_MODERATION_STATUS_FIELD {
                return Ok(None);
            }
            let tag = reader.skip_value_and_tag()?;
            if col_name == "body" && tag == 12 {
                return Ok(None);
            }
            columns.push(skipped_placeholder(tag));
        }
    }
    Ok(Some(RowData {
        columns,
        named: None,
        schema: Some(std::sync::Arc::clone(schema)),
    }))
}

fn decode_projected_named_row(
    reader: &mut NativeReader<'_, '_>,
    plan: &mut TableRowProjectionPlan,
) -> RdbFileResult<Option<RowData>> {
    let count = reader.count(2)?;
    if count == 0 {
        return Ok(None);
    }
    if plan
        .table_schema
        .as_ref()
        .is_some_and(|schema| schema.len() == count)
    {
        return decode_projected_named_row_with_schema(reader, plan, count);
    }
    decode_projected_named_row_dynamic(reader, plan, count)
}

fn decode_projected_named_row_with_schema(
    reader: &mut NativeReader<'_, '_>,
    plan: &TableRowProjectionPlan,
    count: usize,
) -> RdbFileResult<Option<RowData>> {
    let schema = plan
        .table_schema
        .as_ref()
        .expect("invariant: schema validated by caller");
    reader.reserve_elements::<reddb_types::Value>(count)?;
    let mut columns = vec![reddb_types::Value::Null; count];
    let mut seen: Option<Vec<bool>> = None;
    for i in 0..count {
        let raw_name = reader.bytes()?;
        let pred_slot = plan.sorted_schema_order[i];
        let slot = if seen.is_none() && raw_name == schema[pred_slot].as_bytes() {
            pred_slot
        } else {
            let name = std::str::from_utf8(raw_name).map_err(invalid)?;
            if name == PROJECTED_MODERATION_STATUS_FIELD {
                return Ok(None);
            }
            let Ok(sorted_pos) = plan
                .sorted_schema_order
                .binary_search_by(|&s| schema[s].as_str().cmp(name))
            else {
                return Ok(None);
            };
            let found_slot = plan.sorted_schema_order[sorted_pos];
            let seen_flags = seen.get_or_insert_with(|| {
                let mut flags = vec![false; count];
                for &prev_slot in &plan.sorted_schema_order[..i] {
                    flags[prev_slot] = true;
                }
                flags
            });
            if seen_flags[found_slot] {
                return Ok(None);
            }
            seen_flags[found_slot] = true;
            found_slot
        };
        if plan.needed_in_schema[slot] {
            columns[slot] = reader.value()?;
        } else {
            let col_name = schema[slot].as_str();
            if col_name == PROJECTED_MODERATION_STATUS_FIELD {
                return Ok(None);
            }
            let tag = reader.skip_value_and_tag()?;
            if col_name == "body" && tag == 12 {
                return Ok(None);
            }
            columns[slot] = skipped_placeholder(tag);
        }
    }
    Ok(Some(RowData {
        columns,
        named: None,
        schema: Some(std::sync::Arc::clone(schema)),
    }))
}

fn decode_projected_named_row_dynamic(
    reader: &mut NativeReader<'_, '_>,
    plan: &mut TableRowProjectionPlan,
    count: usize,
) -> RdbFileResult<Option<RowData>> {
    if count <= 2 {
        return Ok(None);
    }
    let cap = plan.needed_columns.len().min(count);
    reader.reserve_elements::<reddb_types::Value>(cap)?;
    let mut found_indices = Vec::with_capacity(cap);
    let mut found_values = Vec::with_capacity(cap);
    for _ in 0..count {
        let raw_name = reader.bytes()?;
        if raw_name == PROJECTED_MODERATION_STATUS_FIELD.as_bytes() {
            return Ok(None);
        }
        if let Some(needed_idx) = plan.find_needed_index(raw_name) {
            if found_indices.contains(&needed_idx) {
                return Ok(None);
            }
            found_indices.push(needed_idx);
            found_values.push(reader.value()?);
        } else {
            let _ = std::str::from_utf8(raw_name).map_err(invalid)?;
            let tag = reader.skip_value_and_tag()?;
            if (raw_name == b"body" && tag == 12) || matches!(tag, 6 | 12 | 0x86) {
                return Ok(None);
            }
        }
    }
    if found_indices.len() <= 2
        && found_indices.iter().any(|&idx| {
            let name = plan.needed_columns[idx].as_str();
            name == "key" || name == "value"
        })
    {
        return Ok(None);
    }
    let schema = plan.dynamic_schema_arc(&found_indices);
    Ok(Some(RowData {
        columns: found_values,
        named: None,
        schema: Some(schema),
    }))
}

fn decode_projected_interned_row(
    reader: &mut NativeReader<'_, '_>,
    plan: &mut TableRowProjectionPlan,
) -> RdbFileResult<Option<RowData>> {
    let count = reader.count(2)?;
    if count == 0 {
        return Ok(None);
    }
    plan.vocab_cache.resolve(
        reader.reference_names(),
        plan.table_schema.as_deref().map(Vec::as_slice),
        &plan.sorted_schema_order,
        &plan.needed_in_schema,
        &plan.needed_columns,
    );
    if plan
        .table_schema
        .as_ref()
        .is_some_and(|schema| schema.len() == count)
    {
        return decode_projected_interned_row_with_schema(reader, plan, count);
    }
    decode_projected_interned_row_dynamic(reader, plan, count)
}

fn decode_projected_interned_row_with_schema(
    reader: &mut NativeReader<'_, '_>,
    plan: &TableRowProjectionPlan,
    count: usize,
) -> RdbFileResult<Option<RowData>> {
    let schema = plan
        .table_schema
        .as_ref()
        .expect("invariant: schema validated by caller");
    reader.reserve_elements::<reddb_types::Value>(count)?;
    let mut columns = vec![reddb_types::Value::Null; count];
    let has_fast_order = plan.vocab_cache.expected_offsets.len() == count;
    let mut seen: Option<Vec<bool>> = None;
    for i in 0..count {
        let off = reader.variable_u32()?;
        let action =
            if seen.is_none() && has_fast_order && plan.vocab_cache.expected_offsets[i] == off {
                plan.vocab_cache.expected_actions[i]
            } else {
                let Some(entry) = plan.vocab_cache.lookup(off) else {
                    return Ok(None);
                };
                if entry.is_moderation {
                    return Ok(None);
                }
                let slot = match entry.schema_action {
                    VocabSchemaAction::Decode(slot) | VocabSchemaAction::Skip { slot, .. } => slot,
                    VocabSchemaAction::Fallback => return Ok(None),
                };
                let seen_flags = seen.get_or_insert_with(|| {
                    let mut flags = vec![false; count];
                    if has_fast_order {
                        for &prev_slot in &plan.sorted_schema_order[..i] {
                            flags[prev_slot] = true;
                        }
                    }
                    flags
                });
                if seen_flags[slot] {
                    return Ok(None);
                }
                seen_flags[slot] = true;
                entry.schema_action
            };
        match action {
            VocabSchemaAction::Decode(slot) => {
                columns[slot] = reader.value()?;
            }
            VocabSchemaAction::Skip { slot, is_body } => {
                let tag = reader.skip_value_and_tag()?;
                if is_body && tag == 12 {
                    return Ok(None);
                }
                columns[slot] = skipped_placeholder(tag);
            }
            VocabSchemaAction::Fallback => return Ok(None),
        }
    }
    Ok(Some(RowData {
        columns,
        named: None,
        schema: Some(std::sync::Arc::clone(schema)),
    }))
}

fn decode_projected_interned_row_dynamic(
    reader: &mut NativeReader<'_, '_>,
    plan: &mut TableRowProjectionPlan,
    count: usize,
) -> RdbFileResult<Option<RowData>> {
    if count <= 2 {
        return Ok(None);
    }
    let cap = plan.needed_columns.len().min(count);
    reader.reserve_elements::<reddb_types::Value>(cap)?;
    let mut found_indices = Vec::with_capacity(cap);
    let mut found_values = Vec::with_capacity(cap);
    for _ in 0..count {
        let off = reader.variable_u32()?;
        let Some(entry) = plan.vocab_cache.lookup(off) else {
            return Ok(None);
        };
        if entry.is_moderation {
            return Ok(None);
        }
        if let Some(needed_idx) = entry.needed_idx {
            if found_indices.contains(&needed_idx) {
                return Ok(None);
            }
            found_indices.push(needed_idx);
            found_values.push(reader.value()?);
        } else {
            let tag = reader.skip_value_and_tag()?;
            if (entry.is_body && tag == 12) || matches!(tag, 6 | 12 | 0x86) {
                return Ok(None);
            }
        }
    }
    if found_indices.len() <= 2
        && found_indices.iter().any(|&idx| {
            let name = plan.needed_columns[idx].as_str();
            name == "key" || name == "value"
        })
    {
        return Ok(None);
    }
    let schema = plan.dynamic_schema_arc(&found_indices);
    Ok(Some(RowData {
        columns: found_values,
        named: None,
        schema: Some(schema),
    }))
}

fn read_projected_entity_trailer(
    reader: &mut NativeReader<'_, '_>,
    format_version: u32,
    id: EntityId,
    kind: EntityKind,
    row_data: RowData,
) -> RdbFileResult<UnifiedEntity> {
    let created_at = reader.variable_u64()?;
    let updated_at = reader.variable_u64()?;
    let emb_count = reader.count(3)?;
    let mut embeddings = if emb_count == 0 {
        Vec::new()
    } else {
        reader.reserve_elements::<EmbeddingSlot>(emb_count)?;
        reader.reserve_elements::<EmbeddingSlot>(emb_count)?;
        let mut out = Vec::with_capacity(emb_count);
        for _ in 0..emb_count {
            let name = reader.string()?;
            let vector = reader.f32_vector()?;
            let model = reader.string()?;
            out.push(EmbeddingSlot::new(name, vector, model));
        }
        out
    };
    let ref_count = reader.count(3)?;
    let mut cross_refs = if ref_count == 0 {
        Vec::new()
    } else {
        reader.reserve_elements::<CrossRef>(ref_count)?;
        reader.reserve_elements::<CrossRef>(ref_count)?;
        let mut out = Vec::with_capacity(ref_count);
        for _ in 0..ref_count {
            let source = EntityId::new(reader.variable_u64()?);
            let target = EntityId::new(reader.variable_u64()?);
            let ref_type = RefType::from_byte(reader.byte()?);
            let (collection, weight, ref_created_at) = if format_version >= STORE_VERSION_V2 {
                (
                    super::system_collection_names::canonical_owned(reader.string()?),
                    f32::from_le_bytes(reader.fixed()?),
                    reader.variable_u64()?,
                )
            } else {
                (String::new(), 1.0, 0)
            };
            let mut cross_ref = CrossRef::new(source, target, collection, ref_type);
            cross_ref.weight = weight;
            cross_ref.created_at = ref_created_at;
            out.push(cross_ref);
        }
        out
    };
    let sequence_id = reader.variable_u64()?;
    let mut entity = UnifiedEntity::from_decoded_with_bloom(
        id,
        kind,
        EntityData::Row(row_data),
        created_at,
        updated_at,
        sequence_id,
        0,
    );
    if format_version >= STORE_VERSION_V8 && reader.remaining() != 0 && reader.byte()? != 0 {
        entity.set_logical_id(EntityId::new(reader.variable_u64()?));
    }
    if format_version >= STORE_VERSION_V9 && reader.remaining() != 0 {
        entity.set_xmin(reader.variable_u64()?);
        entity.set_xmax(reader.variable_u64()?);
    }
    if format_version >= STORE_VERSION_V14 && reader.remaining() != 0 {
        read_v14_aux_tail(reader, &mut entity)?;
    }
    if !embeddings.is_empty() || !cross_refs.is_empty() {
        reader.reserve_elements::<EntityAux>(1)?;
        entity.embeddings_mut().append(&mut embeddings);
        entity.cross_refs_mut().append(&mut cross_refs);
    }
    Ok(entity)
}

#[cfg(feature = "full")]
pub const MAX_PROJECTED_AGG_SLOTS: usize = 4;

#[cfg(feature = "full")]
pub struct GroupAggProjectionSpec<'a> {
    pub group_col_name: &'a str,
    pub group_col_idx: Option<usize>,
    pub agg_col_names: [&'a str; MAX_PROJECTED_AGG_SLOTS],
    pub agg_col_indices: [Option<usize>; MAX_PROJECTED_AGG_SLOTS],
    pub agg_slot_count: usize,
    pub compared_slots: u8,
    pub exact_slots: u8,
}

#[cfg(feature = "full")]
pub struct ProjectedGroupRow<'a> {
    pub id: EntityId,
    pub logical_id: EntityId,
    pub xmin: u64,
    pub xmax: u64,
    pub group_value: reddb_file::native_value::BorrowedGroupValue<'a>,
    pub agg_values: [Option<f64>; MAX_PROJECTED_AGG_SLOTS],
    pub float_slots: u8,
    pub bigint_slots: u8,
}

#[cfg(feature = "full")]
pub enum ProjectedRowOutcome<'a> {
    Projected(ProjectedGroupRow<'a>),
    ModerationHidden,
    NeedFullDecode,
}

#[cfg(feature = "full")]
pub struct LeafVocabCache {
    cached_names: [u8; 160],
    cached_len: usize,
    cached_valid: bool,
    group_offset: Option<u32>,
    agg_offsets: [Option<u32>; MAX_PROJECTED_AGG_SLOTS],
    moderation_offset: Option<u32>,
}

#[cfg(feature = "full")]
impl Default for LeafVocabCache {
    fn default() -> Self {
        Self {
            cached_names: [0u8; 160],
            cached_len: 0,
            cached_valid: false,
            group_offset: None,
            agg_offsets: [None; MAX_PROJECTED_AGG_SLOTS],
            moderation_offset: None,
        }
    }
}

#[cfg(feature = "full")]
impl LeafVocabCache {
    #[inline]
    fn resolve(&mut self, names: &[u8], spec: &GroupAggProjectionSpec<'_>) {
        if self.cached_valid
            && self.cached_len == names.len()
            && &self.cached_names[..self.cached_len] == names
        {
            return;
        }
        self.group_offset = None;
        self.agg_offsets = [None; MAX_PROJECTED_AGG_SLOTS];
        self.moderation_offset = None;
        let mut pos = 0usize;
        while pos < names.len() {
            let offset = pos as u32;
            let Ok(name) = NativeReader::new(names, &mut pos).str_slice() else {
                break;
            };
            if name == spec.group_col_name {
                self.group_offset = Some(offset);
            }
            for i in 0..spec.agg_slot_count {
                if name == spec.agg_col_names[i] {
                    self.agg_offsets[i] = Some(offset);
                }
            }
            if name == super::visibility::MODERATION_STATUS_FIELD {
                self.moderation_offset = Some(offset);
            }
        }
        if names.len() <= self.cached_names.len() {
            self.cached_names[..names.len()].copy_from_slice(names);
            self.cached_len = names.len();
            self.cached_valid = true;
        } else {
            self.cached_valid = false;
        }
    }
}

#[cfg(feature = "full")]
#[inline]
fn borrowed_group_value_to_agg_f64(
    value: reddb_file::native_value::BorrowedGroupValue<'_>,
) -> Option<f64> {
    use reddb_file::native_value::BorrowedGroupValue;
    match value {
        BorrowedGroupValue::Bool(b) => Some(if b { 1.0 } else { 0.0 }),
        BorrowedGroupValue::Int(n) | BorrowedGroupValue::BigInt(n) => Some(n as f64),
        BorrowedGroupValue::UInt(u) => Some(u as f64),
        BorrowedGroupValue::Null
        | BorrowedGroupValue::Uuid(_)
        | BorrowedGroupValue::Text(_)
        | BorrowedGroupValue::Unsupported => None,
    }
}

#[cfg(feature = "full")]
const EXACT_F64_INTEGERS: u64 = 1 << 53;

#[cfg(feature = "full")]
#[inline]
fn projectable_integer(
    value: reddb_file::native_value::BorrowedGroupValue<'_>,
    exact: bool,
) -> bool {
    use reddb_file::native_value::BorrowedGroupValue;
    match value {
        BorrowedGroupValue::Null => true,
        BorrowedGroupValue::Int(n) | BorrowedGroupValue::BigInt(n) => {
            !exact || n.unsigned_abs() < EXACT_F64_INTEGERS
        }
        _ => false,
    }
}

#[cfg(feature = "full")]
pub(super) fn project_table_row_for_group_agg<'a>(
    entity_bytes: &'a [u8],
    reference_names: &'a [u8],
    expected_id: EntityId,
    format_version: u32,
    spec: &GroupAggProjectionSpec<'_>,
    vocab_cache: &mut LeafVocabCache,
) -> Result<ProjectedRowOutcome<'a>, super::error::StoreError> {
    use super::error::{StorageIntegrityError, StoreError};
    use reddb_file::native_value::BorrowedGroupValue;
    let mut pos = 0usize;
    let mut reader =
        NativeReader::new(entity_bytes, &mut pos).with_reference_names(reference_names);
    let id = EntityId::new(
        reader
            .variable_u64()
            .map_err(super::metadata_codec::decode_error)?,
    );
    if id != expected_id {
        return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
            "collection-record",
            expected_id.raw().to_string(),
            None,
            "entity identity differs from its physical key",
        )));
    }
    let kind_tag = reader.byte().map_err(super::metadata_codec::decode_error)?;
    match kind_tag {
        0 => {
            let _ = reader
                .bytes()
                .map_err(super::metadata_codec::decode_error)?;
            let _ = reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?;
        }
        6 => {
            let _ = reader
                .variable_u32()
                .map_err(super::metadata_codec::decode_error)?;
            let _ = reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?;
        }
        _ => return Ok(ProjectedRowOutcome::NeedFullDecode),
    }
    let mut group_val: Option<BorrowedGroupValue<'a>> = None;
    let mut agg_vals = [None; MAX_PROJECTED_AGG_SLOTS];
    let mut moderation_hidden = false;
    let agg_count = spec.agg_slot_count;
    let compared = spec.compared_slots;
    let exact = spec.exact_slots;
    let typed = compared | exact;
    let mut float_slots = 0u8;
    let mut bigint_slots = 0u8;
    macro_rules! project_column {
        ($is_group:expr, $agg_mask:expr, $is_mod:expr) => {{
            if $is_mod {
                if $is_group || $agg_mask != 0 {
                    return Ok(ProjectedRowOutcome::NeedFullDecode);
                }
                match reader
                    .read_borrowed_group_value()
                    .map_err(super::metadata_codec::decode_error)?
                {
                    BorrowedGroupValue::Text(s)
                        if s == super::visibility::MODERATION_STATUS_PENDING
                            || s == super::visibility::MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    BorrowedGroupValue::Unsupported => {
                        return Ok(ProjectedRowOutcome::NeedFullDecode);
                    }
                    _ => {}
                }
            } else if $is_group && $agg_mask != 0 {
                let gv = reader
                    .read_borrowed_group_value()
                    .map_err(super::metadata_codec::decode_error)?;
                if gv == BorrowedGroupValue::Unsupported
                    || ($agg_mask & typed != 0 && !projectable_integer(gv, $agg_mask & exact != 0))
                {
                    return Ok(ProjectedRowOutcome::NeedFullDecode);
                }
                if matches!(gv, BorrowedGroupValue::BigInt(_)) {
                    bigint_slots |= $agg_mask;
                }
                let f = borrowed_group_value_to_agg_f64(gv);
                group_val = Some(gv);
                for slot in 0..agg_count {
                    if ($agg_mask & (1u8 << slot)) != 0 {
                        agg_vals[slot] = f;
                    }
                }
            } else if $is_group {
                let gv = reader
                    .read_borrowed_group_value()
                    .map_err(super::metadata_codec::decode_error)?;
                if gv == BorrowedGroupValue::Unsupported {
                    return Ok(ProjectedRowOutcome::NeedFullDecode);
                }
                group_val = Some(gv);
            } else if $agg_mask & typed != 0 {
                use reddb_file::native_value::BorrowedNumber;
                let number = reader
                    .read_number()
                    .map_err(super::metadata_codec::decode_error)?;
                if matches!(number, BorrowedNumber::BigInt(_)) {
                    bigint_slots |= $agg_mask;
                }
                let f = match number {
                    BorrowedNumber::Null => None,
                    BorrowedNumber::Int(n) | BorrowedNumber::BigInt(n)
                        if $agg_mask & exact == 0 || n.unsigned_abs() < EXACT_F64_INTEGERS =>
                    {
                        Some(n as f64)
                    }
                    BorrowedNumber::Float(f) if $agg_mask & compared == 0 => {
                        float_slots |= $agg_mask;
                        Some(f)
                    }
                    _ => return Ok(ProjectedRowOutcome::NeedFullDecode),
                };
                for slot in 0..agg_count {
                    if ($agg_mask & (1u8 << slot)) != 0 {
                        agg_vals[slot] = f;
                    }
                }
            } else if $agg_mask != 0 {
                let f = reader
                    .read_aggregate_f64()
                    .map_err(super::metadata_codec::decode_error)?;
                for slot in 0..agg_count {
                    if ($agg_mask & (1u8 << slot)) != 0 {
                        agg_vals[slot] = f;
                    }
                }
            } else {
                reader
                    .skip_value()
                    .map_err(super::metadata_codec::decode_error)?;
            }
        }};
    }
    let data_tag = reader.byte().map_err(super::metadata_codec::decode_error)?;
    match data_tag {
        7 => {
            vocab_cache.resolve(reference_names, spec);
            let count = reader
                .count(2)
                .map_err(super::metadata_codec::decode_error)?;
            let g_off = vocab_cache.group_offset;
            let a_offs = vocab_cache.agg_offsets;
            let m_off = vocab_cache.moderation_offset;
            for _ in 0..count {
                let off = reader
                    .variable_u32()
                    .map_err(super::metadata_codec::decode_error)?;
                let is_group = g_off == Some(off);
                let mut agg_mask = 0u8;
                for (slot, a_off) in a_offs.iter().enumerate().take(agg_count) {
                    if *a_off == Some(off) {
                        agg_mask |= 1u8 << slot;
                    }
                }
                let is_mod = m_off == Some(off);
                project_column!(is_group, agg_mask, is_mod);
            }
        }
        6 => {
            let count = reader
                .count(2)
                .map_err(super::metadata_codec::decode_error)?;
            for _ in 0..count {
                let name = reader
                    .str_slice()
                    .map_err(super::metadata_codec::decode_error)?;
                let is_group = name == spec.group_col_name;
                let mut agg_mask = 0u8;
                for (slot, agg_col_name) in spec.agg_col_names.iter().enumerate().take(agg_count) {
                    if name == *agg_col_name {
                        agg_mask |= 1u8 << slot;
                    }
                }
                let is_mod = name == super::visibility::MODERATION_STATUS_FIELD;
                project_column!(is_group, agg_mask, is_mod);
            }
        }
        0 => {
            let Some(g_idx) = spec.group_col_idx else {
                return Ok(ProjectedRowOutcome::NeedFullDecode);
            };
            if spec
                .agg_col_indices
                .iter()
                .take(agg_count)
                .any(Option::is_none)
            {
                return Ok(ProjectedRowOutcome::NeedFullDecode);
            }
            let count = reader
                .count(1)
                .map_err(super::metadata_codec::decode_error)?;
            for col_i in 0..count {
                let is_group = col_i == g_idx;
                let mut agg_mask = 0u8;
                for (slot, &agg_col_idx) in spec.agg_col_indices.iter().enumerate().take(agg_count)
                {
                    if agg_col_idx == Some(col_i) {
                        agg_mask |= 1u8 << slot;
                    }
                }
                project_column!(is_group, agg_mask, false);
            }
        }
        _ => return Ok(ProjectedRowOutcome::NeedFullDecode),
    }
    let _ = reader
        .variable_u64()
        .map_err(super::metadata_codec::decode_error)?;
    let _ = reader
        .variable_u64()
        .map_err(super::metadata_codec::decode_error)?;
    if reader
        .count(3)
        .map_err(super::metadata_codec::decode_error)?
        != 0
    {
        return Ok(ProjectedRowOutcome::NeedFullDecode);
    }
    if reader
        .count(3)
        .map_err(super::metadata_codec::decode_error)?
        != 0
    {
        return Ok(ProjectedRowOutcome::NeedFullDecode);
    }
    let _ = reader
        .variable_u64()
        .map_err(super::metadata_codec::decode_error)?;
    let logical_id = if format_version >= STORE_VERSION_V8
        && reader.remaining() != 0
        && reader.byte().map_err(super::metadata_codec::decode_error)? != 0
    {
        EntityId::new(
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?,
        )
    } else {
        id
    };
    let (xmin, xmax) = if format_version >= STORE_VERSION_V9 && reader.remaining() != 0 {
        (
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?,
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?,
        )
    } else {
        (0, 0)
    };
    if format_version >= STORE_VERSION_V14 && reader.remaining() != 0 {
        let aux_flags = reader.byte().map_err(super::metadata_codec::decode_error)?;
        if (aux_flags & !V14_AUX_FLAGS_KNOWN) != 0 || (aux_flags & V14_AUX_FLAG_BRANCH) != 0 {
            return Ok(ProjectedRowOutcome::NeedFullDecode);
        }
        if (aux_flags & V14_AUX_FLAG_COMMIT_HLC) != 0 {
            let _ = reader
                .fixed::<{ crate::hlc::HlcTimestamp::BYTE_LEN }>()
                .map_err(super::metadata_codec::decode_error)?;
        }
        if (aux_flags & V14_AUX_FLAG_DELETE_HLC) != 0 {
            let _ = reader
                .fixed::<{ crate::hlc::HlcTimestamp::BYTE_LEN }>()
                .map_err(super::metadata_codec::decode_error)?;
        }
    }
    if moderation_hidden {
        return Ok(ProjectedRowOutcome::ModerationHidden);
    }
    let Some(group_value) = group_val else {
        return Ok(ProjectedRowOutcome::NeedFullDecode);
    };
    Ok(ProjectedRowOutcome::Projected(ProjectedGroupRow {
        id,
        logical_id,
        xmin,
        xmax,
        group_value,
        agg_values: agg_vals,
        float_slots,
        bigint_slots,
    }))
}

#[cfg(feature = "full")]
#[derive(Debug, Clone, Copy)]
pub struct BorrowedDocumentEnvelope<'a> {
    pub id: EntityId,
    pub logical_id: EntityId,
    pub row_id: u64,
    pub created_at: u64,
    pub updated_at: u64,
    pub sequence_id: u64,
    pub xmin: u64,
    pub xmax: u64,
    pub body: &'a [u8],
}

#[cfg(feature = "full")]
#[derive(Debug)]
pub enum BorrowedDocumentOutcome<'a> {
    Document(BorrowedDocumentEnvelope<'a>),
    ModerationHidden,
    NeedFullDecode,
}

#[cfg(feature = "full")]
pub struct DocLeafVocabCache {
    cached_names: [u8; 160],
    cached_len: usize,
    cached_valid: bool,
    body_offset: Option<u32>,
    moderation_offset: Option<u32>,
}

#[cfg(feature = "full")]
impl Default for DocLeafVocabCache {
    fn default() -> Self {
        Self {
            cached_names: [0u8; 160],
            cached_len: 0,
            cached_valid: false,
            body_offset: None,
            moderation_offset: None,
        }
    }
}

#[cfg(feature = "full")]
impl DocLeafVocabCache {
    #[inline]
    fn resolve(&mut self, names: &[u8]) {
        if self.cached_valid
            && self.cached_len == names.len()
            && &self.cached_names[..self.cached_len] == names
        {
            return;
        }
        self.body_offset = None;
        self.moderation_offset = None;
        let mut pos = 0usize;
        while pos < names.len() {
            let offset = pos as u32;
            let Ok(name) = NativeReader::new(names, &mut pos).str_slice() else {
                break;
            };
            if name == "body" {
                self.body_offset = Some(offset);
            } else if name == super::visibility::MODERATION_STATUS_FIELD {
                self.moderation_offset = Some(offset);
            }
        }
        if names.len() <= self.cached_names.len() {
            self.cached_names[..names.len()].copy_from_slice(names);
            self.cached_len = names.len();
            self.cached_valid = true;
        } else {
            self.cached_valid = false;
        }
    }
}

#[cfg(feature = "full")]
pub(super) fn project_document_row_borrowed<'a>(
    entity_bytes: &'a [u8],
    reference_names: &'a [u8],
    expected_id: EntityId,
    format_version: u32,
    vocab_cache: &mut DocLeafVocabCache,
) -> Result<BorrowedDocumentOutcome<'a>, super::error::StoreError> {
    use super::error::{StorageIntegrityError, StoreError};
    use reddb_file::native_value::BorrowedGroupValue;
    let mut pos = 0usize;
    let mut reader =
        NativeReader::new(entity_bytes, &mut pos).with_reference_names(reference_names);
    let id = EntityId::new(
        reader
            .variable_u64()
            .map_err(super::metadata_codec::decode_error)?,
    );
    if id != expected_id {
        return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
            "collection-record",
            expected_id.raw().to_string(),
            None,
            "entity identity differs from its physical key",
        )));
    }
    let row_id = match reader.byte().map_err(super::metadata_codec::decode_error)? {
        0 => {
            let _ = reader
                .bytes()
                .map_err(super::metadata_codec::decode_error)?;
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?
        }
        6 => {
            let _ = reader
                .variable_u32()
                .map_err(super::metadata_codec::decode_error)?;
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?
        }
        _ => return Ok(BorrowedDocumentOutcome::NeedFullDecode),
    };
    let data_tag = reader.byte().map_err(super::metadata_codec::decode_error)?;
    let mut body_slice: Option<&'a [u8]> = None;
    let mut moderation_hidden = false;
    match data_tag {
        7 => {
            vocab_cache.resolve(reference_names);
            let count = reader
                .count(2)
                .map_err(super::metadata_codec::decode_error)?;
            if count == 0 || count > 2 {
                return Ok(BorrowedDocumentOutcome::NeedFullDecode);
            }
            let body_off = vocab_cache.body_offset;
            let mod_off = vocab_cache.moderation_offset;
            for _ in 0..count {
                let off = reader
                    .variable_u32()
                    .map_err(super::metadata_codec::decode_error)?;
                if body_off == Some(off) {
                    if body_slice.is_some() {
                        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                    }
                    if reader.byte().map_err(super::metadata_codec::decode_error)? != 12 {
                        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                    }
                    let bytes = reader
                        .bytes()
                        .map_err(super::metadata_codec::decode_error)?;
                    if !bytes.starts_with(reddb_types::document_body_codec::MAGIC) {
                        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                    }
                    body_slice = Some(bytes);
                } else if mod_off == Some(off) {
                    match reader
                        .read_borrowed_group_value()
                        .map_err(super::metadata_codec::decode_error)?
                    {
                        BorrowedGroupValue::Text(s)
                            if s == super::visibility::MODERATION_STATUS_PENDING
                                || s == super::visibility::MODERATION_STATUS_REJECTED =>
                        {
                            moderation_hidden = true;
                        }
                        BorrowedGroupValue::Unsupported => {
                            return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                        }
                        _ => {}
                    }
                } else {
                    return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                }
            }
        }
        6 => {
            let count = reader
                .count(2)
                .map_err(super::metadata_codec::decode_error)?;
            if count == 0 || count > 2 {
                return Ok(BorrowedDocumentOutcome::NeedFullDecode);
            }
            for _ in 0..count {
                let name = reader
                    .str_slice()
                    .map_err(super::metadata_codec::decode_error)?;
                if name == "body" {
                    if body_slice.is_some() {
                        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                    }
                    if reader.byte().map_err(super::metadata_codec::decode_error)? != 12 {
                        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                    }
                    let bytes = reader
                        .bytes()
                        .map_err(super::metadata_codec::decode_error)?;
                    if !bytes.starts_with(reddb_types::document_body_codec::MAGIC) {
                        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                    }
                    body_slice = Some(bytes);
                } else if name == super::visibility::MODERATION_STATUS_FIELD {
                    match reader
                        .read_borrowed_group_value()
                        .map_err(super::metadata_codec::decode_error)?
                    {
                        BorrowedGroupValue::Text(s)
                            if s == super::visibility::MODERATION_STATUS_PENDING
                                || s == super::visibility::MODERATION_STATUS_REJECTED =>
                        {
                            moderation_hidden = true;
                        }
                        BorrowedGroupValue::Unsupported => {
                            return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                        }
                        _ => {}
                    }
                } else {
                    return Ok(BorrowedDocumentOutcome::NeedFullDecode);
                }
            }
        }
        _ => return Ok(BorrowedDocumentOutcome::NeedFullDecode),
    }
    let Some(body) = body_slice else {
        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
    };
    let created_at = reader
        .variable_u64()
        .map_err(super::metadata_codec::decode_error)?;
    let updated_at = reader
        .variable_u64()
        .map_err(super::metadata_codec::decode_error)?;
    if reader
        .count(3)
        .map_err(super::metadata_codec::decode_error)?
        != 0
    {
        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
    }
    if reader
        .count(3)
        .map_err(super::metadata_codec::decode_error)?
        != 0
    {
        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
    }
    let sequence_id = reader
        .variable_u64()
        .map_err(super::metadata_codec::decode_error)?;
    let logical_id = if format_version >= STORE_VERSION_V8
        && reader.remaining() != 0
        && reader.byte().map_err(super::metadata_codec::decode_error)? != 0
    {
        EntityId::new(
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?,
        )
    } else {
        id
    };
    let (xmin, xmax) = if format_version >= STORE_VERSION_V9 && reader.remaining() != 0 {
        (
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?,
            reader
                .variable_u64()
                .map_err(super::metadata_codec::decode_error)?,
        )
    } else {
        (0, 0)
    };
    if format_version >= STORE_VERSION_V14 && reader.remaining() != 0 {
        let aux_flags = reader.byte().map_err(super::metadata_codec::decode_error)?;
        if (aux_flags & !V14_AUX_FLAGS_KNOWN) != 0 || (aux_flags & V14_AUX_FLAG_BRANCH) != 0 {
            return Ok(BorrowedDocumentOutcome::NeedFullDecode);
        }
        if (aux_flags & V14_AUX_FLAG_COMMIT_HLC) != 0 {
            let _ = reader
                .fixed::<{ crate::hlc::HlcTimestamp::BYTE_LEN }>()
                .map_err(super::metadata_codec::decode_error)?;
        }
        if (aux_flags & V14_AUX_FLAG_DELETE_HLC) != 0 {
            let _ = reader
                .fixed::<{ crate::hlc::HlcTimestamp::BYTE_LEN }>()
                .map_err(super::metadata_codec::decode_error)?;
        }
    }
    if reader.remaining() != 0 {
        return Ok(BorrowedDocumentOutcome::NeedFullDecode);
    }
    if moderation_hidden {
        return Ok(BorrowedDocumentOutcome::ModerationHidden);
    }
    Ok(BorrowedDocumentOutcome::Document(
        BorrowedDocumentEnvelope {
            id,
            logical_id,
            row_id,
            created_at,
            updated_at,
            sequence_id,
            xmin,
            xmax,
            body,
        },
    ))
}

#[cfg(test)]
mod vector_decode_tests {
    use super::*;
    use reddb_file::native_value::DecodeBudget;
    #[test]
    fn entity_vectors_and_embeddings_preserve_bits_and_charge_each_lane() {
        let words = [0_u32, 0x8000_0000, 1, 0x7f80_0000, 0x7fc1_2345];
        let mut costs = Vec::new();
        for bits in [&words[..0], words.as_slice()] {
            let vector: Vec<_> = bits.iter().copied().map(f32::from_bits).collect();
            let mut entity = UnifiedEntity::vector(EntityId::new(1), "items", vector.clone());
            entity.add_embedding(EmbeddingSlot::new("slot", vector, "model"));
            let mut bytes = Vec::new();
            write_entity_binary(&mut bytes, &entity, STORE_VERSION_CURRENT);
            let mut pos = 0;
            let mut budget = DecodeBudget::new(usize::MAX);
            let decoded = read_entity_binary_with_budget(
                &bytes,
                &mut pos,
                STORE_VERSION_CURRENT,
                &mut budget,
            )
            .unwrap();
            assert_eq!(pos, bytes.len());
            let dense = &decoded.data.as_vector().unwrap().dense;
            let slot = decoded.get_embedding("slot").unwrap();
            assert_eq!(slot.model, "model");
            for values in [dense, &slot.vector] {
                assert!(values.iter().map(|v| v.to_bits()).eq(bits.iter().copied()));
            }
            costs.push(budget.used_bytes);
        }
        assert_eq!(costs[1] - costs[0], 2 * std::mem::size_of_val(&words));
    }
}

#[cfg(all(test, feature = "full"))]
mod named_row_recovery_tests {
    use super::*;
    use reddb_types::Value;
    #[test]
    fn b190_contextual_named_rows_consume_exactly_one_property_map() {
        for names in [["title", "id"], ["a", "a"], ["", "café"]] {
            let mut bytes = vec![2];
            for (name, value) in names.into_iter().zip([Value::Integer(7), Value::text("v")]) {
                write_varu32(&mut bytes, u32::try_from(name.len()).expect(""));
                bytes.extend_from_slice(name.as_bytes());
                write_native_value(&mut bytes, &value);
            }
            bytes.push(0xff);
            let mut end = 0;
            let expected = read_properties(&mut NativeReader::new(&bytes, &mut end)).expect("");
            assert_eq!(end, bytes.len() - 1);
            for schema in [
                None,
                Some(vec!["id".to_owned()]),
                Some(vec!["id".to_owned(), "title".to_owned()]),
            ] {
                let mut ctx = SnapshotRowDecodeContext::default();
                ctx.reset_collection("visits", schema.map(std::sync::Arc::new));
                let mut pos = 0;
                let row = read_named_row_data_with_context(
                    &mut NativeReader::new(&bytes, &mut pos),
                    &mut ctx,
                )
                .expect("");
                assert_eq!(pos, end);
                assert_eq!(row.iter_fields().count(), expected.len());
                for (name, value) in &expected {
                    assert_eq!(row.get_field(name), Some(value));
                }
            }
        }
    }
    #[test]
    fn b190_contextual_named_rows_reject_truncated_and_invalid_properties() {
        for bytes in [&[1, 0, 2][..], &[1, 1, 0xff, 0], &[2, 1, b'x', 0, 0]] {
            assert!(read_properties(&mut NativeReader::new(bytes, &mut 0)).is_err());
            assert!(read_named_row_data_with_context(
                &mut NativeReader::new(bytes, &mut 0),
                &mut SnapshotRowDecodeContext::default(),
            )
            .is_err());
        }
    }
}

#[cfg(test)]
mod projected_table_decode_tests {
    use super::*;
    use reddb_file::native_value::StorageValueWriter;
    use reddb_types::Value;
    use std::sync::Arc;
    fn make_wide_row(
        id: u64,
        table: &str,
        schema: &Arc<Vec<String>>,
        payload_text: Value,
        payload_blob: Value,
    ) -> UnifiedEntity {
        let mut row = RowData::new(vec![
            Value::text(format!("msg-{id:06}")),
            Value::text(format!("thread-{}", id % 7)),
            Value::Integer(i64::try_from(id).expect("")),
            payload_text,
            payload_blob,
        ]);
        row.schema = Some(Arc::clone(schema));
        let mut entity = UnifiedEntity::from_decoded_with_bloom(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from(table),
                row_id: id,
            },
            EntityData::Row(row),
            1_700_000_000 + id,
            1_700_000_500 + id,
            900 + id,
            0,
        );
        entity.set_logical_id(EntityId::new(id + 10_000));
        entity.set_xmin(42);
        entity.set_xmax(99);
        entity.set_branch_origin(3);
        entity.set_branch_xmax(5, 77);
        entity
    }
    #[test]
    fn projected_decode_preserves_envelope_mvcc_branch_and_skips_zstd_across_tags() {
        let compact_schema = Arc::new(vec![
            "message_id".to_string(),
            "thread_id".to_string(),
            "seq".to_string(),
            "payload_json".to_string(),
            "payload_blob".to_string(),
        ]);
        let wide_schema = Arc::new(vec![
            "message_id".to_string(),
            "thread_id".to_string(),
            "seq".to_string(),
            "orchestration_v2_projection_large_payload_json_column_name_extra".to_string(),
            "orchestration_v2_projection_large_payload_blob_column_name_extra".to_string(),
        ]);
        let zstd_text = Value::text(
            "{\"role\":\"assistant\",\"content\":\"hello world 0123456789\"}".repeat(200),
        );
        let zstd_blob = Value::Blob(vec![0x5Au8; 8192]);
        for (label, table, schema, paged) in [
            ("interned_tag7", "msgs", &compact_schema, true),
            (
                "inline_tag6",
                "orchestration_v2_projection_messages",
                &wide_schema,
                true,
            ),
            ("binary_tag6", "msgs", &compact_schema, false),
        ] {
            let entity = make_wide_row(17, table, schema, zstd_text.clone(), zstd_blob.clone());
            let mut body = Vec::new();
            let mut writer = StorageValueWriter::default();
            if paged {
                write_entity_paged(&mut body, &entity, STORE_VERSION_CURRENT, &mut writer);
            } else {
                write_entity_binary(&mut body, &entity, STORE_VERSION_CURRENT);
            }
            let names = writer.names();
            let mut full_pos = 0usize;
            let full = read_entity_from_reader(
                &mut NativeReader::new(&body, &mut full_pos).with_reference_names(names),
                STORE_VERSION_CURRENT,
            )
            .expect("");
            assert_eq!(full_pos, body.len());
            let mut plan =
                TableRowProjectionPlan::new(&["message_id", "thread_id"], Some(Arc::clone(schema)));
            let mut proj_pos = 0usize;
            let ProjectedEntityOutcome::Decoded(projected) = decode_projected_table_entity(
                &mut NativeReader::new(&body, &mut proj_pos).with_reference_names(names),
                STORE_VERSION_CURRENT,
                &mut plan,
            )
            .expect("") else {
                panic!("{label}");
            };
            assert_eq!(proj_pos, body.len());
            assert_eq!(projected.id, full.id);
            assert_eq!(projected.kind, full.kind);
            assert_eq!(projected.created_at, full.created_at);
            assert_eq!(projected.updated_at, full.updated_at);
            assert_eq!(projected.sequence_id, full.sequence_id);
            assert_eq!(projected.logical_id(), full.logical_id());
            assert_eq!(projected.xmin, full.xmin);
            assert_eq!(projected.xmax, full.xmax);
            assert_eq!(projected.branch_version(), full.branch_version());
            assert_eq!(projected.field_bloom, 0);
            let proj_row = projected.data.as_row().expect("");
            assert!(proj_row.named.is_none());
            assert_eq!(
                proj_row.get_field("message_id"),
                Some(&Value::text("msg-000017"))
            );
            assert_eq!(
                proj_row.get_field("thread_id"),
                Some(&Value::text("thread-3"))
            );
            assert_eq!(proj_row.get_field("seq"), Some(&Value::Null));
            assert_eq!(
                proj_row.get_field(schema[4].as_str()),
                Some(&Value::Blob(Vec::new()))
            );
        }
    }
    #[test]
    fn projected_decode_handles_positional_rows_and_falls_back_safely() {
        let schema = Arc::new(vec![
            "message_id".to_string(),
            "thread_id".to_string(),
            "payload_json".to_string(),
        ]);
        let positional = UnifiedEntity::from_decoded_with_bloom(
            EntityId::new(5),
            EntityKind::TableRow {
                table: Arc::from("legacy_msgs"),
                row_id: 5,
            },
            EntityData::Row(RowData::new(vec![
                Value::text("m-5"),
                Value::text("t-1"),
                Value::text("x".repeat(4096)),
            ])),
            10,
            20,
            30,
            0,
        );
        let mut raw = Vec::new();
        write_entity_binary(&mut raw, &positional, STORE_VERSION_CURRENT);
        let mut plan = TableRowProjectionPlan::new(&["message_id"], Some(Arc::clone(&schema)));
        let mut pos = 0usize;
        let ProjectedEntityOutcome::Decoded(decoded) = decode_projected_table_entity(
            &mut NativeReader::new(&raw, &mut pos),
            STORE_VERSION_CURRENT,
            &mut plan,
        )
        .expect("") else {
            panic!();
        };
        assert_eq!(pos, raw.len());
        let row = decoded.data.as_row().expect("");
        assert_eq!(row.get_field("message_id"), Some(&Value::text("m-5")));
        assert_eq!(row.get_field("payload_json"), Some(&Value::Null));
        let mut empty_plan = TableRowProjectionPlan::new(&[], Some(Arc::clone(&schema)));
        assert!(matches!(
            decode_projected_table_entity(
                &mut NativeReader::new(&raw, &mut 0),
                STORE_VERSION_CURRENT,
                &mut empty_plan,
            )
            .expect(""),
            ProjectedEntityOutcome::NeedFullDecode
        ));
        let mut rdoc_body = Vec::new();
        reddb_types::document_body_codec::encode(&[("a", &Value::Integer(1))], &mut rdoc_body)
            .expect("");
        let doc_entity = UnifiedEntity::from_decoded(
            EntityId::new(6),
            EntityKind::TableRow {
                table: Arc::from("docs"),
                row_id: 6,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::Json(rdoc_body)],
                vec!["body".to_string()],
            )),
            1,
            2,
            3,
        );
        let mut doc_bytes = Vec::new();
        write_entity_binary(&mut doc_bytes, &doc_entity, STORE_VERSION_CURRENT);
        let mut doc_plan = TableRowProjectionPlan::new(&["a"], None);
        assert!(matches!(
            decode_projected_table_entity(
                &mut NativeReader::new(&doc_bytes, &mut 0),
                STORE_VERSION_CURRENT,
                &mut doc_plan,
            )
            .expect(""),
            ProjectedEntityOutcome::NeedFullDecode
        ));
        let vec_entity = UnifiedEntity::vector(EntityId::new(7), "vecs", vec![1.0, 2.0]);
        let mut vec_bytes = Vec::new();
        write_entity_binary(&mut vec_bytes, &vec_entity, STORE_VERSION_CURRENT);
        assert!(matches!(
            decode_projected_table_entity(
                &mut NativeReader::new(&vec_bytes, &mut 0),
                STORE_VERSION_CURRENT,
                &mut plan,
            )
            .expect(""),
            ProjectedEntityOutcome::NeedFullDecode
        ));
    }
}

#[cfg(test)]
mod commit_hlc_codec_tests {
    use super::*;
    use crate::hlc::HlcTimestamp;
    use reddb_types::Value;

    #[test]
    fn commit_hlc_none_is_byte_identical_to_legacy_v14_and_some_round_trips() {
        let mut legacy = UnifiedEntity::from_decoded(
            EntityId::new(42),
            EntityKind::TableRow {
                table: std::sync::Arc::from("accounts"),
                row_id: 42,
            },
            EntityData::Row(RowData::new(vec![Value::Integer(100)])),
            1_700_000_000,
            1_700_000_010,
            5,
        );
        legacy.set_xmin(11);
        legacy.set_xmax(0);

        let mut legacy_bytes = Vec::new();
        write_entity_binary(&mut legacy_bytes, &legacy, STORE_VERSION_V14);
        assert_eq!(legacy_bytes.last().copied(), Some(0));

        let mut pos = 0;
        let decoded_legacy =
            read_entity_binary(&legacy_bytes, &mut pos, STORE_VERSION_V14).expect("legacy decode");
        assert_eq!(pos, legacy_bytes.len());
        assert_eq!(decoded_legacy.commit_hlc(), None);
        assert!(!decoded_legacy.has_aux());
        assert_eq!(decoded_legacy, legacy);

        let mut v13_bytes = Vec::new();
        write_entity_binary(&mut v13_bytes, &legacy, STORE_VERSION_V13);
        assert_eq!(legacy_bytes.len(), v13_bytes.len() + 1);
        let upgraded =
            read_entity_binary(&v13_bytes, &mut 0, STORE_VERSION_V14).expect("v13 on v14 decode");
        assert_eq!(upgraded.commit_hlc(), None);

        let ts = HlcTimestamp::new(1_700_000_000_000, 7);
        let mut stamped = legacy;
        stamped.set_commit_hlc(ts);

        let mut stamped_bytes = Vec::new();
        write_entity_binary(&mut stamped_bytes, &stamped, STORE_VERSION_V14);
        assert_eq!(
            stamped_bytes.len(),
            legacy_bytes.len() + HlcTimestamp::BYTE_LEN
        );
        assert_eq!(
            stamped_bytes[legacy_bytes.len() - 1],
            V14_AUX_FLAG_COMMIT_HLC
        );
        assert_eq!(
            &stamped_bytes[legacy_bytes.len()..],
            ts.to_be_bytes().as_slice()
        );

        let mut stamped_pos = 0;
        let decoded_stamped =
            read_entity_binary(&stamped_bytes, &mut stamped_pos, STORE_VERSION_V14)
                .expect("stamped decode");
        assert_eq!(stamped_pos, stamped_bytes.len());
        assert_eq!(decoded_stamped.commit_hlc(), Some(ts));
        assert_eq!(decoded_stamped, stamped);

        // Combining branch provenance and commit_hlc preserves both fields.
        let mut branched = stamped;
        branched.set_branch_origin(3);
        branched.set_branch_xmax(5, 88);
        let mut branched_bytes = Vec::new();
        write_entity_binary(&mut branched_bytes, &branched, STORE_VERSION_V14);
        let mut branched_pos = 0;
        let decoded_branched =
            read_entity_binary(&branched_bytes, &mut branched_pos, STORE_VERSION_V14)
                .expect("branch + commit_hlc decode");
        assert_eq!(branched_pos, branched_bytes.len());
        assert_eq!(decoded_branched.commit_hlc(), Some(ts));
        assert_eq!(decoded_branched.branch_version(), branched.branch_version());
        assert_eq!(decoded_branched, branched);
    }

    #[test]
    fn entity_codec_commit_hlc_torn_write_truncation_fails_closed() {
        let ts = HlcTimestamp::new(1_700_000_000_000, 7);
        let mut entity =
            UnifiedEntity::table_row(EntityId::new(77), "ledger", 77, vec![Value::Integer(500)]);
        entity.set_xmin(21);
        entity.set_commit_hlc(ts);

        let mut bytes = Vec::new();
        write_entity_binary(&mut bytes, &entity, STORE_VERSION_V14);

        // Every torn truncation cutting off 1..=12 bytes of the HLC trailer must fail closed.
        let hlc_start = bytes.len() - HlcTimestamp::BYTE_LEN;
        for end in hlc_start..bytes.len() {
            assert!(
                read_entity_binary(&bytes[..end], &mut 0, STORE_VERSION_V14).is_err(),
                "truncated commit_hlc at length {end} must fail closed"
            );
        }

        // Unknown high bits in the v14 aux flag byte must also fail closed.
        let mut corrupted = bytes;
        corrupted[hlc_start - 1] |= 0x80;
        assert!(read_entity_binary(&corrupted, &mut 0, STORE_VERSION_V14).is_err());
    }

    #[test]
    fn delete_hlc_round_trips_and_remains_backward_compatible() {
        let commit_ts = HlcTimestamp::new(1_700_000_000_100, 2);
        let delete_ts = HlcTimestamp::new(1_700_000_000_250, 5);
        let mut base = UnifiedEntity::from_decoded(
            EntityId::new(91),
            EntityKind::TableRow {
                table: std::sync::Arc::from("accounts"),
                row_id: 91,
            },
            EntityData::Row(RowData::new(vec![Value::Integer(42)])),
            1_700_000_000,
            1_700_000_010,
            9,
        );
        base.set_xmin(10);
        base.set_xmax(20);

        let mut legacy_bytes = Vec::new();
        write_entity_binary(&mut legacy_bytes, &base, STORE_VERSION_V14);
        assert_eq!(legacy_bytes.last().copied(), Some(0));
        let decoded_legacy =
            read_entity_binary(&legacy_bytes, &mut 0, STORE_VERSION_V14).expect("legacy decode");
        assert_eq!(decoded_legacy.delete_hlc(), None);

        // delete_hlc alone (without commit_hlc) round-trips cleanly.
        let mut del_only = base.clone();
        del_only.set_delete_hlc(delete_ts);
        let mut del_only_bytes = Vec::new();
        write_entity_binary(&mut del_only_bytes, &del_only, STORE_VERSION_V14);
        assert_eq!(
            del_only_bytes.len(),
            legacy_bytes.len() + HlcTimestamp::BYTE_LEN
        );
        assert_eq!(
            del_only_bytes[legacy_bytes.len() - 1],
            V14_AUX_FLAG_DELETE_HLC
        );
        let decoded_del_only = read_entity_binary(&del_only_bytes, &mut 0, STORE_VERSION_V14)
            .expect("delete_hlc only decode");
        assert_eq!(decoded_del_only.commit_hlc(), None);
        assert_eq!(decoded_del_only.delete_hlc(), Some(delete_ts));
        assert_eq!(decoded_del_only, del_only);

        // Combined branch + commit_hlc + delete_hlc round-trips cleanly.
        let mut full = base;
        full.set_branch_origin(2);
        full.set_branch_xmax(4, 33);
        full.set_commit_hlc(commit_ts);
        full.set_delete_hlc(delete_ts);
        let mut full_bytes = Vec::new();
        write_entity_binary(&mut full_bytes, &full, STORE_VERSION_V14);
        let mut pos = 0;
        let decoded_full =
            read_entity_binary(&full_bytes, &mut pos, STORE_VERSION_V14).expect("full aux decode");
        assert_eq!(pos, full_bytes.len());
        assert_eq!(decoded_full.commit_hlc(), Some(commit_ts));
        assert_eq!(decoded_full.delete_hlc(), Some(delete_ts));
        assert_eq!(decoded_full.branch_version(), full.branch_version());
        assert_eq!(decoded_full, full);

        // Torn delete_hlc truncation fails closed.
        let del_start = full_bytes.len() - HlcTimestamp::BYTE_LEN;
        for end in del_start..full_bytes.len() {
            assert!(
                read_entity_binary(&full_bytes[..end], &mut 0, STORE_VERSION_V14).is_err(),
                "truncated delete_hlc at length {end} must fail closed"
            );
        }
    }
}
