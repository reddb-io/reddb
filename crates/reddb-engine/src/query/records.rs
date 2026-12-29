use super::unified::*;
use crate::storage::entity::{EntityData, EntityKind, RefType, UnifiedEntity};
use reddb_types::Value;
use std::collections::BTreeSet;

mod document_body {
    pub fn is_binary_container(bytes: &[u8]) -> bool {
        bytes.starts_with(reddb_types::document_body_codec::MAGIC)
    }
    pub fn read_body_field(bytes: &[u8], name: &str) -> Option<reddb_types::Value> {
        reddb_types::document_body_codec::read_field_by_name(bytes, name)
            .ok()
            .flatten()
    }
    pub fn body_fields(bytes: &[u8]) -> Option<Vec<(String, reddb_types::Value)>> {
        reddb_types::document_body_codec::decode(bytes).ok()
    }
}

pub const TIMESERIES_TAG_JSON_PREFIX: char = '\u{1}';

pub fn decode_stored_tag_value(stored: &str) -> crate::json::Value {
    if let Some(suffix) = stored.strip_prefix(TIMESERIES_TAG_JSON_PREFIX) {
        crate::json::from_str(suffix)
            .unwrap_or_else(|_| crate::json::Value::String(suffix.to_string()))
    } else {
        crate::json::Value::String(stored.to_string())
    }
}

fn sys_schema_with_row_columns(
    schema: &std::sync::Arc<Vec<String>>,
) -> std::sync::Arc<Vec<std::sync::Arc<str>>> {
    use std::cell::RefCell;
    use std::sync::Arc;
    type Layout = (Arc<Vec<String>>, Arc<Vec<Arc<str>>>);
    thread_local! {
        static CACHE: RefCell<Option<Layout>> = const { RefCell::new(None) };
    }
    CACHE.with(|c| {
        let mut slot = c.borrow_mut();
        if let Some((cached_schema, layout)) = slot.as_ref() {
            if Arc::ptr_eq(cached_schema, schema) {
                return Arc::clone(layout);
            }
        }
        let arc = projected_row_schema(schema);
        *slot = Some((Arc::clone(schema), Arc::clone(&arc)));
        arc
    })
}

fn shared_layout(columns: &[String]) -> Option<std::sync::Arc<Vec<std::sync::Arc<str>>>> {
    use std::cell::RefCell;
    use std::sync::Arc;
    type Layout = (Vec<String>, Option<Arc<Vec<Arc<str>>>>);
    thread_local! {
        static CACHE: RefCell<Option<Layout>> = const { RefCell::new(None) };
    }
    CACHE.with(|cache| {
        let mut cached = cache.borrow_mut();
        if let Some((known, layout)) = cached.as_ref() {
            if known == columns {
                return layout.clone();
            }
        }
        let plain = columns.len() <= u64::BITS as usize
            && columns.iter().enumerate().all(|(index, name)| {
                !matches!(
                    name.as_str(),
                    "rid" | "rcollection" | "rkind" | "rtenant" | "rcreated_at" | "rupdated_at"
                ) && !columns[..index].contains(name)
            });
        let layout = plain.then(|| projected_row_schema(columns));
        *cached = Some((columns.to_vec(), layout.clone()));
        layout
    })
}

pub fn projected_row_schema(schema: &[String]) -> std::sync::Arc<Vec<std::sync::Arc<str>>> {
    let mut out: Vec<std::sync::Arc<str>> = Vec::with_capacity(11 + schema.len());
    for name in schema.iter() {
        out.push(std::sync::Arc::from(name.as_str()));
    }
    out.push(sys_key_rid());
    out.push(sys_key_rcollection());
    out.push(sys_key_rkind());
    out.push(sys_key_rtenant());
    out.push(sys_key_rcreated_at());
    out.push(sys_key_rupdated_at());
    if !schema.iter().any(|name| name == "collection") {
        out.push(sys_key_collection());
    }
    if !schema.iter().any(|name| name == "kind") {
        out.push(sys_key_kind());
    }
    if !schema.iter().any(|name| name == "tenant") {
        out.push(sys_key_tenant());
    }
    if !schema.iter().any(|name| name == "created_at") {
        out.push(sys_key_created_at());
    }
    if !schema.iter().any(|name| name == "updated_at") {
        out.push(sys_key_updated_at());
    }
    std::sync::Arc::new(out)
}

const KNOWN_NAMES: usize = 8;

struct WrittenNames {
    written: Vec<std::sync::Arc<str>>,
    layout: std::sync::Arc<Vec<std::sync::Arc<str>>>,
    overwritten: Vec<usize>,
}

impl WrittenNames {
    fn new(written: Vec<std::sync::Arc<str>>) -> Self {
        let mut last = std::collections::HashMap::with_capacity(written.len());
        let mut overwritten: Vec<usize> = written
            .iter()
            .enumerate()
            .filter_map(|(place, name)| last.insert(&**name, place))
            .collect();
        overwritten.sort_unstable_by(|a, b| b.cmp(a));
        let mut layout = written.clone();
        for &place in &overwritten {
            layout.remove(place);
        }
        Self {
            written,
            layout: std::sync::Arc::new(layout),
            overwritten,
        }
    }
}

thread_local! {
    static WRITTEN_NAMES: std::cell::RefCell<Vec<std::sync::Arc<WrittenNames>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

pub struct RowRecordBuilder {
    guess: Option<std::sync::Arc<WrittenNames>>,
    names: Option<Vec<std::sync::Arc<str>>>,
    values: Vec<Value>,
}

impl RowRecordBuilder {
    pub fn with_capacity(capacity: usize) -> Self {
        let guess = WRITTEN_NAMES.with(|known| known.borrow().first().cloned());
        Self {
            names: guess.is_none().then(Vec::new),
            guess,
            values: Vec::with_capacity(capacity),
        }
    }

    fn guessed(&self) -> &[std::sync::Arc<str>] {
        self.guess.as_ref().map_or(&[], |guess| &guess.written)
    }

    pub fn push(&mut self, name: &str, value: Value) {
        let place = self.values.len();
        if self.names.is_none() && self.guessed().get(place).is_none_or(|next| **next != *name) {
            self.names = Some(self.guessed()[..place].to_vec());
        }
        if let Some(names) = &mut self.names {
            names.push(std::sync::Arc::from(name));
        }
        self.values.push(value);
    }

    pub fn finish(self) -> UnifiedRecord {
        let Self {
            guess,
            names,
            mut values,
        } = self;
        let known = match (guess, names) {
            (Some(guess), None) if guess.written.len() == values.len() => guess,
            (Some(guess), None) => remember_names(guess.written[..values.len()].to_vec()),
            (_, names) => remember_names(names.unwrap_or_default()),
        };
        for &place in &known.overwritten {
            values.remove(place);
        }
        UnifiedRecord::from_columnar(std::sync::Arc::clone(&known.layout), values)
    }
}

fn remember_names(names: Vec<std::sync::Arc<str>>) -> std::sync::Arc<WrittenNames> {
    WRITTEN_NAMES.with(|known| {
        let mut known = known.borrow_mut();
        match known.iter().position(|one| one.written == names) {
            Some(place) => known[..=place].rotate_right(1),
            None => {
                known.truncate(KNOWN_NAMES - 1);
                known.insert(0, std::sync::Arc::new(WrittenNames::new(names)));
            }
        }
        std::sync::Arc::clone(&known[0])
    })
}

struct RowEnvelope {
    logical_id: u64,
    collection: Value,
    kind: Value,
    tenant: Value,
    created_at: u64,
    updated_at: u64,
}

impl RowEnvelope {
    fn push_aliases(&self, record: &mut RowRecordBuilder) {
        record.push("collection", self.collection.clone());
        record.push("kind", self.kind.clone());
        record.push("tenant", self.tenant.clone());
        record.push("created_at", Value::UnsignedInteger(self.created_at));
        record.push("updated_at", Value::UnsignedInteger(self.updated_at));
    }

    fn push(self, record: &mut RowRecordBuilder) {
        record.push("rid", Value::UnsignedInteger(self.logical_id));
        record.push("rcollection", self.collection);
        record.push("rkind", self.kind);
        record.push("rtenant", self.tenant);
        record.push("rcreated_at", Value::UnsignedInteger(self.created_at));
        record.push("rupdated_at", Value::UnsignedInteger(self.updated_at));
    }
}

pub fn query_document_body(bytes: &[u8], numbers: &mut Vec<(String, Value)>) -> Option<Value> {
    let mut shadowed = false;
    let json = reddb_types::document_body_codec::decode_container_with_fields(
        bytes,
        |key, value, wire| {
            shadowed |= key == "body";
            if matches!(wire, crate::json::Value::Object(_))
                && matches!(
                    value,
                    Value::Decimal(_)
                        | Value::DecimalText(_)
                        | Value::UnsignedInteger(_)
                        | Value::BigInt(_)
                )
            {
                numbers.push((key.to_owned(), value.clone()));
            }
        },
    )?;
    if shadowed {
        numbers.clear();
    }
    crate::json::to_vec(&json).ok().map(Value::Json)
}

fn whole_row_record(
    entity: &UnifiedEntity,
    row: std::borrow::Cow<'_, crate::storage::entity::RowData>,
    fallback_schema: Option<&std::sync::Arc<Vec<String>>>,
) -> UnifiedRecord {
    use std::borrow::Cow;
    let envelope = RowEnvelope {
        logical_id: entity.logical_id().raw(),
        collection: Value::text(entity.kind.collection()),
        kind: Value::text(public_row_kind(&row)),
        tenant: runtime_row_tenant_value(&row),
        created_at: entity.created_at,
        updated_at: entity.updated_at,
    };
    let body = document_row_body_bytes(&row);
    let count = row.named.as_ref().map_or(row.columns.len(), |n| n.len());
    let mut record = RowRecordBuilder::with_capacity(12 + count);
    envelope.push_aliases(&mut record);

    let schema = row.schema.clone().or_else(|| fallback_schema.cloned());
    let (named, columns) = match row {
        Cow::Owned(row) => {
            let named: Option<Vec<(Cow<'_, str>, Value)>> = row.named.map(|named| {
                (*named)
                    .into_iter()
                    .map(|(name, value)| (Cow::Owned(name), value))
                    .collect()
            });
            (named, row.columns)
        }
        Cow::Borrowed(row) => {
            let named: Option<Vec<(Cow<'_, str>, Value)>> = row.named.as_ref().map(|named| {
                named
                    .iter()
                    .map(|(name, value)| (Cow::Borrowed(name.as_str()), value.clone()))
                    .collect()
            });
            let columns = if named.is_some() {
                Vec::new()
            } else {
                row.columns.clone()
            };
            (named, columns)
        }
    };
    if let Some(mut named) = named {
        named.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        for (name, value) in named {
            record.push(&name, value);
        }
    } else if let Some(schema) = schema {
        for (name, value) in schema.iter().zip(columns) {
            record.push(name, value);
        }
    } else {
        for (index, value) in columns.into_iter().enumerate() {
            record.push(&format!("c{index}"), value);
        }
    }
    envelope.push(&mut record);

    let Some(body) = body else {
        return record.finish();
    };
    let mut numbers = Vec::new();
    if let Some(json) = query_document_body(&body, &mut numbers) {
        record.push("body", json);
    }
    for (name, value) in document_body::body_fields(&body).unwrap_or_default() {
        record.push(&name, value);
    }
    let mut row = record.finish();
    row.set_document_numbers(numbers);
    row
}

pub fn projected_table_row(
    entity: &UnifiedEntity,
    row: &crate::storage::entity::RowData,
    sys_schema: std::sync::Arc<Vec<std::sync::Arc<str>>>,
    mut values: Vec<Value>,
) -> UnifiedRecord {
    let created_at = entity.created_at;
    let updated_at = entity.updated_at;
    let first_alias = values.len() + 6;
    let col_val = Value::text(entity.kind.collection());
    let kind_val = Value::text(public_row_kind(row));
    let tenant_val = runtime_row_tenant_value(row);
    values.push(Value::UnsignedInteger(entity.logical_id().raw()));
    values.push(col_val.clone());
    values.push(kind_val.clone());
    values.push(tenant_val.clone());
    values.push(Value::UnsignedInteger(created_at));
    values.push(Value::UnsignedInteger(updated_at));
    for legacy in sys_schema.iter().skip(first_alias) {
        values.push(match legacy.as_ref() {
            "collection" => col_val.clone(),
            "kind" => kind_val.clone(),
            "tenant" => tenant_val.clone(),
            "created_at" => Value::UnsignedInteger(created_at),
            _ => Value::UnsignedInteger(updated_at),
        });
    }
    UnifiedRecord::from_columnar(sys_schema, values)
}

fn runtime_row_tenant_value(row: &crate::storage::entity::RowData) -> Value {
    for key in ["tenant_id", "tenant"] {
        if let Some(value) = row.get_field(key) {
            return value.clone();
        }
    }
    Value::Null
}

fn apply_public_row_envelope_parts(
    record: &mut UnifiedRecord,
    logical_id: u64,
    collection: Value,
    kind: Value,
    tenant: Value,
    created_at: u64,
    updated_at: u64,
) {
    record.set_arc(sys_key_rid(), Value::UnsignedInteger(logical_id));
    record.set_arc(sys_key_rcollection(), collection.clone());
    record.set_arc(sys_key_rkind(), kind.clone());
    record.set_arc(sys_key_rtenant(), tenant.clone());
    record.set_arc(sys_key_rcreated_at(), Value::UnsignedInteger(created_at));
    record.set_arc(sys_key_rupdated_at(), Value::UnsignedInteger(updated_at));
    record.set_arc_if_absent(sys_key_collection(), collection);
    record.set_arc_if_absent(sys_key_kind(), kind);
    record.set_arc_if_absent(sys_key_tenant(), tenant);
    record.set_arc_if_absent(sys_key_created_at(), Value::UnsignedInteger(created_at));
    record.set_arc_if_absent(sys_key_updated_at(), Value::UnsignedInteger(updated_at));
}

fn set_public_row_envelope(
    record: &mut UnifiedRecord,
    entity: &UnifiedEntity,
    row: &crate::storage::entity::RowData,
) {
    let collection = match &entity.kind {
        EntityKind::TableRow { table, .. } => Value::text(table.clone()),
        kind => Value::text(kind.collection()),
    };
    apply_public_row_envelope_parts(
        record,
        entity.logical_id().raw(),
        collection,
        Value::text(public_row_kind(row)),
        runtime_row_tenant_value(row),
        entity.created_at,
        entity.updated_at,
    );
}

fn graph_endpoint_rid_value(endpoint: &str) -> Value {
    endpoint
        .parse::<u64>()
        .map(Value::UnsignedInteger)
        .unwrap_or_else(|_| Value::text(endpoint.to_string()))
}

fn public_row_kind(row: &crate::storage::entity::RowData) -> &'static str {
    if row.has_kv_shape() {
        "kv"
    } else if runtime_row_has_document_capability(row) {
        "document"
    } else {
        "row"
    }
}

#[inline]
pub fn runtime_table_record_lean_ref(entity: &UnifiedEntity) -> Option<UnifiedRecord> {
    let row = match &entity.data {
        EntityData::Row(row) => row,
        _ => return runtime_any_record_from_entity_ref(entity),
    };
    let is_document = matches!(
        row.get_field("body"),
        Some(Value::Json(bytes)) if document_body::is_binary_container(bytes)
    );
    if let (None, Some(schema), false) = (&row.named, &row.schema, is_document) {
        let sys_schema = sys_schema_with_row_columns(schema);
        let mut values: Vec<Value> = Vec::with_capacity(sys_schema.len());
        values.extend(row.columns.iter().cloned());
        Some(projected_table_row(entity, row, sys_schema, values))
    } else {
        Some(whole_row_record(
            entity,
            std::borrow::Cow::Borrowed(row),
            None,
        ))
    }
}

#[inline]
pub fn runtime_table_record_lean(entity: UnifiedEntity) -> Option<UnifiedRecord> {
    if !matches!(entity.data, EntityData::Row(_)) {
        return runtime_any_record_from_entity(entity);
    }
    whole_row_record_owned(entity)
}

fn whole_row_record_owned(mut entity: UnifiedEntity) -> Option<UnifiedRecord> {
    let row = match &mut entity.data {
        EntityData::Row(row) => {
            std::mem::replace(row, crate::storage::entity::RowData::new(vec![]))
        }
        _ => return None,
    };
    Some(whole_row_record(
        &entity,
        std::borrow::Cow::Owned(row),
        None,
    ))
}

pub fn runtime_table_record_lean_in_collection(
    entity: UnifiedEntity,
    collection: &str,
) -> Option<UnifiedRecord> {
    let (is_graph, has_user_collection) = match &entity.data {
        EntityData::Node(node) => (true, node.properties.contains_key("collection")),
        EntityData::Edge(edge) => (true, edge.properties.contains_key("collection")),
        _ => (false, false),
    };
    let mut record = runtime_table_record_lean(entity)?;
    if is_graph {
        let col_val = Value::text(collection.to_string());
        record.set_arc(sys_key_rcollection(), col_val.clone());
        if !has_user_collection {
            record.set_arc(sys_key_collection(), col_val);
        }
    }
    Some(record)
}

#[inline(never)]
fn document_row_body_bytes(row: &crate::storage::entity::RowData) -> Option<Vec<u8>> {
    match row.get_field("body") {
        Some(Value::Json(bytes)) if document_body::is_binary_container(bytes) => {
            Some(bytes.clone())
        }
        _ => None,
    }
}

pub fn fill_document_body_fields(
    record: &mut UnifiedRecord,
    columns: Option<&[String]>,
    body: Option<&[u8]>,
) {
    let Some(bytes) = body else {
        return;
    };
    let mut numbers = Vec::new();
    if let Some(body) = query_document_body(bytes, &mut numbers) {
        record.set("body", body);
        record.set_document_numbers(numbers);
    }
    let fields: Vec<(String, Value)> = match columns {
        None => match document_body::body_fields(bytes) {
            Some(fields) => fields,
            None => return,
        },
        Some(cols) => cols
            .iter()
            .filter_map(|col| {
                document_body::read_body_field(bytes, col).map(|value| (col.clone(), value))
            })
            .collect(),
    };
    for (name, value) in fields {
        record.set(&name, value);
    }
}

pub fn runtime_table_record_from_entity(entity: UnifiedEntity) -> Option<UnifiedRecord> {
    match &entity.data {
        EntityData::Row(_) => whole_row_record_owned(entity),
        EntityData::TimeSeries(ts) => Some(time_series_row(&entity, ts)),
        _ => runtime_any_record_from_entity(entity),
    }
}

fn time_series_row(
    entity: &UnifiedEntity,
    ts: &crate::storage::entity::TimeSeriesData,
) -> UnifiedRecord {
    let mut record = RowRecordBuilder::with_capacity(14 + ts.fields.len());
    record.push("rid", Value::UnsignedInteger(entity.logical_id().raw()));
    record.push("red_collection", Value::text(entity.kind.collection()));
    record.push("red_kind", Value::text(entity.kind.storage_type()));
    record.push("created_at", Value::UnsignedInteger(entity.created_at));
    record.push("updated_at", Value::UnsignedInteger(entity.updated_at));
    record.push(
        "red_sequence_id",
        Value::UnsignedInteger(entity.sequence_id),
    );
    record.push("red_entity_type", Value::text("timeseries"));
    record.push(
        "red_capabilities",
        Value::text("document,timeseries,metric,temporal"),
    );
    push_time_series_fields(&mut record, ts);
    record.finish()
}

#[inline(never)]
pub fn runtime_table_record_from_entity_ref(entity: &UnifiedEntity) -> Option<UnifiedRecord> {
    runtime_table_record_from_entity_ref_with_schema(entity, None)
}

pub fn runtime_table_record_from_entity_ref_with_schema(
    entity: &UnifiedEntity,
    fallback_schema: Option<&std::sync::Arc<Vec<String>>>,
) -> Option<UnifiedRecord> {
    if !matches!(&entity.data, EntityData::Row(_) | EntityData::TimeSeries(_)) {
        return runtime_any_record_from_entity_ref(entity);
    }
    match &entity.data {
        EntityData::Row(row) => Some(whole_row_record(
            entity,
            std::borrow::Cow::Borrowed(row),
            fallback_schema,
        )),
        EntityData::TimeSeries(ts) => Some(time_series_row(entity, ts)),
        _ => None,
    }
}

#[inline(never)]
pub fn runtime_table_record_from_entity_projected(
    entity: UnifiedEntity,
    columns: &[String],
) -> Option<UnifiedRecord> {
    if columns.is_empty() {
        return runtime_table_record_from_entity(entity);
    }
    if !matches!(entity.data, EntityData::Row(_) | EntityData::TimeSeries(_)) {
        return runtime_any_record_from_entity(entity);
    }
    let logical_id = entity.logical_id().raw();

    match entity.data {
        EntityData::Row(row) => {
            let doc_body = document_row_body_bytes(&row);
            let mut record = UnifiedRecord::with_capacity(6 + columns.len());
            let collection = entity.kind.collection().to_string();
            let tenant = runtime_row_tenant_value(&row);
            let kind = public_row_kind(&row).to_string();

            if let Some(named) = row.named {
                for col in columns {
                    if let Some(value) = named.get(col) {
                        record.set(col, value.clone());
                    }
                }
            } else if let Some(ref schema) = row.schema {
                for col in columns {
                    if let Some(idx) = schema.iter().position(|s| s == col) {
                        if let Some(value) = row.columns.get(idx) {
                            record.set(col, value.clone());
                        }
                    }
                }
            } else {
                for col in columns {
                    if let Some(idx) = col.strip_prefix('c').and_then(|s| s.parse::<usize>().ok()) {
                        if let Some(value) = row.columns.get(idx) {
                            record.set(col, value.clone());
                        }
                    }
                }
            }
            apply_public_row_envelope_parts(
                &mut record,
                logical_id,
                Value::text(collection),
                Value::text(kind),
                tenant,
                entity.created_at,
                entity.updated_at,
            );

            fill_document_body_fields(&mut record, Some(columns), doc_body.as_deref());

            Some(record)
        }
        EntityData::TimeSeries(ts) => {
            let mut record = UnifiedRecord::new();
            record.set_arc(sys_key_rid(), Value::UnsignedInteger(logical_id));

            for col in columns {
                match col.as_str() {
                    "metric" => record.set("metric", Value::text(ts.metric.clone())),
                    "timestamp_ns" => {
                        record.set("timestamp_ns", Value::UnsignedInteger(ts.timestamp_ns))
                    }
                    "timestamp" => record.set("timestamp", Value::UnsignedInteger(ts.timestamp_ns)),
                    "time" => record.set("time", Value::UnsignedInteger(ts.timestamp_ns)),
                    "value" => record.set("value", Value::Float(ts.value)),
                    "tags" if !ts.tags.is_empty() => {
                        record.set("tags", timeseries_tags_value(&ts.tags));
                    }
                    _ => {
                        if let Some(value) = ts.fields.get(col) {
                            record.set(col, value.clone());
                        }
                    }
                }
            }

            Some(record)
        }
        _ => None,
    }
}

pub fn runtime_table_record_with_col_indices(
    entity: &UnifiedEntity,
    columns: &[String],
    idx_map: &[(usize, usize)],
) -> Option<UnifiedRecord> {
    if idx_map.is_empty() {
        return None;
    }
    let row = entity.data.as_row()?;
    if row.named.is_some() || row.columns.is_empty() {
        return None;
    }
    if row.schema.as_ref().is_some_and(|schema| {
        let moved = idx_map
            .iter()
            .any(|&(ci, si)| schema.get(si) != columns.get(ci));
        let holds_unmapped = || {
            columns.iter().enumerate().any(|(ci, column)| {
                !idx_map.iter().any(|&(mapped, _)| mapped == ci) && schema.contains(column)
            })
        };
        moved || (idx_map.len() < columns.len() && holds_unmapped())
    }) {
        return None;
    }
    if idx_map.len() == columns.len() && idx_map.iter().enumerate().all(|(at, &(ci, _))| at == ci) {
        if let Some(layout) = shared_layout(columns) {
            let mut values = Vec::with_capacity(layout.len());
            values.extend(
                idx_map
                    .iter()
                    .map_while(|&(_, si)| row.columns.get(si).cloned()),
            );
            if values.len() == columns.len() {
                return Some(projected_table_row(entity, row, layout, values));
            }
        }
    }
    let mut record = UnifiedRecord::with_capacity(6 + idx_map.len());
    for &(ci, si) in idx_map {
        if let Some(value) = row.columns.get(si) {
            record.set_owned(columns[ci].clone(), value.clone());
        }
    }
    set_public_row_envelope(&mut record, entity, row);
    Some(record)
}

pub fn runtime_table_record_from_entity_ref_projected(
    entity: &UnifiedEntity,
    columns: &[String],
) -> Option<UnifiedRecord> {
    if columns.is_empty() {
        return None;
    }
    if !matches!(&entity.data, EntityData::Row(_)) {
        return runtime_any_record_from_entity_ref(entity);
    }
    let row = entity.data.as_row()?;

    let mut record = projected_row_fields(entity, row, columns);
    fill_document_body_fields(
        &mut record,
        Some(columns),
        document_row_body_bytes(row).as_deref(),
    );
    Some(record)
}

pub fn runtime_document_record_from_entity_ref_projected(
    entity: &UnifiedEntity,
    columns: &[String],
) -> Option<UnifiedRecord> {
    let row = entity.data.as_row()?;
    let Some(Value::Json(body)) = row.get_field("body") else {
        return None;
    };
    let place = |name: &str| columns.binary_search_by(|column| column.as_str().cmp(name));
    if let Some(layout) = shared_layout(columns) {
        let mut values = Vec::with_capacity(layout.len());
        values.resize(columns.len(), Value::Null);
        let mut found = 0u64;
        reddb_types::document_body_codec::visit_selected_fields(
            body,
            |name| place(name).is_ok(),
            |name, value| {
                if let Ok(index) = place(name) {
                    values[index] = value;
                    found |= 1 << index;
                }
            },
        )
        .ok()?;
        let complete = columns.iter().enumerate().all(|(index, column)| {
            found & (1 << index) != 0
                || row
                    .get_field(column)
                    .map(|value| values[index] = value.clone())
                    .is_some()
        });
        if complete {
            return Some(projected_table_row(entity, row, layout, values));
        }
        let mut record = row_fields_by_name(entity, row, columns);
        for (index, value) in values.into_iter().enumerate() {
            if found & (1 << index) != 0 {
                record.set(&columns[index], value);
            }
        }
        return Some(record);
    }
    let mut record = row_fields_by_name(entity, row, columns);
    reddb_types::document_body_codec::visit_selected_fields(
        body,
        |name| place(name).is_ok(),
        |name, value| record.set(name, value),
    )
    .ok()?;
    Some(record)
}

fn projected_row_fields(
    entity: &UnifiedEntity,
    row: &crate::storage::entity::RowData,
    columns: &[String],
) -> UnifiedRecord {
    if row.named.is_some() || row.schema.is_some() {
        if let Some(layout) = shared_layout(columns) {
            let mut values = Vec::with_capacity(layout.len());
            values.extend(
                columns
                    .iter()
                    .map_while(|column| row.get_field(column).cloned()),
            );
            if values.len() == columns.len() {
                return projected_table_row(entity, row, layout, values);
            }
        }
    }
    row_fields_by_name(entity, row, columns)
}

fn row_fields_by_name(
    entity: &UnifiedEntity,
    row: &crate::storage::entity::RowData,
    columns: &[String],
) -> UnifiedRecord {
    let mut record = UnifiedRecord::with_capacity(6 + columns.len());

    if let Some(ref named) = row.named {
        for col in columns {
            if let Some(value) = named.get(col.as_str()) {
                record.set(col, value.clone());
            }
        }
    } else if let Some(ref schema) = row.schema {
        for col in columns {
            if let Some(idx) = schema.iter().position(|s| s == col) {
                if let Some(value) = row.columns.get(idx) {
                    record.set(col, value.clone());
                }
            }
        }
    } else {
        for col in columns {
            if let Some(idx) = col.strip_prefix('c').and_then(|s| s.parse::<usize>().ok()) {
                if let Some(value) = row.columns.get(idx) {
                    record.set(col, value.clone());
                }
            }
        }
    }
    set_public_row_envelope(&mut record, entity, row);
    record
}

#[inline(never)]
pub fn runtime_any_record_from_entity(entity: UnifiedEntity) -> Option<UnifiedRecord> {
    let EntityKind::TableRow { row_id, .. } = &entity.kind else {
        return model_record(&entity);
    };
    let row = entity.data.as_row()?;
    let mut record = UnifiedRecord::new();
    record.set_arc(sys_key_row_id(), Value::UnsignedInteger(*row_id));
    if let Some(named) = row.named.as_ref() {
        for (key, value) in named.iter() {
            record.set(key, value.clone());
        }
    } else {
        for (index, value) in row.columns.iter().enumerate() {
            record.set(&format!("c{index}"), value.clone());
        }
    }
    fill_document_body_fields(&mut record, None, document_row_body_bytes(row).as_deref());
    set_public_row_envelope(&mut record, &entity, row);
    Some(record)
}

pub fn runtime_any_record_from_entity_ref(entity: &UnifiedEntity) -> Option<UnifiedRecord> {
    let EntityKind::TableRow { row_id, .. } = &entity.kind else {
        return model_record(entity);
    };
    let row = entity.data.as_row()?;
    let mut record = UnifiedRecord::new();
    record.set_arc(sys_key_row_id(), Value::UnsignedInteger(*row_id));
    if let Some(named) = row.named.as_ref() {
        for (key, value) in named.iter() {
            record.set(key, value.clone());
        }
    } else if let Some(schema) = row.schema.as_ref() {
        for (name, value) in schema.iter().zip(row.columns.iter()) {
            record.set(name, value.clone());
        }
    } else {
        for (index, value) in row.columns.iter().enumerate() {
            record.set(&format!("c{index}"), value.clone());
        }
    }
    fill_document_body_fields(&mut record, None, document_row_body_bytes(row).as_deref());
    set_public_row_envelope(&mut record, entity, row);
    Some(record)
}

fn model_record(entity: &UnifiedEntity) -> Option<UnifiedRecord> {
    let mut record = RowRecordBuilder::with_capacity(24);
    let envelope = |kind: &str| RowEnvelope {
        logical_id: entity.logical_id().raw(),
        collection: Value::text(entity.kind.collection()),
        kind: Value::text(kind),
        tenant: Value::Null,
        created_at: entity.created_at,
        updated_at: entity.updated_at,
    };
    let in_a_graph = matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_));
    if !in_a_graph {
        record.push("created_at", Value::UnsignedInteger(entity.created_at));
        record.push("updated_at", Value::UnsignedInteger(entity.updated_at));
    }
    let (entity_type, capabilities) = match (&entity.kind, &entity.data) {
        (EntityKind::GraphNode(kind), EntityData::Node(node)) => {
            let envelope = envelope("node");
            envelope.push_aliases(&mut record);
            record.push("label", Value::text(kind.label.as_str()));
            record.push("node_type", Value::text(kind.node_type.as_str()));
            push_sorted(&mut record, &node.properties);
            envelope.push(&mut record);
            ("graph_node", "graph,graph_node")
        }
        (EntityKind::GraphEdge(kind), EntityData::Edge(edge)) => {
            let envelope = envelope("edge");
            envelope.push_aliases(&mut record);
            record.push("label", Value::text(kind.label.as_str()));
            record.push("from_rid", graph_endpoint_rid_value(&kind.from_node));
            record.push("to_rid", graph_endpoint_rid_value(&kind.to_node));
            record.push("weight", Value::Float(edge.weight as f64));
            push_sorted(&mut record, &edge.properties);
            envelope.push(&mut record);
            ("graph_edge", "graph,graph_edge")
        }
        (EntityKind::Vector { .. }, EntityData::Vector(vector)) => {
            record.push(
                "dimension",
                Value::UnsignedInteger(vector.dense.len() as u64),
            );
            if let Some(content) = &vector.content {
                record.push("content", Value::text(content.as_str()));
            }
            ("vector", "embedding,similarity,vector")
        }
        (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(ts)) => {
            push_time_series_fields(&mut record, ts);
            ("timeseries", "document,metric,temporal,timeseries")
        }
        (EntityKind::QueueMessage { position, .. }, EntityData::QueueMessage(msg)) => {
            record.push("position", Value::UnsignedInteger(*position));
            record.push("payload", msg.payload.clone());
            record.push("attempts", Value::UnsignedInteger(msg.attempts as u64));
            record.push("acked", Value::Boolean(msg.acked));
            if let Some(priority) = msg.priority {
                record.push("priority", Value::Integer(priority as i64));
            }
            ("queue_message", "document,message,queue")
        }
        _ => return None,
    };
    if !in_a_graph {
        record.push("rid", Value::UnsignedInteger(entity.logical_id().raw()));
        record.push("red_collection", Value::text(entity.kind.collection()));
        record.push("red_kind", Value::text(entity.kind.storage_type()));
        record.push(
            "red_sequence_id",
            Value::UnsignedInteger(entity.sequence_id),
        );
    }
    record.push("red_entity_type", Value::text(entity_type));
    record.push("red_capabilities", Value::text(capabilities));
    let mut record = record.finish();
    apply_runtime_identity_hints(&mut record, entity);
    Some(record)
}

fn push_sorted(record: &mut RowRecordBuilder, fields: &std::collections::HashMap<String, Value>) {
    let mut fields: Vec<_> = fields.iter().collect();
    fields.sort_unstable_by_key(|(name, _)| *name);
    for (name, value) in fields {
        record.push(name, value.clone());
    }
}

fn push_time_series_fields(
    record: &mut RowRecordBuilder,
    ts: &crate::storage::entity::TimeSeriesData,
) {
    record.push("metric", Value::text(ts.metric.as_str()));
    record.push("timestamp_ns", Value::UnsignedInteger(ts.timestamp_ns));
    record.push("timestamp", Value::UnsignedInteger(ts.timestamp_ns));
    record.push("time", Value::UnsignedInteger(ts.timestamp_ns));
    record.push("value", Value::Float(ts.value));
    if !ts.tags.is_empty() {
        record.push("tags", timeseries_tags_value(&ts.tags));
    }
    push_sorted(record, &ts.fields);
}

pub fn timeseries_tags_value(tags: &std::collections::HashMap<String, String>) -> Value {
    Value::Json(encode_timeseries_tags(tags).unwrap_or_default())
}

fn encode_timeseries_tags(
    tags: &std::collections::HashMap<String, String>,
) -> Result<Vec<u8>, std::fmt::Error> {
    use crate::serde_json::write_quoted_string;

    let mut entries: Vec<_> = tags.iter().collect();
    entries.sort_unstable_by_key(|(key, _)| *key);
    let capacity = entries
        .iter()
        .fold(2, |size, (key, value)| size + key.len() + value.len() + 6);
    let mut json = String::with_capacity(capacity);
    json.push('{');
    for (index, (key, stored)) in entries.into_iter().enumerate() {
        if index != 0 {
            json.push(',');
        }
        write_quoted_string(&mut json, key)?;
        json.push(':');
        let text = match stored.strip_prefix(TIMESERIES_TAG_JSON_PREFIX) {
            None => Some(stored.as_str()),
            Some(encoded) => encoded
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .filter(|s| !s.bytes().any(|b| matches!(b, 0..=31 | b'"' | b'\\'))),
        };
        if let Some(text) = text {
            write_quoted_string(&mut json, text)?;
        } else {
            decode_stored_tag_value(stored).write_compact_to(&mut json)?;
        }
    }
    json.push('}');
    Ok(json.into_bytes())
}

#[inline(never)]
pub fn set_runtime_entity_metadata(
    record: &mut UnifiedRecord,
    entity_type: &str,
    capabilities: BTreeSet<String>,
) {
    let capabilities_text = capabilities.into_iter().collect::<Vec<_>>().join(",");
    record.set_arc(
        sys_key_red_entity_type(),
        Value::text(entity_type.to_string()),
    );
    record.set_arc(sys_key_red_capabilities(), Value::text(capabilities_text));
}

pub fn runtime_record_capability_list<const N: usize>(values: [&str; N]) -> BTreeSet<String> {
    values.into_iter().map(|value| value.to_string()).collect()
}

pub fn runtime_row_capabilities(row: &crate::storage::entity::RowData) -> BTreeSet<String> {
    let mut capabilities = runtime_record_capability_list(["table", "structured"]);
    if row.has_kv_shape() {
        capabilities.insert("kv".to_string());
    }
    if runtime_row_has_document_capability(row) {
        capabilities.insert("document".to_string());
    }
    capabilities
}

pub fn runtime_row_capabilities_str(row: &crate::storage::entity::RowData) -> &'static str {
    let is_kv = row.has_kv_shape();
    let is_doc = runtime_row_has_document_capability(row);
    match (is_kv, is_doc) {
        (false, false) => "structured,table",
        (true, false) => "kv,structured,table",
        (false, true) => "document,structured,table",
        (true, true) => "document,kv,structured,table",
    }
}

pub fn runtime_row_entity_type(row: &crate::storage::entity::RowData) -> &'static str {
    if row.has_kv_shape() {
        return "kv";
    }

    if runtime_row_has_document_capability(row) {
        "document"
    } else {
        "table"
    }
}

pub fn runtime_row_has_document_capability(row: &crate::storage::entity::RowData) -> bool {
    row.named
        .as_ref()
        .map(|named| named.values().any(runtime_documentish_value))
        .unwrap_or(false)
        || row.columns.iter().any(runtime_documentish_value)
}

pub fn runtime_documentish_value(value: &Value) -> bool {
    matches!(value, Value::Json(_) | Value::Blob(_))
}

pub fn runtime_entity_type_and_capabilities(
    entity: &UnifiedEntity,
) -> (&'static str, BTreeSet<String>) {
    match (&entity.kind, &entity.data) {
        (EntityKind::TableRow { .. }, EntityData::Row(row)) => {
            (runtime_row_entity_type(row), runtime_row_capabilities(row))
        }
        (EntityKind::GraphNode(_), EntityData::Node(_)) => (
            "graph_node",
            runtime_record_capability_list(["graph", "graph_node"]),
        ),
        (EntityKind::GraphEdge(_), EntityData::Edge(_)) => (
            "graph_edge",
            runtime_record_capability_list(["graph", "graph_edge"]),
        ),
        (EntityKind::Vector { .. }, EntityData::Vector(_)) => (
            "vector",
            runtime_record_capability_list(["vector", "similarity", "embedding"]),
        ),
        (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(_)) => (
            "timeseries",
            runtime_record_capability_list(["document", "timeseries", "metric", "temporal"]),
        ),
        (EntityKind::QueueMessage { .. }, EntityData::QueueMessage(_)) => (
            "queue_message",
            runtime_record_capability_list(["document", "queue", "message"]),
        ),
        _ => ("unknown", BTreeSet::new()),
    }
}

pub fn apply_runtime_identity_hints(record: &mut UnifiedRecord, entity: &UnifiedEntity) {
    for cross_ref in entity.cross_refs() {
        let value = match cross_ref.ref_type {
            RefType::VectorToRow | RefType::NodeToRow => Some(Value::RowRef(
                cross_ref.target_collection.as_str().into(),
                cross_ref.target.raw(),
            )),
            RefType::VectorToNode | RefType::RowToNode => Some(Value::NodeRef(format!(
                "{}:{}",
                cross_ref.target_collection, cross_ref.target
            ))),
            RefType::RowToEdge | RefType::EdgeToVector => Some(Value::EdgeRef(format!(
                "{}:{}",
                cross_ref.target_collection, cross_ref.target
            ))),
            _ => Some(Value::text(format!(
                "{}:{}",
                cross_ref.target_collection, cross_ref.target
            ))),
        };

        if let Some(value) = value {
            let link_key: std::sync::Arc<str> = std::sync::Arc::from("_linked_identity");
            match cross_ref.ref_type {
                RefType::VectorToRow | RefType::NodeToRow => {
                    record.set_arc(std::sync::Arc::from("_source_row"), value.clone());
                    record.overflow_entry_or_insert(link_key, value);
                }
                RefType::VectorToNode | RefType::RowToNode => {
                    record.set_arc(std::sync::Arc::from("_source_node"), value.clone());
                    record.overflow_entry_or_insert(link_key, value);
                }
                RefType::RowToEdge | RefType::EdgeToVector => {
                    record.set_arc(std::sync::Arc::from("_source_edge"), value.clone());
                    record.overflow_entry_or_insert(link_key, value);
                }
                _ => {
                    record.overflow_entry_or_insert(
                        std::sync::Arc::from("_source_entity"),
                        value.clone(),
                    );
                    record.overflow_entry_or_insert(link_key, value);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "records_tests.rs"]
mod tests;
