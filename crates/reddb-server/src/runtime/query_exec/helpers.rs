//! Filter + field extraction helpers used by the table query path.
//!
//! Pure functions split out of `query_exec.rs` to reduce the main
//! executor file size. Covers:
//!
//! - filter pre-processing (`extract_equality_prefilter`,
//!   `extract_index_candidate`, `extract_bloom_key_for_pk`)
//! - projection column name extraction
//! - entity field resolution including document path walking
//!
//! Every function is visible to the parent `query_exec` module as
//! `pub(crate)` so submodules can cross-reference if needed.

use super::json_writers::timeseries_tags_json_value;
use super::*;

/// A sealed SQL bound describes the physical row column. A runtime field
/// that resolves to a system field, positional slot, or path can differ.
pub(super) fn sealed_time_filter<'a>(
    spec: &'a crate::storage::timeseries::HypertableSpec,
    query: &TableQuery,
    filter: &Filter,
) -> Option<reddb_engine::storage::metadata_codec::SealedTimeFilter<'a>> {
    if crate::runtime::function_budget::stored_function_active() {
        return None;
    }
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let field = FieldRef::column("", &spec.time_column);
    if !matches!(
        super::filter_compiled::classify_field(&field, &query.table, alias),
        super::filter_compiled::EntityFieldKind::RowField(_)
    ) {
        return None;
    }
    crate::storage::query::planner::hypertable_pruning::sealed_time_filter(spec, alias, filter)
}

/// Extract the first equality condition from an AND filter for fast pre-filtering.
/// For `WHERE city = 'NYC' AND age > 30`, returns Some(("city", Value::text("NYC"))).
/// This lets us do a direct HashMap lookup before the full filter evaluation.
pub(crate) fn extract_equality_prefilter(filter: &Filter) -> Option<(String, Value)> {
    use reddb_rql::ast::{CompareOp, FieldRef};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.clone(),
                _ => return None,
            };
            // Skip system fields (they're not in named HashMap)
            if col.starts_with('_') {
                return None;
            }
            Some((col, value.clone()))
        }
        Filter::And(left, right) => {
            extract_equality_prefilter(left).or_else(|| extract_equality_prefilter(right))
        }
        _ => None,
    }
}

/// Extract entity_id from `WHERE rid = N` for O(1) direct lookup.
pub(crate) fn extract_entity_id_from_filter(
    filter: &Option<reddb_rql::ast::Filter>,
) -> Option<u64> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    let filter = filter.as_ref()?;
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let field_name = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if field_name != "rid" && field_name != "entity_id" {
                return None;
            }
            match value {
                Value::Integer(n) => Some(*n as u64),
                Value::UnsignedInteger(n) => Some(*n),
                // The document/client API passes the rid as a string literal
                // (`WHERE rid = '1024'`, since `Documents::get` takes `rid:
                // &str`); coerce a numeric-text rid to the entity-id so the
                // O(1) lookup fires and `get(collection, rid)` resolves
                // (#1364 / #1369 — rid is the canonical entity-id).
                Value::Text(s) => s.parse::<u64>().ok(),
                _ => None,
            }
        }
        // A point shortcut returns the row directly. Expression predicates
        // such as cron_overlaps still need the canonical residual evaluator.
        Filter::And(_, _) if super::table::runtime_filter_contains_compare_expr(filter) => None,
        Filter::And(left, right) => extract_entity_id_from_filter(&Some(*left.clone()))
            .or_else(|| extract_entity_id_from_filter(&Some(*right.clone()))),
        _ => None,
    }
}

/// Extract candidate `EntityId`s from `WHERE rid IN (...)` (or `entity_id IN (...)`)
/// for O(k) direct lookup instead of a full collection scan.
pub(crate) fn extract_entity_ids_in_from_filter(
    filter: &Option<reddb_rql::ast::Filter>,
) -> Option<Vec<EntityId>> {
    use reddb_rql::ast::{FieldRef, Filter};
    fn collect_in_ids(filter: &Filter) -> Option<Vec<EntityId>> {
        match filter {
            Filter::In { field, values } => {
                let FieldRef::TableColumn { column, .. } = field else {
                    return None;
                };
                if column != "rid" && column != "entity_id" {
                    return None;
                }
                let mut ids = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        Value::Integer(n) if *n >= 0 => ids.push(EntityId::new(*n as u64)),
                        Value::UnsignedInteger(n) => ids.push(EntityId::new(*n)),
                        Value::Text(s) => {
                            if let Ok(n) = s.parse::<u64>() {
                                ids.push(EntityId::new(n));
                            }
                        }
                        Value::Null => {}
                        // Non-numeric literal cannot match an entity_id.
                        _ => {}
                    }
                }
                ids.sort_unstable();
                ids.dedup();
                Some(ids)
            }
            Filter::And(left, right) => collect_in_ids(left).or_else(|| collect_in_ids(right)),
            _ => None,
        }
    }
    collect_in_ids(filter.as_ref()?)
}

/// Extract a bloom filter key hint from an internal-PK equality filter.
///
/// The segment-level bloom only indexes RedDB's synthetic
/// `rid` entity-id column — every entity is hashed into the bloom by
/// that key on insert. User-declared columns named `id`, `row_id`, or
/// `key` are NOT guaranteed to be in the bloom (they're application
/// data, not engine-managed PKs); treating them as bloom-keyed
/// produced false-negative pruning that silently dropped every row
/// matching `WHERE id = N` against tables whose `id` column was just
/// a regular user field.
///
/// Restricted to `rid` so the bloom probe is always sound.
/// User-PK pruning belongs in a separate code path tied to actual
/// PRIMARY KEY metadata or registered index hints.
pub(crate) fn extract_bloom_key_for_pk(filter: &reddb_rql::ast::Filter) -> Option<Vec<u8>> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let field_name = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if field_name != "rid" {
                return None;
            }
            let key = match value {
                Value::Text(s) => s.as_bytes().to_vec(),
                Value::Integer(n) => n.to_le_bytes().to_vec(),
                Value::UnsignedInteger(n) => n.to_le_bytes().to_vec(),
                _ => return None,
            };
            Some(key)
        }
        Filter::And(left, right) => {
            extract_bloom_key_for_pk(left).or_else(|| extract_bloom_key_for_pk(right))
        }
        _ => None,
    }
}

/// Bind literals to the declared column type before selecting an index. Integer
/// and BigInt compare numerically but need not have the same physical hash key.
pub(crate) fn bind_typed_filter(db: &RedDB, table: &str, alias: &str, filter: &mut Filter) {
    use reddb_types::DataType;
    let contract = std::cell::OnceCell::new();
    let column_type = |field: &FieldRef| {
        let FieldRef::TableColumn {
            table: qualifier,
            column,
        } = field
        else {
            return None;
        };
        if !qualifier.is_empty() && qualifier != table && qualifier != alias {
            return None;
        }
        contract
            .get_or_init(|| db.collection_contract_arc(table))
            .as_ref()
            .and_then(|contract| contract.declared_columns.iter().find(|c| c.name == *column))
            .and_then(|c| {
                DataType::from_sql_name(&c.data_type)
                    .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
            })
    };
    fn bind(value: &mut Value, ty: Option<DataType>) {
        match (ty, &*value) {
            (Some(DataType::Uuid), Value::Text(text)) => {
                if let Ok(uuid) = reddb_types::coerce::coerce(text, DataType::Uuid, None) {
                    *value = uuid;
                }
            }
            (Some(DataType::BigInt), Value::Integer(n)) => *value = Value::BigInt(*n),
            (Some(DataType::BigInt), Value::UnsignedInteger(n)) => {
                if let Ok(n) = i64::try_from(*n) {
                    *value = Value::BigInt(n);
                }
            }
            _ => {}
        }
    }
    fn visit(filter: &mut Filter, column_type: &impl Fn(&FieldRef) -> Option<DataType>) {
        match filter {
            Filter::Compare { field, value, .. }
                if matches!(
                    value,
                    Value::Text(_) | Value::Integer(_) | Value::UnsignedInteger(_)
                ) =>
            {
                bind(value, column_type(field));
            }
            Filter::Between { field, low, high } => {
                let ty = column_type(field);
                bind(low, ty);
                bind(high, ty);
            }
            Filter::In { field, values } => {
                let ty = column_type(field);
                for value in values {
                    bind(value, ty);
                }
            }
            Filter::CompareExpr {
                lhs: Expr::Column { field, .. },
                op: CompareOp::Eq,
                rhs:
                    Expr::Cast {
                        inner,
                        target: DataType::Uuid,
                        ..
                    },
            } if column_type(field) == Some(DataType::Uuid) => {
                if let Expr::Literal {
                    value: Value::Text(text),
                    ..
                } = inner.as_ref()
                {
                    if let Ok(value) = reddb_types::coerce::coerce(text, DataType::Uuid, None) {
                        *filter = Filter::Compare {
                            field: field.clone(),
                            op: CompareOp::Eq,
                            value,
                        };
                    }
                }
            }
            Filter::And(left, right) | Filter::Or(left, right) => {
                visit(left, column_type);
                visit(right, column_type);
            }
            Filter::Not(inner) => visit(inner, column_type),
            _ => {}
        }
    }
    visit(filter, &column_type);
}

pub(crate) fn bound_table_filter(db: &RedDB, query: &TableQuery) -> Option<Filter> {
    let mut filter = effective_table_filter(query)?;
    bind_typed_filter(
        db,
        &query.table,
        query.alias.as_deref().unwrap_or(&query.table),
        &mut filter,
    );
    Some(filter)
}

/// Extract a (column_name, value_bytes) from a simple equality filter for index lookup.
pub(crate) fn extract_index_candidate(
    filter: &reddb_rql::ast::Filter,
) -> Option<(String, Vec<u8>)> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let column = match field {
                FieldRef::TableColumn { column, .. } => column.clone(),
                _ => return None,
            };
            let bytes = hash_lookup_key(value)?.as_ref().to_vec();
            Some((column, bytes))
        }
        Filter::And(left, right) => {
            extract_index_candidate(left).or_else(|| extract_index_candidate(right))
        }
        _ => None,
    }
}

/// The literal [`extract_index_candidate`] picks, with its column.
fn index_candidate_literal(filter: &reddb_rql::ast::Filter) -> Option<(&str, &Value)> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => match (field, value) {
            (
                FieldRef::TableColumn { column, .. },
                Value::Text(_)
                | Value::Integer(_)
                | Value::BigInt(_)
                | Value::UnsignedInteger(_)
                | Value::Uuid(_),
            ) => Some((column.as_str(), value)),
            _ => None,
        },
        Filter::And(left, right) => {
            index_candidate_literal(left).or_else(|| index_candidate_literal(right))
        }
        _ => None,
    }
}

/// Whether "no candidates" from the HASH index answers the filter.
///
/// Only when the literal has the column's declared type. A declared column
/// stores normalised values, so no row can equal the literal through a
/// coercion the index key does not see. An undeclared column keeps the scan.
pub(crate) fn hash_miss_answers_filter(
    db: &RedDB,
    table: &str,
    filter: &reddb_rql::ast::Filter,
) -> bool {
    use reddb_types::DataType;
    let Some((column, literal)) = index_candidate_literal(filter) else {
        return false;
    };
    let Some(contract) = db.collection_contract_arc(table) else {
        return false;
    };
    let Some(declared) = contract
        .declared_columns
        .iter()
        .find(|declared| declared.name == column)
    else {
        return false;
    };
    matches!(
        (
            reddb_types::knowledge::resolve_type_name(&declared.data_type),
            literal
        ),
        (Some(DataType::Uuid), Value::Uuid(_))
            | (Some(DataType::Text), Value::Text(_))
            | (
                Some(DataType::Integer | DataType::BigInt),
                Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_)
            )
    )
}

/// Whether "no candidates" from a HASH `IN (...)` lookup answers the filter.
/// True only when the filter is a top-level `IN` on a declared column and every
/// literal matches that column's declared type.
pub(crate) fn hash_in_miss_answers_filter(
    db: &RedDB,
    table: &str,
    filter: &reddb_rql::ast::Filter,
) -> bool {
    use reddb_rql::ast::{FieldRef, Filter};
    use reddb_types::DataType;
    let Filter::In {
        field: FieldRef::TableColumn { column, .. },
        values,
    } = filter
    else {
        return false;
    };
    let Some(contract) = db.collection_contract_arc(table) else {
        return false;
    };
    let Some(declared) = contract
        .declared_columns
        .iter()
        .find(|declared| declared.name == *column)
    else {
        return false;
    };
    let resolved = reddb_types::knowledge::resolve_type_name(&declared.data_type);
    values.iter().all(|literal| {
        matches!(
            (resolved, literal),
            (Some(DataType::Uuid), Value::Uuid(_))
                | (Some(DataType::Text), Value::Text(_))
                | (
                    Some(DataType::Integer | DataType::BigInt),
                    Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_)
                )
        )
    })
}

/// Extract ALL equality predicates from an AND-tree, one per indexed column.
/// Used by the TID bitmap path to AND multiple hash index lookups.
/// The triple is `(column_name, index_bytes, original_Value)`.
/// `original_Value` lets callers build covered-query records without decoding bytes.
/// Stops at OR / NOT — not AND-combinable.
pub(crate) fn extract_all_eq_candidates(
    filter: &reddb_rql::ast::Filter,
    out: &mut Vec<(String, Vec<u8>, reddb_types::Value)>,
) {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare {
            field,
            op: CompareOp::Eq,
            value,
        } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.clone(),
                _ => return,
            };
            let Some(key) = hash_lookup_key(value) else {
                return;
            };
            out.push((col, key.as_ref().to_vec(), value.clone()));
        }
        Filter::And(left, right) => {
            extract_all_eq_candidates(left, out);
            extract_all_eq_candidates(right, out);
        }
        _ => {}
    }
}

/// Extract range/equality predicates for zone-map segment pruning.
///
/// Walks a filter tree and collects `(column, ZoneColPred)` pairs for
/// simple comparisons on named user columns (not system fields).  The
/// caller passes the returned slice to `SegmentManager::for_each_entity_zoned`.
///
/// Returns owned `(String, Value)` pairs because the caller needs them to
/// outlive the filter borrow; `ZoneColPred` is reconstructed from refs at
/// the call site.
pub(crate) fn extract_zone_predicates(
    filter: &reddb_rql::ast::Filter,
    out: &mut Vec<(
        String,
        reddb_types::Value,
        crate::storage::unified::segment::ZoneColPredKind,
    )>,
) {
    use crate::storage::unified::segment::ZoneColPredKind;
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return,
            };
            // Skip system fields — they live outside named HashMap
            if col.starts_with('_') || col == "rid" || col == "entity_id" {
                return;
            }
            let kind = match op {
                CompareOp::Eq => ZoneColPredKind::Eq,
                CompareOp::Gt => ZoneColPredKind::Gt,
                CompareOp::Ge => ZoneColPredKind::Gte,
                CompareOp::Lt => ZoneColPredKind::Lt,
                CompareOp::Le => ZoneColPredKind::Lte,
                _ => return,
            };
            out.push((col.to_string(), value.clone(), kind));
        }
        Filter::Between { field, low, high } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return,
            };
            if col.starts_with('_') || col == "rid" || col == "entity_id" {
                return;
            }
            out.push((col.to_string(), low.clone(), ZoneColPredKind::Gte));
            out.push((col.to_string(), high.clone(), ZoneColPredKind::Lte));
        }
        Filter::And(left, right) => {
            extract_zone_predicates(left, out);
            extract_zone_predicates(right, out);
        }
        // OR / NOT: can't prune — skip
        _ => {}
    }
}

/// Extract source column names from SELECT projections for projection pushdown.
/// Dotted JSON/document paths need their root column materialized so the
/// projection phase can resolve the remaining path.
/// Returns empty Vec for SELECT * or when projections contain expressions/functions.
pub(crate) fn extract_select_column_names(projections: &[Projection]) -> Vec<String> {
    if projections.is_empty() || projections.iter().any(|p| matches!(p, Projection::All)) {
        return Vec::new();
    }
    projections
        .iter()
        .filter_map(|p| match p {
            Projection::Column(c) | Projection::Alias(c, _) if !c.starts_with("LIT:") => {
                Some(projection_source_column(c))
            }
            Projection::Field(FieldRef::TableColumn { table, column }, _)
                if !table.is_empty() && column.contains('.') =>
            {
                Some(table.clone())
            }
            Projection::Field(FieldRef::TableColumn { column, .. }, _) => {
                Some(projection_source_column(column))
            }
            _ => None,
        })
        .collect()
}

fn projection_source_column(column: &str) -> String {
    column
        .split_once('.')
        .map(|(head, _)| head.to_string())
        .unwrap_or_else(|| column.to_string())
}

// ─────────────────────────────────────────────────────────────────────────────
// Entity-level filter evaluation
// ─────────────────────────────────────────────────────────────────────────────
// These functions evaluate SQL WHERE clauses directly against raw UnifiedEntity
// data, avoiding the expensive intermediate step of creating a UnifiedRecord
// (which allocates a HashMap and copies ~10 system fields + all user fields).
//
// For a 5000-row table with a filter matching ~100 rows, this avoids creating
// ~4900 throwaway UnifiedRecords.
// ─────────────────────────────────────────────────────────────────────────────

/// Keep both predicate evaluators aligned with the native fields projected by SELECT.
pub(super) fn native_filter_value(data: &EntityData, column: &str) -> Option<Value> {
    match data {
        EntityData::Vector(vector) => match column {
            "content" => vector.content.as_deref().map(Value::text),
            "dimension" => Some(Value::UnsignedInteger(vector.dense.len() as u64)),
            _ => None,
        },
        EntityData::TimeSeries(ts) => match column {
            "metric" => Some(Value::text(ts.metric.as_str())),
            "timestamp_ns" | "timestamp" | "time" => Some(Value::UnsignedInteger(ts.timestamp_ns)),
            "value" => Some(Value::Float(ts.value)),
            "tags" => Some(timeseries_tags_json_value(&ts.tags)),
            _ => ts.fields.get(column).cloned(),
        },
        _ => None,
    }
}

/// Resolve a field reference directly from an entity, without creating a UnifiedRecord.
/// Returns a borrowed Value when possible, or an owned Value for computed fields.
pub(crate) fn resolve_entity_field<'a>(
    entity: &'a crate::storage::unified::entity::UnifiedEntity,
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;

    let (column, document_path) = match field {
        FieldRef::TableColumn { table, column } => {
            // If table qualifier is present, verify it matches
            if !table.is_empty()
                && !runtime_table_context_matches(
                    table.as_str(),
                    Some(table_name),
                    Some(table_alias),
                )
            {
                return resolve_entity_document_path(entity, &format!("{table}.{column}"))
                    .map(Cow::Owned);
            }
            let document_path = column.contains('.').then_some(column.as_str());
            (column.as_str(), document_path)
        }
        _ => return None,
    };

    // System fields — accessed directly from entity struct fields
    match column {
        "rid" | "entity_id" => {
            return Some(Cow::Owned(Value::UnsignedInteger(
                entity.logical_id().raw(),
            )));
        }
        "created_at" => {
            if let Some(value) =
                crate::runtime::retention_sweeper::maintenance_timestamp(entity, "created_at")
            {
                return Some(Cow::Owned(value));
            }
            if let Some(value) = entity
                .data
                .as_row()
                .and_then(|row| row.get_field("created_at"))
            {
                return Some(Cow::Borrowed(value));
            }
            return Some(Cow::Owned(Value::UnsignedInteger(entity.created_at)));
        }
        "updated_at" => {
            if let Some(value) =
                crate::runtime::retention_sweeper::maintenance_timestamp(entity, "updated_at")
            {
                return Some(Cow::Owned(value));
            }
            if let Some(value) = entity
                .data
                .as_row()
                .and_then(|row| row.get_field("updated_at"))
            {
                return Some(Cow::Borrowed(value));
            }
            return Some(Cow::Owned(Value::UnsignedInteger(entity.updated_at)));
        }
        "red_sequence_id" => {
            return Some(Cow::Owned(Value::UnsignedInteger(entity.sequence_id)));
        }
        "red_collection" => {
            return Some(Cow::Owned(Value::text(
                entity.kind.collection().to_string(),
            )));
        }
        "red_kind" => {
            return Some(Cow::Owned(Value::text(
                entity.kind.storage_type().to_string(),
            )));
        }
        "row_id" => {
            if let crate::storage::unified::entity::EntityKind::TableRow { row_id, .. } =
                &entity.kind
            {
                return Some(Cow::Owned(Value::UnsignedInteger(*row_id)));
            }
            return None;
        }
        _ => {}
    }

    // User fields — row data (named HashMap or columnar schema)
    if let Some(row) = entity.data.as_row() {
        if let Some(Value::Json(bytes)) = row.get_field("body") {
            if let Some(value) = crate::document_body::read_body_field(bytes, column) {
                return Some(Cow::Owned(value));
            }
        }
        if let Some(value) = row.get_field(column) {
            return Some(Cow::Borrowed(value));
        }
        // Positional column fallback (c0, c1, ...)
        if let Some(index) = column
            .strip_prefix('c')
            .and_then(|index| index.parse::<usize>().ok())
        {
            if let Some(value) = row.columns.get(index) {
                return Some(Cow::Borrowed(value));
            }
        }
    }

    // Node properties
    if let EntityData::Node(ref node) = entity.data {
        if let Some(value) = node.properties.get(column) {
            return Some(Cow::Borrowed(value));
        }
    }

    // Edge properties
    if let EntityData::Edge(ref edge) = entity.data {
        if column == "weight" {
            return Some(Cow::Owned(Value::Float(edge.weight as f64)));
        }
        if let Some(value) = edge.properties.get(column) {
            return Some(Cow::Borrowed(value));
        }
    }

    // Time-series points expose native metric/timestamp/value/tags plus any
    // extra user fields stored in `ts.fields` (`B-88b`). Business fields (such
    // as `id`, `region`, `units`) always resolve from `ts.fields`; never fall
    // through to the physical `logical_id` alias for `"id"` because SELECT
    // surfaces physical identity strictly via `rid` and leaves absent `id` NULL.
    if let EntityData::TimeSeries(ref ts) = entity.data {
        match column {
            "metric" => return Some(Cow::Owned(Value::text(ts.metric.as_str()))),
            "timestamp_ns" | "timestamp" | "time" => {
                return Some(Cow::Owned(Value::UnsignedInteger(ts.timestamp_ns)));
            }
            "value" => return Some(Cow::Owned(Value::Float(ts.value))),
            "tags" => return Some(Cow::Owned(timeseries_tags_json_value(&ts.tags))),
            _ => {
                if let Some(value) = ts.fields.get(column) {
                    return Some(Cow::Borrowed(value));
                }
            }
        }
        if let Some(path) = document_path {
            if let Some(value) = resolve_entity_document_path(entity, path) {
                return Some(Cow::Owned(value));
            }
        }
        return None;
    }

    if let Some(value) = native_filter_value(&entity.data, column) {
        return Some(Cow::Owned(value));
    }

    if let Some(path) = document_path {
        if let Some(value) = resolve_entity_document_path(entity, path) {
            return Some(Cow::Owned(value));
        }
    }

    // EntityKind fields (label, node_type, from_node, to_node)
    match &entity.kind {
        EntityKind::GraphNode(ref gn) => match column {
            "label" => return Some(Cow::Owned(Value::text(gn.label.to_string()))),
            "node_type" => return Some(Cow::Owned(Value::text(gn.node_type.to_string()))),
            _ => {}
        },
        EntityKind::GraphEdge(ref ge) => match column {
            "label" => return Some(Cow::Owned(Value::text(ge.label.to_string()))),
            "from_rid" => {
                if let Ok(id) = ge.from_node.parse::<u64>() {
                    return Some(Cow::Owned(Value::UnsignedInteger(id)));
                }
            }
            "to_rid" => {
                if let Ok(id) = ge.to_node.parse::<u64>() {
                    return Some(Cow::Owned(Value::UnsignedInteger(id)));
                }
            }
            "from_node" => return Some(Cow::Owned(Value::text(ge.from_node.to_string()))),
            "to_node" => return Some(Cow::Owned(Value::text(ge.to_node.to_string()))),
            _ => {}
        },
        _ => {}
    }

    // `id` aliases the entity's logical id, but only as a last resort:
    // documents, KV, and named tables carry no user-defined `id` column,
    // so `WHERE id = <v>` should match by logical id. Schema tables with a
    // DDL `id` column — and documents whose body promotes an `id` field —
    // resolve above via `row.get_field`, so the real value always wins.
    if column == "id" {
        return Some(Cow::Owned(Value::UnsignedInteger(
            entity.logical_id().raw(),
        )));
    }

    None
}

pub(crate) fn resolve_entity_document_path(
    entity: &crate::storage::unified::entity::UnifiedEntity,
    path: &str,
) -> Option<Value> {
    let segments = parse_runtime_document_path(path);
    let (root, tail) = segments.split_first()?;

    if let Some(row) = entity.data.as_row() {
        if let Some(value) = row.get_field(root) {
            if tail.is_empty() {
                return Some(value.clone());
            }
            return resolve_runtime_document_path_from_value(value, tail);
        }
    }

    let graph_properties = match &entity.data {
        EntityData::Node(node) => Some(&node.properties),
        EntityData::Edge(edge) => Some(&edge.properties),
        _ => None,
    };
    if let Some(properties) = graph_properties {
        // Graph records expose their property bag under `properties` as well
        // as direct fields. Keep static comparisons consistent with expressions.
        let (root, tail) = if root == "properties" {
            tail.split_first()?
        } else {
            (root, tail)
        };
        if let Some(value) = properties.get(root) {
            if tail.is_empty() {
                return Some(value.clone());
            }
            return resolve_runtime_document_path_from_value(value, tail);
        }
    }

    if let EntityData::TimeSeries(ref ts) = entity.data {
        let root_value = match root.as_str() {
            "tags" => Some(timeseries_tags_json_value(&ts.tags)),
            other => ts.fields.get(other).cloned(),
        }?;
        if tail.is_empty() {
            return Some(root_value);
        }
        return resolve_runtime_document_path_from_value(&root_value, tail);
    }

    None
}

// Integer keys stay inline and text borrows the parsed value; preparing an IN
// iterator must not allocate an unbudgeted vector of keys.
pub(crate) enum HashLookupKey<'a> {
    Borrowed(&'a [u8]),
    Inline([u8; 8]),
}

impl AsRef<[u8]> for HashLookupKey<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Inline(bytes) => bytes,
        }
    }
}

pub(crate) fn hash_lookup_key(value: &Value) -> Option<HashLookupKey<'_>> {
    match value {
        Value::Text(text) => Some(HashLookupKey::Borrowed(text.as_bytes())),
        Value::Uuid(bytes) => Some(HashLookupKey::Borrowed(bytes)),
        Value::Integer(value) | Value::BigInt(value) => {
            Some(HashLookupKey::Inline(value.to_le_bytes()))
        }
        Value::UnsignedInteger(value) => Some(HashLookupKey::Inline(value.to_le_bytes())),
        _ => None,
    }
}

/// Resolve an equality via HASH. Absence permits a scan; read/admission failures
/// are authoritative and must reach SELECT/UPDATE/DELETE unchanged.
pub(crate) fn try_hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<Option<crate::storage::unified::hash_index::HashCandidates>, crate::RedDBError> {
    hash_eq_lookup(filter, table, idx_store, false)
}

fn hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    resident_only: bool,
) -> Result<Option<crate::storage::unified::hash_index::HashCandidates>, crate::RedDBError> {
    use reddb_rql::ast::{FieldRef, Filter};
    if let Filter::In { field, values } = filter {
        let FieldRef::TableColumn { column, .. } = field else {
            return Ok(None);
        };
        let Some(idx) = idx_store.find_hash_index_for_column(table, column) else {
            return Ok(None);
        };
        let name = idx.hash_lookup_name();
        if values.iter().any(|value| hash_lookup_key(value).is_none()) {
            return Ok(None);
        }
        let keys = values
            .iter()
            .map(|value| hash_lookup_key(value).expect("invariant: every IN key was validated"));
        return idx_store
            .hash
            .lookup_union_owned(table, &name, keys)
            .map_err(|error| crate::RedDBError::Internal(error.to_string()));
    }
    let Some((column, key)) = extract_index_candidate(filter) else {
        return Ok(None);
    };
    let Some(index) = idx_store.find_hash_index_for_column(table, &column) else {
        return Ok(None);
    };
    if resident_only {
        return idx_store
            .hash
            .lookup_union_owned(
                table,
                &index.hash_lookup_name(),
                std::iter::once(key.as_slice()),
            )
            .map_err(|error| crate::RedDBError::Internal(error.to_string()));
    }
    idx_store
        .hash_lookup(table, &index.hash_lookup_name(), &key)
        .map(Some)
        .map_err(crate::RedDBError::Internal)
}

/// Resident intersections retain candidate owners and propagate admission errors.
pub(crate) fn try_resident_hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<Option<crate::storage::unified::hash_index::HashCandidates>, crate::RedDBError> {
    hash_eq_lookup(filter, table, idx_store, true)
}

/// Evaluate a SQL Filter directly against a UnifiedEntity without creating a
/// UnifiedRecord. This is the main performance optimization for filtered scans.
pub(crate) fn evaluate_entity_filter(
    entity: &crate::storage::unified::entity::UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> bool {
    evaluate_entity_filter_with_db(None, entity, filter, table_name, table_alias)
}

pub(crate) fn evaluate_entity_filter_with_db(
    db: Option<&RedDB>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> bool {
    evaluate_entity_filter_result_with_db(db, entity, filter, table_name, table_alias)
        .unwrap_or(false)
}

fn try_resolve_entity_filter_field<'a>(
    entity: &'a crate::storage::unified::entity::UnifiedEntity,
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<Option<std::borrow::Cow<'a, Value>>> {
    match resolve_entity_field(entity, field, table_name, table_alias) {
        Some(value) if matches!(value.as_ref(), Value::Secret(_)) => {
            try_secret_runtime_input(value.into_owned())
                .map(|value| value.map(std::borrow::Cow::Owned))
        }
        value => Ok(value),
    }
}

pub(crate) fn evaluate_entity_filter_result_with_db(
    db: Option<&RedDB>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    Ok(match filter {
        Filter::Compare { field, op, value } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .map(|candidate| try_compare_runtime_values(candidate.as_ref(), value, *op))
                .transpose()?
                .unwrap_or(false)
        }
        Filter::CompareFields { left, op, right } => {
            let left_val = try_resolve_entity_filter_field(entity, left, table_name, table_alias)?;
            let right_val =
                try_resolve_entity_filter_field(entity, right, table_name, table_alias)?;
            match (left_val, right_val) {
                (Some(l), Some(r)) => try_compare_runtime_values(l.as_ref(), r.as_ref(), *op)?,
                _ => false,
            }
        }
        Filter::CompareExpr { .. } => {
            // Entity-level evaluator can only resolve FieldRef-based
            // operands. For expression-shaped predicates we return
            // `true` so the row is NOT pre-filtered — downstream
            // per-record evaluation (which has full `UnifiedRecord`
            // context and the Expr walker) applies the real predicate.
            // Correctness is preserved; selectivity at the scan layer
            // is lost. The planner's `filter_compiled` layer also
            // routes this variant through its `Fallback` opcode.
            //
            // Phase 2.5.5 RLS universal: non-TableRow entities (graph
            // nodes, vectors, queue messages, timeseries points) need
            // the `any` record builder so policy predicates can reach
            // their native fields (node.properties, edge props,
            // message.payload, vector.metadata, timeseries.tags).
            let Some(db) = db else { return Ok(true) };
            let table_record = runtime_table_record_from_entity(entity.clone());
            let record = match table_record {
                Some(r) => Some(r),
                None => super::super::record_search_helpers::any_record_from_entity(entity.clone()),
            };
            let Some(record) = record else {
                return Ok(false);
            };
            return super::super::join_filter::evaluate_runtime_filter_result_with_db(
                Some(db),
                &record,
                filter,
                Some(table_name),
                Some(table_alias),
            );
        }
        Filter::And(left, right) => {
            evaluate_entity_filter_result_with_db(db, entity, left, table_name, table_alias)?
                && evaluate_entity_filter_result_with_db(
                    db,
                    entity,
                    right,
                    table_name,
                    table_alias,
                )?
        }
        Filter::Or(left, right) => {
            evaluate_entity_filter_result_with_db(db, entity, left, table_name, table_alias)?
                || evaluate_entity_filter_result_with_db(
                    db,
                    entity,
                    right,
                    table_name,
                    table_alias,
                )?
        }
        Filter::Not(inner) => {
            !evaluate_entity_filter_result_with_db(db, entity, inner, table_name, table_alias)?
        }
        Filter::IsNull(field) => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .map(|value| value.as_ref() == &Value::Null)
                .unwrap_or(true)
        }
        Filter::IsNotNull(field) => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .map(|value| value.as_ref() != &Value::Null)
                .unwrap_or(false)
        }
        Filter::In { field, values } => {
            let Some(candidate) =
                try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
            else {
                return Ok(false);
            };
            let mut matched = false;
            for value in values {
                if try_compare_runtime_values(candidate.as_ref(), value, CompareOp::Eq)? {
                    matched = true;
                    break;
                }
            }
            matched
        }
        Filter::Between { field, low, high } => {
            let Some(candidate) =
                try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
            else {
                return Ok(false);
            };
            try_compare_runtime_values(candidate.as_ref(), low, CompareOp::Ge)?
                && try_compare_runtime_values(candidate.as_ref(), high, CompareOp::Le)?
        }
        Filter::Like { field, pattern } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .and_then(|v| runtime_value_text_cow(v.as_ref()))
                .is_some_and(|value| like_matches(value.as_ref(), pattern))
        }
        Filter::StartsWith { field, prefix } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .and_then(|v| runtime_value_text_cow(v.as_ref()))
                .is_some_and(|value| value.starts_with(prefix.as_str()))
        }
        Filter::EndsWith { field, suffix } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .and_then(|v| runtime_value_text_cow(v.as_ref()))
                .is_some_and(|value| value.ends_with(suffix.as_str()))
        }
        Filter::Contains { field, substring } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .is_some_and(|value| runtime_value_contains(value.as_ref(), substring))
        }
    })
}

fn runtime_value_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::Array(values) => values
            .iter()
            .any(|value| runtime_value_contains(value, needle)),
        Value::Json(bytes) => {
            crate::serde_json::from_slice::<crate::serde_json::Value>(bytes)
                .ok()
                .is_some_and(|json| json_value_contains(&json, needle))
                || String::from_utf8_lossy(bytes).contains(needle)
        }
        other => runtime_value_text_cow(other).is_some_and(|value| value.contains(needle)),
    }
}

fn json_value_contains(value: &crate::serde_json::Value, needle: &str) -> bool {
    match value {
        crate::serde_json::Value::Array(values) => values
            .iter()
            .any(|value| json_value_contains(value, needle)),
        crate::serde_json::Value::String(value) => value == needle,
        crate::serde_json::Value::Integer(value) => value.to_string() == needle,
        crate::serde_json::Value::Number(value) => value.to_string() == needle,
        crate::serde_json::Value::Decimal(value) => value == needle,
        crate::serde_json::Value::Bool(value) => value.to_string() == needle,
        crate::serde_json::Value::Null | crate::serde_json::Value::Object(_) => false,
    }
}
