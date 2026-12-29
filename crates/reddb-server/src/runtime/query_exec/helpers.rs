use super::json_writers::timeseries_tags_json_value;
use super::*;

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

pub(crate) fn extract_equality_prefilter(filter: &Filter) -> Option<(String, Value)> {
    use reddb_rql::ast::{CompareOp, FieldRef};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.clone(),
                _ => return None,
            };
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
                Value::Text(s) => s.parse::<u64>().ok(),
                _ => None,
            }
        }
        Filter::And(_, _) if super::table::runtime_filter_contains_compare_expr(filter) => None,
        Filter::And(left, right) => extract_entity_id_from_filter(&Some(*left.clone()))
            .or_else(|| extract_entity_id_from_filter(&Some(*right.clone()))),
        _ => None,
    }
}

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

pub(crate) fn bind_typed_filter(db: &RedDB, table: &str, alias: &str, filter: &mut Filter) {
    use crate::runtime::text_comparison::ColumnTypes;
    use reddb_types::DataType;
    let columns = ColumnTypes::new(db, table, alias);
    fn bind(value: &mut Value, field: &FieldRef, columns: &ColumnTypes<'_>) {
        if let Some(bound) = columns.literal(field, value) {
            *value = bound;
        }
    }
    fn visit_lists(expr: &mut Expr, columns: &ColumnTypes<'_>) {
        match expr {
            Expr::InList { target, values, .. } => {
                if let Expr::Column { field, .. } = target.as_ref() {
                    for value in values {
                        if let Expr::Literal { value, .. } = value {
                            bind(value, field, columns);
                        }
                    }
                }
            }
            Expr::UnaryOp { operand, .. } => visit_lists(operand, columns),
            Expr::BinaryOp { lhs, rhs, .. } => {
                visit_lists(lhs, columns);
                visit_lists(rhs, columns);
            }
            _ => {}
        }
    }
    fn visit(filter: &mut Filter, columns: &ColumnTypes<'_>) {
        match filter {
            Filter::Compare { field, value, .. } => bind(value, field, columns),
            Filter::Between { field, low, high } => {
                bind(low, field, columns);
                bind(high, field, columns);
            }
            Filter::In { field, values } => {
                for value in values {
                    bind(value, field, columns);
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
            } if columns.get(field) == Some(DataType::Uuid) => {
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
            Filter::CompareExpr { lhs, rhs, .. } => match (lhs, rhs) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. })
                | (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                    bind(value, field, columns);
                }
                (lhs, rhs) => {
                    visit_lists(lhs, columns);
                    visit_lists(rhs, columns);
                }
            },
            Filter::And(left, right) | Filter::Or(left, right) => {
                visit(left, columns);
                visit(right, columns);
            }
            Filter::Not(inner) => visit(inner, columns),
            _ => {}
        }
    }
    visit(filter, &columns);
}

pub(crate) fn names_nested_field(db: &RedDB, table: &str, alias: &str, field: &FieldRef) -> bool {
    use crate::catalog::CollectionModel;
    let FieldRef::TableColumn {
        table: before_dot,
        column,
    } = field
    else {
        return false;
    };
    if before_dot.is_empty() || runtime_table_context_matches(before_dot, Some(table), Some(alias))
    {
        return false;
    }
    let whole_row = match db
        .collection_contract_arc(table)
        .map(|contract| contract.declared_model)
    {
        Some(CollectionModel::Document) => "body",
        Some(CollectionModel::TimeSeries(_)) => "tags",
        Some(CollectionModel::Graph(_)) => "properties",
        None if is_universal_query_source(table) => return false,
        _ => return true,
    };
    before_dot != whole_row || matches!(column.as_str(), "rid" | "entity_id")
}

pub(crate) fn hide_nested_fields(db: &RedDB, table: &str, alias: &str, filter: &mut Filter) {
    let nested = |field: &FieldRef| names_nested_field(db, table, alias, field);
    let nested_place = |expr: &Expr| {
        matches!(expr, Expr::FunctionCall { name, args, .. }
            if (name.eq_ignore_ascii_case("HAVERSINE")
                || name.get(..4).is_some_and(|start| start.eq_ignore_ascii_case("GEO_")))
                && matches!(args.first(), Some(Expr::Column { field, .. }) if nested(field)))
    };
    let hide = match &*filter {
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => nested(field),
        Filter::CompareFields { left, right, .. } => nested(left) || nested(right),
        Filter::CompareExpr { lhs, rhs, .. } => nested_place(lhs) || nested_place(rhs),
        Filter::And(..) | Filter::Or(..) | Filter::Not(_) => false,
    };
    if hide {
        let condition = std::mem::replace(filter, Filter::IsNull(FieldRef::column("", "")));
        *filter = Filter::Not(Box::new(Filter::Not(Box::new(condition))));
    } else if let Filter::And(left, right) | Filter::Or(left, right) = filter {
        hide_nested_fields(db, table, alias, left);
        hide_nested_fields(db, table, alias, right);
    }
}

pub(crate) fn bound_table_filter(db: &RedDB, query: &TableQuery) -> Option<Filter> {
    let mut filter = effective_table_filter(query)?;
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    bind_typed_filter(db, &query.table, alias, &mut filter);
    hide_nested_fields(db, &query.table, alias, &mut filter);
    Some(filter)
}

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

pub(crate) fn find_equality_index(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Option<(Vec<u8>, super::super::index_store::RegisteredIndex)> {
    let (column, key) = extract_index_candidate(filter)?;
    Some((key, idx_store.find_hash_index_for_column(table, &column)?))
}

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
        _ => {}
    }
}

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

pub(crate) fn resolve_entity_field<'a>(
    entity: &'a crate::storage::unified::entity::UnifiedEntity,
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;

    let (column, document_path) = match field {
        FieldRef::TableColumn { table, column } => {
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

    if let Some(row) = entity.data.as_row() {
        if let Some(Value::Json(bytes)) = row.get_field("body") {
            if let Some(value) = crate::document_body::read_body_field(bytes, column) {
                return Some(Cow::Owned(value));
            }
        }
        if let Some(value) = row.get_field(column) {
            return Some(Cow::Borrowed(value));
        }
    }

    if let EntityData::Node(ref node) = entity.data {
        if let Some(value) = node.properties.get(column) {
            return Some(Cow::Borrowed(value));
        }
    }

    if let EntityData::Edge(ref edge) = entity.data {
        if column == "weight" {
            return Some(Cow::Owned(Value::Float(edge.weight as f64)));
        }
        if let Some(value) = edge.properties.get(column) {
            return Some(Cow::Borrowed(value));
        }
    }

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
        if let Some(Value::Json(bytes)) = row.get_field("body").filter(|_| root != "body") {
            if let Some(value) = crate::document_body::read_body_field(bytes, path) {
                return Some(value);
            }
            if let Some(value) = crate::document_body::read_body_field(bytes, root) {
                return resolve_runtime_document_path_from_value(&value, tail);
            }
        }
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

    if let EntityData::QueueMessage(ref message) = entity.data {
        if root != "payload" {
            return None;
        }
        if tail.is_empty() {
            return Some(message.payload.clone());
        }
        return resolve_runtime_document_path_from_value(&message.payload, tail);
    }

    None
}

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

pub(crate) fn hash_in_lookup_by_key(
    table: &str,
    index_name: &str,
    values: &[Value],
    idx_store: &super::super::index_store::IndexStore,
) -> Result<crate::storage::unified::hash_index::HashCandidates, crate::RedDBError> {
    let mut seen_keys = std::collections::HashSet::with_capacity(values.len());
    let mut combined: Vec<EntityId> = Vec::with_capacity(values.len());
    for value in values {
        let key = hash_lookup_key(value).expect("invariant: validated IN hash keys");
        if !seen_keys.insert(key.as_ref().to_vec()) {
            continue;
        }
        let part = idx_store
            .hash_lookup(table, index_name, key.as_ref())
            .map_err(|err| {
                crate::RedDBError::Internal(format!("paged hash IN index lookup failed: {err}"))
            })?;
        combined.extend_from_slice(&part);
    }
    Ok(combined.into())
}

pub(crate) fn try_resident_hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<Option<crate::storage::unified::hash_index::HashCandidates>, crate::RedDBError> {
    hash_eq_lookup(filter, table, idx_store, true)
}

#[cfg(test)]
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

fn reads_field(filter: &Filter, table: &str, name: &str) -> bool {
    let first = |column: &str| {
        let first = column.split('.').next();
        first.is_some_and(|first| first.eq_ignore_ascii_case(name))
    };
    let named = |field: &FieldRef| {
        matches!(field, FieldRef::TableColumn { table, column }
            if table.eq_ignore_ascii_case(name) || first(column))
    };
    match filter {
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => named(field),
        Filter::CompareFields { left, right, .. } => named(left) || named(right),
        Filter::CompareExpr { .. } => {
            let mut columns = std::collections::BTreeSet::new();
            crate::runtime::authz::policy_columns::collect_filter_columns(
                filter,
                table,
                None,
                &mut columns,
            );
            columns.iter().any(|column| first(column))
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            reads_field(left, table, name) || reads_field(right, table, name)
        }
        Filter::Not(inner) => reads_field(inner, table, name),
    }
}

pub(super) fn needs_vector_metadata(
    entity: &crate::storage::unified::entity::UnifiedEntity,
    filter: &Filter,
    table: &str,
) -> bool {
    matches!(entity.data, EntityData::Vector(_)) && reads_field(filter, table, "metadata")
}

pub(super) fn filters_metadata(filter: &Filter, table: &str) -> bool {
    reads_field(filter, table, "metadata")
}

pub(super) fn with_vector_metadata<'a>(
    db: &RedDB,
    record: &'a UnifiedRecord,
    table_name: &str,
) -> RedDBResult<Option<std::borrow::Cow<'a, UnifiedRecord>>> {
    use std::borrow::Cow;
    if record.get("red_entity_type").and_then(Value::as_text) != Some("vector") {
        return Ok(Some(Cow::Borrowed(record)));
    }
    let Some(Value::UnsignedInteger(rid)) = record.get("rid") else {
        return Ok(None);
    };
    let id = crate::storage::EntityId::new(*rid);
    let store = db.store();
    let metadata = store.try_get_metadata(table_name, id, usize::MAX)?;
    if metadata.is_none() && store.get(table_name, id).is_none() {
        return Ok(None);
    }
    let metadata = crate::application::entity::metadata_to_json(&metadata.unwrap_or_default());
    let mut record = record.clone();
    record.set("metadata", Value::Json(metadata.to_string().into_bytes()));
    Ok(Some(Cow::Owned(record)))
}

fn with_series_tags<'a>(
    db: &RedDB,
    entity: &'a crate::storage::unified::entity::UnifiedEntity,
) -> Option<std::borrow::Cow<'a, crate::storage::unified::entity::UnifiedEntity>> {
    use std::borrow::Cow;
    let EntityData::TimeSeries(point) = &entity.data else {
        return Some(Cow::Borrowed(entity));
    };
    let Some(series) = point.series_id.filter(|_| point.tags.is_empty()) else {
        return Some(Cow::Borrowed(entity));
    };
    let tags = crate::runtime::impl_timeseries::kept_series_tags(
        &db.store(),
        entity.kind.collection(),
        series,
    )?;
    let mut entity = entity.clone();
    if let EntityData::TimeSeries(point) = &mut entity.data {
        point.tags = tags;
    }
    Some(Cow::Owned(entity))
}

pub(crate) fn stored_text(
    db: &RedDB,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    table_name: &str,
    column: &str,
) -> Option<std::sync::Arc<str>> {
    let field = FieldRef::column("", column);
    let value = if matches!(entity.data, EntityData::Vector(_)) {
        let mut record = crate::runtime::record_search::runtime_any_record_from_entity_ref(entity)?;
        let metadata = db
            .store()
            .try_get_metadata(entity.kind.collection(), entity.id, usize::MAX)
            .ok()?
            .unwrap_or_default();
        let metadata = crate::application::entity::metadata_to_json(&metadata);
        record.set("metadata", Value::Json(metadata.to_string().into_bytes()));
        crate::runtime::join_filter::resolve_runtime_field(&record, &field, Some(table_name), None)
    } else {
        let entity = with_series_tags(db, entity)?;
        resolve_entity_field(&entity, &field, table_name, table_name)
            .map(std::borrow::Cow::into_owned)
    };
    match value? {
        Value::Text(text) => Some(text),
        Value::Json(bytes) => match crate::json::from_slice(&bytes).ok()? {
            crate::json::Value::String(text) => Some(text.into()),
            _ => None,
        },
        _ => None,
    }
}

pub(crate) fn evaluate_vector_filter(
    db: Option<&RedDB>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    metadata: &crate::storage::Metadata,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let Some(mut record) =
        crate::runtime::record_search::runtime_any_record_from_entity_ref(entity)
    else {
        return Ok(false);
    };
    let metadata = crate::application::entity::metadata_to_json(metadata);
    record.set("metadata", Value::Json(metadata.to_string().into_bytes()));
    crate::runtime::join_filter::evaluate_runtime_filter_result_with_db(
        db,
        &record,
        filter,
        Some(table_name),
        Some(table_alias),
    )
}

pub(crate) fn evaluate_entity_filter_result_with_db(
    db: Option<&RedDB>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let document = db.map(|db| crate::runtime::record_search::document_from_text(db, entity));
    let entity = match &document {
        Some(Ok(Some(document))) => document,
        Some(Err(_)) => return Ok(false),
        _ => entity,
    };
    evaluate_readable_entity(db, entity, filter, table_name, table_alias)
}

fn evaluate_readable_entity(
    db: Option<&RedDB>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let hydrated = match (&entity.data, db) {
        (_, Some(db)) if needs_vector_metadata(entity, filter, table_name) => {
            if entity.id.raw() == 0 {
                return Ok(false);
            }
            let metadata = db
                .store()
                .try_get_metadata(entity.kind.collection(), entity.id, usize::MAX)?
                .unwrap_or_default();
            return evaluate_vector_filter(
                Some(db),
                entity,
                &metadata,
                filter,
                table_name,
                table_alias,
            );
        }
        (EntityData::TimeSeries(_), Some(db)) if reads_field(filter, table_name, "tags") => {
            let Some(entity) = with_series_tags(db, entity) else {
                return Ok(false);
            };
            entity
        }
        _ => std::borrow::Cow::Borrowed(entity),
    };
    let entity = hydrated.as_ref();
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
        Filter::Not(inner)
            if db.is_none() || !super::table::runtime_filter_contains_compare_expr(inner) =>
        {
            !evaluate_readable_entity(db, entity, inner, table_name, table_alias)?
        }
        Filter::CompareExpr { .. } | Filter::Not(_) => {
            let exact = crate::runtime::rule_columns::with_exact_names(filter, |field| {
                resolve_entity_field(entity, field, table_name, table_alias).is_some()
            });
            if let Some(admitted) = exact {
                return Ok(admitted);
            }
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
            evaluate_readable_entity(db, entity, left, table_name, table_alias)?
                && evaluate_readable_entity(db, entity, right, table_name, table_alias)?
        }
        Filter::Or(left, right) => {
            evaluate_readable_entity(db, entity, left, table_name, table_alias)?
                || evaluate_readable_entity(db, entity, right, table_name, table_alias)?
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
