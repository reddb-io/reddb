use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use super::helpers::native_filter_value;
use super::*;
use crate::storage::unified::entity::{field_name_bloom, EntityData, EntityKind, UnifiedEntity};
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use reddb_types::{DataType, Value};

#[derive(Debug, Clone)]
pub enum EntityFieldKind {
    SystemEntityId,
    SystemCreatedAt,
    SystemUpdatedAt,
    SystemSequenceId,
    SystemCollection,
    SystemKind,
    SystemRowId,
    RowField(String),
    RowFieldFast { name: String, idx: u16 },
    DocumentPath(String),
    Unknown,
}

pub(crate) fn classify_field(
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
) -> EntityFieldKind {
    classify_field_inner(field, table_name, table_alias, None)
}

pub(crate) fn classify_field_with_schema(
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
    schema_cols: &[String],
) -> EntityFieldKind {
    classify_field_inner(field, table_name, table_alias, Some(schema_cols))
}

fn classify_field_inner(
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
    schema_cols: Option<&[String]>,
) -> EntityFieldKind {
    let column = match field {
        FieldRef::TableColumn { table, column } => {
            if !table.is_empty()
                && !runtime_table_context_matches(
                    table.as_str(),
                    Some(table_name),
                    Some(table_alias),
                )
            {
                return EntityFieldKind::DocumentPath(format!("{table}.{column}"));
            }
            column.as_str()
        }
        _ => return EntityFieldKind::Unknown,
    };

    match column {
        "rid" | "entity_id" => return EntityFieldKind::SystemEntityId,
        "rcreated_at" | "created_at" => return EntityFieldKind::SystemCreatedAt,
        "rupdated_at" | "updated_at" => return EntityFieldKind::SystemUpdatedAt,
        "red_sequence_id" => return EntityFieldKind::SystemSequenceId,
        "rcollection" | "red_collection" => return EntityFieldKind::SystemCollection,
        "rkind" | "red_kind" => return EntityFieldKind::SystemKind,
        "row_id" => return EntityFieldKind::SystemRowId,
        _ => {}
    }

    if column.contains('.') {
        return EntityFieldKind::DocumentPath(column.to_string());
    }

    if let Some(schema) = schema_cols {
        if let Some(idx) = schema.iter().position(|s| s.as_str() == column) {
            return EntityFieldKind::RowFieldFast {
                name: column.to_string(),
                idx: idx as u16,
            };
        }
    }

    EntityFieldKind::RowField(column.to_string())
}

pub(crate) struct EntityColumnResolver {
    pub kinds: Vec<EntityFieldKind>,
}

impl EntityColumnResolver {
    pub fn build(column_names: &[String], table_name: &str, table_alias: &str) -> Self {
        let kinds = column_names
            .iter()
            .map(|col| {
                let field = reddb_rql::ast::FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                };
                classify_field(&field, table_name, table_alias)
            })
            .collect();
        Self { kinds }
    }

    pub fn get_value<'a>(
        &'a self,
        idx: usize,
        entity: &'a UnifiedEntity,
    ) -> Option<Cow<'a, Value>> {
        let kind = self.kinds.get(idx)?;
        match kind {
            EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown => None,
            other => resolve_kind(other, entity),
        }
    }

    pub fn is_all_fast(&self) -> bool {
        self.kinds.iter().all(|k| {
            !matches!(
                k,
                EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown
            )
        })
    }
}

pub(crate) fn resolve_kind<'a>(
    kind: &'a EntityFieldKind,
    entity: &'a UnifiedEntity,
) -> Option<Cow<'a, Value>> {
    match kind {
        EntityFieldKind::SystemEntityId => Some(Cow::Owned(Value::UnsignedInteger(
            entity.logical_id().raw(),
        ))),
        EntityFieldKind::SystemCreatedAt => {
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
            Some(Cow::Owned(Value::UnsignedInteger(entity.created_at)))
        }
        EntityFieldKind::SystemUpdatedAt => {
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
            Some(Cow::Owned(Value::UnsignedInteger(entity.updated_at)))
        }
        EntityFieldKind::SystemSequenceId => {
            Some(Cow::Owned(Value::UnsignedInteger(entity.sequence_id)))
        }
        EntityFieldKind::SystemCollection => Some(Cow::Owned(Value::text(
            entity.kind.collection().to_string(),
        ))),
        EntityFieldKind::SystemKind => Some(Cow::Owned(Value::text(
            entity.kind.storage_type().to_string(),
        ))),
        EntityFieldKind::SystemRowId => {
            if let EntityKind::TableRow { row_id, .. } = &entity.kind {
                Some(Cow::Owned(Value::UnsignedInteger(*row_id)))
            } else {
                None
            }
        }
        EntityFieldKind::RowField(name) => resolve_named_field(name, entity),
        EntityFieldKind::RowFieldFast { name, idx } => {
            let Some(row) = entity.data.as_row() else {
                return resolve_named_field(name, entity);
            };
            if let Some(v) = document_body_field(row, name) {
                return Some(Cow::Owned(v));
            }
            if row.named.is_none()
                && row.schema.as_ref().is_none_or(|schema| {
                    schema
                        .get(*idx as usize)
                        .is_some_and(|column| column == name)
                })
            {
                return row.columns.get(*idx as usize).map(Cow::Borrowed);
            }
            if let Some(v) = row.get_field(name) {
                return Some(Cow::Borrowed(v));
            }
            if name == "id" && row_has_document_body(row) {
                return Some(Cow::Owned(Value::UnsignedInteger(
                    entity.logical_id().raw(),
                )));
            }
            None
        }
        EntityFieldKind::DocumentPath(_path) => None,
        EntityFieldKind::Unknown => None,
    }
}

fn resolve_named_field<'a>(name: &'a str, entity: &'a UnifiedEntity) -> Option<Cow<'a, Value>> {
    if let Some(row) = entity.data.as_row() {
        if let Some(v) = document_body_field(row, name) {
            return Some(Cow::Owned(v));
        }
        if let Some(v) = row.get_field(name) {
            return Some(Cow::Borrowed(v));
        }
        if name == "id" && row_has_document_body(row) {
            return Some(Cow::Owned(Value::UnsignedInteger(
                entity.logical_id().raw(),
            )));
        }
    }
    if let EntityData::Node(ref node) = entity.data {
        if let Some(v) = node.properties.get(name) {
            return Some(Cow::Borrowed(v));
        }
    }
    if let EntityData::Edge(ref edge) = entity.data {
        if let Some(v) = edge.properties.get(name) {
            return Some(Cow::Borrowed(v));
        }
    }
    match &entity.kind {
        EntityKind::GraphNode(ref gn) => match name {
            "label" => {
                return Some(Cow::Owned(Value::text(gn.label.to_string())));
            }
            "node_type" => {
                return Some(Cow::Owned(Value::text(gn.node_type.to_string())));
            }
            _ => {}
        },
        EntityKind::GraphEdge(ref ge) => match name {
            "label" => {
                return Some(Cow::Owned(Value::text(ge.label.to_string())));
            }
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
            "from_node" => {
                return Some(Cow::Owned(Value::text(ge.from_node.to_string())));
            }
            "to_node" => {
                return Some(Cow::Owned(Value::text(ge.to_node.to_string())));
            }
            _ => {}
        },
        _ => {}
    }
    if let EntityData::TimeSeries(ref ts) = entity.data {
        return match name {
            "metric" => Some(Cow::Owned(Value::text(ts.metric.as_str()))),
            "timestamp_ns" | "timestamp" | "time" => {
                Some(Cow::Owned(Value::UnsignedInteger(ts.timestamp_ns)))
            }
            "value" => Some(Cow::Owned(Value::Float(ts.value))),
            "tags" => Some(Cow::Owned(json_writers::timeseries_tags_json_value(
                &ts.tags,
            ))),
            _ => ts.fields.get(name).map(Cow::Borrowed),
        };
    }
    if let Some(value) = native_filter_value(&entity.data, name) {
        return Some(Cow::Owned(value));
    }
    if name == "id" {
        return Some(Cow::Owned(Value::UnsignedInteger(
            entity.logical_id().raw(),
        )));
    }
    None
}

fn hashed_type(values: &[Value]) -> Option<DataType> {
    let mut types = values
        .iter()
        .filter(|value| !value.is_null())
        .map(Value::data_type);
    let first = types.next()?;
    let one_spelling = !matches!(first, DataType::DecimalText | DataType::Money);
    (one_spelling && types.all(|other| other == first)).then_some(first)
}

fn equals_unhashed(candidate: &Value, set: &HashSet<Value>, hashed: Option<DataType>) -> bool {
    !matches!(
        candidate,
        Value::Null | Value::Secret(_) | Value::Password(_)
    ) && hashed != Some(candidate.data_type())
        && set
            .iter()
            .any(|value| crate::runtime::join_filter::runtime_values_equal(candidate, value))
}

fn row_has_document_body(row: &crate::storage::unified::entity::RowData) -> bool {
    matches!(
        row.get_field("body"),
        Some(Value::Json(_)) | Some(Value::Blob(_))
    )
}

fn document_body_field(
    row: &crate::storage::unified::entity::RowData,
    name: &str,
) -> Option<Value> {
    match row.get_field("body") {
        Some(Value::Json(bytes)) => crate::document_body::read_body_field(bytes, name),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub enum CompiledEntityOp {
    Compare {
        kind: EntityFieldKind,
        op: CompareOp,
        value: Value,
    },
    Between {
        kind: EntityFieldKind,
        low: Value,
        high: Value,
    },
    InList {
        kind: EntityFieldKind,
        values: Vec<Value>,
    },
    InSet {
        kind: EntityFieldKind,
        set: Arc<HashSet<Value>>,
        hashed: Option<DataType>,
    },
    InBloom {
        kind: EntityFieldKind,
        set: Arc<HashSet<Value>>,
        hashed: Option<DataType>,
        bloom: Arc<crate::storage::primitives::split_block_bloom::SplitBlockBloom>,
    },
    Like {
        kind: EntityFieldKind,
        pattern: String,
    },
    StartsWith {
        kind: EntityFieldKind,
        prefix: String,
    },
    EndsWith {
        kind: EntityFieldKind,
        suffix: String,
    },
    Contains {
        kind: EntityFieldKind,
        substring: String,
    },
    IsNull {
        kind: EntityFieldKind,
    },
    IsNotNull {
        kind: EntityFieldKind,
    },
    Geo {
        kind: EntityFieldKind,
        test: GeoTest,
    },
    And,
    Or,
    Not,
    Fallback(Box<Filter>),
}

impl CompiledEntityOp {
    fn can_be_undecided(&self) -> bool {
        matches!(self, Self::Fallback(_) | Self::Geo { .. })
    }
}

#[derive(Debug, Clone)]
pub enum GeoTest {
    Distance {
        lat: f64,
        lon: f64,
        op: CompareOp,
        limit: Value,
    },
    Within(Vec<(f64, f64)>),
}

impl GeoTest {
    pub(super) fn recognize<'a>(
        lhs: &'a Expr,
        op: CompareOp,
        rhs: &'a Expr,
    ) -> Option<(&'a FieldRef, Self)> {
        use crate::storage::doc_bitmap_cache::{flip_compare_op, literal_expr_f64};
        use reddb_rql::ast::geo_predicate::geo_within_truth_test;

        let ordered = |call: &'a Expr, op: CompareOp, other: &'a Expr| {
            let Expr::FunctionCall { name, args, .. } = call else {
                return None;
            };
            let Some(Expr::Column { field, .. }) = args.first() else {
                return None;
            };
            if let Some(within) = geo_within_truth_test(call, op, other) {
                return Some((field, Self::Within(within.vertices)));
            }
            if !name.eq_ignore_ascii_case("GEO_DISTANCE") && !name.eq_ignore_ascii_case("HAVERSINE")
            {
                return None;
            }
            let ([_, lat, lon], Expr::Literal { value: limit, .. }) = (args.as_slice(), other)
            else {
                return None;
            };
            matches!(
                limit,
                Value::Float(_) | Value::Integer(_) | Value::UnsignedInteger(_)
            )
            .then_some(())?;
            let test = Self::Distance {
                lat: literal_expr_f64(lat)?,
                lon: literal_expr_f64(lon)?,
                op,
                limit: limit.clone(),
            };
            Some((field, test))
        };
        ordered(lhs, op, rhs).or_else(|| ordered(rhs, flip_compare_op(op), lhs))
    }

    fn matches(&self, (lat, lon): (f64, f64)) -> RedDBResult<bool> {
        match self {
            Self::Distance {
                lat: center_lat,
                lon: center_lon,
                op,
                limit,
            } => {
                let distance = crate::geo::haversine_km(lat, lon, *center_lat, *center_lon);
                try_compare_runtime_values(&Value::Float(distance), limit, *op)
            }
            Self::Within(vertices) => Ok(crate::geo::point_in_polygon_even_odd(lat, lon, vertices)),
        }
    }
}

pub(in crate::runtime) fn is_geo_test(lhs: &Expr, op: CompareOp, rhs: &Expr) -> bool {
    GeoTest::recognize(lhs, op, rhs).is_some()
}

#[derive(Debug, Clone)]
pub struct CompiledEntityFilter {
    ops: Vec<CompiledEntityOp>,
    table_name: String,
    table_alias: String,
    has_fallback: bool,
    required_bloom: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "compiled filter decisions must handle NeedsFallback"]
pub enum CompiledEntityFilterDecision {
    Match,
    Reject,
    NeedsFallback,
}

impl CompiledEntityFilterDecision {
    pub fn try_resolve_with_fallback(
        self,
        fallback: impl FnOnce() -> RedDBResult<bool>,
    ) -> RedDBResult<bool> {
        match self {
            Self::Match => Ok(true),
            Self::Reject => Ok(false),
            Self::NeedsFallback => fallback(),
        }
    }

    pub fn resolve_with_fallback(self, fallback: impl FnOnce() -> bool) -> bool {
        match self {
            Self::Match => true,
            Self::Reject => false,
            Self::NeedsFallback => fallback(),
        }
    }
}

impl CompiledEntityFilter {
    pub(super) fn physical_integer_equality(
        &self,
    ) -> Option<impl FnMut(&UnifiedEntity) -> Option<bool> + Clone + '_> {
        let [CompiledEntityOp::Compare {
            kind,
            op: CompareOp::Eq,
            value: literal,
        }] = self.ops.as_slice()
        else {
            return None;
        };
        if !matches!(
            literal,
            Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_)
        ) {
            return None;
        }
        let (name, idx) = match kind {
            EntityFieldKind::RowFieldFast { name, idx } => (name, Some(*idx as usize)),
            EntityFieldKind::RowField(name) => (name, None),
            _ => return None,
        };
        let mut layout: Option<(Arc<Vec<String>>, Option<usize>, Option<usize>)> = None;
        Some(move |entity: &UnifiedEntity| {
            let row = entity.data.as_row()?;
            let (value, body) = if let Some(named) = &row.named {
                (named.get(name), named.get("body"))
            } else if let Some(schema) = &row.schema {
                let bind = || {
                    let column = idx
                        .filter(|&i| schema.get(i) == Some(name))
                        .or_else(|| schema.iter().position(|c| c == name));
                    (
                        Arc::clone(schema),
                        column,
                        schema.iter().position(|c| c == "body"),
                    )
                };
                if layout
                    .as_ref()
                    .is_some_and(|(last, _, _)| !Arc::ptr_eq(last, schema))
                {
                    layout = None;
                }
                let (_, col, body) = layout.get_or_insert_with(bind);
                (
                    col.and_then(|i| row.columns.get(i)),
                    body.and_then(|i| row.columns.get(i)),
                )
            } else {
                (idx.and_then(|i| row.columns.get(i)), None)
            };
            if matches!(body, Some(Value::Json(_))) {
                return None;
            }
            let value @ (Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_)) = value?
            else {
                return None;
            };
            let ordering =
                reddb_engine::query::runtime::values::runtime_exact_integer_cmp(value, literal)?;
            Some(ordering.is_eq() && !self.missing_required_field(entity))
        })
    }

    fn missing_required_field(&self, entity: &UnifiedEntity) -> bool {
        let kind_field_query = matches!(
            entity.kind,
            EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
        );
        !kind_field_query
            && self.required_bloom != 0
            && entity.field_bloom != 0
            && (entity.field_bloom & self.required_bloom) != self.required_bloom
    }

    pub fn compile(filter: &Filter, table_name: &str, table_alias: &str) -> Self {
        let mut ops = Vec::new();
        compile_into(filter, table_name, table_alias, None, &mut ops);
        let has_fallback = ops.iter().any(CompiledEntityOp::can_be_undecided);
        let required_bloom = collect_required_bloom(filter);
        Self {
            ops,
            table_name: table_name.to_string(),
            table_alias: table_alias.to_string(),
            has_fallback,
            required_bloom,
        }
    }

    pub fn compile_with_schema(
        filter: &Filter,
        table_name: &str,
        table_alias: &str,
        schema_cols: &[String],
    ) -> Self {
        let mut ops = Vec::new();
        compile_into(filter, table_name, table_alias, Some(schema_cols), &mut ops);
        let has_fallback = ops.iter().any(CompiledEntityOp::can_be_undecided);
        let required_bloom = collect_required_bloom(filter);
        Self {
            ops,
            table_name: table_name.to_string(),
            table_alias: table_alias.to_string(),
            has_fallback,
            required_bloom,
        }
    }

    pub fn op_count(&self) -> usize {
        self.ops.len()
    }

    pub fn has_fallback(&self) -> bool {
        self.has_fallback
    }

    #[cfg(test)]
    pub fn evaluate(&self, entity: &UnifiedEntity) -> CompiledEntityFilterDecision {
        self.try_evaluate(entity)
            .expect("fixture compiled filter has no operating failure")
    }

    pub fn try_evaluate(
        &self,
        entity: &UnifiedEntity,
    ) -> RedDBResult<CompiledEntityFilterDecision> {
        if self.missing_required_field(entity) {
            return Ok(CompiledEntityFilterDecision::Reject);
        }

        const STACK_CAP: usize = 32;
        let mut stack: [Option<bool>; STACK_CAP] = [None; STACK_CAP];
        let mut sp = 0usize;

        macro_rules! push_opt {
            ($v:expr) => {
                if sp < STACK_CAP {
                    stack[sp] = $v;
                    sp += 1;
                }
            };
        }
        macro_rules! push {
            ($v:expr) => {
                push_opt!(Some($v))
            };
        }
        macro_rules! pop {
            ($default:expr) => {{
                if sp == 0 {
                    $default
                } else {
                    sp -= 1;
                    stack[sp]
                }
            }};
        }
        fn kleene_and(lhs: Option<bool>, rhs: Option<bool>) -> Option<bool> {
            match (lhs, rhs) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            }
        }
        fn kleene_or(lhs: Option<bool>, rhs: Option<bool>) -> Option<bool> {
            match (lhs, rhs) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            }
        }

        for op in &self.ops {
            match op {
                CompiledEntityOp::Compare { kind, op, value } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .map(|candidate| try_compare_runtime_values(candidate.as_ref(), value, *op))
                        .transpose()?
                        .unwrap_or(false);
                    push!(result);
                }
                CompiledEntityOp::Between { kind, low, high } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .map(|candidate| -> RedDBResult<bool> {
                            Ok(
                                try_compare_runtime_values(candidate.as_ref(), low, CompareOp::Ge)?
                                    && try_compare_runtime_values(
                                        candidate.as_ref(),
                                        high,
                                        CompareOp::Le,
                                    )?,
                            )
                        })
                        .transpose()?
                        .unwrap_or(false);
                    push!(result);
                }
                CompiledEntityOp::InList { kind, values } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .map(|candidate| -> RedDBResult<bool> {
                            for value in values {
                                if try_compare_runtime_values(
                                    candidate.as_ref(),
                                    value,
                                    CompareOp::Eq,
                                )? {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        })
                        .transpose()?
                        .unwrap_or(false);
                    push!(result);
                }
                CompiledEntityOp::InSet { kind, set, hashed } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .map(|candidate| {
                            set.contains(candidate.as_ref())
                                || equals_unhashed(candidate.as_ref(), set, *hashed)
                        })
                        .unwrap_or(false);
                    push!(result);
                }
                CompiledEntityOp::InBloom {
                    kind,
                    set,
                    hashed,
                    bloom,
                } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .map(|candidate| {
                            let h = crate::storage::primitives::split_block_bloom::hash_value_u32(
                                candidate.as_ref(),
                            );
                            (bloom.probe(h) && set.contains(candidate.as_ref()))
                                || equals_unhashed(candidate.as_ref(), set, *hashed)
                        })
                        .unwrap_or(false);
                    push!(result);
                }
                CompiledEntityOp::Like { kind, pattern } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .and_then(|v| runtime_value_text_cow(v.as_ref()))
                        .is_some_and(|s| like_matches(s.as_ref(), pattern));
                    push!(result);
                }
                CompiledEntityOp::StartsWith { kind, prefix } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .and_then(|v| runtime_value_text_cow(v.as_ref()))
                        .is_some_and(|s| s.starts_with(prefix.as_str()));
                    push!(result);
                }
                CompiledEntityOp::EndsWith { kind, suffix } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .and_then(|v| runtime_value_text_cow(v.as_ref()))
                        .is_some_and(|s| s.ends_with(suffix.as_str()));
                    push!(result);
                }
                CompiledEntityOp::Contains { kind, substring } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .as_ref()
                        .is_some_and(|value| runtime_value_contains(value.as_ref(), substring));
                    push!(result);
                }
                CompiledEntityOp::IsNull { kind } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .map(|v| v.as_ref() == &Value::Null)
                        .unwrap_or(true);
                    push!(result);
                }
                CompiledEntityOp::IsNotNull { kind } => {
                    let result = resolve_filter_kind(kind, entity)?
                        .map(|v| v.as_ref() != &Value::Null)
                        .unwrap_or(false);
                    push!(result);
                }
                CompiledEntityOp::Geo { kind, test } => {
                    let point = resolve_filter_kind(kind, entity)?
                        .and_then(|value| crate::geo::recognize_geo_value(value.as_ref()));
                    push_opt!(point.map(|point| test.matches(point)).transpose()?);
                }
                CompiledEntityOp::And => {
                    let r = pop!(Some(true));
                    let l = pop!(Some(true));
                    push_opt!(kleene_and(l, r));
                }
                CompiledEntityOp::Or => {
                    let r = pop!(Some(false));
                    let l = pop!(Some(false));
                    push_opt!(kleene_or(l, r));
                }
                CompiledEntityOp::Not => {
                    let v = pop!(None);
                    push_opt!(v.map(|decided| !decided));
                }
                CompiledEntityOp::Fallback(filter) => {
                    let _ = filter;
                    push_opt!(None);
                }
            }
        }
        Ok(match pop!(Some(true)) {
            Some(true) => CompiledEntityFilterDecision::Match,
            Some(false) => CompiledEntityFilterDecision::Reject,
            None => CompiledEntityFilterDecision::NeedsFallback,
        })
    }

    #[inline]
    #[cfg(test)]
    pub fn evaluate_batch(
        &self,
        entities: &[&UnifiedEntity],
        out: &mut Vec<CompiledEntityFilterDecision>,
    ) {
        out.reserve(entities.len());
        for e in entities {
            out.push(self.evaluate(e));
        }
    }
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

fn collect_required_bloom(filter: &Filter) -> u64 {
    const SYSTEM_FIELDS: &[&str] = &[
        "id",
        "rid",
        "entity_id",
        "rcreated_at",
        "created_at",
        "rupdated_at",
        "updated_at",
        "red_sequence_id",
        "rcollection",
        "red_collection",
        "rkind",
        "red_kind",
        "row_id",
    ];
    fn is_system(col: &str) -> bool {
        SYSTEM_FIELDS.contains(&col)
    }
    fn bloom_for_field(field: &FieldRef) -> u64 {
        match field {
            FieldRef::TableColumn { table, column } => {
                if !table.is_empty() || is_system(column) || column.contains('.') {
                    0
                } else {
                    field_name_bloom(column)
                }
            }
            _ => 0,
        }
    }
    match filter {
        Filter::Compare { field, .. } => bloom_for_field(field),
        Filter::Between { field, .. } => bloom_for_field(field),
        Filter::In { field, .. } => bloom_for_field(field),
        Filter::Like { field, .. } => bloom_for_field(field),
        Filter::StartsWith { field, .. } => bloom_for_field(field),
        Filter::EndsWith { field, .. } => bloom_for_field(field),
        Filter::Contains { field, .. } => bloom_for_field(field),
        Filter::IsNull(_) => 0,
        Filter::IsNotNull(field) => bloom_for_field(field),
        Filter::And(l, r) => collect_required_bloom(l) | collect_required_bloom(r),
        Filter::Or(l, r) => collect_required_bloom(l) & collect_required_bloom(r),
        Filter::Not(_) => 0,
        _ => 0,
    }
}

fn needs_fallback(kind: &EntityFieldKind) -> bool {
    matches!(
        kind,
        EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown
    )
}

fn compile_into(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
    schema_cols: Option<&[String]>,
    ops: &mut Vec<CompiledEntityOp>,
) {
    let classify = |field: &FieldRef| -> EntityFieldKind {
        match schema_cols {
            Some(schema) => classify_field_with_schema(field, table_name, table_alias, schema),
            None => classify_field(field, table_name, table_alias),
        }
    };

    match filter {
        Filter::Compare { field, op, value } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::Compare {
                kind,
                op: *op,
                value: value.clone(),
            });
        }
        Filter::CompareFields { .. } => {
            ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
        }
        Filter::CompareExpr { lhs, op, rhs } => {
            let geo = GeoTest::recognize(lhs, *op, rhs)
                .map(|(field, test)| (classify(field), test))
                .filter(|(kind, _)| !needs_fallback(kind));
            ops.push(match geo {
                Some((kind, test)) => CompiledEntityOp::Geo { kind, test },
                None => CompiledEntityOp::Fallback(Box::new(filter.clone())),
            });
        }
        Filter::Between { field, low, high } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::Between {
                kind,
                low: low.clone(),
                high: high.clone(),
            });
        }
        Filter::In { field, values } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            const IN_SMALL_THRESHOLD: usize = 8;
            const IN_BLOOM_THRESHOLD: usize = 1000;
            if values.len() <= IN_SMALL_THRESHOLD
                || values.iter().any(|value| matches!(value, Value::Secret(_)))
            {
                ops.push(CompiledEntityOp::InList {
                    kind,
                    values: values.clone(),
                });
            } else if values.len() <= IN_BLOOM_THRESHOLD {
                let set: HashSet<Value> = values.iter().cloned().collect();
                ops.push(CompiledEntityOp::InSet {
                    kind,
                    set: Arc::new(set),
                    hashed: hashed_type(values),
                });
            } else {
                let set: HashSet<Value> = values.iter().cloned().collect();
                let mut bloom =
                    crate::storage::primitives::split_block_bloom::SplitBlockBloom::with_capacity(
                        values.len(),
                    );
                for v in values {
                    bloom.insert(crate::storage::primitives::split_block_bloom::hash_value_u32(v));
                }
                ops.push(CompiledEntityOp::InBloom {
                    kind,
                    set: Arc::new(set),
                    hashed: hashed_type(values),
                    bloom: Arc::new(bloom),
                });
            }
        }
        Filter::Like { field, pattern } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::Like {
                kind,
                pattern: pattern.clone(),
            });
        }
        Filter::StartsWith { field, prefix } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::StartsWith {
                kind,
                prefix: prefix.clone(),
            });
        }
        Filter::EndsWith { field, suffix } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::EndsWith {
                kind,
                suffix: suffix.clone(),
            });
        }
        Filter::Contains { field, substring } => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::Contains {
                kind,
                substring: substring.clone(),
            });
        }
        Filter::IsNull(field) => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::IsNull { kind });
        }
        Filter::IsNotNull(field) => {
            let kind = classify(field);
            if needs_fallback(&kind) {
                ops.push(CompiledEntityOp::Fallback(Box::new(filter.clone())));
                return;
            }
            ops.push(CompiledEntityOp::IsNotNull { kind });
        }
        Filter::And(left, right) => {
            compile_into(left, table_name, table_alias, schema_cols, ops);
            compile_into(right, table_name, table_alias, schema_cols, ops);
            ops.push(CompiledEntityOp::And);
        }
        Filter::Or(left, right) => {
            compile_into(left, table_name, table_alias, schema_cols, ops);
            compile_into(right, table_name, table_alias, schema_cols, ops);
            ops.push(CompiledEntityOp::Or);
        }
        Filter::Not(inner) => {
            compile_into(inner, table_name, table_alias, schema_cols, ops);
            ops.push(CompiledEntityOp::Not);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    use reddb_types::Value;

    #[test]
    fn classify_system_entity_id() {
        let f = FieldRef::TableColumn {
            table: String::new(),
            column: "rid".to_string(),
        };
        assert!(matches!(
            classify_field(&f, "users", "u"),
            EntityFieldKind::SystemEntityId
        ));
    }

    #[test]
    fn classify_user_column_as_row_field() {
        let f = FieldRef::TableColumn {
            table: "users".to_string(),
            column: "name".to_string(),
        };
        match classify_field(&f, "users", "u") {
            EntityFieldKind::RowField(name) => assert_eq!(name, "name"),
            other => panic!("expected RowField(name), got {other:?}"),
        }
    }

    #[test]
    fn classify_column_named_like_a_position() {
        let f = FieldRef::TableColumn {
            table: String::new(),
            column: "c3".to_string(),
        };
        match classify_field(&f, "users", "u") {
            EntityFieldKind::RowField(name) => assert_eq!(name, "c3"),
            other => panic!("expected RowField(c3), got {other:?}"),
        }
    }

    #[test]
    fn classify_document_path() {
        let f = FieldRef::TableColumn {
            table: String::new(),
            column: "data.nested.value".to_string(),
        };
        match classify_field(&f, "users", "u") {
            EntityFieldKind::DocumentPath(path) => {
                assert_eq!(path, "data.nested.value");
            }
            other => panic!("expected DocumentPath, got {other:?}"),
        }
    }

    #[test]
    fn compile_simple_eq() {
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "name".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::text("alice".to_string()),
        };
        let compiled = CompiledEntityFilter::compile(&filter, "users", "u");
        assert_eq!(compiled.op_count(), 1);
    }

    #[test]
    fn compile_and_two_predicates() {
        let lhs = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "age".to_string(),
            },
            op: CompareOp::Gt,
            value: Value::Integer(18),
        };
        let rhs = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "active".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::Boolean(true),
        };
        let f = Filter::And(Box::new(lhs), Box::new(rhs));
        let c = CompiledEntityFilter::compile(&f, "users", "u");
        assert_eq!(c.op_count(), 3);
    }

    #[test]
    fn compile_falls_back_on_document_path() {
        let f = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "data.nested".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::Integer(1),
        };
        let c = CompiledEntityFilter::compile(&f, "users", "u");
        assert_eq!(c.op_count(), 1);
        match &c.ops[0] {
            CompiledEntityOp::Fallback(_) => {}
            other => panic!("expected Fallback, got {other:?}"),
        }
    }

    #[test]
    fn compile_with_schema_emits_row_field_fast() {
        let schema = vec!["id".to_string(), "name".to_string(), "age".to_string()];
        let f = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "name".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::text("alice".to_string()),
        };
        let c = CompiledEntityFilter::compile_with_schema(&f, "users", "u", &schema);
        assert_eq!(c.op_count(), 1);
        match &c.ops[0] {
            CompiledEntityOp::Compare {
                kind: EntityFieldKind::RowFieldFast { name, idx },
                ..
            } => {
                assert_eq!(name, "name");
                assert_eq!(*idx, 1);
            }
            other => panic!("expected RowFieldFast, got {other:?}"),
        }
    }

    #[test]
    fn compile_with_schema_unknown_column_falls_back_to_row_field() {
        let schema = vec!["id".to_string(), "name".to_string()];
        let f = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "email".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::text("a@b.com".to_string()),
        };
        let c = CompiledEntityFilter::compile_with_schema(&f, "users", "u", &schema);
        match &c.ops[0] {
            CompiledEntityOp::Compare {
                kind: EntityFieldKind::RowField(name),
                ..
            } => assert_eq!(name, "email"),
            other => panic!("expected RowField fallback, got {other:?}"),
        }
    }

    #[test]
    fn compile_with_schema_system_fields_unchanged() {
        let schema = vec!["id".to_string(), "name".to_string()];
        let f = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "rid".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::UnsignedInteger(42),
        };
        let c = CompiledEntityFilter::compile_with_schema(&f, "users", "u", &schema);
        match &c.ops[0] {
            CompiledEntityOp::Compare {
                kind: EntityFieldKind::SystemEntityId,
                ..
            } => {}
            other => panic!("expected SystemEntityId, got {other:?}"),
        }
    }

    #[test]
    fn vector_filters_agree_with_and_without_schema() {
        let mut entity =
            UnifiedEntity::vector(crate::storage::EntityId::new(1), "products", vec![1.0, 0.0]);
        let field = FieldRef::column("", "content");
        let schema = ["dimension".to_string(), "content".to_string()];
        let matches = |entity: &UnifiedEntity, filter: Filter| {
            assert!(evaluate_entity_filter(entity, &filter, "products", "p"));
            for compiled in [
                CompiledEntityFilter::compile(&filter, "products", "p"),
                CompiledEntityFilter::compile_with_schema(&filter, "products", "p", &schema),
            ] {
                assert_eq!(
                    compiled.evaluate(entity),
                    CompiledEntityFilterDecision::Match
                );
            }
        };
        matches(&entity, Filter::IsNull(field.clone()));
        let EntityData::Vector(vector) = &mut entity.data else {
            unreachable!()
        };
        vector.content = Some("sku-1|abc".into());
        matches(
            &entity,
            Filter::Compare {
                field,
                op: CompareOp::Eq,
                value: Value::text("sku-1|abc"),
            },
        );
    }

    #[test]
    fn compiled_filter_matches_timeseries_native_fields() {
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "metric".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::text("cpu.usage".to_string()),
        };
        let compiled = CompiledEntityFilter::compile(&filter, "metrics", "m");
        let entity = UnifiedEntity::new(
            crate::storage::EntityId::new(1),
            crate::storage::EntityKind::TimeSeriesPoint(Box::new(
                crate::storage::TimeSeriesPointKind {
                    series: "metrics".to_string(),
                    metric: "cpu.usage".to_string(),
                },
            )),
            crate::storage::EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                metric: "cpu.usage".to_string(),
                series_id: None,
                timestamp_ns: 42,
                value: 10.5,
                tags: std::collections::HashMap::new(),
                fields: std::collections::HashMap::new(),
            })),
        );

        assert_eq!(
            compiled.evaluate(&entity),
            CompiledEntityFilterDecision::Match
        );
    }

    fn make_row_entity(id: u64, columns: Vec<(String, Value)>) -> UnifiedEntity {
        let kind = crate::storage::EntityKind::TableRow {
            table: std::sync::Arc::from("users"),
            row_id: id,
        };
        let cols: Vec<Value> = columns.iter().map(|(_, v)| v.clone()).collect();
        let names: Vec<String> = columns.iter().map(|(k, _)| k.clone()).collect();
        let row = crate::storage::unified::entity::RowData::with_names(cols, names);
        UnifiedEntity::new(
            crate::storage::EntityId::new(id),
            kind,
            crate::storage::EntityData::Row(row),
        )
    }

    #[test]
    fn physical_integer_equality_only_proves_exact_results() {
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "amount".into(),
            },
            op: CompareOp::Eq,
            value: Value::UnsignedInteger(1 << 63),
        };
        let schema = vec!["amount".into(), "other".into()];
        let compiled =
            CompiledEntityFilter::compile_with_schema(&filter, "users", "users", &schema);
        let mut compare = compiled.physical_integer_equality().unwrap();
        for (value, expected) in [
            (Value::Integer(i64::MAX), Some(false)),
            (Value::Integer(-1), Some(false)),
            (Value::UnsignedInteger(1 << 63), Some(true)),
            (Value::Float(3.0), None),
            (Value::Null, None),
        ] {
            let entity = make_row_entity(1, vec![("amount".into(), value)]);
            assert_eq!(compare(&entity), expected);
            if let Some(matched) = expected {
                assert_eq!(
                    matches!(
                        compiled.try_evaluate(&entity).unwrap(),
                        CompiledEntityFilterDecision::Match
                    ),
                    matched
                );
            }
        }
        let promoted = make_row_entity(
            1,
            vec![
                ("amount".into(), Value::Integer(0)),
                ("body".into(), Value::Json(Vec::new().into())),
            ],
        );
        assert_eq!(compare(&promoted), None);
        let mut reordered = make_row_entity(2, Vec::new());
        if let EntityData::Row(row) = &mut reordered.data {
            row.named = None;
            row.schema = Some(std::sync::Arc::new(vec!["other".into(), "amount".into()]));
            row.columns = vec![Value::Integer(0), Value::UnsignedInteger(1 << 63)];
        }
        assert_eq!(compare(&reordered), Some(true));
        if let EntityData::Row(row) = &mut reordered.data {
            row.schema = Some(Arc::new(vec!["amount".into(), "other".into()]));
        }
        assert_eq!(compare(&reordered), Some(false));
        if let EntityData::Row(row) = &mut reordered.data {
            row.schema = Some(Arc::new(vec!["body".into(), "amount".into()]));
            row.columns[0] = Value::Json(Vec::new().into());
        }
        assert_eq!(compare(&reordered), None);
        let mut bloom_reject =
            make_row_entity(3, vec![("amount".into(), Value::UnsignedInteger(1 << 63))]);
        bloom_reject.field_bloom = !field_name_bloom("amount");
        assert_eq!(compare(&bloom_reject), Some(false));
        assert!(matches!(
            compiled.try_evaluate(&bloom_reject).unwrap(),
            CompiledEntityFilterDecision::Reject
        ));
    }

    #[test]
    fn evaluate_batch_matches_per_row_results() {
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "age".to_string(),
            },
            op: CompareOp::Gt,
            value: Value::Integer(30),
        };
        let compiled = CompiledEntityFilter::compile(&filter, "users", "u");
        let entities = vec![
            make_row_entity(1, vec![("age".to_string(), Value::Integer(25))]),
            make_row_entity(2, vec![("age".to_string(), Value::Integer(40))]),
            make_row_entity(3, vec![("age".to_string(), Value::Integer(31))]),
            make_row_entity(4, vec![("age".to_string(), Value::Integer(30))]),
        ];
        let refs: Vec<&UnifiedEntity> = entities.iter().collect();

        let mut mask = Vec::new();
        compiled.evaluate_batch(&refs, &mut mask);
        assert_eq!(
            mask,
            vec![
                CompiledEntityFilterDecision::Reject,
                CompiledEntityFilterDecision::Match,
                CompiledEntityFilterDecision::Match,
                CompiledEntityFilterDecision::Reject,
            ]
        );
    }

    #[test]
    fn fallback_evaluation_requires_an_explicit_runtime_decision() {
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "profile.role".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::text("admin"),
        };
        let compiled = CompiledEntityFilter::compile(&filter, "users", "u");
        let entity = make_row_entity(1, vec![]);

        assert_eq!(
            compiled.evaluate(&entity),
            CompiledEntityFilterDecision::NeedsFallback
        );
    }

    #[test]
    fn missing_field_bloom_does_not_override_null_or_boolean_semantics() {
        let marker = FieldRef::TableColumn {
            table: String::new(),
            column: "marker".to_string(),
        };
        let id = FieldRef::TableColumn {
            table: String::new(),
            column: "id".to_string(),
        };
        let entity = make_row_entity(1, vec![("id".to_string(), Value::Integer(1))]);

        let is_null =
            CompiledEntityFilter::compile(&Filter::IsNull(marker.clone()), "users", "users");
        assert_eq!(
            is_null.evaluate(&entity),
            CompiledEntityFilterDecision::Match
        );

        let alternative = CompiledEntityFilter::compile(
            &Filter::Or(
                Box::new(Filter::Compare {
                    field: marker.clone(),
                    op: CompareOp::Eq,
                    value: Value::text("present"),
                }),
                Box::new(Filter::Compare {
                    field: id,
                    op: CompareOp::Eq,
                    value: Value::Integer(1),
                }),
            ),
            "users",
            "users",
        );
        assert_eq!(
            alternative.evaluate(&entity),
            CompiledEntityFilterDecision::Match
        );

        let negated = CompiledEntityFilter::compile(
            &Filter::Not(Box::new(Filter::Compare {
                field: marker,
                op: CompareOp::Eq,
                value: Value::text("present"),
            })),
            "users",
            "users",
        );
        assert_eq!(
            negated.evaluate(&entity),
            CompiledEntityFilterDecision::Match
        );
    }

    #[test]
    fn evaluate_batch_on_empty_slice_is_noop() {
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "age".to_string(),
            },
            op: CompareOp::Eq,
            value: Value::Integer(1),
        };
        let compiled = CompiledEntityFilter::compile(&filter, "users", "u");
        let entities: Vec<&UnifiedEntity> = Vec::new();
        let mut mask = Vec::new();
        compiled.evaluate_batch(&entities, &mut mask);
        assert!(mask.is_empty());
    }

    #[test]
    fn b88b_compiled_and_generic_evaluator_parity_on_timeseries_fields() {
        use std::collections::HashMap;

        let make_ts = |rid: u64, fields: Vec<(&str, Value)>| {
            let mut field_map = HashMap::new();
            for (k, v) in fields {
                field_map.insert(k.to_string(), v);
            }
            UnifiedEntity::new(
                EntityId::new(rid),
                EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                    series: "ticks".to_string(),
                    metric: "cpu".to_string(),
                })),
                EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                    metric: "cpu".to_string(),
                    timestamp_ns: 1_700_000_000_000_000_000 + rid,
                    value: 1.5,
                    series_id: Some(0),
                    tags: HashMap::new(),
                    fields: field_map,
                })),
            )
        };

        let row_a = make_ts(
            1031,
            vec![
                ("id", Value::Integer(900_001)),
                ("region", Value::text("a")),
                ("units", Value::Integer(40)),
            ],
        );
        let row_b = make_ts(
            1032,
            vec![
                ("id", Value::Integer(1031)),
                ("region", Value::text("b")),
                ("units", Value::Integer(41)),
            ],
        );
        let row_no_id = make_ts(
            1033,
            vec![("region", Value::text("c")), ("units", Value::Integer(42))],
        );

        let eq = |col: &str, val: Value| Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: col.to_string(),
            },
            op: CompareOp::Eq,
            value: val,
        };

        let schema = vec![
            "id".to_string(),
            "region".to_string(),
            "units".to_string(),
            "value".to_string(),
        ];
        let cases: Vec<(Filter, [bool; 3])> = vec![
            (eq("id", Value::Integer(1031)), [false, true, false]),
            (eq("id", Value::Integer(900_001)), [true, false, false]),
            (eq("id", Value::Integer(1033)), [false, false, false]),
            (eq("rid", Value::Integer(1031)), [true, false, false]),
            (eq("region", Value::text("b")), [false, true, false]),
            (eq("units", Value::Integer(41)), [false, true, false]),
            (eq("metric", Value::text("cpu")), [true, true, true]),
        ];

        for (filter, expected) in cases {
            let compiled = CompiledEntityFilter::compile(&filter, "ticks", "ticks");
            let compiled_fast =
                CompiledEntityFilter::compile_with_schema(&filter, "ticks", "ticks", &schema);
            for (entity, want) in [
                (&row_a, expected[0]),
                (&row_b, expected[1]),
                (&row_no_id, expected[2]),
            ] {
                let want_dec = if want {
                    CompiledEntityFilterDecision::Match
                } else {
                    CompiledEntityFilterDecision::Reject
                };
                assert_eq!(
                    compiled.evaluate(entity),
                    want_dec,
                    "compiled filter {filter:?}"
                );
                assert_eq!(
                    compiled_fast.evaluate(entity),
                    want_dec,
                    "compiled_fast filter {filter:?}"
                );
                assert_eq!(
                    evaluate_entity_filter(entity, &filter, "ticks", "ticks"),
                    want,
                    "generic filter {filter:?}"
                );
            }
        }
    }

    #[test]
    fn b88b_timeseries_where_and_delete_target_business_id_never_physical_rid() {
        use crate::{RedDBOptions, RedDBRuntime};

        for indexed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join(format!("b88b_idx_{indexed}.rdb"));
            let opts = RedDBOptions::persistent(&path).with_bounded_disk_residency(true);

            let (r1, r5): (u64, u64) = {
                let runtime = RedDBRuntime::with_options(opts.clone()).expect("open");
                runtime
                    .execute_query("CREATE TIMESERIES ticks")
                    .expect("create timeseries");
                if indexed {
                    runtime
                        .execute_query("CREATE INDEX idx_ticks_id ON ticks (id)")
                        .expect("create idx id");
                    runtime
                        .execute_query("CREATE INDEX idx_ticks_region ON ticks (region)")
                        .expect("create idx region");
                    runtime
                        .execute_query("CREATE INDEX idx_ticks_units ON ticks (units)")
                        .expect("create idx units");
                }

                runtime
                    .execute_query(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 1.0, 1700000000000000000, 900001, 'a', 40)",
                    )
                    .expect("insert row 1");
                let r1_res = runtime
                    .execute_query("SELECT rid FROM ticks")
                    .expect("select r1");
                let Some(Value::UnsignedInteger(r1)) = r1_res.result.records[0].get("rid").cloned()
                else {
                    panic!(
                        "expected UnsignedInteger rid, got {:?}",
                        r1_res.result.records[0].get("rid")
                    );
                };

                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 2.0, 1700000000000000001, {r1}, 'b', 41)"
                    ))
                    .expect("insert row 2");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 3.0, 1700000000000000002, {r1}, 'c', 42)"
                    ))
                    .expect("insert row 3");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 4.0, 1700000000000000003, '{r1}', 'd', 43)"
                    ))
                    .expect("insert row 4");
                runtime
                    .execute_query(
                        "INSERT INTO ticks (metric, value, timestamp, region, units) \
                         VALUES ('cpu', 5.0, 1700000000000000004, 'e', 44)",
                    )
                    .expect("insert row 5");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 6.0, 1700000000000000005, 'tick-{r1}', 'f', 45)"
                    ))
                    .expect("insert row 6");
                let r5_res = runtime
                    .execute_query("SELECT rid FROM ticks WHERE region = 'e'")
                    .expect("select r5");
                assert_eq!(
                    r5_res.result.records.len(),
                    1,
                    "indexed={indexed}: region='e' must match"
                );
                let Some(Value::UnsignedInteger(r5)) = r5_res.result.records[0].get("rid").cloned()
                else {
                    panic!("expected UnsignedInteger r5");
                };

                let assert_selects = |rt: &RedDBRuntime, phase: &str| {
                    let by_r1 = rt
                        .execute_query(&format!(
                            "SELECT rid, id, region, units FROM ticks WHERE id = {r1} ORDER BY region ASC"
                        ))
                        .expect("where id = R1");
                    let recs = &by_r1.result.records;
                    assert!(
                        recs.len() == 2 || recs.len() == 3,
                        "indexed={indexed} {phase}: WHERE id={r1} got {recs:?}"
                    );
                    assert_eq!(recs[0].get("region"), Some(&Value::text("b")));
                    assert_eq!(recs[1].get("region"), Some(&Value::text("c")));
                    for rec in recs {
                        assert_ne!(
                            rec.get("rid"),
                            Some(&Value::UnsignedInteger(r1)),
                            "indexed={indexed} {phase}: WHERE id={r1} MUST NOT match Row 1 by physical rid!"
                        );
                        assert_ne!(rec.get("region"), Some(&Value::text("a")));
                        assert_ne!(rec.get("region"), Some(&Value::text("e")));
                        assert_ne!(rec.get("region"), Some(&Value::text("f")));
                    }

                    let by_900001 = rt
                        .execute_query("SELECT rid, id, region, units FROM ticks WHERE id = 900001")
                        .expect("where id = 900001");
                    assert_eq!(
                        by_900001.result.records.len(),
                        1,
                        "indexed={indexed} {phase}"
                    );
                    assert_eq!(
                        by_900001.result.records[0].get("rid"),
                        Some(&Value::UnsignedInteger(r1))
                    );
                    assert_eq!(
                        by_900001.result.records[0].get("region"),
                        Some(&Value::text("a"))
                    );

                    let by_str = rt
                        .execute_query(&format!(
                            "SELECT rid, id, region, units FROM ticks WHERE id = 'tick-{r1}'"
                        ))
                        .expect("where id = str");
                    assert_eq!(by_str.result.records.len(), 1, "indexed={indexed} {phase}");
                    assert_eq!(
                        by_str.result.records[0].get("region"),
                        Some(&Value::text("f"))
                    );

                    let by_num_str = rt
                        .execute_query(&format!(
                            "SELECT rid, id, region FROM ticks WHERE id = '{r1}'"
                        ))
                        .expect("where id = numeric str");
                    assert!(
                        by_num_str
                            .result
                            .records
                            .iter()
                            .any(|rec| rec.get("region") == Some(&Value::text("d"))),
                        "indexed={indexed} {phase}: expected region='d' for WHERE id='{r1}'"
                    );
                    assert!(
                        by_num_str
                            .result
                            .records
                            .iter()
                            .all(|rec| rec.get("rid") != Some(&Value::UnsignedInteger(r1))),
                        "indexed={indexed} {phase}: WHERE id='{r1}' must never match physical rid={r1}"
                    );

                    let by_r5 = rt
                        .execute_query(&format!(
                            "SELECT rid, id, region FROM ticks WHERE id = {r5}"
                        ))
                        .expect("where id = R5");
                    assert!(
                        by_r5.result.records.is_empty(),
                        "indexed={indexed} {phase}: absent id must not alias rid={r5}: {:?}",
                        by_r5.result.records
                    );

                    let by_region = rt
                        .execute_query("SELECT id, units FROM ticks WHERE region = 'b'")
                        .expect("where region = b");
                    assert_eq!(
                        by_region.result.records.len(),
                        1,
                        "indexed={indexed} {phase}"
                    );
                    assert_eq!(
                        by_region.result.records[0].get("id"),
                        Some(&Value::Integer(r1 as i64))
                    );
                    assert_eq!(
                        by_region.result.records[0].get("units"),
                        Some(&Value::Integer(41))
                    );
                    let by_units = rt
                        .execute_query("SELECT id, region FROM ticks WHERE units = 41")
                        .expect("where units = 41");
                    assert_eq!(
                        by_units.result.records.len(),
                        1,
                        "indexed={indexed} {phase}"
                    );
                    assert_eq!(
                        by_units.result.records[0].get("id"),
                        Some(&Value::Integer(r1 as i64))
                    );
                    assert_eq!(
                        by_units.result.records[0].get("region"),
                        Some(&Value::text("b"))
                    );

                    let by_rid = rt
                        .execute_query(&format!(
                            "SELECT rid, id, region, units FROM ticks WHERE rid = {r1}"
                        ))
                        .expect("where rid = R1");
                    assert_eq!(
                        by_rid.result.records.len(),
                        1,
                        "indexed={indexed} {phase}: WHERE rid = {r1} must resolve TimeSeries"
                    );
                    assert_eq!(
                        by_rid.result.records[0].get("rid"),
                        Some(&Value::UnsignedInteger(r1))
                    );
                    assert_eq!(
                        by_rid.result.records[0].get("id"),
                        Some(&Value::Integer(900_001))
                    );
                    assert_eq!(
                        by_rid.result.records[0].get("region"),
                        Some(&Value::text("a"))
                    );
                    assert_eq!(
                        by_rid.result.records[0].get("units"),
                        Some(&Value::Integer(40))
                    );
                };

                assert_selects(&runtime, "pre-checkpoint");
                runtime.checkpoint().expect("checkpoint");
                assert_selects(&runtime, "post-checkpoint");
                (r1, r5)
            };

            {
                let reopened = RedDBRuntime::with_options(opts.clone()).expect("reopen 1");
                let post_reopen_id = reopened
                    .execute_query(&format!(
                        "SELECT rid, id, region FROM ticks WHERE id = {r1} ORDER BY region ASC"
                    ))
                    .expect("where id after reopen");
                assert!(
                    post_reopen_id.result.records.len() == 2
                        || post_reopen_id.result.records.len() == 3,
                    "indexed={indexed} post-reopen WHERE id={r1} got {:?}",
                    post_reopen_id.result.records
                );
                assert!(post_reopen_id
                    .result
                    .records
                    .iter()
                    .all(|rec| rec.get("rid") != Some(&Value::UnsignedInteger(r1))));
                let post_reopen_region = reopened
                    .execute_query("SELECT id, units FROM ticks WHERE region = 'b'")
                    .expect("where region after reopen");
                assert_eq!(post_reopen_region.result.records.len(), 1);
                let post_reopen_units = reopened
                    .execute_query("SELECT id, region FROM ticks WHERE units = 41")
                    .expect("where units after reopen");
                assert_eq!(post_reopen_units.result.records.len(), 1);
                let by_rid = reopened
                    .execute_query(&format!(
                        "SELECT rid, id, region, units FROM ticks WHERE rid = {r1}"
                    ))
                    .expect("where rid after reopen");
                assert_eq!(by_rid.result.records.len(), 1);
                assert_eq!(
                    by_rid.result.records[0].get("id"),
                    Some(&Value::Integer(900_001))
                );
                assert_eq!(
                    by_rid.result.records[0].get("region"),
                    Some(&Value::text("a"))
                );

                reopened
                    .execute_query("ALTER TABLE ticks SET APPEND_ONLY = false")
                    .expect("disable append_only");
                let deleted = reopened
                    .execute_query(&format!(
                        "DELETE FROM ticks WHERE id = {r1} RETURNING rid, id, region"
                    ))
                    .expect("delete where id = R1");
                assert!(
                    deleted.result.records.len() == 2 || deleted.result.records.len() == 3,
                    "indexed={indexed}: DELETE WHERE id={r1} deleted {:?}",
                    deleted.result.records
                );
                for rec in &deleted.result.records {
                    assert_ne!(
                        rec.get("rid"),
                        Some(&Value::UnsignedInteger(r1)),
                        "indexed={indexed}: DELETE WHERE id={r1} MUST NEVER delete Row 1 by physical rid!"
                    );
                    assert_ne!(rec.get("region"), Some(&Value::text("a")));
                }
                assert!(deleted
                    .result
                    .records
                    .iter()
                    .any(|rec| rec.get("region") == Some(&Value::text("b"))));
                assert!(deleted
                    .result
                    .records
                    .iter()
                    .any(|rec| rec.get("region") == Some(&Value::text("c"))));

                let remaining = reopened
                    .execute_query("SELECT rid, id, region FROM ticks ORDER BY region ASC")
                    .expect("remaining after delete");
                assert!(
                    remaining
                        .result
                        .records
                        .iter()
                        .any(|rec| rec.get("rid") == Some(&Value::UnsignedInteger(r1))
                            && rec.get("id") == Some(&Value::Integer(900_001))
                            && rec.get("region") == Some(&Value::text("a"))),
                    "indexed={indexed}: Row 1 (rid={r1}, id=900001, 'a') MUST remain alive!"
                );
                assert!(
                    remaining
                        .result
                        .records
                        .iter()
                        .any(|rec| rec.get("rid") == Some(&Value::UnsignedInteger(r5))
                            && rec.get("region") == Some(&Value::text("e"))),
                    "indexed={indexed}: Row 5 ('e') MUST remain alive!"
                );
                assert!(
                    remaining.result.records.iter().any(|rec| rec.get("id")
                        == Some(&Value::text(format!("tick-{r1}")))
                        && rec.get("region") == Some(&Value::text("f"))),
                    "indexed={indexed}: Row 6 ('tick-{r1}', 'f') MUST remain alive!"
                );
                assert!(
                    remaining.result.records.iter().all(|rec| {
                        rec.get("region") != Some(&Value::text("b"))
                            && rec.get("region") != Some(&Value::text("c"))
                    }),
                    "indexed={indexed}: business-id rows 'b' and 'c' must be deleted!"
                );
                reopened.checkpoint().expect("checkpoint after delete");
            }

            let reopened2 = RedDBRuntime::with_options(opts).expect("reopen 2");
            let remaining2 = reopened2
                .execute_query("SELECT rid, id, region FROM ticks ORDER BY region ASC")
                .expect("remaining after reopen 2");
            assert_eq!(
                remaining2.result.records[0].get("rid"),
                Some(&Value::UnsignedInteger(r1))
            );
            assert_eq!(
                remaining2.result.records[0].get("id"),
                Some(&Value::Integer(900_001))
            );
            assert_eq!(
                remaining2.result.records[0].get("region"),
                Some(&Value::text("a"))
            );
            assert!(remaining2
                .result
                .records
                .iter()
                .any(|rec| rec.get("region") == Some(&Value::text("f"))));
            assert!(remaining2
                .result
                .records
                .iter()
                .all(|rec| rec.get("region") != Some(&Value::text("b"))
                    && rec.get("region") != Some(&Value::text("c"))));
        }
    }
}

fn resolve_filter_kind<'a>(
    kind: &'a EntityFieldKind,
    entity: &'a UnifiedEntity,
) -> RedDBResult<Option<Cow<'a, Value>>> {
    let Some(value) = resolve_kind(kind, entity) else {
        return Ok(None);
    };
    if matches!(value.as_ref(), Value::Secret(_)) {
        try_secret_runtime_input(value.into_owned()).map(|value| value.map(Cow::Owned))
    } else {
        Ok(Some(value))
    }
}
