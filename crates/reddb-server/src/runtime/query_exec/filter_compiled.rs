//! Compiled entity-level filter interpreter.
//!
//! Counterpart of `storage::query::filter_compiled::CompiledFilter`,
//! but for the runtime's `ast::Filter` evaluated against
//! `UnifiedEntity` (the schemaless production hot path used by
//! every table scan in `runtime/query_exec/table.rs`).
//!
//! # Why this exists
//!
//! `evaluate_entity_filter` in `helpers.rs` is the legacy walker.
//! For every (predicate × row) pair it calls `resolve_entity_field`,
//! which walks ~6 system-field string compares plus an entity-kind
//! match plus a HashMap lookup before it actually returns a value.
//! On a 100k-row scan with a 3-predicate WHERE, that is ~1.8M
//! string compares dominated by the per-call constant.
//!
//! `CompiledEntityFilter` runs the field-classification logic
//! **once** at compile time: for every `FieldRef` in the filter
//! AST it produces a single [`EntityFieldKind`] enum value that
//! tells the per-row evaluator exactly where to read the value
//! from. The hot loop then dispatches on a small enum (cheap match)
//! instead of replaying the string-compare cascade on every row.
//!
//! Same opcode + bool-stack pattern as
//! `storage::query::filter_compiled::CompiledFilter`. Same parity
//! contract — a fuzz test compares 1 000 random filters against
//! `evaluate_entity_filter` to guard against drift.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use super::helpers::native_filter_value;
use super::*;
use crate::storage::unified::entity::{field_name_bloom, EntityData, EntityKind, UnifiedEntity};
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use reddb_types::{DataType, Value};

/// Pre-classified field reference. The classifier in
/// [`classify_field`] turns every `FieldRef` into one of these
/// variants exactly once at compile time, so the per-row evaluator
/// only does the cheap match dispatch.
#[derive(Debug, Clone)]
pub enum EntityFieldKind {
    /// `entity.logical_id().raw()`.
    SystemEntityId,
    /// `entity.created_at`.
    SystemCreatedAt,
    /// `entity.updated_at`.
    SystemUpdatedAt,
    /// `entity.sequence_id`.
    SystemSequenceId,
    /// `entity.kind.collection()`.
    SystemCollection,
    /// `entity.kind.storage_type()`.
    SystemKind,
    /// Only valid for `EntityKind::TableRow` — returns its `row_id`.
    SystemRowId,
    /// User column on a row, looked up by name. Plain SQL columns.
    RowField(String),
    /// User column with compile-time resolved index into `row.columns`.
    /// Hot path for bulk-inserted entities (schema path) — O(1) positional
    /// access. Falls back to HashMap lookup when entity was single-inserted
    /// (named path). Replaces `RowField` when the collection schema is
    /// available at filter compile time.
    RowFieldFast { name: String, idx: u16 },
    /// Document path traversal (`column.nested.field`). Falls back
    /// to the slow `resolve_entity_document_path` only on rows
    /// that have a matching root field.
    DocumentPath(String),
    /// Field reference doesn't correspond to any known fast path.
    /// The per-row evaluator falls back to the legacy
    /// `resolve_entity_field` walker, preserving correctness.
    Unknown,
}

/// Classify a [`FieldRef`] against the table context. Equivalent
/// to the work `resolve_entity_field` does on every call, but
/// performed exactly once per compile.
///
/// `schema_cols` is the ordered list of user column names for the collection
/// (from `SegmentManager::column_schema()`). When provided, plain user columns
/// are classified as [`EntityFieldKind::RowFieldFast`] with a pre-resolved
/// index — O(1) positional access in the per-row hot path.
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
            // If the qualifier targets a different table, treat as
            // a document path lookup (slow fallback).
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

    // System fields take precedence — same order as
    // `resolve_entity_field`.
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

    // Document path? Detected by the dot-separator in the column.
    if column.contains('.') {
        return EntityFieldKind::DocumentPath(column.to_string());
    }

    // Schema-resolved fast path: when the collection schema is known at
    // compile time, emit RowFieldFast with the pre-resolved column index.
    // Per-row cost drops from O(n schema search) to O(1) array index.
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

/// Compile-time resolver for a named list of columns.
///
/// Builds once before the hot loop; each `get_value` call is a
/// direct enum-dispatch to the right entity accessor — no string
/// compares or HashMap lookups.
pub(crate) struct EntityColumnResolver {
    pub kinds: Vec<EntityFieldKind>,
}

impl EntityColumnResolver {
    /// Classify `column_names` against `(table_name, table_alias)`.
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

    /// Try to read column `idx` directly from `entity`.
    /// Returns `None` for complex kinds (DocumentPath, Unknown) that need
    /// a full record.
    pub fn get_value<'a>(
        &'a self,
        idx: usize,
        entity: &'a UnifiedEntity,
    ) -> Option<Cow<'a, Value>> {
        let kind = self.kinds.get(idx)?;
        match kind {
            // These two need the slow path — signal the caller to fall back.
            EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown => None,
            other => resolve_kind(other, entity),
        }
    }

    /// Returns `true` when every column in this resolver can be
    /// answered directly from the entity (no record needed).
    pub fn is_all_fast(&self) -> bool {
        self.kinds.iter().all(|k| {
            !matches!(
                k,
                EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown
            )
        })
    }
}

/// Resolve an [`EntityFieldKind`] against a live entity. The fast
/// counterpart of `resolve_entity_field`: every variant maps to a
/// single direct accessor.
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
            // Only rows keep their values in schema order. A graph node with a
            // declared column holds the value under its name.
            let Some(row) = entity.data.as_row() else {
                return resolve_named_field(name, entity);
            };
            // Single-source document: offset-read the promoted field
            // straight from the body when it is no longer materialised.
            if let Some(v) = document_body_field(row, name) {
                return Some(Cow::Owned(v));
            }
            // Fast path (bulk-insert entities): columns[] in schema order, O(1).
            if row.named.is_none()
                && row.schema.as_ref().is_none_or(|schema| {
                    schema
                        .get(*idx as usize)
                        .is_some_and(|column| column == name)
                })
            {
                return row.columns.get(*idx as usize).map(Cow::Borrowed);
            }
            // Fallback (single-insert entities): named HashMap, also O(1).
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
        EntityFieldKind::DocumentPath(_path) => {
            // Document path needs the slow walker because the path
            // segments are dynamic. Compile-time we can't resolve
            // anything beyond noticing this is a path query.
            None
        }
        EntityFieldKind::Unknown => None,
    }
}

/// Read a user column by its name from any kind of entity.
fn resolve_named_field<'a>(name: &'a str, entity: &'a UnifiedEntity) -> Option<Cow<'a, Value>> {
    // Hot path: SQL column on a TableRow.
    if let Some(row) = entity.data.as_row() {
        // Single-source document: bare fields offset-read from the body.
        if let Some(v) = document_body_field(row, name) {
            return Some(Cow::Owned(v));
        }
        if let Some(v) = row.get_field(name) {
            return Some(Cow::Borrowed(v));
        }
        // Document without a body-promoted `id` falls back to the
        // entity logical id — keeps `WHERE id = <v>` matching the
        // stable row identity (#1363) without overriding a real
        // `id` column or a body-promoted `id` field above.
        if name == "id" && row_has_document_body(row) {
            return Some(Cow::Owned(Value::UnsignedInteger(
                entity.logical_id().raw(),
            )));
        }
    }
    // Graph node / edge property fallback for queries that
    // run against graph data with column-style references.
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
    // EntityKind top-level fields (`label`, `node_type` on
    // GraphNode; `label`, `from_node`, `to_node` on GraphEdge).
    // Mirrors `resolve_entity_field` in helpers.rs so a SQL
    // predicate like `WHERE label = 'X'` matches a node whose
    // `label` lives on the kind, not in `properties`.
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
    // `id` aliases the entity logical id when no real column or
    // property named `id` exists — mirrors `resolve_entity_field`
    // so documents/KV match `WHERE id = <v>` by logical id.
    if name == "id" {
        return Some(Cow::Owned(Value::UnsignedInteger(
            entity.logical_id().raw(),
        )));
    }
    None
}

/// The type for which a hash lookup in this list is the whole answer: every
/// value has it, and two values of it are equal only when they are the same.
fn hashed_type(values: &[Value]) -> Option<DataType> {
    let mut types = values
        .iter()
        .filter(|value| !value.is_null())
        .map(Value::data_type);
    let first = types.next()?;
    // `7` and `7.0` are one number in two spellings.
    let one_spelling = !matches!(first, DataType::DecimalText | DataType::Money);
    (one_spelling && types.all(|other| other == first)).then_some(first)
}

/// A long `IN` list finds what a short one finds: `7` in a column of another
/// number type, a moment in seconds next to milliseconds.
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

/// Offset-read a single-source document's top-level field from its body.
///
/// Returns the value of top-level field `name` decoded from the row's binary
/// `body` container, or `None` when the row has no binary-container body.
fn document_body_field(
    row: &crate::storage::unified::entity::RowData,
    name: &str,
) -> Option<Value> {
    match row.get_field("body") {
        Some(Value::Json(bytes)) => crate::document_body::read_body_field(bytes, name),
        _ => None,
    }
}

/// One opcode in a [`CompiledEntityFilter`] op stream.
///
/// All field references have been pre-classified into
/// [`EntityFieldKind`] so the per-row evaluator is a small match
/// over enum variants — no string compares, no AST walking.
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
    /// IN-list with ≤ IN_SMALL_THRESHOLD values: linear scan (avoids HashSet overhead for tiny lists).
    InList {
        kind: EntityFieldKind,
        values: Vec<Value>,
    },
    /// IN-list with > IN_SMALL_THRESHOLD values: O(1) HashSet probe.
    /// Built once at compile time; shared across evaluate() calls via Arc.
    InSet {
        kind: EntityFieldKind,
        set: Arc<HashSet<Value>>,
        hashed: Option<DataType>,
    },
    /// IN-list with > IN_BLOOM_THRESHOLD values: SplitBlockBloom pre-filter + HashSet fallback.
    /// Bloom eliminates ~99% of non-matching rows before touching the HashSet.
    /// Built once at compile time.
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
    /// `GEO_DISTANCE(column, lat, lon) < number` and the like, on the point in
    /// the column. A value that is no point is left to the full evaluation.
    Geo {
        kind: EntityFieldKind,
        test: GeoTest,
    },
    /// Pop top 2 bools, push lhs && rhs.
    And,
    /// Pop top 2 bools, push lhs || rhs.
    Or,
    /// Pop top, push !top.
    Not,
    /// One of the leaf variants whose AST shape doesn't have a
    /// fast classification yet — falls back to the legacy walker
    /// for that subtree. Box keeps the variant size small.
    Fallback(Box<Filter>),
}

impl CompiledEntityOp {
    /// Whether a row can need the full evaluation of the filter.
    fn can_be_undecided(&self) -> bool {
        matches!(self, Self::Fallback(_) | Self::Geo { .. })
    }
}

/// A comparison that needs nothing of a row but the point in one column.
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
    /// The column and the test of `lhs op rhs`, when all else is literal.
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

/// Whether `lhs op rhs` is a [`GeoTest`].
pub(in crate::runtime) fn is_geo_test(lhs: &Expr, op: CompareOp, rhs: &Expr) -> bool {
    GeoTest::recognize(lhs, op, rhs).is_some()
}

/// A compiled entity filter: flat opcode list + the table context
/// captured at compile time so fallback paths can re-enter the
/// legacy walker.
#[derive(Debug, Clone)]
pub struct CompiledEntityFilter {
    ops: Vec<CompiledEntityOp>,
    table_name: String,
    table_alias: String,
    has_fallback: bool,
    /// Bloom bits for user fields that must be present for this filter to
    /// match. 0 means presence cannot be proved from the filter shape.
    ///
    /// At evaluate time: if `entity.field_bloom & required_bloom != required_bloom`
    /// the entity cannot satisfy the whole filter and is skipped before any
    /// HashMap probe.
    required_bloom: u64,
}

/// Result of evaluating one row with a [`CompiledEntityFilter`].
///
/// This deliberately is not a `bool`: fallback opcodes cannot be evaluated
/// without runtime state, so every consumer must decide how to perform the
/// full filter recheck before it can treat the row as a match.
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

    /// Convert the three-way decision to a match only after supplying the
    /// runtime evaluation required by an undecided compiled predicate.
    pub fn resolve_with_fallback(self, fallback: impl FnOnce() -> bool) -> bool {
        match self {
            Self::Match => true,
            Self::Reject => false,
            Self::NeedsFallback => fallback(),
        }
    }
}

impl CompiledEntityFilter {
    /// Decide a single integer equality from its physical column when both inputs
    /// are ordinary integers. A document body or a coerced value needs the normal evaluator.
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
        // Recovered rows can share a physical order different from the catalog.
        // Holding the Arc makes pointer identity valid for the lifetime of this binding.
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
        // Field-name bloom gate: skip only when the filter shape proves that
        // the whole predicate requires a field that this entity lacks.
        // Only fires when entity.field_bloom is non-zero (named/document entities).
        // Schema-based bulk rows have field_bloom == 0 (bloom tracked at segment
        // level for those) so the gate is a no-op for the table hot path.
        //
        // Skip the gate for graph nodes / edges: their `field_bloom` only
        // covers `properties`, but a SQL filter on `label` / `node_type`
        // / `from_node` / `to_node` resolves to fields on `EntityKind`,
        // not on `properties`. Without this carve-out the bloom would
        // incorrectly reject a node whose `label` matches the filter.
        let kind_field_query = matches!(
            entity.kind,
            EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
        );
        !kind_field_query
            && self.required_bloom != 0
            && entity.field_bloom != 0
            && (entity.field_bloom & self.required_bloom) != self.required_bloom
    }

    /// Walk the AST filter once and produce a flat opcode list.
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

    /// Like `compile`, but with a collection schema for pre-resolving column
    /// indices. User columns become `RowFieldFast` (O(1) access) instead of
    /// `RowField` (O(n schema search) for bulk-inserted entities).
    ///
    /// `schema_cols` is the ordered column name list from
    /// `SegmentManager::column_schema()`. When `None`, falls back to
    /// `compile()` semantics.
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

    /// Number of opcodes in the compiled program — useful for
    /// tests and for diagnostics.
    pub fn op_count(&self) -> usize {
        self.ops.len()
    }

    /// Whether evaluation must be rechecked with the generic filter walker to
    /// preserve semantics for subtrees that can stay undecided.
    pub fn has_fallback(&self) -> bool {
        self.has_fallback
    }

    /// Test convenience for fixtures that do not exercise operating failures.
    #[cfg(test)]
    pub fn evaluate(&self, entity: &UnifiedEntity) -> CompiledEntityFilterDecision {
        self.try_evaluate(entity)
            .expect("fixture compiled filter has no operating failure")
    }

    /// Native execution must propagate decode/admission failures before a row
    /// can be accepted, rejected, counted or published as a mutation target.
    pub fn try_evaluate(
        &self,
        entity: &UnifiedEntity,
    ) -> RedDBResult<CompiledEntityFilterDecision> {
        if self.missing_required_field(entity) {
            return Ok(CompiledEntityFilterDecision::Reject);
        }

        // Fixed-size three-valued stack — no heap allocation per row.
        // 32 slots is enough for any filter tree likely to appear in a real
        // query (worst case: N binary ops need N+1 operand slots at once).
        //
        // The third value is `None`: "this subtree cannot be decided here".
        // Only `Fallback` produces it, and it must survive negation — a row
        // the prefilter cannot judge has to reach the runtime recheck, not
        // be flipped into a definite `false` by an enclosing NOT.
        const STACK_CAP: usize = 32;
        let mut stack: [Option<bool>; STACK_CAP] = [None; STACK_CAP];
        let mut sp = 0usize; // stack pointer (next free slot)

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
        // Kleene AND / OR: a definite short-circuit wins over an undecided
        // operand; otherwise undecided propagates.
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
                    // O(1) HashSet::contains — built once at compile time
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
                    // Two-stage: bloom pre-filter eliminates ~99% of misses before HashSet probe.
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
                    // runtime_value_text_cow: borrow for Text/Email/Url, owned for others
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
                    // The compiled entity filter has no DB/runtime
                    // context, so expression fallbacks such as
                    // CONFIG(), $secret.* and boolean scalar functions
                    // cannot be evaluated here. Yield "undecided" and
                    // let callers that observe has_fallback() run the
                    // full runtime evaluator after materializing the row.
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

    /// Evaluate the filter against a batch of entities. Appends the
    /// result of each row to `out` in the order it was scanned.
    ///
    /// This is a simple loop over [`Self::evaluate`] — the compiled
    /// opcodes already avoid per-row allocation, so the only win from
    /// a batch API today is letting the executor amortize its own
    /// per-row setup across a larger inner loop. Future work: teach
    /// the compiler to emit SIMD-capable kernels for the trivially
    /// vectorizable `Compare` and `InSet` opcodes and widen `out` to
    /// a roaring bitmap. The signature here is forward-compatible.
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

/// For DocumentPath fields the fast resolver returns None, so
/// callers fall through to the original `resolve_entity_field` via
/// a fallback op. We push the leaf as a Fallback to preserve
/// semantics. This keeps document-path queries on the slow path
/// without breaking them — a future iteration can teach the
/// classifier to walk paths too.
/// Compute field-name bloom bits whose presence is necessary for the whole
/// filter to match. A positive leaf needs its field, `AND` needs both sides,
/// and `OR` can require only fields common to both alternatives. `IS NULL`
/// and `NOT` intentionally contribute no bits because missing fields can make
/// those predicates true under the runtime filter semantics.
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
    // Helper: classify using schema when available, plain classify otherwise.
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
            // ≤8 values:    InList  — linear scan, avoids HashSet overhead
            // 9..=1000:      InSet   — HashSet O(1) probe
            // >1000 values:  InBloom — SplitBlockBloom pre-filter + HashSet fallback
            //                         ~99% of non-matching rows skip HashSet entirely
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
                // Build HashSet for exact membership + SplitBlockBloom for pre-filter.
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
        // Two leaves + And opcode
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
                assert_eq!(*idx, 1); // "name" is at index 1 in schema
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
                column: "email".to_string(), // not in schema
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

    // Note: full evaluate() correctness is covered by the runtime
    // integration tests under src/runtime/ that exercise table scans
    // — those already have ~hundreds of WHERE-clause assertions, and
    // wiring `CompiledEntityFilter` into table.rs runs every one of
    // them through this path.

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

                // Row 1: business id = 900001, capture its physical rid = R1.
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

                // Row 2: business id == R1 (direct collision with Row 1's physical rid!).
                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 2.0, 1700000000000000001, {r1}, 'b', 41)"
                    ))
                    .expect("insert row 2");
                // Row 3: duplicate business id == R1.
                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 3.0, 1700000000000000002, {r1}, 'c', 42)"
                    ))
                    .expect("insert row 3");
                // Row 4: numeric string business id == '{r1}'.
                runtime
                    .execute_query(&format!(
                        "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                         VALUES ('cpu', 4.0, 1700000000000000003, '{r1}', 'd', 43)"
                    ))
                    .expect("insert row 4");
                // Row 5: no `id` field at all -> must NOT match `WHERE id = R5`.
                runtime
                    .execute_query(
                        "INSERT INTO ticks (metric, value, timestamp, region, units) \
                         VALUES ('cpu', 5.0, 1700000000000000004, 'e', 44)",
                    )
                    .expect("insert row 5");
                // Row 6: non-numeric string business id == 'tick-{r1}'.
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
                    // WHERE id = R1 -> MUST NEVER return Row 1 (`rid == R1, id == 900001, 'a'`)
                    // or Row 5 (absent `id`) or Row 6 (`id == 'tick-{r1}'`)!
                    // Returns business-id rows matching R1 (`'b'`, `'c'`, and coerced `'d'`).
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

                    // WHERE id = 900001 -> ONLY Row 1 (rid == R1, region == 'a')!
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

                    // WHERE id = 'tick-{r1}' -> ONLY Row 6 (`region == 'f'`)!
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

                    // WHERE id = '{r1}' -> MUST include Row 4 (`'d'`) and NEVER Row 1 (`'a'`)!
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

                    // WHERE id = R5 -> 0 rows (Row 5 has no `id` field)!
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

                    // WHERE region = 'b' & WHERE units = 41 -> ONLY Row 2!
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

                    // WHERE rid = R1 -> ONLY Row 1 (physical rid lookup)!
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

            // Reopen, verify selects, then DELETE WHERE id = R1 and verify ONLY business id == R1
            // rows are deleted while Row 1 (rid == R1, id == 900001, 'a'), Row 5 ('e'), and
            // Row 6 (id == 'tick-{r1}', 'f') survive!
            {
                let reopened = RedDBRuntime::with_options(opts.clone()).expect("reopen 1");
                // Verify indexed + unindexed SELECTs work identically AFTER checkpoint + reopen!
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

            // Second reopen confirms durable post-delete state.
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
