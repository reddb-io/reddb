//! Dynamic PII column masking (`MASKED WITH`) enforced at read time.
//!
//! Masking policies are declared per column in `CollectionContract` (`DeclaredColumnContract::masking`)
//! and mirrored into an O(1)-checked runtime registry (`masked_tables` / `masked_tables_count`).
//!
//! Zero-overhead invariant:
//! - When no table has masked columns (`masked_tables_count == 0`), hot read/write/cache paths pay a
//!   single relaxed atomic load (~0.5 ns) and zero locks or allocations.
//! - When masked tables exist, `StatementExecutionFrame::install` resolves the current caller's
//!   `Action::Unmask` grants ONCE per statement and installs an immutable thread-local
//!   `ActiveMaskingScope` containing only the columns that remain masked for this caller.
//! - `Role::Admin` and trusted local embedded callers (`!anonymous_request_active()`) bypass masking,
//!   mirroring the runtime's privilege & RLS convention (`current_caller_is_privileged()`).
//! - Unauthenticated anonymous network requests and authenticated non-admin callers see masked
//!   values unless explicitly granted `UNMASK` (table-, column-, schema-, or database-scoped).
//! - A document keeps every field inside its `body`. The mask of a field applies there too, so what
//!   later steps read from the body (paths, filters, `SELECT *`) is already masked. A body that
//!   cannot be read or written back becomes `NULL`.
//! - A generated column that reads a masked column is `NULL` where that column is masked.
//! - The properties of graph nodes and edges, and the fixed fields of the other models, are masked
//!   like columns of the same name. A fixed field that holds only a number becomes 0. A mask on
//!   `tags` covers every tag of a time series, a mask on the name of a tag only that one.
//! - A row policy tests the stored values. It runs before the row is masked, see `keep_row_policy`.

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use reddb_engine::catalog::CollectionContract;
use reddb_rql::ast::{CreateTableQuery, FieldRef, Filter};
use reddb_rql::schema_expression::SchemaExpression;
use reddb_types::catalog::ColumnMaskingFunction;
use reddb_types::Value;

use super::execution_context::{
    caller_account, current_auth_identity, current_caller_is_privileged,
};
use super::RedDBRuntime;
use crate::catalog::CollectionModel;
use crate::document_body;
use crate::json::Value as JsonValue;
use crate::storage::query::unified::UnifiedRecord;
use crate::storage::{EntityData, EntityKind, RedDB, UnifiedEntity};

/// Canonical table key for masking lookups (case-insensitive, strips default `public.` prefix).
pub(super) fn canonical_masking_table_key(table: &str) -> String {
    let trimmed = reddb_engine::storage::system_collection_names::canonical_or_self(table.trim());
    let bare = trimmed
        .strip_prefix("public.")
        .or_else(|| trimmed.strip_prefix("PUBLIC."))
        .unwrap_or(trimmed);
    bare.to_ascii_lowercase()
}

/// Masking rules declared on a single table (or filtered to the subset active for one caller).
#[derive(Debug, Clone)]
pub(crate) struct TableMaskingPlan {
    /// `(lowercase_column_name, masking_function)` entries.
    columns: Vec<(String, ColumnMaskingFunction)>,
    /// False only for a table, where a `body` column in plain JSON is a column
    /// like any other.
    documents: bool,
    /// Whether `tags` holds the tags of a time series.
    series: bool,
    /// Whether a `node_type` can be a copy of the label.
    graph: bool,
    /// Whether `tenant` is a column. Otherwise it repeats `rtenant`.
    own_tenant: bool,
    /// Generated columns and the columns they are computed from.
    generated: Arc<[(String, Vec<String>)]>,
}

impl TableMaskingPlan {
    fn from_contract(contract: &CollectionContract) -> Option<Self> {
        let mut columns = Vec::new();
        for col in &contract.declared_columns {
            if let Some(func) = &col.masking {
                columns.push((col.name.to_ascii_lowercase(), func.clone()));
            }
        }
        let generated = contract
            .declared_columns
            .iter()
            .filter_map(|column| Some((column.name.as_str(), column.generated.as_ref()?)));
        let mut names = contract.declared_columns.iter().map(|column| &column.name);
        let own_tenant = names.any(|name| name.eq_ignore_ascii_case("tenant"));
        Self::new(columns, generated, &contract.declared_model, own_tenant)
    }

    fn new<'a>(
        columns: Vec<(String, ColumnMaskingFunction)>,
        generated: impl Iterator<Item = (&'a str, &'a SchemaExpression)>,
        model: &CollectionModel,
        own_tenant: bool,
    ) -> Option<Self> {
        (!columns.is_empty()).then(|| Self {
            columns,
            documents: !matches!(model, CollectionModel::Table(_)),
            series: matches!(model, CollectionModel::TimeSeries(_)),
            graph: matches!(model, CollectionModel::Graph(_)),
            own_tenant,
            generated: generated
                .map(|(name, expression)| {
                    (
                        name.to_ascii_lowercase(),
                        expression.dependencies().to_vec(),
                    )
                })
                .collect(),
        })
    }

    /// The columns that stay masked when the caller may read those that
    /// `unmasked` accepts. A generated column keeps what it was computed from,
    /// so it is hidden together with it.
    fn without(&self, unmasked: impl Fn(&str) -> bool) -> Option<Self> {
        let mut plan = self.clone();
        plan.columns.retain(|(column, _)| !unmasked(column));
        loop {
            let hidden: Vec<_> = plan
                .generated
                .iter()
                .filter(|(column, sources)| {
                    plan.function_for(column).is_none()
                        && sources
                            .iter()
                            .any(|source| plan.function_for(source).is_some())
                        && !unmasked(column)
                })
                .map(|(column, _)| (column.clone(), ColumnMaskingFunction::Nullify))
                .collect();
            if hidden.is_empty() {
                break;
            }
            plan.columns.extend(hidden);
        }
        (!plan.columns.is_empty()).then_some(plan)
    }

    /// This plan, and the columns that only `earlier` masks.
    fn and_also(&self, earlier: &Self) -> Self {
        let mut plan = self.clone();
        for (column, function) in &earlier.columns {
            if self.function_for(column).is_none() {
                plan.columns.push((column.clone(), function.clone()));
            }
        }
        plan
    }

    pub(super) fn masked_columns(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(name, _)| name.as_str())
    }

    pub(super) fn holds_documents(&self) -> bool {
        self.documents
    }

    /// Whether reading `column`, or a path that starts at it, can show a
    /// masked value.
    pub(super) fn covers(&self, column: &str) -> bool {
        let (root, rest) = column.split_once('.').unwrap_or((column, ""));
        let masks = |name: &str| self.function_for(name).is_some();
        if masks(column) || masks(root) || (self.graph && is_node_type(root) && masks("label")) {
            return true;
        }
        if self.repeats_tenant(root) && self.tenant_function().is_some() {
            return true;
        }
        // The body holds every field, but a path in it reads only its own. The
        // same goes for the tags of a time series and the properties of a node.
        ((self.documents && is_body(root))
            || (self.series && is_tags(root))
            || (self.graph && root.eq_ignore_ascii_case("properties")))
            && (rest.is_empty() || masks(rest) || masks(rest.split('.').next().unwrap_or(rest)))
    }

    /// Mask the fields inside a document body, in the format it is stored in.
    fn mask_body(&self, body: &mut Value) {
        let masked = match body {
            Value::Json(bytes) | Value::Blob(bytes) => {
                let binary = document_body::is_binary_container(bytes);
                if !binary && !self.documents {
                    return;
                }
                self.masked_body_bytes(bytes, binary)
            }
            Value::Text(text) if self.documents => {
                match crate::json::from_str::<JsonValue>(text) {
                    Ok(JsonValue::Object(_)) => self.masked_body_bytes(text.as_bytes(), false),
                    // Text that is not an object has no fields.
                    _ => return,
                }
            }
            _ => return,
        };
        match masked {
            Ok(None) => {}
            Ok(Some(masked)) => *body = Value::Json(masked),
            Err(()) => *body = Value::Null,
        }
    }

    /// `Ok(None)` when the body has no masked field.
    fn masked_body_bytes(&self, bytes: &[u8], binary: bool) -> Result<Option<Vec<u8>>, ()> {
        let mut touched = false;
        if binary {
            let mut fields = document_body::body_fields(bytes).ok_or(())?;
            for (name, value) in &mut fields {
                if let Some(func) = self.function_for(name) {
                    *value = func.mask_value(value);
                    touched = true;
                }
            }
            if !touched {
                return Ok(None);
            }
            let fields: Vec<(&str, &Value)> = fields
                .iter()
                .map(|(name, value)| (name.as_str(), value))
                .collect();
            let mut out = Vec::with_capacity(bytes.len());
            reddb_types::document_body_codec::encode(&fields, &mut out).map_err(|_| ())?;
            return Ok(Some(out));
        }
        let mut json: JsonValue = crate::json::from_slice(bytes).map_err(|_| ())?;
        let JsonValue::Object(fields) = &mut json else {
            return Ok(None);
        };
        for (name, value) in fields.iter_mut() {
            if let Some(func) = self.function_for(name) {
                let stored =
                    crate::application::entity::json_to_storage_value(value).map_err(|_| ())?;
                *value = func.mask_value(&stored).to_json();
                touched = true;
            }
        }
        if !touched {
            return Ok(None);
        }
        crate::json::to_vec(&json).map(Some).map_err(|_| ())
    }

    #[inline]
    pub(crate) fn function_for(&self, column: &str) -> Option<&ColumnMaskingFunction> {
        self.columns
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(column))
            .map(|(_, func)| func)
    }

    /// Whether the server fills `name` with the tenant field of the row.
    fn repeats_tenant(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case("rtenant")
            || (!self.own_tenant && name.eq_ignore_ascii_case("tenant"))
    }

    /// The mask for that copy. A record does not tell which of the two fields
    /// it came from, so a mask on either one hides it.
    fn tenant_function(&self) -> Option<&ColumnMaskingFunction> {
        self.function_for("tenant_id")
            .or_else(|| self.function_for("tenant"))
    }

    fn mask_fields(&self, fields: &mut HashMap<String, Value>) {
        for (name, value) in fields {
            if let Some(func) = self.function_for(name) {
                *value = func.mask_value(value);
            }
        }
    }

    /// Mask one tag, by its own name or with all the others. `false` when it
    /// is not masked.
    fn mask_tag(&self, name: &str, value: &mut JsonValue) -> bool {
        let Some(func) = self
            .function_for(name)
            .or_else(|| self.function_for("tags"))
        else {
            return false;
        };
        *value = crate::application::entity::json_to_storage_value(value)
            .map_or(JsonValue::Null, |stored| func.mask_value(&stored).to_json());
        true
    }

    /// Mask the tags of a time series in a result row.
    fn mask_tags(&self, tags: &Value) -> Value {
        let Value::Json(bytes) = tags else {
            return Value::Null;
        };
        let Ok(JsonValue::Object(mut fields)) = crate::json::from_slice(bytes) else {
            return Value::Null;
        };
        for (name, value) in fields.iter_mut() {
            self.mask_tag(name, value);
        }
        crate::json::to_vec(&JsonValue::Object(fields)).map_or(Value::Null, Value::Json)
    }

    fn mask_text(&self, name: &str, text: &mut String) {
        if let Some(func) = self.function_for(name) {
            *text = match func.mask_value(&Value::text(text.as_str())) {
                Value::Text(masked) => masked.to_string(),
                _ => String::new(),
            };
        }
    }

    pub(crate) fn mask_entity_in_place(
        &self,
        entity: &mut UnifiedEntity,
        fallback_schema: Option<&[String]>,
    ) {
        match &mut entity.kind {
            EntityKind::GraphNode(node) => {
                // A node that got no type repeats its label there.
                if node.node_type == node.label && self.function_for("node_type").is_none() {
                    self.mask_text("label", &mut node.node_type);
                }
                self.mask_text("label", &mut node.label);
                self.mask_text("node_type", &mut node.node_type);
            }
            EntityKind::GraphEdge(edge) => {
                self.mask_text("label", &mut edge.label);
                if self.function_for("weight").is_some() {
                    edge.weight = 0;
                }
            }
            EntityKind::TimeSeriesPoint(point) => self.mask_text("metric", &mut point.metric),
            _ => {}
        }
        let row = match &mut entity.data {
            EntityData::Row(row) => row,
            EntityData::Node(node) => return self.mask_fields(&mut node.properties),
            EntityData::Edge(edge) => {
                if self.function_for("weight").is_some() {
                    edge.weight = 0.0;
                }
                return self.mask_fields(&mut edge.properties);
            }
            EntityData::Vector(vector) => {
                if let Some(content) = &mut vector.content {
                    self.mask_text("content", content);
                }
                return;
            }
            EntityData::TimeSeries(point) => {
                self.mask_text("metric", &mut point.metric);
                if self.function_for("value").is_some() {
                    point.value = 0.0;
                }
                for (name, stored) in &mut point.tags {
                    let mut value = super::query_exec::decode_stored_tag_value(stored);
                    if self.mask_tag(name, &mut value) {
                        *stored = super::impl_dml_support::json_tag_value_to_string(&value);
                    }
                }
                return self.mask_fields(&mut point.fields);
            }
            EntityData::QueueMessage(message) => {
                if let Some(func) = self.function_for("payload") {
                    message.payload = func.mask_value(&message.payload);
                }
                return;
            }
        };
        if let Some(named) = row.named.as_mut() {
            for (name, val) in named.iter_mut() {
                if let Some(func) = self.function_for(name) {
                    *val = func.mask_value(val);
                } else if is_body(name) {
                    self.mask_body(val);
                }
            }
        }
        let schema_slice: Option<&[String]> =
            row.schema.as_deref().map(Vec::as_slice).or(fallback_schema);
        if let Some(schema) = schema_slice {
            for (idx, col_name) in schema.iter().enumerate() {
                if idx < row.columns.len() {
                    if let Some(func) = self.function_for(col_name) {
                        row.columns[idx] = func.mask_value(&row.columns[idx]);
                    } else if is_body(col_name) {
                        self.mask_body(&mut row.columns[idx]);
                    }
                }
            }
        }
    }

    pub(crate) fn mask_record(&self, record: &mut UnifiedRecord) {
        let label = self.graph.then(|| record.get("label").cloned()).flatten();
        let tenant = record.get("rtenant").cloned();
        let updates: Vec<(String, Value)> = record
            .iter_fields()
            .filter_map(|(name, value)| {
                let masked = if self.series && is_tags(name.as_ref()) {
                    self.mask_tags(value)
                } else if let Some(func) = self.function_for(name.as_ref()) {
                    func.mask_value(value)
                } else if self.graph
                    && is_node_type(name.as_ref())
                    && label.as_ref().is_none_or(|label| label == value)
                {
                    self.function_for("label")?.mask_value(value)
                } else if self.repeats_tenant(name.as_ref())
                    && tenant.as_ref().is_none_or(|tenant| tenant == value)
                {
                    self.tenant_function()?.mask_value(value)
                } else if is_body(name.as_ref()) {
                    let mut body = value.clone();
                    self.mask_body(&mut body);
                    body
                } else {
                    return None;
                };
                Some((name.to_string(), masked))
            })
            .collect();
        for (name, masked) in updates {
            record.set(&name, masked);
        }
    }
}

/// The field that holds a document.
fn is_body(name: &str) -> bool {
    name.eq_ignore_ascii_case("body")
}

/// The field that repeats the label of a node without a type of its own.
fn is_node_type(name: &str) -> bool {
    name.eq_ignore_ascii_case("node_type")
}

/// The field that holds the tags of a time series.
fn is_tags(name: &str) -> bool {
    name.eq_ignore_ascii_case("tags")
}

/// Per-statement caller-specific masking map (already filtered by `GRANT UNMASK`).
#[derive(Debug)]
struct ActiveMaskingScope {
    tables: HashMap<String, Arc<TableMaskingPlan>>,
    /// The row policies that read a masked column, see [`keep_row_policy`].
    row_policies: parking_lot::RwLock<HashMap<String, Arc<Filter>>>,
}

impl ActiveMaskingScope {
    #[inline]
    fn plan_for(&self, table: &str) -> Option<&Arc<TableMaskingPlan>> {
        self.tables.get(&canonical_masking_table_key(table))
    }
}

thread_local! {
    static ACTIVE_MASKING_PRESENT: Cell<bool> = const { Cell::new(false) };
    static ACTIVE_MASKING_SCOPE: RefCell<Option<Arc<ActiveMaskingScope>>> = const { RefCell::new(None) };
    /// While masking is suspended: whether the caller has masked columns.
    static MASKING_SUSPENDED: Cell<Option<bool>> = const { Cell::new(None) };
}

/// RAII guard installing/restoring the thread-local active masking scope for one statement.
pub(crate) struct ActiveMaskingGuard {
    installed: bool,
    previous_present: bool,
    previous_scope: Option<Arc<ActiveMaskingScope>>,
}

impl ActiveMaskingGuard {
    pub(crate) fn enter(runtime: &RedDBRuntime) -> Self {
        if MASKING_SUSPENDED.with(Cell::get).is_some() {
            return Self {
                installed: false,
                previous_present: false,
                previous_scope: None,
            };
        }
        if !runtime.has_masked_tables() {
            // Fast path: zero masked tables in this runtime — avoid touching thread-locals
            // unless an outer guard somehow existed.
            if !ACTIVE_MASKING_PRESENT.with(Cell::get) {
                return Self {
                    installed: false,
                    previous_present: false,
                    previous_scope: None,
                };
            }
        }
        let next_scope = runtime.build_caller_masking_scope();
        let next_present = next_scope.is_some();
        let previous_present = ACTIVE_MASKING_PRESENT.with(|cell| cell.replace(next_present));
        let previous_scope = ACTIVE_MASKING_SCOPE
            .with(|cell| std::mem::replace(&mut *cell.borrow_mut(), next_scope));
        Self {
            installed: true,
            previous_present,
            previous_scope,
        }
    }

    /// The masks as they are now, for a statement that already has some: what
    /// was hidden for it stays hidden. A part of it with a frame of its own, as
    /// in `WITH`, takes the masks as they are when that part starts.
    pub(super) fn enter_again(runtime: &RedDBRuntime) -> Self {
        let guard = Self::enter(runtime);
        if let Some(earlier) = &guard.previous_scope {
            ACTIVE_MASKING_SCOPE.with(|cell| {
                let mut scope = cell.borrow_mut();
                let mut tables = scope
                    .as_ref()
                    .map_or_else(HashMap::new, |scope| scope.tables.clone());
                for (table, plan) in &earlier.tables {
                    let both = match tables.get(table) {
                        Some(now) => Arc::new(now.and_also(plan)),
                        None => Arc::clone(plan),
                    };
                    tables.insert(table.clone(), both);
                }
                *scope = Some(Arc::new(ActiveMaskingScope {
                    tables,
                    row_policies: Default::default(),
                }));
            });
            ACTIVE_MASKING_PRESENT.with(|cell| cell.set(true));
        }
        guard
    }
}

impl Drop for ActiveMaskingGuard {
    fn drop(&mut self) {
        if self.installed {
            ACTIVE_MASKING_PRESENT.with(|cell| cell.set(self.previous_present));
            ACTIVE_MASKING_SCOPE.with(|cell| {
                *cell.borrow_mut() = self.previous_scope.take();
            });
        }
    }
}

/// Lets the subqueries of a row policy read stored values, until it is dropped.
/// Nothing they read may reach the caller: only the policy uses it, to decide
/// which rows are visible.
pub(super) struct SuspendedMasking {
    outer: Option<bool>,
    present: bool,
    scope: Option<Arc<ActiveMaskingScope>>,
}

impl SuspendedMasking {
    pub(super) fn enter() -> Self {
        let present = ACTIVE_MASKING_PRESENT.with(|cell| cell.replace(false));
        let hidden = present || MASKING_SUSPENDED.with(Cell::get) == Some(true);
        Self {
            outer: MASKING_SUSPENDED.with(|cell| cell.replace(Some(hidden))),
            present,
            scope: ACTIVE_MASKING_SCOPE.with(|cell| cell.borrow_mut().take()),
        }
    }

    /// Whether the caller has columns that they may not see. An error text can
    /// then quote a value of them.
    pub(super) fn hides_columns(&self) -> bool {
        self.present || self.outer == Some(true)
    }
}

impl Drop for SuspendedMasking {
    fn drop(&mut self) {
        MASKING_SUSPENDED.with(|cell| cell.set(self.outer));
        ACTIVE_MASKING_PRESENT.with(|cell| cell.set(self.present));
        ACTIVE_MASKING_SCOPE.with(|cell| *cell.borrow_mut() = self.scope.take());
    }
}

/// O(1) TLS check — true when the current statement has at least one active masked table.
#[inline]
pub(crate) fn any_active_masking() -> bool {
    ACTIVE_MASKING_PRESENT.with(Cell::get)
}

/// Active masking plan for `table` in the current statement, if any columns remain masked.
#[inline]
pub(crate) fn active_plan_for_table(table: &str) -> Option<Arc<TableMaskingPlan>> {
    if !any_active_masking() {
        return None;
    }
    ACTIVE_MASKING_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|scope| scope.plan_for(table))
            .cloned()
    })
}

/// True when `table` has at least one masked column for the current statement's caller.
#[inline]
pub(crate) fn active_table_has_masking(table: &str) -> bool {
    if !any_active_masking() {
        return false;
    }
    ACTIVE_MASKING_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|scope| scope.plan_for(table).is_some())
    })
}

/// True when `filter` references any column of `table` that is actively masked for the
/// current caller. Used to disable raw index/zone-map/bloom-filter pruning so predicates on
/// masked columns evaluate strictly on masked values (preventing side-channel / oracle leaks),
/// while unmasked PK / secondary indexes stay fast.
pub(crate) fn filter_references_masked_column(
    table: &str,
    table_alias: Option<&str>,
    filter: &Filter,
) -> bool {
    let Some(plan) = active_plan_for_table(table) else {
        return false;
    };
    let mut columns = BTreeSet::new();
    super::authz::policy_columns::collect_filter_columns(filter, table, table_alias, &mut columns);
    columns.iter().any(|col| plan.covers(col))
}

/// Let a row policy test the stored values of `table`, while the conditions of
/// the statement only test what the caller may see.
///
/// Scans mask a row before they test the condition of the query. A policy that
/// is part of it would compare the masked value: `email <> '...'` would then
/// show the rows it hides. So the statement remembers such a policy, and
/// [`stored_row_admitted`] tests it on every row before that row is masked.
///
/// What it returns takes the place of the policy in the query. It is true for
/// every row but still holds the policy, so a query without conditions of its
/// own is not taken for one that reads the whole table.
pub(super) fn keep_row_policy(table: &str, policy: Filter) -> Filter {
    if !filter_references_masked_column(table, None, &policy) {
        return policy;
    }
    ACTIVE_MASKING_SCOPE.with(|cell| {
        if let Some(scope) = cell.borrow().as_ref() {
            let mut policies = scope.row_policies.write();
            let kept = policies
                .entry(canonical_masking_table_key(table))
                .or_insert_with(|| Arc::new(policy.clone()));
            if **kept != policy {
                let both = Filter::And(Box::new((**kept).clone()), Box::new(policy.clone()));
                *kept = Arc::new(both);
            }
        }
    });
    let rid = FieldRef::column("", "rid");
    let every_row = Filter::Or(
        Box::new(Filter::IsNull(rid.clone())),
        Box::new(Filter::IsNotNull(rid)),
    );
    Filter::Or(Box::new(every_row), Box::new(policy))
}

/// Whether the policy that [`keep_row_policy`] took out of the statement admits
/// this row. `entity` is the row as it is stored.
#[inline]
pub(crate) fn stored_row_admitted(db: &RedDB, table: &str, entity: &UnifiedEntity) -> bool {
    !any_active_masking() || kept_policy_admits(db, table, entity)
}

fn kept_policy_admits(db: &RedDB, table: &str, entity: &UnifiedEntity) -> bool {
    let policy = ACTIVE_MASKING_SCOPE.with(|cell| {
        let scope = cell.borrow();
        let policies = scope.as_ref()?.row_policies.read();
        if policies.is_empty() {
            return None;
        }
        policies.get(&canonical_masking_table_key(table)).cloned()
    });
    let Some(policy) = policy else {
        return true;
    };
    let store = db.store();
    let mut entity = super::impl_timeseries::hydrate_timeseries_entity_ref(store.as_ref(), entity);
    // A compact row does not carry the names of its columns. Without them every
    // column would look empty to the policy.
    let unnamed = entity
        .data
        .as_row()
        .is_some_and(|row| row.named.is_none() && row.schema.is_none() && !row.columns.is_empty());
    if unnamed {
        let schema = store
            .get_collection(table)
            .and_then(|manager| manager.column_schema());
        let EntityData::Row(row) = &mut entity.to_mut().data else {
            return false;
        };
        if schema
            .as_ref()
            .is_none_or(|schema| schema.len() < row.columns.len())
        {
            return false;
        }
        row.schema = schema;
    }
    super::query_exec::evaluate_entity_filter_with_db(Some(db), &entity, &policy, table, table)
}

/// Return a masked `Cow` of `entity` if `table` has active masking for the current caller,
/// or a zero-copy `Cow::Borrowed(entity)` otherwise.
#[inline]
pub(crate) fn mask_entity_ref<'a>(
    table: &str,
    entity: &'a UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> Cow<'a, UnifiedEntity> {
    if !any_active_masking() {
        return Cow::Borrowed(entity);
    }
    let Some(plan) = active_plan_for_table(table) else {
        return Cow::Borrowed(entity);
    };
    let mut cloned = entity.clone();
    plan.mask_entity_in_place(&mut cloned, fallback_schema);
    Cow::Owned(cloned)
}

/// Mask an already-`Cow` entity in place (zero-copy when unmasked).
#[inline]
pub(crate) fn mask_entity_cow<'a>(
    table: &str,
    entity: Cow<'a, UnifiedEntity>,
    fallback_schema: Option<&[String]>,
) -> Cow<'a, UnifiedEntity> {
    if !any_active_masking() {
        return entity;
    }
    let Some(plan) = active_plan_for_table(table) else {
        return entity;
    };
    let mut owned = entity.into_owned();
    plan.mask_entity_in_place(&mut owned, fallback_schema);
    Cow::Owned(owned)
}

/// Mask an owned `UnifiedEntity` in place when active masking applies to `table`.
#[inline]
pub(crate) fn mask_entity_owned(
    table: &str,
    mut entity: UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> UnifiedEntity {
    if let Some(plan) = active_plan_for_table(table) {
        plan.mask_entity_in_place(&mut entity, fallback_schema);
    }
    entity
}

/// Mask a materialized `UnifiedRecord` in place when active masking applies to `table`.
#[inline]
pub(crate) fn mask_record_in_place(table: &str, record: &mut UnifiedRecord) {
    if let Some(plan) = active_plan_for_table(table) {
        plan.mask_record(record);
    }
}

/// Mask a slice of materialized `UnifiedRecord`s (used by DML `RETURNING` projections).
#[inline]
pub(crate) fn mask_records_for_table(table: &str, records: &mut [UnifiedRecord]) {
    if records.is_empty() {
        return;
    }
    if let Some(plan) = active_plan_for_table(table) {
        for record in records {
            plan.mask_record(record);
        }
    }
}

impl RedDBRuntime {
    /// Lock-free O(1) check whether any collection in this runtime declares masked columns.
    #[inline]
    pub(crate) fn has_masked_tables(&self) -> bool {
        self.inner.masked_tables_count.load(Ordering::Relaxed) > 0
    }

    /// Synchronize the runtime masking registry from a persisted `CollectionContract`.
    pub(crate) fn sync_table_masking_from_contract(&self, contract: &CollectionContract) {
        let key = canonical_masking_table_key(&contract.name);
        let plan = TableMaskingPlan::from_contract(contract).map(Arc::new);
        let mut guard = self.inner.masked_tables.write();
        match plan {
            Some(plan) => {
                guard.insert(key, plan);
            }
            None if guard.remove(&key).is_none() => return,
            None => {}
        }
        self.masks_changed(&guard);
    }

    /// Remove any masking policy entry for a dropped collection.
    pub(crate) fn remove_table_masking(&self, table: &str) {
        if !self.has_masked_tables() {
            return;
        }
        let key = canonical_masking_table_key(table);
        let mut guard = self.inner.masked_tables.write();
        if guard.remove(&key).is_some() {
            self.masks_changed(&guard);
        }
    }

    /// A statement checks the masks before it waits for its lock. The new
    /// epoch tells it to check them again, so it comes after the change.
    fn masks_changed(&self, masks: &HashMap<String, Arc<TableMaskingPlan>>) {
        self.inner
            .masked_tables_count
            .store(masks.len(), Ordering::Release);
        self.inner.ddl_epoch.fetch_add(1, Ordering::Release);
    }

    /// Rehydrate the runtime masking registry from persisted collection contracts on boot/reopen.
    pub(crate) fn hydrate_table_masking_from_contracts(&self) {
        let contracts = self.inner.db.snapshot().collection_contracts();
        let mut guard = self.inner.masked_tables.write();
        guard.clear();
        for contract in contracts {
            if let Some(plan) = TableMaskingPlan::from_contract(&contract) {
                guard.insert(canonical_masking_table_key(&contract.name), Arc::new(plan));
            }
        }
        self.masks_changed(&guard);
    }

    /// Mask an entity that goes back to the current caller outside a statement.
    pub(crate) fn mask_entity_for_caller(
        &self,
        collection: &str,
        entity: UnifiedEntity,
    ) -> UnifiedEntity {
        if !self.has_active_masking_for(collection) {
            return entity;
        }
        let _guard = ActiveMaskingGuard::enter(self);
        let store = self.inner.db.snapshot().store();
        let schema = store
            .get_collection(collection)
            .and_then(|manager| manager.column_schema());
        mask_entity_owned(collection, entity, schema.as_deref().map(Vec::as_slice))
    }

    /// True if `table` has any actively masked column for the current caller.
    #[inline]
    pub(crate) fn has_active_masking_for(&self, table: &str) -> bool {
        self.masking_plan_for_caller(table).is_some()
    }

    /// Whether any column of `table` declares a mask, whoever asks.
    pub(super) fn is_masked_table(&self, table: &str) -> bool {
        self.has_masked_tables()
            && self
                .inner
                .masked_tables
                .read()
                .contains_key(&canonical_masking_table_key(table))
    }

    /// Whether `column` of `table` declares a mask, whoever asks.
    pub(super) fn is_masked_column(&self, table: &str, column: &str) -> bool {
        self.has_masked_tables()
            && self
                .inner
                .masked_tables
                .read()
                .get(&canonical_masking_table_key(table))
                .is_some_and(|plan| plan.function_for(column).is_some())
    }

    /// The columns of `table` that stay masked for the current caller.
    pub(super) fn masking_plan_for_caller(&self, table: &str) -> Option<TableMaskingPlan> {
        if !self.has_masked_tables() || current_caller_is_privileged() {
            return None;
        }
        let key = canonical_masking_table_key(table);
        let plan = self.inner.masked_tables.read().get(&key).cloned()?;
        self.filter_plan_for_current_caller(table, &plan)
    }

    /// The same for a table that `create` is about to make.
    pub(super) fn masking_plan_of_new_table(
        &self,
        create: &CreateTableQuery,
    ) -> Option<TableMaskingPlan> {
        if current_caller_is_privileged() {
            return None;
        }
        let columns = create
            .columns
            .iter()
            .filter_map(|column| Some((column.name.to_ascii_lowercase(), column.masking.clone()?)))
            .collect();
        let generated = create
            .columns
            .iter()
            .filter_map(|column| Some((column.name.as_str(), column.generated.as_ref()?)));
        let mut names = create.columns.iter().map(|column| &column.name);
        let own_tenant = names.any(|name| name.eq_ignore_ascii_case("tenant"));
        let plan = TableMaskingPlan::new(columns, generated, &create.collection_model, own_tenant)?;
        self.filter_plan_for_current_caller(&create.name, &plan)
    }

    fn build_caller_masking_scope(&self) -> Option<Arc<ActiveMaskingScope>> {
        if !self.has_masked_tables() || current_caller_is_privileged() {
            return None;
        }
        let snapshot: Vec<(String, Arc<TableMaskingPlan>)> = {
            let guard = self.inner.masked_tables.read();
            if guard.is_empty() {
                return None;
            }
            guard
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };
        let mut active_tables = HashMap::new();
        for (table_key, plan) in snapshot {
            if let Some(filtered) = self.filter_plan_for_current_caller(&table_key, &plan) {
                active_tables.insert(table_key, Arc::new(filtered));
            }
        }
        if active_tables.is_empty() {
            None
        } else {
            Some(Arc::new(ActiveMaskingScope {
                tables: active_tables,
                row_policies: Default::default(),
            }))
        }
    }

    fn filter_plan_for_current_caller(
        &self,
        table: &str,
        plan: &TableMaskingPlan,
    ) -> Option<TableMaskingPlan> {
        let Some((username, role)) = current_auth_identity() else {
            // Anonymous network caller (current_caller_is_privileged() was false):
            // never unmasked.
            return plan.without(|_| false);
        };
        if role.can_admin() {
            return None;
        }
        let auth_store = self.inner.auth_store.read().clone();
        let Some(auth_store) = auth_store else {
            return plan.without(|_| false);
        };
        let principal = caller_account(&username);
        plan.without(|column| auth_store.can_unmask_column(&principal, role, table, column))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Arc;

    use crate::api::RedDBOptions;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, set_anonymous_request, set_current_auth_principal,
    };
    use crate::runtime::RedDBRuntime;
    use reddb_types::Value;

    struct AuthGuard;
    impl Drop for AuthGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            set_anonymous_request(false);
        }
    }

    pub(in crate::runtime) fn as_user<F, R>(username: &str, role: Role, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = AuthGuard;
        set_anonymous_request(false);
        set_current_auth_principal(UserId::platform(username), role);
        f()
    }

    fn as_anonymous<F, R>(f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = AuthGuard;
        clear_current_auth_identity();
        set_anonymous_request(true);
        f()
    }

    pub(in crate::runtime) fn setup_auth_runtime() -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("bootstrap");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("create analyst");
        auth.create_user("writer", "writer-pw", Role::Write)
            .expect("create writer");
        runtime.set_auth_store(Arc::clone(&auth));
        (runtime, auth)
    }

    fn single_str(res: &crate::runtime::RuntimeQueryResult, col: &str) -> String {
        res.result.records[0]
            .get(col)
            .and_then(|v| match v {
                Value::Text(s) => Some(s.as_ref()),
                _ => None,
            })
            .unwrap_or("")
            .to_string()
    }

    #[test]
    fn dynamic_pii_masking_all_functions_roles_and_null_preservation() {
        let (runtime, _auth) = setup_auth_runtime();
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query(
                    "CREATE TABLE customers (\
                        id INT PRIMARY KEY, \
                        name TEXT, \
                        email TEXT MASKED WITH (FUNCTION = 'email()'), \
                        phone TEXT MASKED WITH PHONE, \
                        ssn TEXT MASKED WITH (FUNCTION = 'partial(0, \"***-**-\", 4)'), \
                        card TEXT MASKED WITH LAST(4), \
                        token TEXT MASKED WITH HASH, \
                        salary INT MASKED WITH DEFAULT, \
                        note TEXT MASKED WITH NULL, \
                        secret_code TEXT MASKED WITH REDACT\
                    )",
                )
                .expect("create masked table");
            runtime
                .execute_query(
                    "INSERT INTO customers (id, name, email, phone, ssn, card, token, salary, note, secret_code) VALUES \
                     (1, 'Alice', 'alice@example.com', '+1 (415) 555-1234', '123-45-6789', '4111-1111-1111-4242', 'tok_live_abc', 180000, 'vip', 'op-secret'), \
                     (2, 'Bob', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
                )
                .expect("insert customers");
        });

        // Admin sees unmasked raw values.
        as_user("admin", Role::Admin, || {
            let res = runtime
                .execute_query("SELECT * FROM customers WHERE id = 1")
                .expect("admin select");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(single_str(&res, "email"), "alice@example.com");
            assert_eq!(single_str(&res, "ssn"), "123-45-6789");
            assert_eq!(
                res.result.records[0].get("salary"),
                Some(&Value::Integer(180000))
            );
        });

        // Embedded local caller (no auth identity, not anonymous) sees unmasked raw values.
        clear_current_auth_identity();
        set_anonymous_request(false);
        let embedded = runtime
            .execute_query("SELECT email, ssn FROM customers WHERE id = 1")
            .expect("embedded select");
        assert_eq!(single_str(&embedded, "email"), "alice@example.com");
        assert_eq!(single_str(&embedded, "ssn"), "123-45-6789");

        // Authenticated Role::Read sees all 8 masking functions applied, with NULL preserved.
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT * FROM customers WHERE id = 1")
                .expect("analyst select");
            assert_eq!(res.result.records.len(), 1);
            let row = &res.result.records[0];
            assert_eq!(row.get("name"), Some(&Value::text("Alice")));
            assert_eq!(row.get("email"), Some(&Value::text("a***@example.com")));
            assert_eq!(row.get("phone"), Some(&Value::text("+* (***) ***-1234")));
            assert_eq!(row.get("ssn"), Some(&Value::text("***-**-6789")));
            assert_eq!(row.get("card"), Some(&Value::text("***************4242")));
            let hashed: &str = match row.get("token") {
                Some(Value::Text(s)) => s.as_ref(),
                other => panic!("expected masked hash text, got {other:?}"),
            };
            assert!(
                hashed.starts_with("sha256:"),
                "unexpected hash value: {hashed}"
            );
            assert_ne!(hashed, "tok_live_abc");
            assert_eq!(row.get("salary"), Some(&Value::Integer(0)));
            assert_eq!(row.get("note"), Some(&Value::Null));
            assert_eq!(row.get("secret_code"), Some(&Value::text("REDACTED")));

            // NULL values remain NULL (never replaced by a non-null mask).
            let null_row = runtime
                .execute_query(
                    "SELECT email, phone, ssn, salary, secret_code FROM customers WHERE id = 2",
                )
                .expect("analyst null row");
            assert_eq!(null_row.result.records.len(), 1);
            for col in ["email", "phone", "ssn", "salary", "secret_code"] {
                assert_eq!(
                    null_row.result.records[0].get(col),
                    Some(&Value::Null),
                    "NULL must be preserved for {col}"
                );
            }
        });

        // Anonymous network caller also sees masked values.
        as_anonymous(|| {
            let res = runtime
                .execute_query("SELECT email, ssn FROM customers WHERE id = 1")
                .expect("anonymous select");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });
    }

    #[test]
    fn dynamic_pii_masking_grant_revoke_unmask_table_and_column_scoping() {
        let (runtime, auth) = setup_auth_runtime();
        // Exercise GRANT/REVOKE UNMASK under strict PolicyOnly mode as well, ensuring
        // REVOKE UNMASK never strips a companion `GRANT ALL` synthetic IAM policy.
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query(
                    "CREATE TABLE users (\
                        id INT PRIMARY KEY, \
                        email TEXT MASKED WITH EMAIL, \
                        ssn TEXT MASKED WITH PARTIAL(0, '***-**-', 4)\
                    )",
                )
                .expect("create users");
            runtime
                .execute_query(
                    "INSERT INTO users (id, email, ssn) VALUES (1, 'alice@example.com', '123-45-6789')",
                )
                .expect("insert user");
            // GRANT ALL must NOT imply UNMASK!
            runtime
                .execute_query("GRANT ALL ON TABLE users TO analyst")
                .expect("grant all");
        });

        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after grant all");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });

        // Column-level GRANT UNMASK (email) unmasks ONLY email, leaving ssn masked.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("GRANT UNMASK (email) ON TABLE users TO analyst")
                .expect("grant unmask email");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after column unmask");
            assert_eq!(single_str(&res, "email"), "alice@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });

        // Column-level REVOKE UNMASK (email) re-masks email immediately.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("REVOKE UNMASK (email) ON TABLE users FROM analyst")
                .expect("revoke unmask email");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after revoke column unmask");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });

        // Table-level GRANT UNMASK unmasks every masked column on the table.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("GRANT UNMASK ON TABLE users TO analyst")
                .expect("grant table unmask");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after table unmask");
            assert_eq!(single_str(&res, "email"), "alice@example.com");
            assert_eq!(single_str(&res, "ssn"), "123-45-6789");
        });

        // Table-level REVOKE UNMASK re-masks all columns while keeping GRANT ALL SELECT intact.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("REVOKE UNMASK ON TABLE users FROM analyst")
                .expect("revoke table unmask");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after revoke table unmask");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });
    }

    #[test]
    fn dynamic_pii_masking_anti_leak_where_index_expr_group_join_cte_cache_and_dml() {
        let (runtime, _auth) = setup_auth_runtime();
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("SET CONFIG runtime.result_cache.enabled = true")
                .expect("enable result cache");
            runtime
                .execute_query(
                    "CREATE TABLE accounts (\
                        id INT PRIMARY KEY, \
                        name TEXT, \
                        email TEXT MASKED WITH EMAIL, \
                        ssn TEXT MASKED WITH PARTIAL(0, '***-**-', 4)\
                    )",
                )
                .expect("create accounts");
            runtime
                .execute_query("CREATE INDEX idx_accounts_email ON accounts (email)")
                .expect("create email index");
            runtime
                .execute_query("CREATE INDEX idx_accounts_ssn ON accounts (ssn)")
                .expect("create ssn index");
            runtime
                .execute_query(
                    "CREATE TABLE orders (id INT PRIMARY KEY, account_id INT, total INT)",
                )
                .expect("create orders");
            runtime
                .execute_query(
                    "INSERT INTO accounts (id, name, email, ssn) VALUES \
                     (1, 'Alice', 'alice@example.com', '123-45-6789'), \
                     (2, 'Aaron', 'aaron@example.com', '987-65-6789')",
                )
                .expect("insert accounts");
            runtime
                .execute_query("INSERT INTO orders (id, account_id, total) VALUES (10, 1, 500)")
                .expect("insert order");
        });

        // Prime result cache as Admin first — analyst MUST NOT receive cached raw rows.
        as_user("admin", Role::Admin, || {
            let res = runtime
                .execute_query("SELECT id, email, ssn FROM accounts WHERE id = 1")
                .expect("admin prime");
            assert_eq!(single_str(&res, "email"), "alice@example.com");
        });

        as_user("analyst", Role::Read, || {
            // 1. Result cache isolation + PK index still works.
            let res = runtime
                .execute_query("SELECT id, email, ssn FROM accounts WHERE id = 1")
                .expect("analyst same query");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");

            // 2. Alias & expression cannot bypass masking.
            let expr = runtime
                .execute_query(
                    "SELECT email AS contact, UPPER(email) AS up_email FROM accounts WHERE id = 1",
                )
                .expect("analyst expr");
            assert_eq!(single_str(&expr, "contact"), "a***@example.com");
            assert_eq!(single_str(&expr, "up_email"), "A***@EXAMPLE.COM");

            // 3. Anti-oracle WHERE on indexed masked column: raw value returns 0 rows!
            let raw_probe = runtime
                .execute_query("SELECT id FROM accounts WHERE ssn = '123-45-6789'")
                .expect("raw ssn probe");
            assert_eq!(raw_probe.result.records.len(), 0);
            let raw_email_probe = runtime
                .execute_query("SELECT id FROM accounts WHERE email = 'alice@example.com'")
                .expect("raw email probe");
            assert_eq!(raw_email_probe.result.records.len(), 0);
            let raw_count_probe = runtime
                .execute_query("SELECT COUNT(*) AS cnt FROM accounts WHERE ssn = '123-45-6789'")
                .expect("raw count probe");
            assert_eq!(
                raw_count_probe.result.records[0].get("cnt"),
                Some(&Value::Integer(0))
            );

            // Filtering by the masked value matches both rows sharing the masked representation.
            let masked_probe = runtime
                .execute_query("SELECT id FROM accounts WHERE ssn = '***-**-6789'")
                .expect("masked ssn probe");
            assert_eq!(masked_probe.result.records.len(), 2);

            // 4. GROUP BY on masked column merges rows into masked buckets (no raw leakage).
            let grouped = runtime
                .execute_query("SELECT email, COUNT(*) AS cnt FROM accounts GROUP BY email")
                .expect("group by masked email");
            assert_eq!(grouped.result.records.len(), 1);
            assert_eq!(single_str(&grouped, "email"), "a***@example.com");
            assert_eq!(
                grouped.result.records[0].get("cnt"),
                Some(&Value::Integer(2))
            );

            // 5. JOIN masks columns from the masked table (both qualified and aliased).
            let joined = runtime
                .execute_query(
                    "SELECT o.id, a.email AS email, a.ssn AS ssn FROM orders o JOIN accounts a ON o.account_id = a.id",
                )
                .expect("join masked table");
            assert_eq!(joined.result.records.len(), 1);
            assert_eq!(single_str(&joined, "email"), "a***@example.com");
            assert_eq!(single_str(&joined, "ssn"), "***-**-6789");

            // 6. CTE masks columns inside the CTE query.
            let cte = runtime
                .execute_query(
                    "WITH c AS (SELECT id, email, ssn FROM accounts WHERE id = 1) SELECT email, ssn FROM c",
                )
                .expect("cte masked table");
            assert_eq!(cte.result.records.len(), 1);
            assert_eq!(single_str(&cte, "email"), "a***@example.com");
            assert_eq!(single_str(&cte, "ssn"), "***-**-6789");
        });

        // 7. Non-admin UPDATE preserves raw PII in storage AND masks RETURNING *.
        as_user("writer", Role::Write, || {
            let updated = runtime
                .execute_query(
                    "UPDATE accounts SET name = 'Alicia' WHERE id = 1 RETURNING name, email, ssn",
                )
                .expect("writer update returning");
            assert_eq!(updated.result.records.len(), 1);
            assert_eq!(single_str(&updated, "name"), "Alicia");
            assert_eq!(single_str(&updated, "email"), "a***@example.com");
            assert_eq!(single_str(&updated, "ssn"), "***-**-6789");
        });
        // Verify raw PII in storage was NOT overwritten with masked strings!
        as_user("admin", Role::Admin, || {
            let check = runtime
                .execute_query("SELECT name, email, ssn FROM accounts WHERE id = 1")
                .expect("admin verify raw after update");
            assert_eq!(single_str(&check, "name"), "Alicia");
            assert_eq!(single_str(&check, "email"), "alice@example.com");
            assert_eq!(single_str(&check, "ssn"), "123-45-6789");
        });
    }

    #[test]
    fn dynamic_pii_masking_alter_table_and_persistent_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("masking_persist.rdb");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("bootstrap");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("create analyst");

        {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("open");
            runtime.set_auth_store(Arc::clone(&auth));
            as_user("admin", Role::Admin, || {
                runtime
                    .execute_query(
                        "CREATE TABLE profiles (id INT PRIMARY KEY, email TEXT, phone TEXT)",
                    )
                    .expect("create profiles");
                runtime
                    .execute_query(
                        "INSERT INTO profiles (id, email, phone) VALUES (1, 'bob@acme.io', '555-867-5309')",
                    )
                    .expect("insert profile");
                runtime
                    .execute_query(
                        "ALTER TABLE profiles \
                         ALTER COLUMN email ADD MASKED WITH (FUNCTION = 'email()'), \
                         ALTER COLUMN phone SET MASKED WITH LAST(4)",
                    )
                    .expect("alter add masking");
                runtime
                    .execute_query("ALTER TABLE profiles ADD COLUMN backup TEXT MASKED WITH REDACT")
                    .expect("alter add masked column");
                runtime
                    .execute_query("UPDATE profiles SET backup = 'top-secret' WHERE id = 1")
                    .expect("set backup");
            });

            as_user("analyst", Role::Read, || {
                let res = runtime
                    .execute_query("SELECT email, phone, backup FROM profiles WHERE id = 1")
                    .expect("analyst before reopen");
                assert_eq!(single_str(&res, "email"), "b***@acme.io");
                assert_eq!(single_str(&res, "phone"), "********5309");
                assert_eq!(single_str(&res, "backup"), "REDACTED");
            });
        }

        // Full close & reopen: masking rules MUST rehydrate automatically from persisted contracts.
        {
            let reopened =
                RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("reopen");
            reopened.set_auth_store(Arc::clone(&auth));
            assert!(reopened.has_masked_tables());

            as_user("analyst", Role::Read, || {
                let res = reopened
                    .execute_query("SELECT email, phone, backup FROM profiles WHERE id = 1")
                    .expect("analyst after reopen");
                assert_eq!(single_str(&res, "email"), "b***@acme.io");
                assert_eq!(single_str(&res, "phone"), "********5309");
                assert_eq!(single_str(&res, "backup"), "REDACTED");
            });

            // DROP MASKED removes masking immediately and survives DROP TABLE cleanly.
            as_user("admin", Role::Admin, || {
                reopened
                    .execute_query("ALTER TABLE profiles ALTER COLUMN email DROP MASKED")
                    .expect("drop masking on email");
            });
            as_user("analyst", Role::Read, || {
                let res = reopened
                    .execute_query("SELECT email, phone FROM profiles WHERE id = 1")
                    .expect("analyst after drop mask");
                assert_eq!(single_str(&res, "email"), "bob@acme.io");
                assert_eq!(single_str(&res, "phone"), "********5309");
            });

            as_user("admin", Role::Admin, || {
                reopened
                    .execute_query("DROP TABLE profiles")
                    .expect("drop table");
            });
            assert!(!reopened.has_masked_tables());
        }
    }

    // ── fields inside a document ────────────────────────────────────

    pub(in crate::runtime) const RAW: &str = "alice@example.com";
    pub(in crate::runtime) const MASKED: &str = "a***@example.com";

    /// Every value of a result as text, with document bodies decoded.
    pub(in crate::runtime) fn seen(res: &crate::runtime::RuntimeQueryResult) -> String {
        let mut out = String::new();
        for record in &res.result.records {
            for (name, value) in record.iter_fields() {
                out.push_str(&format!("{name}={} ", value.to_json().to_string_compact()));
                if let Value::Json(bytes) = value {
                    out.push_str(&String::from_utf8_lossy(bytes));
                    if let Some(body) = crate::document_body::decode_container_to_json(bytes) {
                        out.push_str(&body.to_string_compact());
                    }
                    out.push(' ');
                }
            }
        }
        out
    }

    /// Documents 1 and 2 in `docs`, with a masked `email`, in one of the two
    /// formats a body can have, and a table to join them to.
    pub(in crate::runtime) fn setup_documents(runtime: &RedDBRuntime, binary: bool) {
        as_user("admin", Role::Admin, || {
            for statement in [
                &format!("SET CONFIG storage.binary_document_body = {binary}"),
                "CREATE DOCUMENT docs",
                "ALTER TABLE docs ADD COLUMN email TEXT MASKED WITH EMAIL",
                "ALTER TABLE docs ADD COLUMN card TEXT MASKED WITH NULL",
                "INSERT INTO docs DOCUMENT VALUES ({\"email\":\"alice@example.com\",\"n\":1,\"note\":\"x\",\"card\":\"4111\",\"contact\":{\"city\":\"Rio\"}})",
                "INSERT INTO docs DOCUMENT VALUES ({\"email\":\"alice@example.com\",\"n\":2,\"note\":\"y\",\"card\":\"4222\",\"contact\":{\"city\":\"SP\"}})",
                "CREATE INDEX idx_docs_email ON docs (email)",
                "CREATE INDEX idx_docs_n ON docs (n)",
                "CREATE TABLE side (n INT PRIMARY KEY, tag TEXT)",
                "INSERT INTO side (n, tag) VALUES (1, 'one'), (2, 'two')",
                "CREATE VIEW docs_view AS SELECT * FROM docs",
            ] {
                runtime
                    .execute_query(statement)
                    .unwrap_or_else(|error| panic!("{statement}: {error}"));
            }
            let stored = runtime.execute_query("SELECT * FROM docs").expect("stored");
            assert_eq!(stored.result.records.len(), 2);
            let body = stored.result.records[0].get("body");
            if let Some(Value::Json(bytes)) = body {
                assert!(
                    seen(&stored).contains(RAW),
                    "{binary}: {} bytes",
                    bytes.len()
                );
            }
        });
    }

    /// The ids and the raw bodies in storage, whoever asks.
    fn stored_bodies(runtime: &RedDBRuntime) -> Vec<(crate::storage::EntityId, String)> {
        let mut rows = Vec::new();
        // After a restart the rows are on disk only.
        runtime
            .db()
            .store()
            .get_collection("docs")
            .expect("docs")
            .rows(crate::storage::Versions::Latest)
            .each(|entity| {
                let row = entity.data.as_row().expect("row");
                let Some(Value::Json(bytes)) = row.get_field("body") else {
                    panic!("no body in {row:?}");
                };
                let body = crate::document_body::decode_container_to_json(bytes)
                    .unwrap_or_else(|| crate::json::from_slice(bytes).expect("body"));
                rows.push((entity.id, body.to_string_compact()));
                true
            })
            .expect("scan");
        rows.sort_by_key(|(id, _)| id.raw());
        rows
    }

    #[test]
    fn no_statement_shows_a_masked_field_of_a_document() {
        for binary in [true, false] {
            let (runtime, _auth) = setup_auth_runtime();
            setup_documents(&runtime, binary);
            let reads = [
                "SELECT * FROM docs",
                "SELECT * FROM docs WHERE n = 1",
                "SELECT * FROM docs ORDER BY n DESC LIMIT 1",
                "SELECT body FROM docs",
                "SELECT body FROM docs WHERE n = 1",
                "SELECT body.email FROM docs",
                "SELECT body.email AS b, body.card AS c FROM docs WHERE n = 1",
                "SELECT JSON_EXTRACT(body, '$.email') AS b FROM docs",
                "SELECT email, card FROM docs",
                "SELECT email, card FROM docs WHERE n = 1",
                "SELECT email AS contact FROM docs WHERE n = 1",
                "SELECT email FROM docs ORDER BY n",
                "SELECT email FROM docs ORDER BY email",
                "SELECT DISTINCT email FROM docs",
                "SELECT UPPER(email) AS u FROM docs",
                "SELECT MIN(email) AS lo, MAX(email) AS hi FROM docs",
                "SELECT MIN(email) AS lo FROM docs WHERE n = 1",
                "SELECT email, COUNT(*) AS c FROM docs GROUP BY email",
                "SELECT body.email, COUNT(*) AS c FROM docs GROUP BY body.email",
                "SELECT (SELECT email FROM docs WHERE n = 1) AS s FROM side WHERE n = 1",
                "WITH c AS (SELECT * FROM docs WHERE n = 1) SELECT * FROM c",
                "SELECT email FROM docs WHERE n = 1 UNION SELECT tag FROM side",
                "SELECT * FROM side s JOIN docs d ON s.n = d.n",
                "SELECT d.email, d.body FROM side s JOIN docs d ON s.n = d.n",
                "SELECT * FROM docs_view",
                "SELECT email, body FROM docs_view WHERE n = 1",
                "SELECT * FROM any",
                "SELECT * FROM any WHERE n = 1",
            ];
            let mut shown = 0;
            for read in reads {
                let raw = as_user("admin", Role::Admin, || runtime.execute_query(read));
                let raw = seen(&raw.unwrap_or_else(|error| panic!("{read}: {error}")));
                shown += usize::from(raw.to_lowercase().contains(RAW));
                let check = |who: &str, result: crate::RedDBResult<_>| {
                    let text =
                        seen(&result.unwrap_or_else(|error| panic!("{who} {read}: {error}")));
                    let lower = text.to_lowercase();
                    assert!(!lower.contains(RAW), "{binary} {who} {read}: {text}");
                    assert!(!text.contains("4111"), "{binary} {who} {read}: {text}");
                    // Some reads show an administrator nothing in a plain document.
                    assert!(
                        lower.contains(MASKED) || !raw.to_lowercase().contains(RAW),
                        "{binary} {who} {read}: the masked form replaces the value: {text}"
                    );
                };
                check(
                    "analyst",
                    as_user("analyst", Role::Read, || runtime.execute_query(read)),
                );
            }
            // The control: these reads do show the value to an administrator.
            let expected = if binary { reads.len() } else { 7 };
            assert!(
                shown >= expected,
                "{binary}: only {shown} reads show anything"
            );
            let city = as_user("analyst", Role::Read, || {
                runtime.execute_query("SELECT body FROM docs WHERE n = 1")
            });
            let city = seen(&city.expect("other fields"));
            if binary {
                assert!(city.contains("Rio"), "{city}");
            }
            let anonymous = as_anonymous(|| runtime.execute_query("SELECT * FROM docs"));
            if let Ok(rows) = anonymous {
                assert!(!seen(&rows).contains(RAW));
            }
        }
    }

    /// `WHERE rid = <id>` answers from a shortcut of its own.
    #[test]
    fn a_row_read_by_its_id_shows_the_masked_form() {
        for binary in [true, false] {
            let (runtime, _auth) = setup_auth_runtime();
            setup_documents(&runtime, binary);
            as_user("admin", Role::Admin, || {
                for statement in [
                    "CREATE TABLE people (n INT PRIMARY KEY, email TEXT MASKED WITH EMAIL)",
                    "INSERT INTO people (n, email) VALUES (1, 'alice@example.com')",
                ] {
                    runtime.execute_query(statement).expect(statement);
                }
            });
            for (table, field) in [("people", "email"), ("docs", "body")] {
                let id = runtime.scan_collection(table, None, 1).expect("scan").items[0]
                    .logical_id()
                    .raw();
                for read in [
                    format!("SELECT * FROM {table} WHERE rid = {id}"),
                    format!("SELECT {field} FROM {table} WHERE rid = {id}"),
                    format!("SELECT {field} FROM {table} WHERE entity_id = {id}"),
                    format!("SELECT * FROM {table} t WHERE t.rid = '{id}' LIMIT 1"),
                ] {
                    let run = |who: &str, role| {
                        let result = as_user(who, role, || runtime.execute_query(&read))
                            .unwrap_or_else(|error| panic!("{who} {read}: {error}"));
                        assert_eq!(result.result.records.len(), 1, "{who} {read}");
                        let json = result.result.pre_serialized_json.clone();
                        seen(&result) + &json.unwrap_or_default()
                    };
                    let stored = run("admin", Role::Admin);
                    assert!(stored.contains(RAW), "{binary} {read}: {stored}");
                    let text = run("analyst", Role::Read);
                    assert!(!text.contains(RAW), "{binary} {read}: {text}");
                    assert!(text.contains(MASKED), "{binary} {read}: {text}");
                }
            }
        }
    }

    /// Differences and conflicts hold rows as they are stored, so they are
    /// refused to a caller who sees a column masked. Merging still works.
    #[test]
    fn past_states_do_not_show_a_masked_column() {
        let (runtime, _auth) = setup_auth_runtime();
        crate::runtime::execution_context::set_current_connection_id(8586);
        let admin = |statement: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(statement))
                .unwrap_or_else(|error| panic!("{statement}: {error}"))
        };
        for statement in [
            "CREATE TABLE people (id INT PRIMARY KEY, note TEXT, email TEXT MASKED WITH EMAIL)",
            "ALTER TABLE people SET VERSIONED = true",
            "INSERT INTO people (id, note, email) VALUES (1, 'a', 'alice@example.com')",
            "CHECKPOINT 'first'",
            "CREATE TAG 'one'",
            "CREATE BRANCH 'side'",
            "CHECKOUT side",
            "UPDATE people SET note = 'b' WHERE id = 1",
            "CHECKPOINT 'second'",
            "CHECKOUT main",
            "UPDATE people SET note = 'c' WHERE id = 1",
            "CHECKPOINT 'third'",
        ] {
            admin(statement);
        }
        // Without a tenant only an administrator reads the merge.
        let member = |who: &str, sql: &str| {
            crate::runtime::impl_core::set_current_tenant("a".to_string());
            let result = as_user(who, Role::Write, || runtime.execute_query(sql));
            crate::runtime::impl_core::clear_current_tenant();
            result
        };
        let check = |read: &str| {
            assert!(seen(&admin(read)).contains(RAW), "{read}");
            let refused = |who: &str| {
                let error = member(who, read).expect_err(read).to_string();
                assert!(error.contains("masked"), "{read}: {error}");
                assert!(!error.contains(RAW), "{read}: {error}");
            };
            refused("writer");
            admin("GRANT UNMASK ON TABLE people TO writer");
            let result = member("writer", read);
            assert!(seen(&result.expect(read)).contains(RAW), "{read}");
            admin("REVOKE UNMASK ON TABLE people FROM writer");
            refused("writer");
        };
        check("SELECT * FROM red.diff('one', 'side')");

        as_user("writer", Role::Write, || {
            runtime.execute_query("MERGE side")
        })
        .expect("a merge shows no values");
        member("writer", "SELECT * FROM red.status").expect("the number of conflicts");
        check("SELECT * FROM red.conflicts");
        crate::runtime::execution_context::clear_current_connection_id();
    }

    /// `rtenant` and `tenant` repeat the tenant field of a row, so its mask
    /// applies to them, and a condition on them does not test the real value.
    #[test]
    fn the_tenant_of_a_row_shows_the_mask_of_its_field() {
        let (runtime, _auth) = setup_auth_runtime();
        let run = |who: &str, role, sql: &str| as_user(who, role, || runtime.execute_query(sql));
        for sql in [
            "CREATE TABLE shop (n INT, note TEXT, tenant_id TEXT MASKED WITH REDACT)",
            "INSERT INTO shop (n, note, tenant_id) VALUES (1, 'a', 'HIDDEN-1'), (2, 'b', 'HIDDEN-2')",
            "CREATE TABLE lone (n INT, note TEXT, tenant TEXT MASKED WITH REDACT)",
            "INSERT INTO lone (n, note, tenant) VALUES (1, 'a', 'HIDDEN-1')",
            "CREATE TABLE pair (n INT, note TEXT, tenant_id TEXT MASKED WITH REDACT, tenant TEXT)",
            "INSERT INTO pair (n, note, tenant_id, tenant) VALUES (1, 'a', 'HIDDEN-1', 'open')",
            "CREATE TABLE side (n INT, tag TEXT)",
            "INSERT INTO side (n, tag) VALUES (1, 't')",
            "CREATE DOCUMENT papers",
            "ALTER TABLE papers ADD COLUMN tenant_id TEXT MASKED WITH REDACT",
            "INSERT INTO papers DOCUMENT VALUES ({n:1, note:'a', tenant_id:'HIDDEN-1'})",
        ] {
            run("admin", Role::Admin, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let shown = |who: &str, role, sql: &str| {
            let result = run(who, role, sql).unwrap_or_else(|error| panic!("{who} {sql}: {error}"));
            let json = result.result.pre_serialized_json.clone();
            seen(&result) + &json.unwrap_or_default()
        };
        let mut wrong = Vec::new();
        for table in ["shop", "lone", "pair", "papers"] {
            for sql in [
                format!("SELECT * FROM {table}"),
                format!("SELECT note FROM {table}"),
                format!("SELECT note FROM {table} LIMIT 1"),
                format!("SELECT note FROM {table} WHERE n = 1"),
                format!("SELECT note FROM {table} ORDER BY n LIMIT 1"),
                format!("SELECT rtenant FROM {table}"),
                format!("SELECT rtenant AS x FROM {table} WHERE n > 0"),
                format!("SELECT UPPER(rtenant) AS x FROM {table}"),
                format!("SELECT rtenant, COUNT(*) AS c FROM {table} GROUP BY rtenant"),
                format!("SELECT MAX(rtenant) AS x FROM {table}"),
                format!("SELECT t.rtenant FROM side s JOIN {table} t ON t.n = s.n"),
                format!("SELECT * FROM side s JOIN {table} t ON t.n = s.n"),
                format!("WITH c AS (SELECT note FROM {table}) SELECT * FROM c"),
                format!("UPDATE {table} SET note = 'a' WHERE n = 1 RETURNING *"),
            ] {
                let text = shown("writer", Role::Write, &sql);
                if text.contains("HIDDEN-") {
                    wrong.push(format!("{sql}: {text}"));
                }
            }
            // With a filter on its fields, a document shows no tenant at all.
            if table != "papers" {
                let sql = format!("SELECT rtenant FROM {table} WHERE n = 1");
                let text = shown("admin", Role::Admin, &sql);
                assert!(text.contains("HIDDEN-1"), "{sql}: {text}");
            }
            for column in ["rtenant", "tenant"] {
                if (table, column) == ("pair", "tenant") {
                    continue;
                }
                let sql = format!("SELECT n FROM {table} WHERE {column} = 'HIDDEN-1'");
                let found = run("writer", Role::Write, &sql).expect(&sql);
                if !found.result.records.is_empty() {
                    wrong.push(format!("{sql} confirms the value"));
                }
                for sql in [
                    format!("UPDATE {table} SET note = 'x' WHERE {column} = 'HIDDEN-1'"),
                    format!("DELETE FROM {table} WHERE {column} = 'HIDDEN-1'"),
                ] {
                    if run("writer", Role::Write, &sql).is_ok() {
                        wrong.push(format!("{sql} was accepted"));
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{}",
            wrong.join(
                "
"
            )
        );
        // A column of its own named `tenant` stays usable.
        let sql = "SELECT tenant FROM pair WHERE tenant = 'open'";
        assert!(shown("writer", Role::Write, sql).contains("open"));
        let sql = "UPDATE pair SET note = 'a' WHERE n = 1 RETURNING *";
        let text = shown("writer", Role::Write, sql);
        assert!(text.contains("open"), "{sql}: {text}");
        run(
            "writer",
            Role::Write,
            "UPDATE pair SET note = 'x' WHERE tenant = 'open'",
        )
        .expect("a column without a mask");
        // The right to see the field covers its copy.
        run("admin", Role::Admin, "GRANT UNMASK ON TABLE shop TO writer").expect("grant");
        let text = shown("writer", Role::Write, "SELECT rtenant FROM shop");
        assert!(text.contains("HIDDEN-1"), "{text}");
    }

    #[test]
    fn a_filter_does_not_confirm_a_masked_field_of_a_document() {
        for binary in [true, false] {
            let (runtime, _auth) = setup_auth_runtime();
            setup_documents(&runtime, binary);
            let count = |user: &str, role: Role, filter: &str| {
                let rows = as_user(user, role, || {
                    runtime.execute_query(&format!("SELECT n FROM docs WHERE {filter}"))
                });
                let total = as_user(user, role, || {
                    runtime.execute_query(&format!("SELECT COUNT(*) AS c FROM docs WHERE {filter}"))
                });
                let rows = rows.unwrap_or_else(|error| panic!("{filter}: {error}"));
                let total = total.unwrap_or_else(|error| panic!("{filter}: {error}"));
                let rows = rows.result.records.len();
                // In plain documents an index finds rows that COUNT does not.
                if binary || user != "admin" {
                    assert_eq!(
                        total.result.records[0].get("c"),
                        Some(&Value::Integer(rows as i64)),
                        "{binary} {user} {filter}"
                    );
                }
                rows
            };
            for filter in [
                "email = 'VALUE'",
                "email LIKE 'alice%'",
                "email IN ('VALUE', 'x')",
                "email > 'alice' AND email < 'alicf'",
                "body.email = 'VALUE'",
                "body.email LIKE 'alice%'",
                "JSON_EXTRACT(body, '$.email') = '\"VALUE\"'",
                "n = 1 AND body.email = 'VALUE'",
                "body.card = '4111'",
            ] {
                let guess = filter.replace("VALUE", RAW);
                let found = count("admin", Role::Admin, &guess);
                if binary || (filter.contains("body") && !filter.starts_with("n ")) {
                    assert!(
                        found > 0,
                        "{binary} {filter}: the control finds the document"
                    );
                }
                assert_eq!(count("analyst", Role::Read, &guess), 0, "{binary} {filter}");
            }
            assert_eq!(
                count("analyst", Role::Read, &format!("body.email = '{MASKED}'")),
                2
            );
        }
    }

    /// Reads and replies outside SQL, and what a write by a user who only sees
    /// masked values leaves in storage.
    #[test]
    fn a_write_keeps_the_value_the_writer_cannot_see() {
        use crate::application::ports::RuntimeEntityPort;
        for binary in [true, false] {
            let dir = tempfile::tempdir().expect("directory");
            let path = dir.path().join("masked_fields.rdb");
            let auth = {
                let (_, auth) = setup_auth_runtime();
                auth
            };
            let open = || {
                let runtime =
                    RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
                runtime.set_auth_store(Arc::clone(&auth));
                runtime
            };
            let runtime = open();
            setup_documents(&runtime, binary);
            let entity_text = |entity: &crate::storage::UnifiedEntity| {
                crate::entity_json(entity).to_string_compact()
            };
            let ids: Vec<_> = stored_bodies(&runtime)
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            as_user("writer", Role::Write, || {
                let page = runtime.scan_collection("docs", None, 10).expect("scan");
                for item in &page.items {
                    let text = entity_text(item);
                    assert!(!text.contains(RAW) && text.contains(MASKED), "{text}");
                }
                let one = runtime.get_collection_entity("docs", ids[0]).expect("get");
                let text = entity_text(&one.expect("document"));
                assert!(!text.contains(RAW) && text.contains(MASKED), "{text}");

                let patched = runtime
                    .patch_entity(crate::application::PatchEntityInput {
                        collection: "docs".to_string(),
                        id: ids[0],
                        payload: crate::json!({"fields": crate::json!({"note": "patched"})}),
                        operations: Vec::new(),
                    })
                    .expect("patch");
                let text = entity_text(patched.entity.as_ref().expect("reply"));
                assert!(!text.contains(RAW) && !text.contains("4111"), "{text}");
                assert!(text.contains(MASKED) && text.contains("patched"), "{text}");

                for statement in [
                    "UPDATE docs SET note = 'updated' WHERE n = 2 RETURNING *",
                    "UPDATE docs SET note = 'updated' WHERE n = 2 RETURNING body",
                    "UPDATE docs SET note = 'updated' WHERE n = 2",
                ] {
                    let result = runtime.execute_query(statement).expect(statement);
                    let text = seen(&result);
                    assert!(
                        !text.contains(RAW) && !text.contains("4222"),
                        "{statement}: {text}"
                    );
                }
            });
            let check = |runtime: &RedDBRuntime| {
                let bodies: Vec<_> = stored_bodies(runtime).into_iter().map(|(_, b)| b).collect();
                // The replaced versions of the rows count too.
                assert!(bodies.len() >= 2, "{bodies:?}");
                for body in &bodies {
                    assert!(
                        body.contains(RAW) && !body.contains("***"),
                        "{binary}: {body}"
                    );
                    assert!(
                        body.contains("4111") || body.contains("4222"),
                        "{binary}: {body}"
                    );
                }
            };
            check(&runtime);
            as_user("writer", Role::Write, || {
                let gone = runtime
                    .execute_query("DELETE FROM docs WHERE rid = 999999 RETURNING *")
                    .expect("delete");
                assert_eq!(gone.result.records.len(), 0);
            });
            runtime.checkpoint().expect("checkpoint");
            drop(runtime);

            let runtime = open();
            check(&runtime);
            let rows = as_user("writer", Role::Write, || {
                runtime
                    .execute_query("SELECT * FROM docs")
                    .expect("after a restart")
            });
            let text = seen(&rows);
            assert!(
                !text.contains(RAW) && text.contains(MASKED),
                "{binary}: {text}"
            );
            as_user("admin", Role::Admin, || {
                runtime
                    .execute_query("GRANT UNMASK ON docs TO writer")
                    .expect("grant");
            });
            let rows = as_user("writer", Role::Write, || {
                runtime
                    .execute_query("SELECT * FROM docs")
                    .expect("with UNMASK")
            });
            assert!(
                seen(&rows).contains(RAW),
                "{binary}: UNMASK shows the value"
            );
        }
    }

    /// What cannot be masked is not shown, and a table keeps its own `body`.
    #[test]
    fn a_body_that_cannot_be_masked_becomes_null() {
        let plan = |documents| super::TableMaskingPlan {
            columns: vec![("email".to_string(), super::ColumnMaskingFunction::Email)],
            documents,
            series: false,
            graph: false,
            own_tenant: false,
            generated: [].into(),
        };
        let text = r#"{"Email":"alice@example.com","n":1}"#;
        let json = crate::json::from_str(text).expect("json");
        let binary = crate::document_body::serialize_document_body(&json, true).expect("binary");
        let mut damaged = binary.clone();
        damaged.truncate(12);
        let masked = |documents: bool, value: Value| {
            let mut value = value;
            plan(documents).mask_body(&mut value);
            value
        };
        for documents in [true, false] {
            let Value::Json(bytes) = masked(documents, Value::Json(binary.clone())) else {
                panic!("a binary body stays a body");
            };
            assert!(crate::document_body::is_binary_container(&bytes));
            let body = crate::document_body::decode_container_to_json(&bytes).expect("decode");
            assert_eq!(
                body.to_string_compact(),
                r#"{"Email":"a***@example.com","n":1}"#
            );
            assert_eq!(masked(documents, Value::Json(damaged.clone())), Value::Null);
        }
        for value in [Value::Json(text.as_bytes().to_vec()), Value::text(text)] {
            let Value::Json(bytes) = masked(true, value.clone()) else {
                panic!("a plain body stays a body");
            };
            assert_eq!(
                String::from_utf8(bytes).expect("text"),
                r#"{"Email":"a***@example.com","n":1}"#
            );
            assert_eq!(masked(false, value.clone()), value, "a column of a table");
        }
        assert_eq!(
            masked(true, Value::Json(b"{\"email\":".to_vec())),
            Value::Null
        );
        for value in [
            Value::Json(b"[1]".to_vec()),
            Value::text("note"),
            Value::Integer(1),
        ] {
            assert_eq!(masked(true, value.clone()), value);
        }
        let untouched = Value::Json(br#"{"n": 1}"#.to_vec());
        assert_eq!(masked(true, untouched.clone()), untouched, "same bytes");
        assert!(plan(true).covers("body.email") && plan(false).covers("email.x"));
        assert!(plan(true).covers("body") && plan(true).covers("BODY.email.x"));
        assert!(!plan(true).covers("body.note") && !plan(true).covers("body.note.email"));
        assert!(!plan(false).covers("body.email") && !plan(true).covers("note"));
    }
}

#[cfg(test)]
#[path = "masking_graph_tests.rs"]
mod graph_tests;

#[cfg(test)]
#[path = "masking_policy_tests.rs"]
mod policy_tests;

#[cfg(test)]
#[path = "subquery_rights_tests.rs"]
mod subquery_rights_tests;
