//! Which column of a collection do the caller's policies deny? One answer for
//! every reader, and above all for the readers that hand out whole rows or
//! documents, where nobody names the column.
//!
//! A denial can be written as `column:docs.email`, `column:docs.body.email`
//! or `column:*.email`. All three mean the field `email` of `docs`.
//!
//! A read that would return a denied column is refused. It is not returned
//! with the column left out: the caller would take the rest for the whole row.

use super::super::*;
use super::policy_columns::{
    column_access_request_for_table_select, column_access_request_for_table_update,
    runtime_iam_context,
};
use crate::auth::column_policy_gate::ColumnPolicyGate;
use crate::auth::policies::{
    ActionPattern, Decision, Effect, EvalContext, Policy, ResourcePattern, Statement,
};
use crate::catalog::CollectionModel;
use reddb_engine::query::runtime::field_resolution::parse_runtime_document_path;
use reddb_types::types::DataType;

/// Starts every refusal, so that a transport may show the message.
pub(crate) const DENIED_COLUMN: &str = "permission denied: a policy denies you ";

/// Prefixes that a statement can put before a field of any collection.
const CONTAINERS: [&str; 2] = ["body", "properties"];

/// The fields that the server reads a row's `rtenant` from. A row without a
/// field `tenant` shows it under that name too.
const TENANT_FIELDS: [&str; 2] = ["tenant_id", "tenant"];

/// What the policies of the current caller deny inside one collection.
pub(crate) struct DeniedColumns {
    /// The right that the policies deny: `select`, `insert` or `update`.
    action: &'static str,
    collection: String,
    /// The names that policies know the collection by.
    resources: Vec<String>,
    /// `body` for a document and `properties` for a graph: the field that
    /// holds all the others.
    container: Option<&'static str>,
    policies: Arc<[Arc<Policy>]>,
    context: EvalContext,
    /// Fields that a policy names for this very collection. Present or not,
    /// they refuse a whole row.
    named: Vec<String>,
    /// Only the stored rows tell where a denied field is: a pattern can match
    /// it at any depth, and a policy can name a tag without `tags`.
    in_rows: bool,
    /// Generated columns that show a denied one.
    generated: Vec<String>,
    decided: std::cell::RefCell<HashMap<String, bool>>,
}

impl RedDBRuntime {
    /// `None` when no policy can deny the current caller a column of
    /// `collection`: always so for the server itself, for embedded use and
    /// while the server has no login.
    pub(crate) fn denied_columns(&self, collection: &str) -> Option<DeniedColumns> {
        self.denied_columns_for("select", collection)
    }

    /// Whether a policy denies the caller a column of `collection` for anything.
    pub(crate) fn caller_has_denied_columns(&self, collection: &str) -> bool {
        ["select", "insert", "update"]
            .iter()
            .any(|action| self.denied_columns_for(action, collection).is_some())
    }

    fn denied_columns_for(&self, action: &'static str, collection: &str) -> Option<DeniedColumns> {
        let auth_store = self.inner.auth_store.read().clone()?;
        let (username, role) = crate::runtime::execution_context::current_auth_identity()?;
        if !auth_store.iam_authorization_enabled() {
            return None;
        }
        let tenant = crate::runtime::execution_context::current_tenant();
        let principal = crate::runtime::execution_context::caller_account(&username);
        let policies = auth_store.effective_policies(&principal);
        let patterns: Vec<&str> = policies
            .iter()
            .flat_map(|policy| &policy.statements)
            .filter(|statement| denies(statement, action))
            .flat_map(|statement| &statement.resources)
            .filter_map(column_pattern)
            .collect();
        if patterns.is_empty() {
            return None;
        }

        let contract = self.inner.db.snapshot().collection_contract_arc(collection);
        let model = contract.as_ref().map(|contract| contract.declared_model);
        let mut resources = match crate::runtime::view_names(collection) {
            Some((public, internal)) => vec![public.to_string(), internal.to_string()],
            None => vec![collection.to_string()],
        };
        let container = match model {
            Some(CollectionModel::Document) => Some("body"),
            Some(CollectionModel::Graph(_)) => {
                // `column:graph.<property>` is the documented form.
                resources.push("graph".to_string());
                Some("properties")
            }
            _ => None,
        };
        let mut denied = DeniedColumns {
            action,
            collection: collection.to_string(),
            resources,
            container,
            context: runtime_iam_context(role, &principal, tenant.as_deref()),
            named: Vec::new(),
            in_rows: matches!(model, Some(CollectionModel::TimeSeries(_))),
            generated: Vec::new(),
            decided: Default::default(),
            policies: policies.clone(),
        };
        let mut anywhere = false;
        for pattern in patterns {
            // Before the first `*` the name is literal.
            let literal = pattern.split('*').next().unwrap_or_default();
            for resource in &denied.resources {
                let own = pattern.strip_prefix(resource.as_str());
                if let Some(written) = own.and_then(|field| field.strip_prefix('.')) {
                    // Asked for its own text, a pattern matches: what is left
                    // to decide is its tenant and its conditions.
                    let field = denied.field(written).to_string();
                    if denied.refuses(written) {
                        denied.named.push(field);
                    }
                } else if literal.len() < pattern.len()
                    && format!("{resource}.").starts_with(literal)
                {
                    anywhere = true;
                }
            }
        }
        if !anywhere && denied.named.is_empty() {
            return None;
        }
        denied.in_rows |= anywhere || denied.named.iter().any(|field| field.contains('*'));
        if matches!(model, Some(CollectionModel::TimeSeries(_))) {
            // A point has only the number of its series, which has the tags.
            match series_tags(&self.inner.db.snapshot().store(), collection) {
                Ok(tags) => {
                    for tag in tags.iter() {
                        let path = format!("tags.{tag}");
                        if denied.refuses(tag) || denied.refuses(&path) {
                            denied.named.push(path);
                        }
                    }
                }
                // Which tags there are is unknown, so none can be shown.
                Err(_) => denied.named.push("tags".to_string()),
            }
        }
        // One generated column can read another.
        while let Some(name) = contract.iter().find_map(|contract| {
            let mut columns = contract.declared_columns.iter();
            columns.find_map(|column| {
                let sources = column.generated.as_ref()?.dependencies();
                (sources
                    .iter()
                    .any(|source| denied.by_name(source).is_some())
                    && !denied.refuses(&column.name)
                    && !denied.allowed_by_name(&column.name))
                .then(|| column.name.clone())
            })
        }) {
            denied.generated.push(name);
        }
        Some(denied)
    }

    /// Refuse a read that returns whole rows of `collection` if a policy names
    /// a column of it. With `Some`, the policies can also deny a column by a
    /// pattern: pass every row to [`DeniedColumns::check_entity`].
    pub(crate) fn check_whole_rows(&self, collection: &str) -> RedDBResult<Option<DeniedColumns>> {
        let denied = self.denied_columns(collection);
        match denied
            .as_ref()
            .is_some_and(|denied| !denied.named.is_empty())
        {
            true => Err(refusal(collection, None)),
            false => Ok(denied),
        }
    }

    /// Refuse a statement that reads `names` of `collection` if that returns
    /// or tests a denied column. A name comes without its table or alias, as
    /// `email`, `body.email` or `body`. `*` is the whole row, and can come with
    /// the columns it stands for. Any other name in front, like `zz.email`,
    /// counts as the field too, see [`readable_names`].
    pub(crate) fn check_columns_read(
        &self,
        collection: &str,
        names: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> RedDBResult<()> {
        let names: Vec<_> = names.into_iter().collect();
        let names: Vec<&str> = names.iter().map(AsRef::as_ref).collect();
        self.check_names_read(collection, &names, &[])
    }

    /// [`Self::check_columns_read`] with the names in `exact`, which cannot
    /// mean one of their endings.
    pub(super) fn check_names_read(
        &self,
        collection: &str,
        names: &[&str],
        exact: &[&str],
    ) -> RedDBResult<()> {
        let Some(denied) = self.denied_columns(collection) else {
            return Ok(());
        };
        let holds_body = denied.container == Some("body");
        let endings: Vec<String> = names
            .iter()
            .flat_map(|name| readable_names(name, holds_body))
            .collect();
        let mut names: Vec<&str> = exact.iter().chain(names).copied().collect();
        names.extend(endings.iter().map(String::as_str));
        let mut seen = HashSet::new();
        names.retain(|name| seen.insert(*name));
        let is_row = |name: &str| {
            name == "*" || Some(name.to_ascii_lowercase().as_str()) == denied.container
        };
        let whole = names.iter().any(|name| is_row(name));
        for &name in &names {
            if is_row(name) {
                continue;
            }
            if denied.shows_tenant(self, name) {
                let mut sources = TENANT_FIELDS.iter();
                if sources.any(|source| denied.by_name(source).is_some()) {
                    return Err(refusal(collection, (!whole).then_some(name)));
                }
            }
            if let Some(column) = denied.by_name(name) {
                // `payload` can hold a denied `payload.secret`. The statement
                // named only the first, so the refusal does too.
                let typed = name
                    .to_ascii_lowercase()
                    .contains(&column.to_ascii_lowercase());
                let shown = if typed { column.as_str() } else { name };
                return Err(refusal(collection, (!whole).then_some(shown)));
            }
        }
        if whole {
            return match denied.in_collection(self)? {
                Some(_) => Err(refusal(collection, None)),
                None => Ok(()),
            };
        }
        // `payload` can hold a `payload.secret` that only a row shows.
        let holders: Vec<_> = names
            .iter()
            .map(|name| (*name, denied.holders(self, name)))
            .collect();
        let within: Vec<_> = holders.iter().flat_map(|(_, paths)| paths).collect();
        if within.is_empty() {
            return Ok(());
        }
        let Some(column) = denied.in_stored_rows(self, Some(&within))? else {
            return Ok(());
        };
        let holds = |paths: &[String]| paths.iter().any(|path| is_inside(&column, path));
        let name = holders.iter().find(|(_, paths)| holds(paths));
        Err(refusal(collection, name.map(|(name, _)| *name)))
    }
}

/// Whether the tenant that the server shows with each row of `collection` is
/// one that a policy denies the caller: it is read from the row's own fields.
pub(crate) fn hides_tenant(collection: &str) -> bool {
    if crate::runtime::execution_context::current_auth_identity().is_none() {
        return false;
    }
    // Without the runtime the rights are unknown.
    crate::runtime::execution_context::statement_runtime().is_none_or(|runtime| {
        runtime.denied_columns(collection).is_some_and(|denied| {
            TENANT_FIELDS
                .iter()
                .any(|field| denied.by_name(field).is_some())
        })
    })
}

/// Every field that a statement can read as `name`. If a row has no field with
/// the first part of a name, the executor drops that part, so `zz.email` reads
/// `email`. Where `holds_body` tells that each row has a `body`, a path in it
/// reads nothing else.
pub(in crate::runtime) fn readable_names(name: &str, holds_body: bool) -> Vec<String> {
    let parts = parse_runtime_document_path(name);
    let ends = if holds_body && name.starts_with("body.") {
        1
    } else {
        parts.len()
    };
    (0..ends.min(parts.len()))
        .map(|start| parts[start..].join("."))
        .collect()
}

/// Whether `name` is a path, and not a plain name.
pub(in crate::runtime) fn is_path(name: &str) -> bool {
    name.contains(['.', '['])
}

impl DeniedColumns {
    /// Whether a read of the column `name` can show a denied field.
    pub(in crate::runtime) fn may_deny(&self, runtime: &RedDBRuntime, name: &str) -> bool {
        self.by_name(name).is_some()
            || !self.holders(runtime, name).is_empty()
            || (self.shows_tenant(runtime, name)
                && TENANT_FIELDS
                    .iter()
                    .any(|field| self.by_name(field).is_some()))
    }

    /// Whether `name` is the tenant that the server reads from a row, and not a
    /// column of the collection.
    fn shows_tenant(&self, runtime: &RedDBRuntime, name: &str) -> bool {
        if name.eq_ignore_ascii_case("rtenant") {
            return true;
        }
        let contract = runtime
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&self.collection);
        name.eq_ignore_ascii_case("tenant")
            && !contract.is_some_and(|contract| {
                let mut columns = contract.declared_columns.iter();
                columns.any(|column| column.name.eq_ignore_ascii_case(name))
            })
    }

    /// Refuse a row that holds a denied field at any depth. `schema` names the
    /// fields of a row that is stored without names.
    pub(crate) fn check_entity(
        &self,
        entity: &UnifiedEntity,
        schema: Option<&[String]>,
    ) -> RedDBResult<()> {
        match self.in_entity(entity, schema, None) {
            Some(_) => Err(refusal(&self.collection, None)),
            None => Ok(()),
        }
    }

    /// Whether the reply to a write may show the row it changed. The write
    /// itself stands: it needs no right to read.
    pub(crate) fn may_show(&self, entity: &UnifiedEntity) -> bool {
        self.named.is_empty() && self.in_entity(entity, None, None).is_none()
    }

    /// [`Self::check_entity`] for fields that are not in an entity.
    pub(crate) fn check_fields<'a>(
        &self,
        fields: impl IntoIterator<Item = (&'a str, &'a Value)>,
    ) -> RedDBResult<()> {
        let mut fields = fields.into_iter();
        match fields.find_map(|(name, value)| self.in_value(name, value, None)) {
            Some(_) => Err(refusal(&self.collection, None)),
            None => Ok(()),
        }
    }

    /// The denied column that a read of `name` shows: the field, one that
    /// holds it, or one inside it.
    fn by_name(&self, name: &str) -> Option<String> {
        self.paths(name).iter().find_map(|path| {
            path.match_indices('.')
                .map(|(end, _)| end)
                .chain([path.len()])
                .map(|end| &path[..end])
                .find(|path| self.refuses(path))
                .map(str::to_string)
                .or_else(|| {
                    let mut named = self.named.iter();
                    named.find(|denied| is_inside(denied, path)).cloned()
                })
        })
    }

    /// The fields that a statement can mean by `name`.
    fn paths(&self, name: &str) -> Vec<String> {
        // Items of a list have the path of the list, so `items[0].email` and
        // `items.0.email` read `items.email`.
        let mut segments = parse_runtime_document_path(name);
        segments.retain(|segment| segment.parse::<usize>().is_err());
        let mut paths = Vec::new();
        for name in [name, segments.join(".").as_str()] {
            let field = self.field(name);
            paths.push(field.to_string());
            // A table can have a `body` column of its own, so there both count.
            if field.len() < name.len() && self.container.is_none() {
                paths.push(name.to_string());
            }
        }
        paths.retain(|path| !path.is_empty());
        paths.dedup();
        paths
    }

    /// The [`Self::paths`] of `name` that can hold a denied field which only
    /// the stored rows show.
    fn holders(&self, runtime: &RedDBRuntime, name: &str) -> Vec<String> {
        if !self.in_rows {
            return Vec::new();
        }
        let db = runtime.inner.db.snapshot();
        let contract = db.collection_contract_arc(&self.collection);
        let mut paths = self.paths(name);
        paths.retain(|path| {
            let column = path.split('.').next().unwrap_or_default();
            if crate::reserved_fields::is_reserved_public_item_field(column) {
                return false;
            }
            let Some(contract) = contract.as_ref().filter(|_| self.container.is_none()) else {
                return true;
            };
            if matches!(contract.declared_model, CollectionModel::TimeSeries(_)) {
                let plain = ["metric", "value", "timestamp", "timestamp_ns", "time"];
                return !plain.iter().any(|name| name.eq_ignore_ascii_case(column));
            }
            if !types_hold(contract) {
                return true;
            }
            let mut declared = contract.declared_columns.iter();
            match declared.find(|declared| declared.name.eq_ignore_ascii_case(column)) {
                Some(declared) => can_hold_fields(&declared.data_type),
                None => contract.schema_mode != crate::catalog::SchemaMode::Strict,
            }
        });
        paths
    }

    /// The first denied field that the whole rows of the collection show.
    fn in_collection(&self, runtime: &RedDBRuntime) -> RedDBResult<Option<String>> {
        if let Some(column) = self.named.first() {
            return Ok(Some(column.clone()));
        }
        let db = runtime.inner.db.snapshot();
        let contract = db.collection_contract_arc(&self.collection);
        let declared = contract.iter().flat_map(|contract| {
            let columns = contract.declared_columns.iter();
            columns.map(|column| column.name.as_str())
        });
        if let Some(column) = declared.into_iter().find_map(|name| self.by_name(name)) {
            return Ok(Some(column));
        }
        // A strict table has no other columns.
        if contract.is_some_and(|contract| {
            contract.schema_mode == crate::catalog::SchemaMode::Strict
                && types_hold(&contract)
                && !contract.declared_columns.is_empty()
                && !contract
                    .declared_columns
                    .iter()
                    .any(|column| can_hold_fields(&column.data_type))
        }) {
            return Ok(None);
        }
        self.in_stored_rows(runtime, None)
    }

    /// The first denied field in the rows that the statement can see. With
    /// `within`, only one of these fields or a field inside them.
    fn in_stored_rows(
        &self,
        runtime: &RedDBRuntime,
        within: Within<'_>,
    ) -> RedDBResult<Option<String>> {
        let db = runtime.inner.db.snapshot();
        let Some(manager) = db.store().get_collection(&self.collection) else {
            return Ok(None);
        };
        let schema = manager.column_schema();
        let schema = schema.as_deref().map(Vec::as_slice);
        let read_bytes = usize::try_from(runtime.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        // It can be a long read, and rights are checked before the statement
        // starts its time limit, so start one here.
        let _budget = runtime.query_budget_scope()?;
        let mut found = Ok(None);
        manager
            .rows(crate::storage::Versions::All)
            .at_most_bytes(read_bytes)
            .each(|entity| {
                found = crate::runtime::query_budget::charge(1).map(|()| {
                    crate::runtime::impl_core::entity_visible_under_current_snapshot(entity)
                        .then(|| self.in_entity(entity, schema, within))
                        .flatten()
                });
                matches!(found, Ok(None))
            })?;
        found
    }

    /// The first denied field of a row, at any depth.
    fn in_entity(
        &self,
        entity: &UnifiedEntity,
        schema: Option<&[String]>,
        within: Within<'_>,
    ) -> Option<String> {
        use crate::storage::EntityData;

        let named = |names: &[&str]| {
            let mut names = names.iter();
            names
                .find(|name| self.shows(name, within))
                .map(|name| name.to_string())
        };
        let properties = |fields: &HashMap<String, Value>| {
            fields
                .iter()
                .find_map(|(name, value)| self.in_value(name, value, within))
        };
        match &entity.data {
            EntityData::Row(row) if row.named.is_none() && row.schema.is_none() => {
                let schema = schema.unwrap_or_default();
                if within.is_none() && schema.len() < row.columns.len() {
                    // What has no name cannot be cleared.
                    return Some("?".to_string());
                }
                schema
                    .iter()
                    .zip(&row.columns)
                    .find_map(|(name, value)| self.in_value(name, value, within))
            }
            EntityData::Row(row) => row
                .iter_fields()
                .find_map(|(name, value)| self.in_value(name, value, within)),
            EntityData::Node(node) => {
                named(&["label", "node_type"]).or_else(|| properties(&node.properties))
            }
            EntityData::Edge(edge) => {
                named(&["label", "weight"]).or_else(|| properties(&edge.properties))
            }
            EntityData::Vector(vector) => named(&["vector", "dense", "embedding"]).or_else(|| {
                let content = vector.content.as_ref();
                content.and_then(|_| named(&["content"]))
            }),
            EntityData::TimeSeries(point) => named(&["metric", "value", "tags"])
                .or_else(|| {
                    let mut tags = point.tags.keys().map(|tag| (tag, format!("tags.{tag}")));
                    tags.find(|(tag, path)| {
                        (asks_for(tag, within) || asks_for(path, within))
                            && (self.refuses(tag) || self.refuses(path))
                    })
                    .map(|(_, path)| path)
                })
                .or_else(|| properties(&point.fields)),
            EntityData::QueueMessage(message) => self.in_value("payload", &message.payload, within),
        }
    }

    fn in_value(&self, name: &str, value: &Value, within: Within<'_>) -> Option<String> {
        let holds_all = self.container == Some(name);
        if !holds_all && self.shows(name, within) {
            return Some(name.to_string());
        }
        // Whether the statement asked for this field or for one inside it.
        let asked = |field: &str| {
            asks_for(field, within)
                || within.is_some_and(|paths| paths.iter().any(|path| is_inside(path, field)))
        };
        if !holds_all && !asked(name) {
            return None;
        }
        let bytes = match value {
            Value::Json(bytes) => bytes,
            Value::Array(items) => {
                let mut items = items.iter();
                return items.find_map(|item| self.in_value(name, item, within));
            }
            _ => {
                let path = if holds_all { "" } else { name };
                return as_json(value).and_then(|json| self.in_json(path, &json, within));
            }
        };
        // A document can be read without its other fields.
        if let Some(fields) = (holds_all && within.is_some())
            .then(|| crate::document_body::container_field_names(bytes))
            .flatten()
        {
            let mut fields = fields.into_iter().filter(|field| asked(field));
            return fields.find_map(|field| {
                match crate::document_body::read_body_field(bytes, &field) {
                    Some(value) => self.in_value(&field, &value, within),
                    None => Some(field),
                }
            });
        }
        match as_json(value) {
            Some(json) => self.in_json(if holds_all { "" } else { name }, &json, within),
            None => Some(name.to_string()),
        }
    }

    /// Items of a list have the path of the list: `contacts.email`.
    fn in_json(&self, path: &str, json: &JsonValue, within: Within<'_>) -> Option<String> {
        match json {
            JsonValue::Object(fields) => fields.iter().find_map(|(name, value)| {
                let path = if path.is_empty() {
                    name.clone()
                } else {
                    format!("{path}.{name}")
                };
                if self.shows(&path, within) {
                    return Some(path);
                }
                self.in_json(&path, value, within)
            }),
            JsonValue::Array(items) => {
                let mut items = items.iter();
                items.find_map(|item| self.in_json(path, item, within))
            }
            JsonValue::String(text) => {
                json_in_text(text).and_then(|json| self.in_json(path, &json, within))
            }
            _ => None,
        }
    }

    /// Whether the statement asked for the field `path` and may not have it.
    fn shows(&self, path: &str, within: Within<'_>) -> bool {
        asks_for(path, within) && self.refuses(path)
    }

    /// `name` without the prefix that means "a field of this row".
    fn field<'a>(&self, name: &'a str) -> &'a str {
        match name.split_once('.') {
            Some((first, field)) if CONTAINERS.iter().any(|c| first.eq_ignore_ascii_case(c)) => {
                field
            }
            _ => name,
        }
    }

    fn request(&self, table: &str, columns: Vec<String>) -> crate::auth::ColumnAccessRequest {
        match self.action {
            "select" => column_access_request_for_table_select(table, columns),
            action => crate::auth::ColumnAccessRequest {
                action: action.to_string(),
                ..column_access_request_for_table_update(table, columns)
            },
        }
    }

    /// Whether a policy allows this column by its own name, not by a pattern.
    fn allowed_by_name(&self, column: &str) -> bool {
        let mut policies: Vec<Policy> = self.policies.iter().map(|p| (**p).clone()).collect();
        for statement in policies.iter_mut().flat_map(|p| &mut p.statements) {
            statement.resources.retain(|resource| {
                column_pattern(resource).is_some_and(|name| !name.contains('*'))
            });
        }
        let policies: Vec<&Policy> = policies.iter().collect();
        let request = self.request(&self.collection, vec![column.into()]);
        let outcome = ColumnPolicyGate::new(&policies).evaluate(&request, &self.context);
        let mut columns = outcome.columns.iter();
        columns.any(|column| matches!(column.raw_decision, Decision::Allow { .. }))
    }

    /// Whether the policies deny exactly this field. Statements find a column
    /// in any case, so its lowercase name counts too.
    fn refuses(&self, field: &str) -> bool {
        if self
            .generated
            .iter()
            .any(|name| name.eq_ignore_ascii_case(field))
        {
            return true;
        }
        if let Some(refused) = self.decided.borrow().get(field) {
            return *refused;
        }
        let policies: Vec<&Policy> = self.policies.iter().map(AsRef::as_ref).collect();
        let gate = ColumnPolicyGate::new(&policies);
        let mut names = vec![field.to_string()];
        let lowercase = field.to_ascii_lowercase();
        if lowercase != field {
            names.push(lowercase);
        }
        if let Some(container) = self.container {
            let inside: Vec<_> = names
                .iter()
                .map(|name| format!("{container}.{name}"))
                .collect();
            names.extend(inside);
        }
        let refused = self.resources.iter().any(|resource| {
            let request = self.request(resource, names.clone());
            let outcome = gate.evaluate(&request, &self.context);
            let mut columns = outcome.columns.iter();
            columns.any(|column| matches!(column.raw_decision, Decision::Deny { .. }))
        });
        self.decided.borrow_mut().insert(field.to_string(), refused);
        refused
    }
}

/// The JSON in a value. A statement reads the fields of a text with JSON in it
/// too, see `resolve_runtime_document_path_from_value`.
fn as_json(value: &Value) -> Option<JsonValue> {
    match value {
        Value::Json(bytes) | Value::Blob(bytes) => {
            crate::document_body::decode_container_to_json(bytes)
                .or_else(|| crate::json::from_slice(bytes).ok())
        }
        Value::Text(text) => json_in_text(text),
        _ => None,
    }
}

fn json_in_text(text: &str) -> Option<JsonValue> {
    looks_like_json(text)
        .then(|| crate::json::from_str(text).ok())
        .flatten()
}

fn looks_like_json(text: &str) -> bool {
    text.trim_start().starts_with(['{', '['])
}

/// The fields that a statement asks for; `None` for whole rows.
type Within<'a> = Option<&'a [&'a String]>;

/// Whether a statement that asks for `within` gets the field `path`.
fn asks_for(path: &str, within: Within<'_>) -> bool {
    within.is_none_or(|fields| fields.iter().any(|field| is_inside(path, field)))
}

/// Whether `path` is the field `holder` or one inside it.
fn is_inside(path: &str, holder: &str) -> bool {
    path.split_at_checked(holder.len())
        .is_some_and(|(start, rest)| {
            start.eq_ignore_ascii_case(holder) && (rest.is_empty() || rest.starts_with('.'))
        })
}

/// Whether the declared columns tell what the stored rows hold. `ALTER TABLE`
/// leaves the rows alone, so a dropped column is still in them, and a new one
/// with its name shows the old values.
fn types_hold(contract: &crate::physical::CollectionContract) -> bool {
    contract.version <= 1
}

/// The names of all tags in a time series. A search asks once per row, so the
/// last answer is kept until the list of series changes. It is the same for
/// every caller: what a policy says about a tag is not in it.
fn series_tags(
    store: &crate::storage::UnifiedStore,
    collection: &str,
) -> RedDBResult<std::rc::Rc<BTreeSet<String>>> {
    use crate::runtime::impl_timeseries as timeseries;

    struct Tags {
        manager: std::sync::Weak<crate::storage::SegmentManager>,
        revisions: (Vec<(u64, u64)>, u64),
        collection: String,
        names: std::rc::Rc<BTreeSet<String>>,
    }
    thread_local! {
        static LAST: std::cell::RefCell<Option<Tags>> = const { std::cell::RefCell::new(None) };
    }

    let Some(manager) = store.get_collection("red.timeseries.series") else {
        return Ok(Default::default());
    };
    // In this order: a checkpoint empties the list first and then raises the
    // number, both under one lock.
    let in_memory = manager.checkpoint_revisions();
    let revisions = (in_memory, manager.backing_revision());
    let kept = LAST.with_borrow(|last| {
        last.as_ref()
            .filter(|last| {
                last.manager.as_ptr() == Arc::as_ptr(&manager)
                    && last.revisions == revisions
                    && last.collection == collection
            })
            .map(|last| last.names.clone())
    });
    if let Some(names) = kept {
        return Ok(names);
    }
    let series = timeseries::load_timeseries_series_tags_map(store, collection)?;
    let names: std::rc::Rc<BTreeSet<String>> =
        std::rc::Rc::new(series.into_values().flat_map(HashMap::into_keys).collect());
    LAST.set(Some(Tags {
        manager: Arc::downgrade(&manager),
        revisions,
        collection: collection.to_string(),
        names: names.clone(),
    }));
    Ok(names)
}

/// Whether a value of this declared type can have fields of its own. A `TEXT`
/// column can hold JSON too, but to look for it here every read of such a column
/// would read the whole table.
fn can_hold_fields(data_type: &str) -> bool {
    !DataType::from_sql_name(data_type)
        .is_some_and(|known| !matches!(known, DataType::Json | DataType::Array))
}

/// `column` is the one that the caller named. A read of whole rows names none,
/// and then the refusal doesn't either: the caller may not know the name.
fn refusal(collection: &str, column: Option<&str>) -> RedDBError {
    let denied = match column {
        Some(column) => format!("column `{column}`"),
        None => "a column".to_string(),
    };
    RedDBError::Query(format!(
        "{DENIED_COLUMN}{denied} of `{collection}`. Select the columns you need by name"
    ))
}

fn denies(statement: &Statement, wanted: &str) -> bool {
    statement.effect == Effect::Deny
        && statement.actions.iter().any(|action| match action {
            ActionPattern::Wildcard => true,
            ActionPattern::Exact(action) => action == wanted,
            ActionPattern::Prefix(_) => false,
        })
}

/// `<collection>.<column>` as a policy writes it, without its tenant.
fn column_pattern(resource: &ResourcePattern) -> Option<&str> {
    let name = match resource {
        ResourcePattern::Exact { kind, name } if kind == "column" => name.as_str(),
        ResourcePattern::Glob(glob) => match glob.split_once(':')? {
            ("column" | "*" | "", name) => name,
            _ => return None,
        },
        _ => return None,
    };
    Some(
        name.strip_prefix("tenant/")
            .and_then(|rest| rest.split_once('/'))
            .map_or(name, |(_, name)| name),
    )
}

#[path = "denied_writes.rs"]
mod writes;
pub(in crate::runtime) use writes::{add_fields, add_fields_and_texts};

#[cfg(test)]
#[path = "denied_columns_tests.rs"]
mod tests;
