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

pub(crate) const DENIED_COLUMN: &str = "permission denied: a policy denies you ";

const CONTAINERS: [&str; 2] = ["body", "properties"];

const TENANT_FIELDS: [&str; 2] = ["tenant_id", "tenant"];

pub(crate) struct DeniedColumns {
    action: &'static str,
    collection: String,
    resources: Vec<String>,
    container: Option<&'static str>,
    policies: Arc<[Arc<Policy>]>,
    context: EvalContext,
    named: Vec<String>,
    in_rows: bool,
    generated: Vec<String>,
    decided: std::cell::RefCell<HashMap<String, bool>>,
}

impl RedDBRuntime {
    pub(crate) fn denied_columns(&self, collection: &str) -> Option<DeniedColumns> {
        self.denied_columns_for("select", collection)
    }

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
            let literal = pattern.split('*').next().unwrap_or_default();
            for resource in &denied.resources {
                let own = pattern.strip_prefix(resource.as_str());
                if let Some(written) = own.and_then(|field| field.strip_prefix('.')) {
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
            match series_tags(&self.inner.db.snapshot().store(), collection) {
                Ok(tags) => {
                    for tag in tags.iter() {
                        let path = format!("tags.{tag}");
                        if denied.refuses(tag) || denied.refuses(&path) {
                            denied.named.push(path);
                        }
                    }
                }
                Err(_) => denied.named.push("tags".to_string()),
            }
        }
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

    pub(crate) fn check_columns_read(
        &self,
        collection: &str,
        names: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> RedDBResult<()> {
        let names: Vec<_> = names.into_iter().collect();
        let names: Vec<&str> = names.iter().map(AsRef::as_ref).collect();
        self.check_names_read(collection, &names, &[])
    }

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

pub(crate) fn hides_tenant(collection: &str) -> bool {
    if crate::runtime::execution_context::current_auth_identity().is_none() {
        return false;
    }
    crate::runtime::execution_context::statement_runtime().is_none_or(|runtime| {
        runtime.denied_columns(collection).is_some_and(|denied| {
            TENANT_FIELDS
                .iter()
                .any(|field| denied.by_name(field).is_some())
        })
    })
}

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

pub(in crate::runtime) fn is_path(name: &str) -> bool {
    name.contains(['.', '['])
}

impl DeniedColumns {
    pub(in crate::runtime) fn may_deny(&self, runtime: &RedDBRuntime, name: &str) -> bool {
        self.by_name(name).is_some()
            || !self.holders(runtime, name).is_empty()
            || (self.shows_tenant(runtime, name)
                && TENANT_FIELDS
                    .iter()
                    .any(|field| self.by_name(field).is_some()))
    }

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

    pub(crate) fn may_show(&self, entity: &UnifiedEntity) -> bool {
        self.named.is_empty() && self.in_entity(entity, None, None).is_none()
    }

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

    fn paths(&self, name: &str) -> Vec<String> {
        let mut segments = parse_runtime_document_path(name);
        segments.retain(|segment| segment.parse::<usize>().is_err());
        let mut paths = Vec::new();
        for name in [name, segments.join(".").as_str()] {
            let field = self.field(name);
            paths.push(field.to_string());
            if field.len() < name.len() && self.container.is_none() {
                paths.push(name.to_string());
            }
        }
        paths.retain(|path| !path.is_empty());
        paths.dedup();
        paths
    }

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
        let _budget = runtime.query_budget_scope()?;
        let mut found = Ok(None);
        manager.try_for_each_entity(read_bytes, |entity| {
            found = crate::runtime::query_budget::charge(1).map(|()| {
                crate::runtime::impl_core::entity_visible_under_current_snapshot(entity)
                    .then(|| self.in_entity(entity, schema, within))
                    .flatten()
            });
            matches!(found, Ok(None))
        })?;
        found
    }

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

    fn shows(&self, path: &str, within: Within<'_>) -> bool {
        asks_for(path, within) && self.refuses(path)
    }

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

type Within<'a> = Option<&'a [&'a String]>;

fn asks_for(path: &str, within: Within<'_>) -> bool {
    within.is_none_or(|fields| fields.iter().any(|field| is_inside(path, field)))
}

fn is_inside(path: &str, holder: &str) -> bool {
    path.split_at_checked(holder.len())
        .is_some_and(|(start, rest)| {
            start.eq_ignore_ascii_case(holder) && (rest.is_empty() || rest.starts_with('.'))
        })
}

fn types_hold(contract: &crate::physical::CollectionContract) -> bool {
    contract.version <= 1
}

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

fn can_hold_fields(data_type: &str) -> bool {
    !DataType::from_sql_name(data_type)
        .is_some_and(|known| !matches!(known, DataType::Json | DataType::Array))
}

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
