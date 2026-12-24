//! The definitions in a dump: how `red dump` writes them and how
//! `red restore` makes the tables before the first row.

use std::collections::{BTreeSet, HashMap};

use reddb::catalog::CollectionModel;
use reddb::json::{Map, Value as JsonValue};
use reddb::RedDBRuntime;
use reddb_engine::storage::system_collection_names::canonical_or_self;
use reddb_rql::ast::{AlterOperation, CreateColumnDef, QueryExpr};
use reddb_rql::renderer::render_identifier;

/// The line with the definitions, the first one of a dump.
pub(crate) const KIND: &str = "reddb.definitions.v1";
/// v1.62.24 and v1.62.25 restore the rows, say `unknown model` and this text,
/// and end with exit code 1. Earlier versions only count an error.
const FOR_OLDER_VERSIONS: &str = "table definitions, which need red v1.62.26 or later";

const OPTION: &str = "--without-definitions";

#[derive(Default)]
struct Definition {
    collection: String,
    statements: Vec<String>,
    /// The last number that each identity column gave out.
    identity: Vec<(String, i64)>,
}

#[derive(Default)]
pub(crate) struct Definitions {
    collections: Vec<Definition>,
    pub(crate) not_included: Vec<String>,
}

/// Collections of the server itself. They have no definition in a dump.
fn is_system(name: &str) -> bool {
    let name = canonical_or_self(name);
    name == "red"
        || name == "red_config"
        || name.starts_with("red.")
        || name.starts_with("__red_schema_")
}

impl Definitions {
    pub(crate) fn of(rt: &RedDBRuntime, targets: &[String]) -> Result<Self, String> {
        let mut definitions = Self {
            collections: Vec::new(),
            not_included: vec!["users and their rights".to_string()],
        };
        for view in rt.view_names() {
            definitions
                .not_included
                .push(format!("view {}", render_identifier(&view)));
        }
        for collection in targets.iter().filter(|name| !is_system(name)) {
            let read = |error| format!("read the definition of '{collection}': {error}");
            let name = render_identifier(collection);
            let Some(definition) = rt.dump_definition(collection).map_err(read)? else {
                // `red dump` refuses these when they have rows.
                definitions
                    .not_included
                    .push(format!("{name}: it is empty and of a kind without rows"));
                continue;
            };
            definitions.not_included.extend(
                definition
                    .left_out
                    .iter()
                    .map(|left_out| format!("{name}: {left_out}")),
            );
            definitions.collections.push(Definition {
                collection: collection.clone(),
                statements: definition.statements,
                identity: rt.identity_values(collection).map_err(read)?,
            });
        }
        Ok(definitions)
    }

    pub(crate) fn to_line(&self) -> JsonValue {
        let collections: Vec<JsonValue> = self
            .collections
            .iter()
            .map(|definition| {
                let identity: Map<String, JsonValue> = definition
                    .identity
                    .iter()
                    .map(|(column, last)| (column.clone(), JsonValue::String(last.to_string())))
                    .collect();
                reddb::json!({
                    "collection": definition.collection.clone(),
                    "statements": definition.statements.clone(),
                    "identity": JsonValue::Object(identity),
                })
            })
            .collect();
        let definitions = reddb::json!({
            "collections": collections,
            "not_included": self.not_included.clone(),
        });
        reddb::json!({
            "kind": KIND,
            "model": FOR_OLDER_VERSIONS,
            "definitions": definitions,
        })
    }

    fn from_json(value: &JsonValue) -> Option<Self> {
        let texts = |value: &JsonValue| -> Option<Vec<String>> {
            value
                .as_array()?
                .iter()
                .map(|text| text.as_str().map(str::to_string))
                .collect()
        };
        let map = value.as_object()?;
        let mut definitions = Self {
            collections: Vec::new(),
            not_included: texts(map.get("not_included")?)?,
        };
        for definition in map.get("collections")?.as_array()? {
            let definition = definition.as_object()?;
            definitions.collections.push(Definition {
                collection: definition.get("collection")?.as_str()?.to_string(),
                statements: texts(definition.get("statements")?)?,
                identity: definition
                    .get("identity")?
                    .as_object()?
                    .iter()
                    .map(|(column, last)| Some((column.clone(), last.as_str()?.parse().ok()?)))
                    .collect::<Option<_>>()?,
            });
        }
        Some(definitions)
    }
}

/// Put a table after the tables that its foreign keys name.
pub(super) fn parents_first(rt: &RedDBRuntime, targets: Vec<String>) -> Vec<String> {
    fn place(rt: &RedDBRuntime, name: &str, waiting: &mut BTreeSet<String>, out: &mut Vec<String>) {
        if !waiting.remove(name) {
            return;
        }
        let contract = rt.db().collection_contract(name);
        for constraint in contract
            .iter()
            .filter_map(|contract| contract.table_def.as_ref())
            .flat_map(|table| &table.constraints)
        {
            if let Some(parent) = &constraint.ref_table {
                place(rt, parent, waiting, out);
            }
        }
        out.push(name.to_string());
    }
    let mut waiting: BTreeSet<String> = targets.iter().cloned().collect();
    let mut out = Vec::with_capacity(targets.len());
    for name in &targets {
        place(rt, name, &mut waiting, &mut out);
    }
    out
}

/// What `red restore` learns from a dump before it writes anything.
#[derive(Default)]
pub(crate) struct Contents {
    definitions: Option<Result<Definitions, String>>,
    /// Collections with rows. `true`: the rows name a model, so they don't
    /// need a table to be made first.
    collections: HashMap<String, bool>,
}

impl Contents {
    pub(crate) fn see(&mut self, line: &Map<String, JsonValue>) {
        if let Some(value) = line.get("definitions") {
            self.definitions = Some(
                Definitions::from_json(value)
                    .ok_or_else(|| "the definitions in this dump can't be read".to_string()),
            );
        }
        if let Some(collection) = line.get("collection").and_then(|name| name.as_str()) {
            if !self.collections.contains_key(collection) {
                self.collections
                    .insert(collection.to_string(), line.contains_key("model"));
            }
        }
    }

    /// `false`: the dump comes from a version before v1.62.26.
    pub(crate) fn has_definitions(&self) -> bool {
        self.definitions.is_some()
    }

    /// Make the collections that are missing in `rt`. Returns what the user has
    /// to know. After an error, no row may be written.
    pub(crate) fn prepare(
        self,
        rt: &RedDBRuntime,
        rename: Option<&str>,
        without_definitions: bool,
    ) -> Result<Vec<String>, String> {
        if without_definitions {
            return Ok(Vec::new());
        }
        let exists = |name: &str| rt.db().store().get_collection(name).is_some();
        let has_definitions = self.definitions.is_some();
        let mut definitions = self.definitions.transpose()?.unwrap_or_default();
        if let Some(new_name) = rename {
            definitions.rename(new_name)?;
        }

        let defined: BTreeSet<&str> = definitions
            .collections
            .iter()
            .map(|definition| definition.collection.as_str())
            .collect();
        let missing = |with_model: bool| -> BTreeSet<&str> {
            self.collections
                .iter()
                .filter(|(name, model)| **model == with_model && !is_system(name))
                .map(|(name, _)| rename.unwrap_or(name))
                .filter(|name| !defined.contains(name) && !exists(name))
                .collect()
        };
        let mut notes = Vec::new();
        let others = missing(true);
        if !others.is_empty() {
            notes.push(format!(
                "this dump has no definition of: {}. Their indexes, tenancy and row policies \
                 are missing, if they had any",
                join(&others)
            ));
        }
        let tables = missing(false);
        if !tables.is_empty() && !has_definitions {
            // A dump from an earlier version: import it as that version does.
            notes.push(format!(
                "this dump has no table definitions. These tables were imported without column \
                 types, keys, indexes, masks, tenancy and row policies: {}. Add them before you \
                 give users access: create the tables first, and import into a new database",
                join(&tables)
            ));
        } else if !tables.is_empty() {
            return Err(format!(
                "this dump has no definition of: {}. Create these tables first, with the same \
                 columns. With {OPTION}, `red restore` creates them without column types, keys, \
                 indexes, masks, tenancy and row policies",
                join(&tables)
            ));
        }

        // Check everything before the first change.
        let mut parsed = Vec::new();
        for definition in &definitions.collections {
            let statements = definition
                .statements
                .iter()
                .map(|sql| allowed(&definition.collection, sql).map(|query| (sql.as_str(), query)))
                .collect::<Result<Vec<_>, _>>()?;
            parsed.push((definition, statements));
        }
        let mut unprotected = Vec::new();
        for (definition, statements) in &parsed {
            let name = definition.collection.as_str();
            if !exists(name) {
                continue;
            }
            let own = rt
                .dump_definition(name)
                .map_err(|error| format!("read the definition of '{name}': {error}"))?
                .map(|own| own.statements)
                .unwrap_or_default();
            let missing = missing_protections(rt, name, &own, statements);
            if !missing.is_empty() {
                unprotected.push(format!("{name} ({})", missing.join(", ")));
            } else if differs(name, &own, &definition.statements) {
                notes.push(format!(
                    "'{name}' exists and its definition differs from the one in the dump. It \
                     isn't changed"
                ));
            }
        }
        if !unprotected.is_empty() {
            return Err(format!(
                "these tables exist, but without protections that they have in the dump: {}. Add \
                 them first. {OPTION} restores the rows anyway",
                unprotected.join("; ")
            ));
        }

        for (definition, statements) in &parsed {
            let name = definition.collection.as_str();
            if !exists(name) {
                let makes_it = matches!(
                    statements.first(),
                    Some((
                        _,
                        QueryExpr::CreateTable(_) | QueryExpr::CreateTimeSeries(_)
                    ))
                );
                if !makes_it && !statements.is_empty() {
                    rt.create_undeclared_table(name)
                        .map_err(|error| format!("create '{name}': {error}"))?;
                }
                for (sql, _) in statements {
                    rt.execute_query(sql)
                        .map_err(|error| format!("{error}. This definition failed: {sql}"))?;
                }
            }
            for (column, last) in &definition.identity {
                rt.advance_identity(name, column, *last)
                    .map_err(|error| format!("identity column of '{name}': {error}"))?;
            }
        }
        if has_definitions {
            notes.push(format!(
                "not in this dump: {}",
                definitions.not_included.join("; ")
            ));
        }
        Ok(notes)
    }
}

fn join(names: &BTreeSet<&str>) -> String {
    names.iter().copied().collect::<Vec<_>>().join(", ")
}

/// A dump comes from a file, and must not be able to run anything else.
fn allowed(collection: &str, sql: &str) -> Result<QueryExpr, String> {
    let refused =
        || format!("this dump has a statement that isn't a definition of '{collection}': {sql}");
    if is_system(collection) {
        return Err(refused());
    }
    let query = reddb_rql::parser::parse(sql)
        .map_err(|error| format!("{error}. This definition can't be read: {sql}"))?
        .query;
    let target = match &query {
        QueryExpr::CreateTable(create)
            if !create.temporary
                && create.as_select.is_none()
                && create.subscriptions.is_empty()
                && create.ai_policy.is_none()
                && matches!(
                    create.collection_model,
                    CollectionModel::TABLE | CollectionModel::Document | CollectionModel::KV
                ) =>
        {
            &create.name
        }
        QueryExpr::CreateTimeSeries(create) if create.hypertable.is_some() => &create.name,
        QueryExpr::CreateIndex(index) => &index.table,
        QueryExpr::CreatePolicy(policy) => &policy.table,
        QueryExpr::AlterTable(alter)
            if alter.operations.iter().all(|operation| {
                matches!(
                    operation,
                    AlterOperation::AddColumn(_)
                        | AlterOperation::SetVersioned(true)
                        | AlterOperation::SetRetention { .. }
                        | AlterOperation::SetAppendOnly(_)
                        | AlterOperation::SetSchemaMode(_)
                        | AlterOperation::EnableRowLevelSecurity
                        | AlterOperation::EnableTenancy { .. }
                )
            }) =>
        {
            &alter.name
        }
        _ => return Err(refused()),
    };
    if target == collection {
        Ok(query)
    } else {
        Err(refused())
    }
}

fn missing_protections(
    rt: &RedDBRuntime,
    name: &str,
    own: &[String],
    statements: &[(&str, QueryExpr)],
) -> Vec<String> {
    let contract = rt.db().collection_contract(name);
    let mut missing = Vec::new();
    let mut tenancy = |column: &str| {
        (rt.tenant_column(name).as_deref() != Some(column)).then(|| format!("tenancy by {column}"))
    };
    let mask = |column: &CreateColumnDef| {
        let own_mask = contract
            .iter()
            .flat_map(|contract| &contract.declared_columns)
            .find(|own| own.name == column.name)
            .and_then(|own| own.masking.as_ref());
        (column.masking.is_some() && own_mask != column.masking.as_ref())
            .then(|| format!("mask on {}", column.name))
    };
    for (sql, query) in statements {
        match query {
            QueryExpr::CreateTable(create) => {
                missing.extend(create.columns.iter().filter_map(mask));
                missing.extend(create.tenant_by.as_deref().and_then(&mut tenancy));
            }
            QueryExpr::AlterTable(alter) => {
                for operation in &alter.operations {
                    match operation {
                        AlterOperation::AddColumn(column) => missing.extend(mask(column)),
                        AlterOperation::EnableRowLevelSecurity if !rt.is_rls_enabled(name) => {
                            missing.push("row level security".to_string());
                        }
                        AlterOperation::EnableTenancy { column } => {
                            missing.extend(tenancy(column));
                        }
                        _ => {}
                    }
                }
            }
            QueryExpr::CreatePolicy(policy) if !own.iter().any(|own| own == sql) => {
                missing.push(format!("row policy {}", policy.name));
            }
            _ => {}
        }
    }
    missing
}

fn differs(name: &str, own: &[String], dumped: &[String]) -> bool {
    // The server adds this index by itself when a row has an `id`.
    let automatic = format!(
        "CREATE INDEX idx_id ON {} (id) USING HASH",
        render_identifier(name)
    );
    let set = |statements: &[String]| -> BTreeSet<String> {
        statements
            .iter()
            .filter(|sql| **sql != automatic)
            .cloned()
            .collect()
    };
    set(own) != set(dumped)
}

impl Definitions {
    /// `--collection NAME`: all rows go into one collection with that name.
    fn rename(&mut self, new_name: &str) -> Result<(), String> {
        let definition = match self.collections.as_mut_slice() {
            [] => return Ok(()),
            [definition] => definition,
            _ => {
                return Err(format!(
                    "--collection needs a dump of one collection, and this one has several. \
                     {OPTION} puts all their rows into '{new_name}'"
                ))
            }
        };
        if definition.collection == new_name {
            return Ok(());
        }
        let old_name = std::mem::replace(&mut definition.collection, new_name.to_string());
        let (old, new) = (render_identifier(&old_name), render_identifier(new_name));
        for sql in &mut definition.statements {
            // `red dump` wrote all of these but the policies, so the name has
            // one place, and one spelling.
            let start = match allowed(&old_name, sql)? {
                QueryExpr::CreateTable(create)
                    if create
                        .foreign_keys
                        .iter()
                        .all(|key| key.ref_table.as_ref() != Some(&old_name)) =>
                {
                    match create.collection_model {
                        CollectionModel::Document => "CREATE DOCUMENT ".to_string(),
                        CollectionModel::KV => "CREATE KV ".to_string(),
                        _ => "CREATE TABLE ".to_string(),
                    }
                }
                QueryExpr::CreateTimeSeries(_) => "CREATE HYPERTABLE ".to_string(),
                QueryExpr::AlterTable(_) => "ALTER TABLE ".to_string(),
                QueryExpr::CreateIndex(index) => format!(
                    "CREATE {}INDEX {} ON ",
                    if index.unique { "UNIQUE " } else { "" },
                    render_identifier(&index.name)
                ),
                _ => String::new(),
            };
            let rest = Some(start.as_str())
                .filter(|start| !start.is_empty())
                .and_then(|start| sql.strip_prefix(start))
                .and_then(|rest| rest.strip_prefix(old.as_str()));
            let Some(rest) = rest else {
                return Err(format!(
                    "`red restore` can't rename '{old_name}' in this definition: {sql}. Create \
                     '{new_name}' yourself and use {OPTION}"
                ));
            };
            *sql = format!("{start}{new}{rest}");
        }
        Ok(())
    }
}
