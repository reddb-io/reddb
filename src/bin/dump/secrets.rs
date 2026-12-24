//! Passwords and secrets are not in a dump. `red restore` leaves them empty and
//! says where, so that nobody takes `***` for a working secret.

use std::collections::BTreeMap;

use reddb::json::{Map, Value as JsonValue};
use reddb::RedDBRuntime;
use reddb_rql::ast::InsertEntityType;

/// Stands in a dump for a value that isn't in it.
const MARK: &str = "$secret";
/// What earlier versions wrote instead. An ordinary text can say the same.
const STARS: &str = "***";

pub(super) fn mark() -> JsonValue {
    JsonValue::Object([(MARK.to_string(), JsonValue::Null)].into_iter().collect())
}

pub(super) fn is_mark(value: &JsonValue) -> bool {
    value
        .as_object()
        .is_some_and(|map| map.len() == 1 && map.get(MARK) == Some(&JsonValue::Null))
}

/// How many values in `value`, also in an array, are what `is_it` looks for.
fn count(value: &JsonValue, is_it: fn(&JsonValue) -> bool) -> usize {
    match value.as_object().and_then(|map| map.get("$array")) {
        Some(JsonValue::Array(items)) => items.iter().map(|item| count(item, is_it)).sum(),
        _ => usize::from(is_it(value)),
    }
}

pub(super) fn marks(value: &JsonValue) -> usize {
    count(value, is_mark)
}

fn is_stars(value: &JsonValue) -> bool {
    value.as_str() == Some(STARS)
}

fn stars_to_marks(value: &mut JsonValue) {
    if is_stars(value) {
        *value = mark();
    } else if let JsonValue::Object(map) = value {
        if let Some(JsonValue::Array(items)) = map.get_mut("$array") {
            items.iter_mut().for_each(stars_to_marks);
        }
    }
}

/// The secrets of one line.
pub(crate) enum Found {
    /// The names of the fields that stay empty.
    Empty(Vec<String>),
    /// A key or a setting without its value is no use.
    LeaveOut(String),
}

#[derive(Default)]
pub(crate) struct Secrets {
    /// The dump comes from a version that wrote `***`.
    only_stars: bool,
    declared: BTreeMap<String, Vec<String>>,
    empty: BTreeMap<String, usize>,
    left_out: Vec<String>,
    unclear: usize,
}

impl Secrets {
    pub(crate) fn new(only_stars: bool) -> Self {
        Self {
            only_stars,
            ..Self::default()
        }
    }

    /// Look for secrets in `fields`, and mark those that are only `***`.
    pub(crate) fn find(
        &mut self,
        rt: &RedDBRuntime,
        collection: &str,
        entity_type: InsertEntityType,
        fields: &mut Map<String, JsonValue>,
    ) -> Found {
        let is_setting = collection == "red.config";
        // `SET CONFIG name = SECRET('...')` stores the stars themselves.
        if self.only_stars || is_setting {
            let declared = self
                .declared
                .entry(collection.to_string())
                .or_insert_with(|| secret_columns(rt, collection));
            for (name, value) in fields.iter_mut() {
                if is_setting || declared.contains(name) {
                    stars_to_marks(value);
                } else {
                    self.unclear += count(value, is_stars);
                }
            }
        }
        if is_setting || matches!(entity_type, InsertEntityType::Kv) {
            let value = fields.get("value").unwrap_or(&JsonValue::Null);
            let key = fields.get("key").and_then(|key| key.as_str());
            let key = key.unwrap_or_default();
            let name = if is_setting {
                format!("setting {key}")
            } else {
                format!("{collection}.{key}")
            };
            return if is_mark(value) {
                Found::LeaveOut(name)
            } else {
                Found::Empty((marks(value) > 0).then_some(name).into_iter().collect())
            };
        }
        Found::Empty(
            fields
                .iter()
                .filter(|(_, value)| marks(value) > 0)
                .map(|(name, _)| format!("{collection}.{name}"))
                .collect(),
        )
    }

    pub(crate) fn left_out(&mut self, key: String) {
        self.left_out.push(key);
    }

    pub(crate) fn restored(&mut self, empty: Vec<String>) {
        for field in empty {
            *self.empty.entry(field).or_default() += 1;
        }
    }

    pub(crate) fn note(&self) -> Option<String> {
        (self.unclear > 0).then(|| {
            format!(
                "{} value(s) in this dump are `{STARS}`. An earlier version of `red dump` wrote \
                 this for a secret outside a SECRET or PASSWORD column",
                self.unclear
            )
        })
    }

    /// What the user has to do before the database is complete.
    pub(crate) fn to_set(&self) -> Option<String> {
        let mut places: Vec<String> = self
            .empty
            .iter()
            .map(|(field, rows)| format!("{field} (empty in {rows} row(s))"))
            .collect();
        places.extend(
            self.left_out
                .iter()
                .map(|key| format!("{key} (not created)")),
        );
        (!places.is_empty()).then(|| {
            format!(
                "passwords and secrets aren't in a dump. Set these again: {}. The rows are in the \
                 database already, so don't import this file a second time",
                places.join(", ")
            )
        })
    }
}

fn secret_columns(rt: &RedDBRuntime, collection: &str) -> Vec<String> {
    let contract = rt.db().collection_contract(collection);
    contract
        .iter()
        .flat_map(|contract| &contract.declared_columns)
        .filter(|column| {
            let declared = column.sql_type.as_ref().map(ToString::to_string);
            let declared = declared.unwrap_or_else(|| column.data_type.clone());
            let declared = declared.to_ascii_uppercase();
            declared.contains("SECRET") || declared.contains("PASSWORD")
        })
        .map(|column| column.name.clone())
        .collect()
}
