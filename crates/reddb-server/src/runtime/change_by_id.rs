//! What SQL refuses about the columns of an `UPDATE`, for a call that names the
//! row by its id (HTTP, gRPC, MCP). `check_change_by_id` has the rules about the
//! whole collection.

use std::borrow::Cow;
use std::collections::BTreeSet;

use crate::application::entity::PatchEntityInput;
use crate::application::patch_payload::{fields_or_orders, possible_document_fields};
use crate::catalog::CollectionModel;
use crate::json::Value as JsonValue;
use crate::runtime::authz::denied_columns::{add_fields, add_fields_and_texts};
use crate::{RedDBError, RedDBResult, RedDBRuntime};

impl RedDBRuntime {
    /// Call it before the row is looked up: the refusal must not tell whether
    /// the row exists.
    pub(crate) fn check_patch_by_id(&self, input: &PatchEntityInput) -> RedDBResult<()> {
        self.check_change_by_id(reddb_rql::ast::PolicyAction::Update, &input.collection)?;
        let contract = self.db().collection_contract_arc(&input.collection);
        let model = contract.as_ref().map(|contract| contract.declared_model);
        let columns = patched_columns(input, model == Some(CollectionModel::Document));
        crate::reserved_fields::ensure_not_moderation_mark(
            columns.iter().map(String::as_str),
            &input.collection,
        )?;
        self.check_update_columns(&input.collection, &columns)?;
        let replaced = replaced_fields(input, model == Some(CollectionModel::Document));
        self.check_fields_replaced(&input.collection, &replaced)?;
        if model == Some(CollectionModel::Document) && input.operations.is_empty() {
            // What such a name means depends on the document, and so does the answer.
            self.check_columns_read(&input.collection, fields_or_orders(&input.payload))?;
        }
        if model == Some(CollectionModel::KV)
            && columns.iter().any(|name| name.eq_ignore_ascii_case("key"))
        {
            return Err(RedDBError::Query(
                "KV key cannot be updated; delete and insert a new key instead".to_string(),
            ));
        }
        let identity = contract
            .iter()
            .filter_map(|contract| contract.table_def.as_ref())
            .flat_map(|table| &table.columns)
            .find(|column| {
                column
                    .metadata
                    .get("identity_generation")
                    .is_some_and(|mode| mode == "ALWAYS")
                    && columns.contains(&column.name)
            });
        match identity {
            Some(column) => Err(RedDBError::Query(format!(
                "cannot update identity column '{}' to a non-default value",
                column.name
            ))),
            None => Ok(()),
        }
    }
}

/// The columns and nested fields that a patch names, as a policy names them:
/// `salary`, `address`, `address.city`. A field of a document is also
/// `body.salary`.
fn patched_columns(input: &PatchEntityInput, document: bool) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for operation in &input.operations {
        let Some((root, path)) = operation.path.split_first() else {
            continue;
        };
        match root.as_str() {
            "metadata" => {}
            "fields" | "named" | "properties" => {
                add_path(&mut names, path, operation.value.as_ref())
            }
            "body" if document => {
                if path.is_empty() {
                    names.insert(root.clone());
                }
                add_path(&mut names, path, operation.value.as_ref());
            }
            _ => {
                names.insert(root.clone());
            }
        }
    }
    if let Some(fields) = input.payload.get("fields") {
        add_fields(&mut names, "", fields);
    }
    if document {
        // Without operations the whole payload is a merge patch.
        if input.operations.is_empty() {
            match &input.payload {
                JsonValue::Object(_) => add_fields(&mut names, "", &input.payload),
                _ => {
                    names.insert("body".to_string());
                }
            }
        }
        let inside: Vec<_> = names
            .iter()
            .map(|name| match name.strip_prefix("body.") {
                Some(field) => field.to_string(),
                None => format!("body.{name}"),
            })
            .collect();
        names.extend(inside);
    }
    names
}

/// `path` and everything above it, then the fields inside `value`.
fn add_path(names: &mut BTreeSet<String>, path: &[String], value: Option<&JsonValue>) {
    let mut name = String::new();
    for part in path {
        if !name.is_empty() {
            name.push('.');
        }
        name.push_str(part);
        names.insert(name.clone());
    }
    if let Some(value) = value {
        add_fields(names, &name, value);
    }
}

/// The fields that a patch gives a new value, with all that is inside. Unlike
/// in [`patched_columns`], a field that only holds the changed one is left out:
/// `home.zip` in a merge patch leaves `home.city` alone.
fn replaced_fields(input: &PatchEntityInput, document: bool) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let mut replace = |path: String, value: Option<&JsonValue>| {
        if let Some(value) = value {
            add_fields_and_texts(&mut names, &path, value);
        }
        if !path.is_empty() {
            names.insert(path);
        }
    };
    for operation in &input.operations {
        let Some((root, path)) = operation.path.split_first() else {
            continue;
        };
        let value = operation.value.as_ref();
        match root.as_str() {
            "metadata" => {}
            "fields" | "named" | "properties" => replace(path.join("."), value),
            "body" if document && !path.is_empty() => replace(path.join("."), value),
            _ => replace(root.clone(), value),
        }
    }
    let mut merged = Vec::new();
    if let Some(JsonValue::Object(fields)) = input.payload.get("fields") {
        for (name, value) in fields {
            if document && name == "body" {
                merged.push(Cow::Borrowed(value));
            } else {
                replace(name.clone(), Some(value));
            }
        }
    }
    if document && input.operations.is_empty() {
        merged.extend(possible_document_fields(&input.payload));
    }
    for patch in merged {
        add_merged(&mut names, "", &patch);
    }
    names
}

/// A merge patch goes into the objects that are there and replaces the rest.
fn add_merged(names: &mut BTreeSet<String>, above: &str, patch: &JsonValue) {
    match patch {
        JsonValue::Object(fields) if above.is_empty() || !fields.is_empty() => {
            for (field, value) in fields {
                let name = match above {
                    "" => field.clone(),
                    _ => format!("{above}.{field}"),
                };
                add_merged(names, &name, value);
            }
        }
        _ if above.is_empty() => {
            names.insert("body".to_string());
        }
        _ => {
            add_fields_and_texts(names, above, patch);
            names.insert(above.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::entity::{PatchEntityOperation, PatchEntityOperationType};
    use crate::storage::EntityId;

    fn names(payload: &str, operations: &[(&str, &str)], document: bool) -> Vec<String> {
        let input = input(payload, operations);
        patched_columns(&input, document).into_iter().collect()
    }

    fn input(payload: &str, operations: &[(&str, &str)]) -> PatchEntityInput {
        let json = |text: &str| crate::json::from_str::<JsonValue>(text).expect("json");
        PatchEntityInput {
            collection: "t".to_string(),
            id: EntityId::new(1),
            payload: json(payload),
            operations: operations
                .iter()
                .map(|(path, value)| PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: path.split('/').map(str::to_string).collect(),
                    value: Some(json(value)),
                })
                .collect(),
        }
    }

    #[test]
    fn a_patch_with_a_lifetime_names_the_fields_that_it_replaces() {
        let replaced = |payload: &str| -> Vec<String> {
            replaced_fields(&input(payload, &[]), true)
                .into_iter()
                .collect()
        };
        assert_eq!(replaced(r#"{"body":{"a":{"b":1}}}"#), ["a.b"]);
        // The lifetime beside `body` leaves the fields where they are.
        for lifetime in [r#""ttl":"30m""#, r#""ttl_ms":5,"expires_at":9"#] {
            let names = replaced(&format!(r#"{{"body":{{"a":{{"b":1}}}},{lifetime}}}"#));
            assert!(names.contains(&"a.b".to_string()), "{lifetime}: {names:?}");
        }
        // A document can have a field of that name.
        assert_eq!(replaced(r#"{"a":1,"ttl":5}"#), ["a", "ttl"]);
        assert!(replaced(r#"{"body":5,"ttl":5}"#).contains(&"body".to_string()));
    }

    #[test]
    fn a_patch_names_every_column_it_writes() {
        assert_eq!(names(r#"{"fields":{"a":1,"b":2}}"#, &[], false), ["a", "b"]);
        assert_eq!(
            names("{}", &[("fields/a", "1"), ("metadata/x", "1")], false),
            ["a"]
        );
        assert_eq!(names("{}", &[("weight", "1")], false), ["weight"]);
        // The rest of the payload writes no column of a table.
        assert!(names(r#"{"a":1,"metadata":{"b":1}}"#, &[], false).is_empty());
        assert_eq!(
            names(
                r#"{"fields":{"c":1}}"#,
                &[("fields/a/b", r#"{"d":1}"#)],
                false
            ),
            ["a", "a.b", "a.b.d", "c"]
        );
    }

    #[test]
    fn every_field_that_a_patch_can_change_is_named_before_the_document_is_read() {
        use crate::application::patch_payload::{document_fields, lifetime_orders};

        let payloads = [
            r#"{"a":{"b":1}}"#,
            r#"{"a":1,"ttl":5}"#,
            r#"{"a":1,"ttl":{"c":1},"expires_at":9}"#,
            r#"{"ttl":"30m"}"#,
            r#"{"ttl":5,"expires_at":9}"#,
            r#"{"body":{"a":{"b":1}}}"#,
            r#"{"body":{"a":{"b":1}},"ttl":"30m"}"#,
            r#"{"body":{"a":1,"ttl":7},"ttl_ms":5,"_expires_at":9}"#,
            r#"{"body":{"a":1},"c":2,"ttl":5}"#,
            r#"{"body":{},"ttl":5}"#,
            r#"{"body":5,"ttl":5}"#,
            r#"{"body":5,"ttl":5,"expires_at":9}"#,
            r#"{"body":null,"ttl":5}"#,
            r#"{"fields":{"a":1},"ttl":5}"#,
            r#"{"fields":{"a":1},"body":{"c":{"d":1}},"ttl":5,"expires_at":9}"#,
            r#"{"fields":3,"ttl":5}"#,
            r#"{"metadata":{"m":1},"a":1,"ttl":5}"#,
            "{}",
            "5",
        ];
        let documents = [
            "{}",
            r#"{"a":1}"#,
            r#"{"ttl":1}"#,
            r#"{"expires_at":1}"#,
            r#"{"a":{"b":2},"ttl":1,"expires_at":1}"#,
            r#"{"body":1,"ttl_ms":1,"_expires_at":1}"#,
        ];
        let mut changes = 0;
        for payload in payloads {
            let input = input(payload, &[]);
            let named = replaced_fields(&input, true);
            for document in documents {
                let stored: JsonValue = crate::json::from_str(document).expect("json");
                let orders = lifetime_orders(&input.payload, &stored);
                let mut changed = BTreeSet::new();
                add_merged(&mut changed, "", &document_fields(&input.payload, &orders));
                changes += changed.len();
                assert!(
                    changed.is_subset(&named),
                    "{payload} on {document}: {changed:?} is not all in {named:?}"
                );
            }
        }
        assert!(changes > 0, "no payload changed a field");
    }

    #[test]
    fn a_patch_of_a_document_names_its_fields_with_and_without_body() {
        let cases: [(&str, &[(&str, &str)]); 6] = [
            (r#"{"a":{"b":1}}"#, &[]),
            (r#"{"body":{"a":{"b":1}}}"#, &[]),
            ("{}", &[("body/a/b", "1")]),
            ("{}", &[("body/a", r#"{"b":1}"#)]),
            ("{}", &[("body", r#"{"a":{"b":1}}"#)]),
            ("{}", &[("fields/a/b", "1")]),
        ];
        for (payload, operations) in cases {
            let names = names(payload, operations, true);
            for name in ["a", "a.b", "body.a", "body.a.b"] {
                assert!(
                    names.iter().any(|found| found == name),
                    "{payload} {operations:?}: {name} is not in {names:?}"
                );
            }
        }
    }
}
