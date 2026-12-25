//! Fields that a policy lets the caller not write, where the statement does not
//! name them: a new value for `home` also changes a denied `home.city`, and a
//! new `body` changes every field of a document.

use super::*;
use reddb_rql::ast::{Expr, FieldRef, QueryExpr, UpdateQuery};
use reddb_wire::legacy::WireValue;

impl RedDBRuntime {
    /// Refuse an `UPDATE` that changes a denied field without naming it. The
    /// caller has already been checked for the names themselves.
    pub(in crate::runtime) fn check_update_fields(&self, update: &UpdateQuery) -> RedDBResult<()> {
        let Some(denied) = self.denied_columns_for("update", &update.table) else {
            return Ok(());
        };
        let mut written = BTreeSet::new();
        let mut copied = BTreeSet::new();
        for (column, value) in &update.assignment_exprs {
            written.insert(column.clone());
            match value {
                Expr::Literal { value, .. } => {
                    if let Some(json) = as_json(value) {
                        add_fields_and_texts(&mut written, column, &json);
                    }
                }
                Expr::Column {
                    field: FieldRef::TableColumn { column, .. },
                    ..
                } => {
                    copied.insert(column.clone());
                }
                // `check_results` looks into the value.
                _ => {}
            }
        }
        denied.check_written(self, &written, &copied)
    }

    /// The denied fields to look for in the values that an `UPDATE` calculates,
    /// which nobody knows before: `SET extra = CAST(note AS JSON)`.
    pub(in crate::runtime) fn denied_in_results(
        &self,
        update: &UpdateQuery,
    ) -> Option<DeniedColumns> {
        let known = |value: &Expr| matches!(value, Expr::Literal { .. } | Expr::Column { .. });
        if update
            .assignment_exprs
            .iter()
            .all(|(_, value)| known(value))
        {
            return None;
        }
        self.denied_columns_for("update", &update.table)
    }

    /// Whether a policy can deny a field inside one of `values`, which
    /// `statement` writes and the check of its text has not seen.
    pub(in crate::runtime) fn values_need_check<'a>(
        &self,
        statement: &QueryExpr,
        mut values: impl Iterator<Item = &'a Value>,
    ) -> bool {
        let (action, table) = match statement {
            QueryExpr::Insert(insert) => ("insert", &insert.table),
            QueryExpr::Update(update) => ("update", &update.table),
            _ => return false,
        };
        values.any(|value| match value {
            Value::Json(_) | Value::Blob(_) | Value::Array(_) => true,
            Value::Text(text) => looks_like_json(text),
            _ => false,
        }) && self.denied_columns_for(action, table).is_some()
    }

    /// The same for the fields that a change by row id replaces.
    pub(in crate::runtime) fn check_fields_replaced(
        &self,
        collection: &str,
        written: &BTreeSet<String>,
    ) -> RedDBResult<()> {
        match self.denied_columns_for("update", collection) {
            Some(denied) => denied.check_written(self, written, &BTreeSet::new()),
            None => Ok(()),
        }
    }

    /// Refuse new rows with a denied field inside a value: `home.city` in
    /// `home`, or any field in the `body` of a document. The names of the
    /// columns have a check of their own, before defaults are filled in.
    pub(crate) fn check_fields_inserted<'a>(
        &self,
        collection: &str,
        fields: impl Iterator<Item = (&'a str, &'a Value)>,
    ) -> RedDBResult<()> {
        let Some(denied) = self.denied_columns_for("insert", collection) else {
            return Ok(());
        };
        for (name, value) in fields {
            let path = match denied.is_container(name) {
                true => "",
                false => name,
            };
            let field = as_json(value).and_then(|json| denied.in_json(path, &json, None));
            if let Some(field) = field {
                return Err(not_written(collection, Some(&field)));
            }
        }
        Ok(())
    }

    /// [`Self::check_fields_inserted`] for rows that still have the types of the
    /// binary protocol. Only a text or bytes can hold fields there.
    pub(crate) fn check_wire_fields_inserted(
        &self,
        collection: &str,
        columns: &[String],
        rows: &[Vec<WireValue>],
    ) -> RedDBResult<()> {
        if self.denied_columns_for("insert", collection).is_none() {
            return Ok(());
        }
        let mut values = Vec::new();
        for (name, value) in rows.iter().flat_map(|row| columns.iter().zip(row)) {
            match value {
                WireValue::Text(text) if looks_like_json(text) => {
                    values.push((name.as_str(), Value::text(text.clone())));
                }
                WireValue::Bytes(bytes) => {
                    values.push((name.as_str(), Value::Blob(bytes.clone())));
                }
                _ => {}
            }
        }
        self.check_fields_inserted(
            collection,
            values.iter().map(|(name, value)| (*name, value)),
        )
    }

    /// [`Self::check_fields_inserted`] for the body of a new document.
    pub(crate) fn check_document_inserted(
        &self,
        collection: &str,
        body: &JsonValue,
    ) -> RedDBResult<()> {
        let denied = self.denied_columns_for("insert", collection);
        match denied.and_then(|denied| denied.in_json("", body, None)) {
            Some(field) => Err(not_written(collection, Some(&field))),
            None => Ok(()),
        }
    }
}

impl DeniedColumns {
    fn is_container(&self, name: &str) -> bool {
        self.container
            .is_some_and(|container| name.eq_ignore_ascii_case(container))
    }

    /// Refuse calculated values with a denied field inside. The error doesn't
    /// name it, because a value can come from a row.
    pub(in crate::runtime) fn check_results(&self, values: &[(String, Value)]) -> RedDBResult<()> {
        for (name, value) in values {
            let json = as_json(value);
            if json.is_some_and(|json| self.in_json(name, &json, None).is_some()) {
                return Err(not_written(&self.collection, None));
            }
        }
        Ok(())
    }

    /// Each name in `written` gets a new value, so everything inside it is
    /// written too. `copied` are the columns that these values come from. The
    /// answer is the same for every row and says nothing about its values.
    fn check_written(
        &self,
        runtime: &RedDBRuntime,
        written: &BTreeSet<String>,
        copied: &BTreeSet<String>,
    ) -> RedDBResult<()> {
        for name in written {
            if self.is_container(name) {
                return Err(not_written(&self.collection, None));
            }
            if self.by_name(name).is_some() {
                return Err(not_written(&self.collection, Some(name)));
            }
        }
        // A pattern like `*.city` can deny a field that only the rows show.
        let within: Vec<String> = written
            .iter()
            .chain(copied)
            .flat_map(|name| self.holders(runtime, name))
            .collect();
        let within: Vec<&String> = within.iter().collect();
        if !within.is_empty() && self.in_stored_rows(runtime, Some(&within))?.is_some() {
            return Err(not_written(&self.collection, None));
        }
        Ok(())
    }
}

/// Adds the path of every field inside `value`, which is stored as `above`.
/// Items of a list have the path of the list.
pub(in crate::runtime) fn add_fields(names: &mut BTreeSet<String>, above: &str, value: &JsonValue) {
    match value {
        JsonValue::Object(fields) => {
            for (field, value) in fields {
                let name = match above {
                    "" => field.clone(),
                    _ => format!("{above}.{field}"),
                };
                add_fields(names, &name, value);
                names.insert(name);
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                add_fields(names, above, item);
            }
        }
        _ => {}
    }
}

/// [`add_fields`], and the fields of the JSON in each text.
pub(in crate::runtime) fn add_fields_and_texts(
    names: &mut BTreeSet<String>,
    above: &str,
    value: &JsonValue,
) {
    add_fields(names, above, value);
    match value {
        JsonValue::Object(fields) => {
            for (field, value) in fields {
                let name = match above {
                    "" => field.clone(),
                    _ => format!("{above}.{field}"),
                };
                add_fields_and_texts(names, &name, value);
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                add_fields_and_texts(names, above, item);
            }
        }
        JsonValue::String(text) => {
            if let Some(json) = json_in_text(text) {
                add_fields_and_texts(names, above, &json);
            }
        }
        _ => {}
    }
}

/// `field` is one that the caller wrote. A whole document names none, and a
/// field that only the rows show is not theirs to know.
fn not_written(collection: &str, field: Option<&str>) -> RedDBError {
    let denied = match field {
        Some(field) => format!("to write column `{field}`"),
        None => "to write a column".to_string(),
    };
    RedDBError::Query(format!(
        "{DENIED_COLUMN}{denied} of `{collection}`. Set the fields you may change by name"
    ))
}
