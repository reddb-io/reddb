//! `ALTER TABLE ... RENAME COLUMN` on a table that has rows.
//!
//! A row stores its fields by name, so the rows change together with the
//! declaration. What else knows the column by its name (a unique index, a row
//! policy, another setting) would lose it, so such a rename is refused. Where
//! no row has a value, only the declaration changes.

use super::*;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::storage::unified::{EntityData, SegmentManager};
use reddb_rql::ast::{AlterOperation, AlterTableQuery};

/// The renames of a statement that change something, in their order.
pub(super) type Renames<'a> = Vec<(&'a str, &'a str)>;

/// Rename the fields of one stored row. `live` is false for an old version of
/// a row, which nobody can empty.
pub(super) fn rename_fields(
    table: &str,
    renames: &[(&str, &str)],
    live: bool,
    fields: &mut HashMap<String, Value>,
) -> RedDBResult<()> {
    for (from, to) in renames {
        let value = fields.remove(*from);
        let left_over = fields.remove(*to);
        if live && left_over.is_some_and(|value| !matches!(value, Value::Null)) {
            return Err(RedDBError::Query(format!(
                "rows of '{table}' still hold values under '{to}', which is not a column now. \
                 Choose another name, or empty it first: add the column '{to}', set it to NULL \
                 in every row and drop it"
            )));
        }
        if let Some(value) = value {
            fields.insert((*to).to_owned(), value);
        }
    }
    Ok(())
}

impl RedDBRuntime {
    /// Refuse a rename that names no column, takes the name of another one or
    /// would leave something behind that still uses the old name. A rename that
    /// was already done changes nothing, so that a script can run twice.
    pub(super) fn check_renamed_columns<'a>(
        &self,
        query: &'a AlterTableQuery,
        contract: Option<&CollectionContract>,
    ) -> RedDBResult<Renames<'a>> {
        let mut renames = Renames::new();
        let table = query.name.as_str();
        let mut columns: Vec<&str> = contract
            .iter()
            .flat_map(|contract| &contract.declared_columns)
            .map(|column| column.name.as_str())
            .collect();
        for operation in &query.operations {
            match operation {
                AlterOperation::AddColumn(column) => columns.push(&column.name),
                AlterOperation::DropColumn(name) => columns.retain(|column| column != name),
                AlterOperation::RenameColumn { from, to } => {
                    // First, so that a refusal does not tell which columns exist.
                    self.check_columns_read(table, [from, to])?;
                    if !columns.contains(&from.as_str()) {
                        if columns.contains(&to.as_str()) {
                            continue;
                        }
                        return Err(RedDBError::NotFound(format!(
                            "column '{from}' not found in collection '{table}'"
                        )));
                    }
                    if columns.contains(&to.as_str()) {
                        return Err(RedDBError::Query(format!(
                            "column '{to}' already exists in '{table}'"
                        )));
                    }
                    if !crate::reserved_fields::is_sql_timestamp_column(to) {
                        crate::reserved_fields::ensure_no_reserved_public_item_fields(
                            [to.as_str()],
                            &format!("table '{table}'"),
                        )?;
                    }
                    if let Some(user) = self.user_of_column(table, contract, from) {
                        return Err(RedDBError::Query(format!(
                            "column '{from}' of '{table}' is used by {user}, which would lose \
                             it; change that first"
                        )));
                    }
                    columns.retain(|column| column != from);
                    columns.push(to);
                    renames.push((from, to));
                }
                _ => {}
            }
        }
        Ok(renames)
    }

    /// What knows the column `from` by its name and does not follow a rename.
    fn user_of_column(
        &self,
        table: &str,
        contract: Option<&CollectionContract>,
        from: &str,
    ) -> Option<String> {
        let same = |name: &String| name.eq_ignore_ascii_case(from);
        let mut indexes = self.inner.index_store.list_indices(table).into_iter();
        if let Some(index) = indexes.find(|index| index.unique && index.columns.iter().any(same)) {
            return Some(format!("the unique index '{}'", index.name));
        }
        if self.tenant_column(table).as_ref().is_some_and(same) {
            return Some("the tenancy of the table".to_string());
        }
        for ((owner, name), policy) in self.inner.rls_policies.read().iter() {
            // The policy of another table can read this one in a subquery.
            let mentions = policy
                .source_sql
                .as_deref()
                .is_some_and(|sql| has_word(sql, from) && (owner == table || has_word(sql, table)));
            if mentions {
                return Some(format!("the row policy '{name}' of '{owner}'"));
            }
        }
        if let Some(contract) = contract {
            let ai = contract.ai_policy.iter().any(|policy| {
                policy
                    .embed
                    .iter()
                    .any(|embed| embed.fields.iter().any(same))
                    || policy
                        .moderate
                        .iter()
                        .any(|moderate| moderate.fields.iter().any(same))
                    || policy.vision.iter().any(|vision| same(&vision.image_field))
            });
            let analytics = contract.analytical_storage.iter().any(|storage| {
                same(&storage.time_key) || storage.order_by_key.as_ref().is_some_and(same)
            });
            if ai || analytics || contract.session_key.as_ref().is_some_and(same) {
                return Some("another setting of the table".to_string());
            }
        }
        None
    }

    /// Whether the rows of `query` have to change with it. An error tells that
    /// they cannot.
    pub(super) fn rename_changes_rows(
        &self,
        query: &AlterTableQuery,
        renames: &[(&str, &str)],
        contract: &CollectionContract,
        manager: &SegmentManager,
    ) -> RedDBResult<bool> {
        if renames.is_empty() || !hold_values(manager, renames)? {
            return Ok(false);
        }
        for (from, _) in renames {
            if let Some(index) = self.index_of_column(&query.name, from) {
                return Err(RedDBError::Query(format!(
                    "column '{from}' of '{0}' is used by the index '{index}'; drop the index, \
                     rename the column and create the index again",
                    query.name
                )));
            }
        }
        let ordinary = contract.declared_model == CollectionModel::TABLE
            && !contract.append_only
            && !contract.context_index_enabled
            && !self.vcs_is_versioned(&query.name)?
            && self
                .inner
                .db
                .snapshot()
                .hypertables()
                .get(&query.name)
                .is_none();
        if !ordinary {
            return Err(RedDBError::Query(format!(
                "RENAME COLUMN cannot change the rows of '{}': it works on ordinary tables, not \
                 on append-only, versioned or time-partitioned ones, on tables with a context \
                 index or on other kinds of collections. Add the new column, copy the values with \
                 UPDATE and drop the old one",
                query.name
            )));
        }
        let only_renames = query
            .operations
            .iter()
            .all(|operation| matches!(operation, AlterOperation::RenameColumn { .. }));
        if !only_renames {
            return Err(RedDBError::Query(
                "on a table with rows, RENAME COLUMN needs a statement of its own".into(),
            ));
        }
        if !self.config_bool("concurrency.locking.enabled", true) {
            return Err(RedDBError::Query(
                "renaming a column of a table with rows requires collection locking".into(),
            ));
        }
        Ok(true)
    }

    fn index_of_column(&self, table: &str, column: &str) -> Option<String> {
        let mut indexes = self.inner.index_store.list_indices(table).into_iter();
        indexes
            .find(|index| {
                let mut columns = index.columns.iter();
                columns.any(|name| name.eq_ignore_ascii_case(column))
            })
            .map(|index| index.name)
    }

    /// What still has the old name after the rename and has to be created again.
    pub(super) fn left_with_old_name(&self, table: &str, renames: &[(&str, &str)]) -> Vec<String> {
        let quoted = format!("{:?}", table.to_lowercase());
        let mut left = Vec::new();
        for (from, _) in renames {
            if let Some(index) = self.index_of_column(table, from) {
                left.push(format!("the index '{index}' still names '{from}'"));
            }
            let column = format!("column: {:?}", from.to_lowercase());
            let mut views: Vec<String> = self
                .inner
                .views
                .read()
                .values()
                .filter(|view| {
                    let body = format!("{:?}", view.query).to_lowercase();
                    body.contains(&column) && body.contains(&quoted)
                })
                .map(|view| format!("the view '{}' still names '{from}'", view.name))
                .collect();
            views.sort();
            left.extend(views);
        }
        left
    }
}

/// Whether a stored row has a value under one of the names.
fn hold_values(manager: &SegmentManager, renames: &[(&str, &str)]) -> RedDBResult<bool> {
    let mut found = false;
    manager.try_for_each_entity(usize::MAX, |entity| {
        let mut entity = entity.clone();
        manager.restore_owned_row_schemas(std::iter::once(&mut entity));
        found = match &entity.data {
            EntityData::Row(row) => row.iter_fields().any(|(name, value)| {
                !matches!(value, Value::Null)
                    && renames
                        .iter()
                        .any(|(from, to)| name == *from || name == *to)
            }),
            // Not a table row, so nothing here can tell.
            _ => true,
        };
        !found
    })?;
    Ok(found)
}

/// Whether `sql` has `word` as a name of its own, in any case.
fn has_word(sql: &str, word: &str) -> bool {
    sql.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
        .any(|part| part.eq_ignore_ascii_case(word))
        // A quoted name can have other characters.
        || (word.contains(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
            && sql.to_lowercase().contains(&word.to_lowercase()))
}

#[cfg(test)]
#[path = "rename_column_tests.rs"]
mod tests;
