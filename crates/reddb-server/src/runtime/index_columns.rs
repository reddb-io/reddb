//! The columns of an index whose name is a keyword.
//!
//! Without quotes, a condition reads `level` in lower case, however it is
//! written. An index must have the same name: under another one no query finds
//! it, and `UNIQUE` refuses nothing. Up to v1.62.26 it was stored as `LEVEL`.
use super::index_store::{
    index_field_value_from_entity, unique_index_key, IndexMethodKind, RegisteredIndex,
};
use super::{RedDBError, RedDBResult, RedDBRuntime};
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::storage::EntityId;
use reddb_rql::ast::{CreateIndexQuery, IndexMethod};
use reddb_types::Value;
use std::borrow::Cow;
use std::collections::HashMap;

/// What the rows say about an index with a column name in capitals.
enum Found {
    Nothing,
    /// Rows have the name in lower case only.
    Name,
    /// A row has the name in capitals.
    Capitals,
    Duplicate(EntityId, EntityId),
}

impl RedDBRuntime {
    /// The statement with the names under which its columns are stored.
    pub(super) fn name_index_columns<'a>(
        &self,
        query: &'a CreateIndexQuery,
    ) -> RedDBResult<Cow<'a, CreateIndexQuery>> {
        if query.keyword_columns.is_empty() {
            return Ok(Cow::Borrowed(query));
        }
        let Some(contract) = self.db().collection_contract_arc(&query.table) else {
            return Ok(Cow::Borrowed(query));
        };
        let exists = |index: &RegisteredIndex| index.name == query.name;
        if query.if_not_exists
            && self
                .index_store_ref()
                .list_indices(&query.table)
                .iter()
                .any(exists)
        {
            return Ok(Cow::Borrowed(query));
        }
        let mut named = query.clone();
        for column in &mut named.columns {
            if query.keyword_columns.contains(column) {
                *column = column_name(&contract, column)?;
            }
        }
        Ok(Cow::Owned(named))
    }

    /// Build the indexes again that an older version stored under a keyword in
    /// capitals. Runs once when the database opens, before the first request.
    ///
    /// An index that can't be repaired stays as it is, with a line in the log:
    /// the database must open. The next start tries again.
    pub(super) fn repair_keyword_indexes(&self) {
        if self.db().options().read_only
            || self.write_gate().is_read_only()
            // The primary sends its repaired index.
            || self.write_gate().is_replica()
        {
            return;
        }
        for index in self.index_store_ref().list_all_indices() {
            let columns: Vec<String> = index.columns.iter().map(|name| read_name(name)).collect();
            // An index of the server, such as the one of a tenant column, has
            // the name of its rule.
            if columns == index.columns || index.name.starts_with("__") {
                continue;
            }
            if let Err(error) = self.repair_keyword_index(&index, columns) {
                let message = format!(
                    "index '{}' on '{}' could not be repaired: its column is stored as ({}), so \
                     queries don't use it and UNIQUE refuses nothing: {error}",
                    index.name,
                    index.collection,
                    index.columns.join(", ")
                );
                say(&message);
                self.index_store_ref().unrepaired.write().push(index);
            }
        }
    }

    /// Whether the last start left `index` under a wrong column name.
    pub(super) fn is_unrepaired_index(&self, index: &RegisteredIndex) -> bool {
        let unrepaired = self.index_store_ref().unrepaired.read();
        unrepaired.iter().any(|other| {
            other.name == index.name
                && other.collection == index.collection
                && other.columns == index.columns
        })
    }

    fn repair_keyword_index(
        &self,
        index: &RegisteredIndex,
        mut columns: Vec<String>,
    ) -> RedDBResult<()> {
        let Some(manager) = self.db().store().get_collection(&index.collection) else {
            return Ok(());
        };
        let Some(contract) = self.db().collection_contract_arc(&index.collection) else {
            return Ok(());
        };
        let is_document = contract.declared_model == CollectionModel::Document;
        let is_table = contract.declared_model.is_table();
        for (column, stored) in columns.iter_mut().zip(&index.columns) {
            if is_declared(&contract, split_root(stored).0) {
                // `"LEVEL"` in quotes, in the table and in the index.
                column.clone_from(stored);
            } else if column != stored {
                *column = column_name(&contract, column)?;
            }
        }
        if columns == index.columns {
            return Ok(());
        }
        // The declaration of a table says which column is right. Which field
        // of a document is right, only the rows say.
        let by_rows: Vec<(&String, &String)> = index
            .columns
            .iter()
            .zip(&columns)
            .filter(|(stored, name)| stored != name && !is_table)
            .collect();
        say(&format!(
            "index '{}' on '{}' has a column name in capitals: checking {} rows, then building it \
             again as ({})",
            index.name,
            index.collection,
            manager.count(),
            columns.join(", ")
        ));
        let refuses =
            index.unique && matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree);
        let snapshots = self.snapshot_manager();
        let own_xids = self.own_transaction_xids();
        let mut found = Found::Nothing;
        let mut seen = HashMap::new();
        manager
            .rows(crate::storage::Versions::All)
            .each(|entity| {
                let Some(row) = entity.data.as_row() else {
                    return true;
                };
                if !snapshots.row_reserves_unique_key(entity.xmin, entity.xmax, &own_xids) {
                    return true;
                }
                let value = |column: &str| {
                    index_field_value_from_entity(
                        column,
                        is_document,
                        entity.logical_id(),
                        |field| row.get_field(field),
                    )
                };
                if by_rows.iter().any(|(stored, _)| value(stored).is_some()) {
                    found = Found::Capitals;
                    return false;
                }
                if by_rows.iter().any(|(_, name)| value(name).is_some()) {
                    found = Found::Name;
                }
                if refuses {
                    let fields: Vec<(String, Value)> = columns
                        .iter()
                        .filter_map(|column| Some((column.clone(), value(column)?.into_owned())))
                        .collect();
                    if let Some(key) = unique_index_key(&columns, &fields) {
                        let key = *blake3::hash(&key).as_bytes();
                        if let Some(earlier) = seen.insert(key, entity.id) {
                            found = Found::Duplicate(earlier, entity.id);
                            return false;
                        }
                    }
                }
                true
            })
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        drop(seen);
        match found {
            // Somebody named the field `"LEVEL"` on purpose.
            Found::Capitals => return Ok(()),
            Found::Nothing if !by_rows.is_empty() => {
                return Err(RedDBError::Query(format!(
                    "no row has a field {} yet, so its right name isn't known",
                    columns.join(", ")
                )))
            }
            Found::Duplicate(earlier, later) => {
                return Err(RedDBError::Query(format!(
                    "rows {} and {} share the same ({}) key",
                    earlier.raw(),
                    later.raw(),
                    columns.join(", ")
                )))
            }
            Found::Nothing | Found::Name => {}
        }
        let query = CreateIndexQuery {
            concurrently: false,
            name: index.name.clone(),
            table: index.collection.clone(),
            columns,
            keyword_columns: Vec::new(),
            method: match index.method {
                IndexMethodKind::Hash => IndexMethod::Hash,
                IndexMethodKind::BTree => IndexMethod::BTree,
                IndexMethodKind::Bitmap => IndexMethod::Bitmap,
                IndexMethodKind::Cron => IndexMethod::Cron,
                IndexMethodKind::H3 { resolution } => IndexMethod::H3 { resolution },
            },
            unique: index.unique,
            if_not_exists: false,
        };
        if let Err(error) = self.create_index("CREATE INDEX", &query, true) {
            let indexes = self.index_store_ref().list_indices(&index.collection);
            if !indexes.iter().any(|other| other.name == index.name) {
                // The failed build removed it. The next start needs it.
                self.append_runtime_index_descriptor(index)?;
            }
            return Err(error);
        }
        Ok(())
    }
}

fn is_declared(contract: &CollectionContract, name: &str) -> bool {
    let columns = &contract.declared_columns;
    columns.iter().any(|column| column.name == name)
}

/// The name under which `contract` stores `column`, which starts with a keyword
/// without quotes and is in lower case.
fn column_name(contract: &CollectionContract, column: &str) -> RedDBResult<String> {
    let (root, path) = split_root(column);
    // Two columns of a table can't differ only in case.
    let mut columns = contract.declared_columns.iter();
    match columns.find(|declared| declared.name.eq_ignore_ascii_case(root)) {
        Some(declared) => Ok(format!("{}{path}", declared.name)),
        None if contract.declared_model.is_table() => Err(RedDBError::Query(format!(
            "table '{}' declares no column {root}, which is also a SQL keyword; write its name in \
             double quotes, exactly as the rows have it",
            contract.name
        ))),
        None => Ok(column.to_string()),
    }
}

/// The server opens the database before it starts its log.
fn say(message: &str) {
    if tracing::dispatcher::has_been_set() {
        tracing::warn!("{message}");
    } else {
        eprintln!("WARN {message}");
    }
}

/// The first name of a path, and the rest with its dot.
pub(super) fn split_root(column: &str) -> (&str, &str) {
    column.split_at(column.find('.').unwrap_or(column.len()))
}

/// Whether the parser can have given `name` for a keyword without quotes.
pub(super) fn is_keyword_in_capitals(name: &str) -> bool {
    name.bytes().any(|byte| byte.is_ascii_uppercase())
        && !name.bytes().any(|byte| byte.is_ascii_lowercase())
        && reddb_rql::lexer::is_keyword_or_special_token(name)
}

/// The name that a condition reads for `column` as an older version stored it.
///
/// Only the first name of a path counts: the lookup of the others ignores case,
/// so `meta.LEVEL` has the right values.
fn read_name(column: &str) -> String {
    let (root, _) = split_root(column);
    if !is_keyword_in_capitals(root) {
        return column.to_string();
    }
    let name = |part: &str| {
        if part.bytes().any(|byte| byte.is_ascii_lowercase()) {
            part.to_string()
        } else {
            part.to_ascii_lowercase()
        }
    };
    column.split('.').map(name).collect::<Vec<_>>().join(".")
}

#[cfg(test)]
mod tests {
    use super::read_name;

    #[test]
    fn only_a_keyword_in_capitals_gets_another_name() {
        for (stored, read) in [
            ("LEVEL", "level"),
            ("K", "k"),
            ("meta.LEVEL", "meta.LEVEL"),
            ("DATA.LEVEL", "data.level"),
            ("DATA.code", "data.code"),
            ("level", "level"),
            ("Level", "Level"),
            ("CODE", "CODE"),
            ("SKU.level", "SKU.level"),
        ] {
            assert_eq!(read_name(stored), read);
        }
    }
}
