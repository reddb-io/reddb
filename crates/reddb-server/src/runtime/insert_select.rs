//! The rows that `INSERT INTO ... SELECT` takes from its SELECT.
//!
//! The values go to the target by position. `SELECT *` over a stored collection
//! or over another SELECT also gives system fields and sorts its columns, so
//! its positions are not those of the statement. Such rows are read by name.

use super::{RedDB, RedDBRuntime};
use crate::physical::CollectionContract;
use crate::reserved_fields::{is_reserved_public_item_field, is_sql_timestamp_column};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::{Expr, FieldRef, Projection, QueryExpr, SelectItem, TableQuery, TableSource};
use reddb_rql::sql_lowering::render_expr_label;
use reddb_types::Value;
use std::collections::HashSet;

fn unknown_order() -> RedDBError {
    RedDBError::Query(
        "INSERT ... SELECT * needs a source with declared columns; name the columns in the SELECT"
            .into(),
    )
}

/// Whether the server fills the column itself and refuses a value for it, as in
/// a table `WITH timestamps = true`.
pub(super) fn is_set_by_server(contract: &CollectionContract, column: &str) -> bool {
    contract.timestamps_enabled && is_sql_timestamp_column(column)
}

impl RedDBRuntime {
    /// Runs `select`, and gives the number of its columns and its rows, with
    /// the values in the order of the statement.
    pub(super) fn rows_to_insert(
        &self,
        select: &QueryExpr,
    ) -> RedDBResult<(usize, Vec<Vec<Value>>)> {
        let db = self.inner.db.snapshot();
        let read = self.rewrite_view_refs(select.clone())?;
        // The errors of the SELECT itself come first.
        let result = self.execute_query_expr(select.clone())?.result;
        let names = if self.gives_columns_in_order(&db, &read) {
            let has = |name: &str| result.columns.iter().any(|column| column == name);
            if is_star(&read) && (result.columns.is_empty() || has("rid") && has("rcollection")) {
                return Err(unknown_order());
            }
            result.columns.clone()
        } else {
            self.column_names(&db, &read, Some(&result))
                .ok_or_else(unknown_order)?
        };
        self.refuse_undeclared_values(&db, &read, &names, &result.records)?;
        let mut seen = HashSet::new();
        if names.iter().any(|name| !seen.insert(name)) {
            return Err(RedDBError::Query(
                "INSERT SELECT needs distinct output names; assign aliases to repeated names"
                    .into(),
            ));
        }
        let rows = result
            .records
            .iter()
            .map(|record| {
                names
                    .iter()
                    .map(|name| record.get(name).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        Ok((names.len(), rows))
    }

    /// A row can have fields that its table doesn't declare. `SELECT *` gives
    /// them no place, so their values would be lost without a word.
    fn refuse_undeclared_values(
        &self,
        db: &RedDB,
        select: &QueryExpr,
        declared: &[String],
        records: &[UnifiedRecord],
    ) -> RedDBResult<()> {
        let Some(table) = whole_table(select) else {
            return Ok(());
        };
        let Some(contract) = db.collection_contract_arc(table) else {
            return Ok(());
        };
        if contract.declared_columns.is_empty() {
            return Ok(());
        }
        let declared: HashSet<&str> = declared.iter().map(String::as_str).collect();
        let is_lost = |record: &UnifiedRecord, name: &str, value: &Value| {
            if *value == Value::Null
                || declared.contains(name)
                || is_reserved_public_item_field(name)
            {
                return false;
            }
            // The server also gives its own value under these names, unless the
            // row has a field of that name.
            match name {
                _ if is_set_by_server(&contract, name) => false,
                "collection" => record.get("rcollection") != Some(value),
                "kind" => record.get("rkind") != Some(value),
                "created_at" => record.get("rcreated_at") != Some(value),
                "updated_at" => record.get("rupdated_at") != Some(value),
                // The server takes this value from one of these two fields.
                "tenant" => record.get("tenant_id") != Some(value),
                _ => true,
            }
        };
        for record in records {
            let mut fields = record.iter_fields();
            if let Some((name, _)) = fields.find(|(name, value)| is_lost(record, name, value)) {
                return Err(RedDBError::Query(format!(
                    "column \"{name}\" is not declared in \"{table}\"; name the columns in the SELECT"
                )));
            }
        }
        Ok(())
    }

    /// Whether the result of `select` lists its columns as the statement does.
    fn gives_columns_in_order(&self, db: &RedDB, select: &QueryExpr) -> bool {
        if !is_star(select) {
            return true;
        }
        let QueryExpr::Table(table) = select else {
            return false;
        };
        match &table.source {
            Some(TableSource::Subquery(_)) => false,
            Some(TableSource::SetOperation { left, right, .. }) => {
                self.gives_columns_in_order(db, left) && self.gives_columns_in_order(db, right)
            }
            // A list of the server, such as `red.collections`, has no contract.
            None | Some(TableSource::Name(_)) => db.collection_contract_arc(&table.table).is_none(),
            Some(_) => true,
        }
    }

    /// The names of the columns of `select`, in the order of the statement.
    /// `None` if they can't be told. With `result`, the rows that `select`
    /// gave, a name that no row has counts as unknown: the value of that column
    /// would be lost.
    fn column_names(
        &self,
        db: &RedDB,
        select: &QueryExpr,
        result: Option<&UnifiedResult>,
    ) -> Option<Vec<String>> {
        let items = match select {
            QueryExpr::Table(table) if is_star(select) => {
                return self.source_names(db, table, result);
            }
            QueryExpr::Table(table) => &table.select_items,
            QueryExpr::Join(join) if !is_star(select) => &join.return_items,
            _ => return None,
        };
        // Without rows there is nothing to lose.
        let result = result.filter(|result| !result.records.is_empty());
        let given = |name: &String| {
            result.is_none_or(|result| {
                result.columns.contains(name)
                    || result.records.iter().any(|row| row.get(name).is_some())
            })
        };
        items
            .iter()
            .map(|item| {
                let SelectItem::Expr { expr, alias } = item else {
                    return None;
                };
                if let Some(alias) = alias {
                    return Some(alias.clone()).filter(given);
                }
                let label = Some(render_expr_label(expr)).filter(given);
                label.or_else(|| match expr {
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    } => Some(column.clone()).filter(given),
                    _ => None,
                })
            })
            .collect::<Option<Vec<_>>>()
            .filter(|names| !names.is_empty())
    }

    /// The same for the FROM of a `SELECT *`.
    fn source_names(
        &self,
        db: &RedDB,
        table: &TableQuery,
        result: Option<&UnifiedResult>,
    ) -> Option<Vec<String>> {
        match &table.source {
            None | Some(TableSource::Name(_)) => {
                let contract = db.collection_contract_arc(&table.table)?;
                if contract.declared_columns.is_empty() {
                    // A materialized view is a collection without a list.
                    let select = self.view_select(&table.table).ok()??;
                    return self.column_names(db, &select, result);
                }
                let names = contract.declared_columns.iter().map(|column| &column.name);
                let own = names.filter(|name| !is_set_by_server(&contract, name));
                Some(own.cloned().collect())
            }
            Some(TableSource::Subquery(select)) => self.column_names(db, select, result),
            Some(TableSource::SetOperation { left, right, .. }) => {
                // The executor joins the two sides by position, so a side with
                // the wrong order can't be put right afterwards.
                let in_order =
                    self.gives_columns_in_order(db, left) && self.gives_columns_in_order(db, right);
                in_order.then(|| self.column_names(db, left, result))?
            }
            Some(TableSource::Values { columns, .. }) => Some(columns.clone()),
            Some(TableSource::Unnest {
                column, ordinality, ..
            }) => Some(std::iter::once(column).chain(ordinality).cloned().collect()),
            Some(_) => None,
        }
    }
}

/// The table whose rows `select` gives with all their fields.
fn whole_table(select: &QueryExpr) -> Option<&str> {
    let QueryExpr::Table(table) = select else {
        return None;
    };
    match &table.source {
        _ if !is_star(select) => None,
        None | Some(TableSource::Name(_)) => Some(&table.table),
        Some(TableSource::Subquery(inner)) => whole_table(inner),
        Some(_) => None,
    }
}

fn is_star(select: &QueryExpr) -> bool {
    let (items, columns) = match select {
        QueryExpr::Table(table) => (&table.select_items, &table.columns),
        QueryExpr::Join(join) => (&join.return_items, &join.return_),
        _ => return false,
    };
    match items.as_slice() {
        [] => columns
            .iter()
            .all(|column| matches!(column, Projection::All)),
        items => items.contains(&SelectItem::Wildcard),
    }
}
