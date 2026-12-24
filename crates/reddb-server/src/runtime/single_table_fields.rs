//! Names of fields in a SELECT that reads one table.
//!
//! `ORDER BY deep.n` means the field `n` in the object `deep`. The sort took it
//! for the column `n` of a table `deep` and sorted by nothing, or by another
//! field `n` (B-525). It gets its table: `docs.deep.n`.

use std::borrow::Cow;

use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_rql::ast::{Expr, FieldRef, OrderByClause, SelectItem, TableQuery};
use reddb_rql::sql_lowering::effective_table_projections;

use super::query_exec::names_nested_field;
use super::RedDB;

/// `query` with the names that find these fields.
pub(super) fn own_fields<'q>(db: &RedDB, query: &'q TableQuery) -> Cow<'q, TableQuery> {
    let label = query.alias.as_deref().unwrap_or(&query.table);
    let sort_key = |key: &OrderByClause| {
        if key.expr.is_some() {
            return None;
        }
        let field = renamed_field(query, &key.field).unwrap_or(&key.field);
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        names_nested_field(db, &query.table, label, field)
            .then(|| FieldRef::column(label, &format!("{table}.{column}")))
    };
    // The columns of a grouped answer are found by how the statement writes them.
    if label.is_empty()
        || !query.order_by.iter().any(|key| sort_key(key).is_some())
        || is_grouped(query)
    {
        return Cow::Borrowed(query);
    }
    let mut own = query.clone();
    for key in &mut own.order_by {
        if let Some(field) = sort_key(key) {
            key.field = field;
        }
    }
    Cow::Owned(own)
}

/// The field behind `x` in `SELECT deep.n AS x … ORDER BY x`.
fn renamed_field<'q>(query: &'q TableQuery, field: &FieldRef) -> Option<&'q FieldRef> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    if !table.is_empty() {
        return None;
    }
    query.select_items.iter().find_map(|item| match item {
        SelectItem::Expr {
            expr: Expr::Column { field, .. },
            alias: Some(alias),
        } if alias == column => Some(field),
        _ => None,
    })
}

fn is_grouped(query: &TableQuery) -> bool {
    !query.group_by.is_empty()
        || !query.group_by_exprs.is_empty()
        || !query.grouping_sets.is_empty()
        || !query.distinct_on.is_empty()
        || has_aggregate_projections(&effective_table_projections(query))
}

#[cfg(test)]
#[path = "single_table_fields_tests.rs"]
mod tests;
