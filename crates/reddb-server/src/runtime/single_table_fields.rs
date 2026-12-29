//! Names of fields in a SELECT that reads one table.
//!
//! Two of them used to stand for something else:
//!
//! - `ORDER BY deep.n` means the field `n` in the object `deep`. The sort took
//!   it for the column `n` of a table `deep` and sorted by nothing, or by
//!   another field `n` (B-525). It gets its table: `docs.deep.n`.
//! - `ABS(a.n)` means the field `n` of the table `a`. The calculation looked in
//!   a field `a` of the row, if the row has one (B-533). It loses its table.

use std::borrow::Cow;

use reddb_engine::query::labels::projection_name;
use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_engine::query::runtime::field_resolution::runtime_table_context_matches;
use reddb_rql::ast::{Expr, FieldRef, OrderByClause, SelectItem, TableQuery};
use reddb_rql::sql_lowering::{effective_table_projections, select_item_to_projection};

use super::having_exists::rewrite_expr;
use super::query_exec::names_nested_field;
use super::where_subquery::any_part;
use super::RedDB;
use crate::RedDBResult;

/// `query` with the names that find these fields.
pub(super) fn own_fields<'q>(
    db: &RedDB,
    query: &'q TableQuery,
) -> RedDBResult<Cow<'q, TableQuery>> {
    let label = query.alias.as_deref().unwrap_or(&query.table);
    let is_own = |field: &FieldRef| {
        matches!(field, FieldRef::TableColumn { table, column }
            if !table.is_empty()
                && column != "*"
                && runtime_table_context_matches(table, Some(&query.table), Some(label)))
    };
    let has_own = |expr: &Expr| {
        any_part(
            expr,
            |part| matches!(part, Expr::Column { field, .. } if is_own(field)),
        )
    };
    let to_change = |item: &SelectItem| {
        matches!(item, SelectItem::Expr { expr, .. }
            if !matches!(expr, Expr::Column { .. })
                && has_own(expr)
                && !any_part(expr, |part| matches!(part, Expr::WindowFunctionCall { .. })))
    };
    let sort_key = |key: &OrderByClause| {
        if key.expr.is_some() {
            return None;
        }
        let field = renamed_field(query, &key.field).unwrap_or(&key.field);
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if !table.is_empty()
            && table != &query.table
            && table != label
            && (table.eq_ignore_ascii_case(&query.table) || table.eq_ignore_ascii_case(label))
        {
            return Some(FieldRef::column(label, column));
        }
        names_nested_field(db, &query.table, label, field)
            .then(|| FieldRef::column(label, &format!("{table}.{column}")))
    };
    let sorts_by_own = |key: &OrderByClause| key.expr.as_ref().is_some_and(has_own);

    // The columns of a grouped answer are found by how the statement writes them.
    if label.is_empty()
        || !(query.select_items.iter().any(to_change)
            || query
                .order_by
                .iter()
                .any(|key| sorts_by_own(key) || sort_key(key).is_some()))
        || is_grouped(query)
    {
        return Ok(Cow::Borrowed(query));
    }
    let without_table = |expr: &mut Expr| {
        rewrite_expr(expr, &mut |part| match part {
            Expr::Column { field, .. } => {
                if is_own(field) {
                    if let FieldRef::TableColumn { column, .. } = &*field {
                        *field = FieldRef::column("", column);
                    }
                }
                Ok(true)
            }
            Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => Ok(true),
            _ => Ok(false),
        })
    };
    let mut own = query.clone();
    for item in &mut own.select_items {
        if !to_change(item) {
            continue;
        }
        // The answer keeps the name that the statement gives the column.
        let name = select_item_to_projection(item).map(|column| projection_name(&column));
        if let SelectItem::Expr { expr, alias } = item {
            without_table(expr)?;
            *alias = name;
        }
    }
    for key in &mut own.order_by {
        if let Some(field) = sort_key(key) {
            key.field = field;
        } else if sorts_by_own(key) {
            if let Some(expr) = &mut key.expr {
                without_table(expr)?;
            }
        }
    }
    Ok(Cow::Owned(own))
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
