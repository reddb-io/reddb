use reddb_rql::ast::{
    Expr, FieldRef, JoinQuery, JoinType, QueryExpr, SelectItem, TableQuery, TableSource,
};
use reddb_rql::sql_lowering::{filter_to_expr, render_expr_label};

use super::super::having_exists::rewrite_expr;
use super::super::record_search::merge_join_records;
use super::{RedDBError, RedDBResult, RedDBRuntime, UnifiedRecord, Value};
use crate::storage::query::planner::CanonicalLogicalNode;

pub(in crate::runtime) fn inputs(
    join: &JoinQuery,
) -> RedDBResult<(&TableQuery, &TableQuery, &TableQuery)> {
    let (QueryExpr::Table(left), QueryExpr::Table(right)) = (&*join.left, &*join.right) else {
        return Err(RedDBError::Query(
            "LATERAL JOIN requires a single relation on its left".into(),
        ));
    };
    let Some(TableSource::Subquery(inner)) = &right.source else {
        return Err(RedDBError::Query(
            "LATERAL JOIN requires a SELECT on its right".into(),
        ));
    };
    let QueryExpr::Table(inner) = &**inner else {
        return Err(RedDBError::Query(
            "LATERAL JOIN requires a SELECT over at most one relation on its right".into(),
        ));
    };
    Ok((left, right, inner))
}

pub(in crate::runtime) fn outer_column<'a>(
    left: &TableQuery,
    inner: &TableQuery,
    field: &'a FieldRef,
) -> Option<&'a str> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    let left_name = left.alias.as_deref().unwrap_or(&left.table);
    let local_scalar = inner.table == "any" && inner.alias.is_none() && inner.source.is_none();
    let local_name = inner.alias.as_deref().unwrap_or(&inner.table);
    (column != "*"
        && ((table.is_empty() && local_scalar)
            || (table == left_name && (local_scalar || table != local_name))))
        .then_some(column.as_str())
}

pub(in crate::runtime) fn bind_outer_row(
    left: &TableQuery,
    inner: &TableQuery,
    row: &UnifiedRecord,
) -> RedDBResult<TableQuery> {
    replace_outer_columns(left, inner, |column| {
        Expr::lit(row.get(column).cloned().unwrap_or(Value::Null))
    })
}

/// `inner` with `value` in place of each column of the outer row.
pub(in crate::runtime) fn replace_outer_columns(
    left: &TableQuery,
    inner: &TableQuery,
    mut value: impl FnMut(&str) -> Expr,
) -> RedDBResult<TableQuery> {
    let mut bound = inner.clone();
    let mut replace = |expr: &mut Expr| {
        let Expr::Column { field, .. } = expr else {
            return Ok(false);
        };
        let Some(column) = outer_column(left, inner, field) else {
            return Ok(false);
        };
        *expr = value(column);
        Ok(true)
    };
    for item in &mut bound.select_items {
        if let SelectItem::Expr { expr, alias } = item {
            let original_label = alias.is_none().then(|| match expr {
                Expr::Column {
                    field: FieldRef::TableColumn { column, .. },
                    ..
                } => column.clone(),
                _ => render_expr_label(expr),
            });
            rewrite_expr(expr, &mut replace)?;
            if let Some(label) = original_label {
                if label != render_expr_label(expr) {
                    *alias = Some(label);
                }
            }
        }
    }
    if !bound.select_items.is_empty() {
        bound.columns.clear();
    }
    if let Some(mut predicate) = inner
        .where_expr
        .clone()
        .or_else(|| inner.filter.as_ref().map(filter_to_expr))
    {
        rewrite_expr(&mut predicate, &mut replace)?;
        bound.where_expr = Some(predicate);
        bound.filter = None;
    }
    for expr in bound
        .group_by_exprs
        .iter_mut()
        .chain(&mut bound.distinct_on)
        .chain(bound.grouping_sets.iter_mut().flatten())
        .chain(&mut bound.having_expr)
    {
        rewrite_expr(expr, &mut replace)?;
    }
    for order in &mut bound.order_by {
        if let Some(expr) = &mut order.expr {
            rewrite_expr(expr, &mut replace)?;
        } else {
            let mut expr = Expr::col(order.field.clone());
            if replace(&mut expr)? {
                order.expr = Some(expr);
            }
        }
    }
    if inner.table == "any"
        && inner.alias.is_none()
        && inner.source.is_none()
        && !super::table_query_is_storage_free(&bound)
    {
        return Err(RedDBError::Query(
            "LATERAL JOIN could not bind the source-free SELECT".into(),
        ));
    }
    Ok(bound)
}

pub(super) fn execute_lateral_join(
    runtime: &RedDBRuntime,
    left_plan: &CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let (left, right, inner) = inputs(query)?;
    if !query.group_by.is_empty()
        || query.having.is_some()
        || super::has_aggregate_projections(&reddb_rql::sql_lowering::effective_join_projections(
            query,
        ))
    {
        return Err(RedDBError::Query(
            "aggregation over LATERAL JOIN is unsupported".into(),
        ));
    }
    let mut left_rows =
        super::execute_runtime_canonical_expr_node(runtime, left_plan, &query.left)?;
    crate::runtime::virtual_columns::add_to_join_side(runtime, &query.left, &mut left_rows)?;
    crate::runtime::join_own_columns::fill_declared(&query.left, &mut left_rows);
    let mut output = Vec::new();
    for row in &left_rows {
        crate::runtime::function_budget::charge(1)?;
        // The derived SELECT inherits the statement's snapshot and goes
        // through the usual privilege, column authorization and RLS gates.
        let bound = QueryExpr::Table(bind_outer_row(left, inner, row)?);
        let right_rows = runtime.execute_query_expr(bound)?.result.records;
        let unmatched = right_rows.is_empty() && matches!(query.join_type, JoinType::LeftOuter);
        crate::runtime::materialization_limit::guard(
            &runtime.inner.db.snapshot(),
            "LATERAL join",
            output
                .len()
                .saturating_add(right_rows.len() + usize::from(unmatched)),
        )?;
        if unmatched {
            output.push(merge_join_records(
                Some(row),
                None,
                left,
                right.alias.as_deref(),
            ));
        }
        for result in &right_rows {
            output.push(merge_join_records(
                Some(row),
                Some(result),
                left,
                right.alias.as_deref(),
            ));
        }
    }
    Ok(output)
}
