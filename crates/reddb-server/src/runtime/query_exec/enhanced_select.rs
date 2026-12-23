use std::collections::HashSet;

use reddb_engine::query::planning::aggregation::visible_aggregate_output_name;
use reddb_engine::query::runtime::aggregation::build_aggregate_group_key;
use reddb_rql::ast::{Expr, FieldRef, SelectItem};
use reddb_rql::sql_lowering::{
    effective_table_group_by_exprs, effective_table_projections, expr_to_projection,
    projection_to_expr,
};

use super::super::join_filter::{
    project_runtime_record_with_db, projected_columns, projection_name,
    try_sort_records_by_order_by_with_db,
};
use super::{
    Projection, RedDB, RedDBError, RedDBResult, TableQuery, UnifiedRecord, UnifiedResult, Value,
};
use crate::runtime::index_store::IndexStore;
use crate::runtime::join_filter::ExistsEvaluator;

fn relational_inputs(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&IndexStore>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let mut input = query.clone();
    input.select_items = vec![SelectItem::Wildcard];
    input.columns = vec![Projection::All];
    input.distinct = false;
    input.distinct_on.clear();
    input.grouping_sets.clear();
    input.group_by_exprs.clear();
    input.group_by.clear();
    input.having = None;
    input.having_expr = None;
    input.order_by.clear();
    input.offset = None;
    input.limit = None;
    super::table::execute_runtime_canonical_table_query_current(db, &input, index_store)
}

fn window_records<T>(
    records: impl Iterator<Item = T>,
    query: &TableQuery,
) -> impl Iterator<Item = T> {
    let offset = usize::try_from(query.offset.unwrap_or(0)).unwrap_or(usize::MAX);
    let limit = usize::try_from(query.limit.unwrap_or(u64::MAX)).unwrap_or(usize::MAX);
    records.skip(offset).take(limit)
}

fn result(records: Vec<UnifiedRecord>, columns: Vec<String>) -> UnifiedResult {
    UnifiedResult {
        columns,
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    }
}

fn order_expr(clause: &reddb_rql::ast::OrderByClause) -> Expr {
    clause
        .expr
        .clone()
        .unwrap_or_else(|| Expr::col(clause.field.clone()))
}

fn equivalent(left: &Expr, right: &Expr, query: &TableQuery) -> bool {
    match (left, right) {
        (
            Expr::Column {
                field:
                    FieldRef::TableColumn {
                        table: l,
                        column: a,
                    },
                ..
            },
            Expr::Column {
                field:
                    FieldRef::TableColumn {
                        table: r,
                        column: b,
                    },
                ..
            },
        ) => {
            let scope = |table: &String| {
                table.is_empty() || table == &query.table || query.alias.as_ref() == Some(table)
            };
            a == b && (l == r || (scope(l) && scope(r)))
        }
        _ => match (expr_to_projection(left), expr_to_projection(right)) {
            (Some(left), Some(right)) => left == right,
            _ => false,
        },
    }
}

pub(super) fn execute_distinct_on(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&IndexStore>,
) -> RedDBResult<UnifiedResult> {
    let projections = effective_table_projections(query);
    if super::has_aggregate_projections(&projections)
        || !effective_table_group_by_exprs(query).is_empty()
        || query.having.is_some()
        || query.having_expr.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || projections
            .iter()
            .any(|projection| matches!(projection, Projection::Window { .. }))
    {
        return Err(RedDBError::Query(
            "DISTINCT ON with aggregation, windows, expansion or sessionization is unsupported"
                .into(),
        ));
    }
    let mut keys = query.distinct_on.clone();
    for key in &mut keys {
        if let Expr::Literal {
            value: Value::Integer(position),
            ..
        } = key
        {
            let selected = usize::try_from(*position)
                .ok()
                .and_then(|position| position.checked_sub(1))
                .and_then(|index| query.select_items.get(index));
            let Some(SelectItem::Expr { expr, .. }) = selected else {
                return Err(RedDBError::Query(
                    "DISTINCT ON position is not in the select list".into(),
                ));
            };
            *key = expr.clone();
        } else if let Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } = key
        {
            if table.is_empty() {
                let mut aliases = query.select_items.iter().filter_map(|item| match item {
                    SelectItem::Expr {
                        expr,
                        alias: Some(alias),
                    } if alias == column => Some(expr),
                    _ => None,
                });
                if let Some(expr) = aliases.next() {
                    if aliases.next().is_some() {
                        return Err(RedDBError::Query("DISTINCT ON alias is ambiguous".into()));
                    }
                    *key = expr.clone();
                }
            }
        }
    }

    let mut unmatched: Vec<_> = keys.iter().collect();
    for clause in &query.order_by {
        if unmatched.is_empty() {
            break;
        }
        let order = order_expr(clause);
        if let Some(index) = unmatched
            .iter()
            .position(|key| equivalent(key, &order, query))
        {
            unmatched.swap_remove(index);
        } else if !keys.iter().any(|key| equivalent(key, &order, query)) {
            return Err(RedDBError::Query(
                "SELECT DISTINCT ON expressions must match initial ORDER BY expressions".into(),
            ));
        }
    }

    let table = Some(query.table.as_str());
    let alias = query.alias.as_deref().or(table);
    let mut inputs = relational_inputs(db, query, index_store)?;
    crate::runtime::materialization_limit::guard(db, "DISTINCT ON", inputs.len())?;
    try_sort_records_by_order_by_with_db(Some(db), &mut inputs, &query.order_by, table, alias)?;
    let mut seen = HashSet::with_capacity(inputs.len());
    let mut first_rows = Vec::new();
    for record in inputs {
        crate::runtime::function_budget::charge(1)?;
        let mut values = Vec::with_capacity(keys.len());
        for expression in &keys {
            values.push(
                super::super::expr_eval::try_evaluate_runtime_expr_with_db(
                    Some(db),
                    expression,
                    &record,
                    table,
                    alias,
                )?
                .unwrap_or(Value::Null),
            );
        }
        if seen.insert(build_aggregate_group_key(&values)) {
            first_rows.push(record);
        }
    }
    let records = window_records(first_rows.into_iter(), query)
        .map(|record| {
            project_runtime_record_with_db(
                Some(db),
                &record,
                &projections,
                table,
                alias,
                super::table::runtime_projections_use_document_path(&projections, query),
                false,
            )
        })
        .collect::<RedDBResult<Vec<_>>>()?;
    let columns = projected_columns(&records, &projections);
    Ok(result(records, columns))
}

/// Groups the rows of a subquery or of VALUES, which no collection holds.
pub(super) fn execute_derived_aggregate(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&IndexStore>,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    let inputs = relational_inputs(db, query, index_store)?;
    crate::runtime::materialization_limit::guard(db, "aggregation", inputs.len())?;
    let mut grouped = query.clone();
    grouped.filter = None;
    grouped.where_expr = None;
    super::aggregate::aggregate_materialized_records(db, &grouped, &inputs, exists)
}

pub(super) fn execute_grouping_sets(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&IndexStore>,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    if query.distinct
        || query.expand.is_some()
        || query.sessionize.is_some()
        || query.having.is_some()
        || query.having_expr.is_some()
    {
        return Err(RedDBError::Query(
            "GROUPING SETS with DISTINCT, HAVING, expansion or sessionization is unsupported"
                .into(),
        ));
    }

    let projections = effective_table_projections(query);
    let columns: Vec<_> = projections
        .iter()
        .map(|projection| match projection {
            Projection::Function(name, _)
                if !name.contains(':') && visible_aggregate_output_name(projection).is_some() =>
            {
                name.to_ascii_lowercase()
            }
            _ => projection_name(projection),
        })
        .collect();
    let inner_names: Vec<_> = projections
        .iter()
        .zip(&columns)
        .map(|(projection, column)| {
            visible_aggregate_output_name(projection)
                .map_or_else(|| column.clone(), |(_, name)| name)
        })
        .collect();
    let mut grouped_keys = Vec::with_capacity(projections.len());
    for projection in &projections {
        if super::has_aggregate_projections(std::slice::from_ref(projection)) {
            grouped_keys.push(None);
            continue;
        }
        let Some((expr, _)) = projection_to_expr(projection) else {
            return Err(RedDBError::Query(
                "unsupported GROUPING SETS projection".into(),
            ));
        };
        if !query
            .grouping_sets
            .iter()
            .flatten()
            .any(|key| equivalent(key, &expr, query))
        {
            return Err(RedDBError::Query(
                "GROUPING SETS projections must be grouping expressions or aggregates".into(),
            ));
        }
        grouped_keys.push(Some(expr));
    }

    let inputs = relational_inputs(db, query, index_store)?;
    let mut output = Vec::new();
    for set in &query.grouping_sets {
        let mut grouped = query.clone();
        grouped.grouping_sets.clear();
        grouped.group_by_exprs = set.clone();
        grouped.group_by.clear();
        grouped.order_by.clear();
        grouped.offset = None;
        grouped.limit = None;
        grouped.filter = None;
        grouped.where_expr = None;
        let selected: Vec<_> = grouped_keys
            .iter()
            .map(|key| {
                key.as_ref()
                    .is_none_or(|expr| set.iter().any(|key| equivalent(key, expr, query)))
            })
            .collect();
        grouped.columns = projections
            .iter()
            .zip(&selected)
            .filter(|(_, include)| **include)
            .map(|(projection, _)| projection.clone())
            .collect();
        grouped.select_items.clear();
        let records =
            super::aggregate::aggregate_materialized_records(db, &grouped, &inputs, exists)?;
        for source in records.records {
            crate::runtime::materialization_limit::guard(
                db,
                "GROUPING SETS",
                output.len().saturating_add(1),
            )?;
            let mut row = UnifiedRecord::new();
            for ((column, inner_name), included) in columns.iter().zip(&inner_names).zip(&selected)
            {
                let value = if *included {
                    source.get(inner_name).cloned().unwrap_or(Value::Null)
                } else {
                    Value::Null
                };
                row.set(column, value);
            }
            output.push(row);
        }
    }
    let table = Some(query.table.as_str());
    try_sort_records_by_order_by_with_db(
        Some(db),
        &mut output,
        &query.order_by,
        table,
        query.alias.as_deref().or(table),
    )?;
    Ok(result(
        window_records(output.into_iter(), query).collect(),
        columns,
    ))
}
