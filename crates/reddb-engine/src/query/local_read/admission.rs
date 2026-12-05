use super::{LocalReadError, LocalReadError::Unsupported};
use crate::catalog::schema::ResolvedColumnRule;
#[cfg(feature = "full")]
use reddb_rql::ast::QueryExpr;
use reddb_rql::ast::{Expr, FieldRef, SelectItem, TableQuery, TableSource};
use reddb_types::{function_catalog::FUNCTION_CATALOG, DataType};

#[cfg(feature = "full")]
pub(super) fn query(sql: &str) -> Result<TableQuery, LocalReadError> {
    let statement = reddb_rql::parse_frontend(sql).map_err(LocalReadError::Parse)?;
    let QueryExpr::Table(query) = statement.into_query_expr() else {
        return Err(Unsupported(
            "local database supports read-only table SELECT statements",
        ));
    };
    table(query)
}

pub(crate) fn table(query: TableQuery) -> Result<TableQuery, LocalReadError> {
    if query.distinct
        || !query.group_by_exprs.is_empty()
        || !query.group_by.is_empty()
        || query.having_expr.is_some()
        || query.having.is_some()
    {
        return Err(Unsupported("query requires materialized owner execution"));
    }
    owner_table(query)
}

pub(crate) fn owner_table(query: TableQuery) -> Result<TableQuery, LocalReadError> {
    if query.select_items.is_empty()
        || crate::query::runtime::is_universal_entity_source(&query.table)
        || query.table.starts_with('_')
        || query.table.starts_with("red.")
        || matches!(&query.source, Some(source) if !matches!(source, TableSource::Name(name) if name == &query.table))
        || query.limit_param.is_some()
        || query.offset_param.is_some()
        || query.expand.is_some()
        || query.as_of.is_some()
        || query.sessionize.is_some()
        || (query.filter.is_some() && query.where_expr.is_none())
    {
        return Err(Unsupported("local SELECT supports a named table, scalar projections, WHERE, ORDER BY and literal LIMIT/OFFSET"));
    }
    crate::query::planning::aggregation::validate_aggregate_planning_depth(&query)
        .map_err(|message| LocalReadError::Query(message.into()))?;
    Ok(query)
}

pub(crate) fn expressions(
    query: &TableQuery,
    columns: &[ResolvedColumnRule],
) -> Result<(), LocalReadError> {
    select_expressions(query, columns, false)
}

pub(super) fn select_expressions(
    query: &TableQuery,
    columns: &[ResolvedColumnRule],
    owner: bool,
) -> Result<(), LocalReadError> {
    let mut pending = Vec::new();
    for item in &query.select_items {
        if let SelectItem::Expr { expr, .. } = item {
            if let Expr::WindowFunctionCall { name, args, window, .. } = expr {
                if owner {
                    push_function_inputs(&mut pending, name, args);
                    pending.extend(&window.partition_by);
                    pending.extend(window.order_by.iter().map(|order| &order.expr));
                    continue;
                }
            }
            pending.push(expr);
        }
    }
    if owner {
        pending.extend(&query.group_by_exprs);
        pending.extend(&query.having_expr);
    }
    pending.extend(query.where_expr.iter());
    pending.extend(
        query
            .order_by
            .iter()
            .filter_map(|order| order.expr.as_ref()),
    );
    for order in &query.order_by {
        if matches!(order.expr, Some(Expr::Literal { .. })) {
            return Err(Unsupported(
                "ordinal or literal ORDER BY is not yet supported by local SELECT",
            ));
        }
        if order.expr.is_none() {
            field(&order.field, query, columns)?;
        }
    }
    // Source depth has already been checked iteratively before lowering/planning.
    while let Some(expression) = pending.pop() {
        match expression {
            Expr::Literal { .. } => {}
            Expr::Column {
                field: reference, ..
            } => field(reference, query, columns)?,
            Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => pending.push(operand),
            Expr::Cast { inner, .. } => pending.push(inner),
            Expr::BinaryOp { lhs, rhs, .. } => {
                pending.push(lhs);
                pending.push(rhs);
            }
            Expr::Case {
                branches, else_, ..
            } => {
                for (condition, value) in branches {
                    pending.push(condition);
                    pending.push(value);
                }
                pending.extend(else_.iter().map(|value| value.as_ref()));
            }
            Expr::InList { target, values, .. } => {
                pending.push(target);
                pending.extend(values);
            }
            Expr::Between {
                target, low, high, ..
            } => {
                pending.extend([target.as_ref(), low.as_ref(), high.as_ref()]);
            }
            Expr::FunctionCall { name, args, .. } => {
                if owner
                    && crate::query::runtime::aggregation::is_aggregate_function(
                        &name.to_ascii_uppercase(),
                    )
                {
                    let (inputs, filter) =
                        match reddb_rql::sql_lowering::aggregate_filter_expr(args) {
                            Some((inputs, predicate)) => (inputs, Some(predicate)),
                            None => (args.as_slice(), None),
                        };
                    pending.extend(filter);
                    push_function_inputs(&mut pending, name, inputs);
                    continue;
                }
                if !matches!(
                    name.to_ascii_uppercase().as_str(),
                    "UPPER"
                        | "LOWER"
                        | "LENGTH"
                        | "CHAR_LENGTH"
                        | "CHARACTER_LENGTH"
                        | "OCTET_LENGTH"
                        | "TRIM"
                        | "LTRIM"
                        | "RTRIM"
                        | "CONCAT"
                        | "COALESCE"
                        | "ABS"
                        | "CRON"
                        | "CRON_NEXT"
                        | "CRON_OVERLAPS"
                        | "TEMPERATURE"
                        | "TEMPERATURE_UNIT"
                        | "TEMPERATURE_VALUE"
                        | "JSON_PARSE"
                        | "JSON_EXTRACT"
                        | "JSON_EXTRACT_TEXT"
                        | "CONTAINS"
                ) || !FUNCTION_CATALOG.iter().any(|entry| {
                    entry.name.eq_ignore_ascii_case(name)
                        && (entry.variadic && !args.is_empty()
                            || entry.arg_types.len() == args.len())
                }) {
                    return Err(Unsupported(
                        "function is not supported by local table SELECT",
                    ));
                }
                pending.extend(args);
            }
            Expr::Parameter { .. } | Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
                return Err(Unsupported("parameters, subqueries, aggregates and windows are not yet supported by local SELECT"));
            }
        }
    }
    Ok(())
}

fn push_function_inputs<'a>(pending: &mut Vec<&'a Expr>, name: &str, inputs: &'a [Expr]) {
    // COUNT(*) counts rows. It has no input column to look up in the catalog.
    if name.eq_ignore_ascii_case("COUNT") && matches!(
        inputs, [Expr::Column { field: FieldRef::TableColumn { table, column }, .. }]
            if table.is_empty() && column == "*"
    ) {
        return;
    }
    pending.extend(inputs);
}

fn field(
    reference: &FieldRef,
    query: &TableQuery,
    columns: &[ResolvedColumnRule],
) -> Result<(), LocalReadError> {
    let FieldRef::TableColumn { table, column } = reference else {
        return Err(Unsupported("local SELECT requires table column references"));
    };
    let qualified = if table.is_empty() {
        column.clone()
    } else {
        format!("{table}.{column}")
    };
    let name = qualified
        .strip_prefix(&format!(
            "{}.",
            query.alias.as_deref().unwrap_or(&query.table)
        ))
        .or_else(|| qualified.strip_prefix(&format!("{}.", query.table)))
        .unwrap_or(&qualified);
    let root = name
        .split('.')
        .next()
        .expect("split yields at least one element");
    if matches!(name, "rid" | "entity_id" | "created_at" | "updated_at") {
        return Ok(());
    }
    let Some(column) = columns.iter().find(|column| column.name == root) else {
        return Err(LocalReadError::Query(format!("unknown column {qualified}")));
    };
    if matches!(column.data_type, DataType::Secret | DataType::Password) {
        return Err(Unsupported(
            "secret columns are redacted by SELECT * and cannot be used in local expressions",
        ));
    }
    if root.starts_with('_') {
        return Err(Unsupported(
            "internal columns are not exposed by local SELECT",
        ));
    }
    Ok(())
}
