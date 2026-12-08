use std::collections::HashSet;

use reddb_rql::ast::{Expr, FieldRef, OrderByClause, QueryExpr, SqlSetOperator, TableSource};
use reddb_types::cast_catalog::can_implicit_cast;
use reddb_types::{DataType, Value};

use super::{RedDBError, RedDBResult, RedDBRuntime, UnifiedResult};

impl RedDBRuntime {
    pub(super) fn materialize_sql_set_operation(
        &self,
        left: QueryExpr,
        right: QueryExpr,
        operator: SqlSetOperator,
        order_by: &mut [OrderByClause],
    ) -> RedDBResult<TableSource> {
        // Nested execution keeps the statement snapshot and runs the ordinary
        // authorization, column projection, and RLS gates for each operand.
        let left = self.execute_query_expr(left)?.result;
        let right = self.execute_query_expr(right)?.result;
        let columns = left.columns.clone();
        if columns.len() != right.columns.len() {
            return Err(RedDBError::Query(
                "each set-operation query must have the same number of columns".into(),
            ));
        }
        resolve_set_order_by(order_by, &columns)?;

        let materialized = left.records.len().saturating_add(right.records.len());
        super::materialization_limit::guard(&self.db(), "SQL set operation", materialized)?;
        super::query_budget::charge(materialized as u64)?;
        let mut reservation = super::memory_admission::MutationMemoryReservations::new(self);
        let value_bytes = [&left, &right]
            .iter()
            .flat_map(|result| {
                result.records.iter().flat_map(|record| {
                    result
                        .columns
                        .iter()
                        .filter_map(|column| record.get(column))
                })
            })
            .map(crate::storage::unified::memory_size::value_heap_bytes)
            .fold(0usize, usize::saturating_add);
        // Linear row work and at most one additional equality key per row.
        let workspace_bytes = materialized
            .saturating_mul(
                std::mem::size_of::<Vec<Expr>>().saturating_add(columns.len().saturating_mul(
                    std::mem::size_of::<Expr>() + 2 * std::mem::size_of::<Value>(),
                )),
            )
            .saturating_add(value_bytes.saturating_mul(2));
        reservation.admit_growth(workspace_bytes as u64, "SQL set operation")?;

        let mut left = set_rows(left);
        let mut right = set_rows(right);
        coerce_set_columns(&mut left, &mut right, columns.len())?;
        let rows = combine_set_rows(left, right, operator)
            .into_iter()
            .map(|row| row.into_iter().map(Expr::lit).collect())
            .collect();
        Ok(TableSource::Values { columns, rows })
    }
}

fn resolve_set_order_by(orders: &mut [OrderByClause], columns: &[String]) -> RedDBResult<()> {
    for order in orders {
        let column = match (&order.expr, &order.field) {
            (
                Some(Expr::Literal {
                    value: Value::Integer(position),
                    ..
                }),
                _,
            ) => usize::try_from(*position)
                .ok()
                .and_then(|position| position.checked_sub(1))
                .and_then(|index| columns.get(index)),
            (None, FieldRef::TableColumn { table, column }) if table.is_empty() => columns
                .iter()
                .find(|candidate| candidate.as_str() == column),
            _ => None,
        }
        .ok_or_else(|| {
            RedDBError::Query(
                "set-operation ORDER BY must reference an output column name or position".into(),
            )
        })?;
        order.field = FieldRef::TableColumn {
            table: String::new(),
            column: column.clone(),
        };
        order.expr = None;
    }
    Ok(())
}

type SetRow = Vec<Value>;

fn set_rows(result: UnifiedResult) -> Vec<SetRow> {
    result
        .records
        .iter()
        .map(|record| {
            result
                .columns
                .iter()
                .map(|name| record.get(name).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect()
}

fn coerce_set_columns(left: &mut [SetRow], right: &mut [SetRow], width: usize) -> RedDBResult<()> {
    for column in 0..width {
        let mut target = DataType::Nullable;
        for row in left.iter().chain(right.iter()) {
            let next = row[column].data_type();
            if next == DataType::Nullable || next == target || can_implicit_cast(next, target) {
                continue;
            }
            if target == DataType::Nullable || can_implicit_cast(target, next) {
                target = next;
                continue;
            }
            return Err(RedDBError::Query(format!(
                "set-operation column {} has incompatible types {target} and {next}",
                column + 1,
            )));
        }
        for row in left.iter_mut().chain(right.iter_mut()) {
            let value = &mut row[column];
            let source = value.data_type();
            if source != DataType::Nullable && source != target {
                *value = reddb_types::coerce::coerce_via_catalog(value, source, target, None)
                    .map_err(RedDBError::Query)?;
            }
        }
    }
    Ok(())
}

fn combine_set_rows(
    left: Vec<SetRow>,
    right: Vec<SetRow>,
    operator: SqlSetOperator,
) -> Vec<SetRow> {
    if operator == (SqlSetOperator::Union { all: true }) {
        let mut rows = left;
        rows.extend(right);
        return rows;
    }
    let mut keys = HashSet::new();
    let mut counts = std::collections::HashMap::<SetRow, usize>::new();
    match operator {
        SqlSetOperator::Union { .. } => left
            .into_iter()
            .chain(right)
            .filter(|row| keys.insert(set_row_key(row)))
            .collect(),
        SqlSetOperator::Intersect { all } | SqlSetOperator::Except { all } => {
            let intersect = matches!(operator, SqlSetOperator::Intersect { .. });
            for row in &right {
                *counts.entry(set_row_key(row)).or_default() += 1;
            }
            left.into_iter()
                .filter(|row| {
                    let key = set_row_key(row);
                    let mut found = false;
                    if let Some(count) = counts.get_mut(&key) {
                        found = *count > 0;
                        if all && found {
                            *count -= 1;
                        }
                    }
                    found == intersect && (all || keys.insert(key))
                })
                .collect()
        }
    }
}

fn set_row_key(row: &[Value]) -> SetRow {
    row.iter()
        .map(|value| match value {
            Value::Float(value) if *value == 0.0 => Value::Float(0.0),
            Value::Float(value) if value.is_nan() => Value::Float(f64::NAN),
            other => other.clone(),
        })
        .collect()
}
