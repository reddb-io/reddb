//! Evaluate a correlated scalar result against each row in one SELECT snapshot.

use super::authz::policy_columns::collect_field_ref_column;
use super::impl_core_outer_scope::{
    first_column_values, query_references_outer_scope, written_table, SelectReads,
};
use super::nested_from::{Has, Relation};
use super::query_exec::execute_runtime_table_query;
use super::query_exec::lateral::{bind_outer_row, outer_column, replace_outer_columns};
use super::statement_frame::ReadFrame;
use super::virtual_columns::expand_virtual_generated_columns;
use super::RedDBRuntime;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::{bind, visit_expr, visit_query_expr};
use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_rql::ast::{Expr, FieldRef, QueryExpr, SelectItem, Span, TableQuery, TableSource};
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::Value;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(super) fn is_correlated(expr: &Expr, scopes: &[String]) -> bool {
    matches!(expr, Expr::Subquery { query, .. } if query_references_outer_scope(&query.query, scopes))
}

/// The SELECT that gives one value for each outer row.
enum ScalarSelect {
    Stored(TableQuery),
    /// Over a view or a SELECT in FROM. Its parameters are the values of
    /// `outer_columns`.
    Bound {
        select: QueryExpr,
        outer_columns: Vec<String>,
        /// The rows of the view, unless `select` reads the table behind it.
        rows: Option<TableSource>,
    },
}

fn ordinary_table(table: &TableQuery) -> bool {
    matches!(table.source, None | Some(TableSource::Name(_)))
}

/// The columns that a SELECT over one table reads.
fn columns_read(table: &TableQuery) -> BTreeSet<String> {
    let reads = SelectReads::of(&QueryExpr::Table(table.clone()));
    let mut columns = BTreeSet::new();
    for field in reads.fields.iter().chain(&reads.fields_after_grouping) {
        collect_field_ref_column(field, &table.table, table.alias.as_deref(), &mut columns);
    }
    columns
}

impl RedDBRuntime {
    pub(super) fn qualify_scalar_predicate_columns(
        &self,
        outer_table: &str,
        outer_alias: Option<&str>,
        expression: &mut Expr,
    ) -> RedDBResult<()> {
        let Expr::Subquery { query, .. } = expression else {
            return Ok(());
        };
        let QueryExpr::Table(inner) = &mut *query.query else {
            return Ok(());
        };
        if !ordinary_table(inner) {
            return Ok(());
        }
        let Some(predicate) = &mut inner.where_expr else {
            return Ok(());
        };
        let mut expands_json = false;
        visit_expr(predicate, &mut |expr| {
            expands_json |= matches!(
                expr,
                Expr::FunctionCall { name, .. } if name == "__SQL_JSON_ARRAY_TEXT_VALUES"
            );
        });
        if !expands_json {
            return Ok(());
        }
        let (Some(outer_contract), Some(inner_contract)) = (
            self.inner
                .db
                .snapshot()
                .collection_contract_arc(outer_table),
            self.inner
                .db
                .snapshot()
                .collection_contract_arc(&inner.table),
        ) else {
            return Ok(());
        };
        super::having_exists::rewrite_expr(predicate, &mut |part| {
            match part {
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                } if table.is_empty()
                    && !inner_contract
                        .declared_columns
                        .iter()
                        .any(|local| local.name == *column)
                    && outer_contract
                        .declared_columns
                        .iter()
                        .any(|outer| outer.name == *column) =>
                {
                    *table = outer_alias.unwrap_or(outer_table).to_owned();
                }
                // The current relation cannot bind fields in a nested scope.
                Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => return Ok(true),
                _ => {}
            }
            Ok(false)
        })?;
        inner.filter = None;
        Ok(())
    }

    pub(super) fn execute_correlated_scalar_projection(
        &self,
        table: &TableQuery,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<Option<UnifiedResult>> {
        let relation = table.alias.as_ref().unwrap_or(&table.table);
        let scopes = [relation.clone(), table.table.clone()];
        let mut projections = Vec::new();
        let mut outer_columns = BTreeSet::new();
        let outer_relation = Relation::new(self, table)?;
        let outer_query = written_table(&table.table, table.alias.as_deref());
        for (index, item) in table.select_items.iter().enumerate() {
            let SelectItem::Expr { expr, alias } = item else {
                continue;
            };
            if !is_correlated(expr, &scopes) {
                continue;
            }
            let Expr::Subquery { query, .. } = expr else {
                unreachable!("correlated scalar is a subquery");
            };
            let QueryExpr::Table(mut inner) = *query.query.clone() else {
                return Err(RedDBError::Query(
                    "correlated scalar SELECT requires a single inner relation".into(),
                ));
            };
            let [SelectItem::Expr {
                expr,
                alias: inner_alias,
            }] = &inner.select_items[..]
            else {
                return Err(RedDBError::Query(
                    "scalar subquery must return exactly one column".into(),
                ));
            };
            let label = alias
                .clone()
                .or_else(|| inner_alias.clone())
                .unwrap_or_else(|| match expr {
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    } => column.clone(),
                    Expr::FunctionCall { name, .. } => name.to_ascii_lowercase(),
                    _ => "?column?".into(),
                });

            let inner_relation = Relation::new(self, &inner)?;
            if inner_relation.is_select() {
                let select = self.scalar_select_from_view(
                    table,
                    &inner_relation,
                    &inner,
                    &outer_query,
                    frame,
                )?;
                if let ScalarSelect::Bound {
                    outer_columns: read,
                    ..
                } = &select
                {
                    outer_columns.extend(read.iter().cloned());
                }
                projections.push((index, label, select));
                continue;
            }

            let mut inner_columns = BTreeSet::new();
            let mut invalid_scope = false;
            let local = inner.alias.as_deref().unwrap_or(&inner.table);
            let mut classify_column = |field: &FieldRef| {
                if let Some(column) = outer_column(table, &inner, field) {
                    outer_columns.insert(column.to_owned());
                } else if let FieldRef::TableColumn { table, .. } = field {
                    if table.is_empty() || table == local {
                        collect_field_ref_column(
                            field,
                            &inner.table,
                            inner.alias.as_deref(),
                            &mut inner_columns,
                        );
                    } else {
                        invalid_scope = true;
                    }
                }
            };
            let mut nested = false;
            visit_query_expr(&QueryExpr::Table(inner.clone()), &mut |part| match part {
                Expr::Subquery { .. } => nested = true,
                Expr::Column { field, .. } => classify_column(field),
                _ => {}
            });
            for order in &inner.order_by {
                if order.expr.is_none() {
                    classify_column(&order.field);
                }
            }
            if !ordinary_table(&inner) || nested || invalid_scope || inner.as_of.is_some() {
                return Err(RedDBError::Query(
                    "unsupported correlated scalar SELECT input".into(),
                ));
            }
            self.check_query_privilege(&QueryExpr::Table(inner.clone()))
                .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
            inner = if let Some(authorized) = self.authorize_relational_table_select_with_columns(
                inner.clone(),
                frame,
                inner_columns,
            )? {
                authorized
            } else {
                // Keep the projection so an aggregate over denied rows still
                // has its SQL empty-input value (COUNT yields zero).
                inner.filter = None;
                inner.where_expr = Some(Expr::lit(Value::Boolean(false)));
                inner
            };
            projections.push((index, label, ScalarSelect::Stored(inner)));
        }
        if projections.is_empty() {
            return Ok(None);
        }
        if !ordinary_table(table)
            || table.distinct
            || !table.distinct_on.is_empty()
            || !table.grouping_sets.is_empty()
            || !table.group_by_exprs.is_empty()
            || !table.group_by.is_empty()
            || table.having.is_some()
            || table.having_expr.is_some()
            || table.expand.is_some()
            || table.sessionize.is_some()
            || table.as_of.is_some()
            || has_aggregate_projections(&effective_table_projections(table))
            || table
                .select_items
                .iter()
                .any(|item| matches!(item, SelectItem::Wildcard))
        {
            return Err(RedDBError::Query(
                "unsupported outer SELECT with a correlated scalar projection".into(),
            ));
        }
        if !outer_relation.has_known_columns() {
            return Err(RedDBError::Query(
                "correlated scalar SELECT requires a declared outer table".into(),
            ));
        }
        for name in &outer_columns {
            if outer_relation.has(name) == Has::No {
                return Err(RedDBError::Query(format!(
                    "unknown column {relation}.{name}"
                )));
            }
        }
        for order in &table.order_by {
            let mut uses_scalar = false;
            let mut check = |field: &FieldRef| {
                if let FieldRef::TableColumn { table, column } = field {
                    uses_scalar |=
                        table.is_empty() && projections.iter().any(|(_, label, _)| label == column);
                }
            };
            if let Some(expr) = &order.expr {
                visit_expr(expr, &mut |expr| {
                    if let Expr::Column { field, .. } = expr {
                        check(field);
                    }
                });
                uses_scalar |= projections.iter().any(|(index, _, _)| {
                    matches!(expr, Expr::Literal { value: Value::Integer(ordinal), .. } if *ordinal == (*index+1) as i64)
                });
            } else {
                check(&order.field);
            }
            if uses_scalar {
                return Err(RedDBError::Query(
                    "ordering by a correlated scalar projection is unsupported".into(),
                ));
            }
        }
        self.check_table_column_projection_authz_with_columns(table, frame, outer_columns.clone())?;

        let mut outer = table.clone();
        outer.columns.clear();
        for (index, label, _) in &projections {
            outer.select_items[*index] = SelectItem::Expr {
                expr: Expr::lit(Value::Null),
                alias: Some(label.clone()),
            };
        }
        for (index, column) in outer_columns.iter().enumerate() {
            outer.select_items.push(SelectItem::Expr {
                expr: Expr::col(FieldRef::column(relation, column)),
                alias: Some(format!("\0correlation{index}")),
            });
        }
        expand_virtual_generated_columns(self, &mut outer)?;
        let index_store = Some(&self.inner.index_store);
        let mut result =
            execute_runtime_table_query(&self.inner.db.snapshot(), &outer, index_store)?;
        result.columns.truncate(table.select_items.len());
        let schema = Arc::new(
            result
                .columns
                .iter()
                .map(|name| Arc::from(name.as_str()))
                .collect(),
        );
        for row in &mut result.records {
            let mut outer_row = UnifiedRecord::new();
            for (index, column) in outer_columns.iter().enumerate() {
                let name = format!("\0correlation{index}");
                outer_row.set(column, row.get(&name).cloned().unwrap_or(Value::Null));
            }
            let mut values: Vec<_> = result
                .columns
                .iter()
                .map(|column| row.get(column).cloned().unwrap_or(Value::Null))
                .collect();
            for (index, _, select) in &mut projections {
                super::function_budget::charge(1)?;
                super::query_budget::charge(1)?;
                let run = |select: &mut TableQuery| {
                    // The names of the outer row are values by now.
                    expand_virtual_generated_columns(self, select)?;
                    execute_runtime_table_query(&self.inner.db.snapshot(), select, index_store)
                };
                let inner_result = match select {
                    ScalarSelect::Stored(inner) => {
                        run(&mut bind_outer_row(table, inner, &outer_row)?)?
                    }
                    ScalarSelect::Bound {
                        select,
                        outer_columns,
                        rows,
                    } => {
                        let values: Vec<_> = outer_columns
                            .iter()
                            .map(|column| outer_row.get(column).cloned().unwrap_or(Value::Null))
                            .collect();
                        let bound = bind(select, &values)
                            .map_err(|error| RedDBError::Query(error.to_string()))?;
                        let QueryExpr::Table(mut bound) = bound else {
                            unreachable!("a scalar SELECT over a view reads one relation");
                        };
                        // The rows are lent to this SELECT, not copied for it.
                        let lent = rows.is_some();
                        if lent {
                            bound.source = rows.take();
                        }
                        let result = run(&mut bound);
                        if lent {
                            *rows = bound.source.take();
                        }
                        result?
                    }
                };
                let mut scalar = first_column_values(inner_result)?;
                if scalar.len() > 1 {
                    return Err(RedDBError::Query(
                        "scalar subquery returned more than one row".into(),
                    ));
                }
                values[*index] = scalar.pop().unwrap_or(Value::Null);
            }
            *row = UnifiedRecord::with_schema(Arc::clone(&schema), values);
        }
        result.pre_serialized_json = None;
        Ok(Some(result))
    }

    /// `inner` over a view, with a parameter for each column of the outer row.
    fn scalar_select_from_view(
        &self,
        outer: &TableQuery,
        relation: &Relation,
        inner: &TableQuery,
        outer_query: &QueryExpr,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<ScalarSelect> {
        if inner.as_of.is_some()
            || !matches!(
                inner.source,
                None | Some(TableSource::Name(_) | TableSource::Subquery(_))
            )
        {
            return Err(RedDBError::Query(
                "unsupported correlated scalar SELECT input".into(),
            ));
        }
        let mut outer_columns = Vec::new();
        let mut select = replace_outer_columns(outer, inner, |column| {
            outer_columns.push(column.to_owned());
            Expr::Parameter {
                index: outer_columns.len() - 1,
                span: Span::synthetic(),
            }
        })?;
        let is_plain = |table: &TableQuery| table.as_of.is_none() && table.expand.is_none();
        let rows = if let Some(behind) = self.select_behind_view(relation, &select, is_plain)? {
            self.check_query_privilege(&QueryExpr::Table(behind.clone()))
                .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
            let authorized = self.authorize_relational_table_select_with_columns(
                behind.clone(),
                frame,
                columns_read(&behind),
            )?;
            select = authorized.unwrap_or_else(|| TableQuery {
                // As above: an aggregate over denied rows has a value.
                where_expr: Some(Expr::lit(Value::Boolean(false))),
                filter: None,
                ..behind
            });
            if select.where_expr.is_some() {
                select.filter = None;
            }
            None
        } else {
            let result = self.rows_for_subquery(relation, &select, outer_query)?;
            let columns = result.columns.clone();
            let rows = result
                .records
                .iter()
                .map(|record| {
                    let value = |name: &String| record.get(name).cloned().unwrap_or(Value::Null);
                    columns.iter().map(|name| Expr::lit(value(name))).collect()
                })
                .collect();
            select.table = format!("__subq_{}", select.table);
            select.alias = Some(relation.name.clone());
            select.source = None;
            Some(TableSource::Values { columns, rows })
        };
        // A label or a value may be gone from the old list.
        select.columns.clear();
        // A denied SELECT has no condition with the parameters left.
        let select = QueryExpr::Table(select);
        let mut used = BTreeSet::new();
        visit_query_expr(&select, &mut |part| {
            if let Expr::Parameter { index, .. } = part {
                used.insert(*index);
            }
        });
        if used.is_empty() {
            outer_columns.clear();
        }
        Ok(ScalarSelect::Bound {
            select,
            outer_columns,
            rows,
        })
    }
}
