//! Two ENUM columns with different lists of values (B-424).
//!
//! A row holds only the place of a value in the list of its column. Place 1 is
//! `paid` in one list and `new` in another, so a comparison across two lists,
//! or a copy from one to the other, gives a wrong answer. Such a statement is
//! refused before it reads a row, as PostgreSQL does.

use super::RedDBRuntime;
use crate::physical::{CollectionContract, DeclaredColumnContract};
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    AlterOperation, BinOp, CreateColumnDef, CreateViewQuery, Expr, FieldRef, Filter,
    OnConflictAction, QueryExpr, SelectItem, TableSource,
};
use reddb_rql::sql_lowering::filter_to_expr;
use reddb_types::DataType;
use std::sync::Arc;

type Names = Vec<String>;

/// Views and subqueries inside each other. Deeper ones are not looked at.
const MAX_DEPTH: usize = 32;

#[derive(Clone, Copy)]
enum From<'q> {
    Table(&'q str),
    Query(&'q QueryExpr),
    /// The columns of a definition that no table has yet.
    Columns(&'q [CreateColumnDef]),
    Unknown,
}

/// One relation of a statement, with the names that a column can put before it.
#[derive(Clone, Copy)]
struct Side<'q> {
    table: Option<&'q str>,
    alias: Option<&'q str>,
    from: From<'q>,
}

impl<'q> Side<'q> {
    fn table(table: &'q str, alias: Option<&'q str>) -> Self {
        Self {
            table: Some(table),
            alias,
            from: From::Table(table),
        }
    }

    fn columns(columns: &'q [CreateColumnDef]) -> Self {
        Self {
            table: None,
            alias: None,
            from: From::Columns(columns),
        }
    }
}

struct Lists<'a> {
    runtime: &'a RedDBRuntime,
}

impl RedDBRuntime {
    /// Every statement comes here, so it looks up a table only for a value that
    /// comes from a column and meets another one.
    pub(super) fn refuse_enum_lists(&self, statement: &QueryExpr) -> RedDBResult<()> {
        let lists = Lists { runtime: self };
        lists.statement(statement, &[], 0).map_or(Ok(()), Err)
    }
}

/// Whether `filter` compares two values that both can come from a column.
fn compares_columns(filter: &Filter) -> bool {
    match filter {
        Filter::CompareFields { .. } | Filter::CompareExpr { .. } => true,
        Filter::And(left, right) | Filter::Or(left, right) => {
            compares_columns(left) || compares_columns(right)
        }
        Filter::Not(inner) => compares_columns(inner),
        _ => false,
    }
}

fn sides<'q>(query: &'q QueryExpr, found: &mut Vec<Side<'q>>) {
    match query {
        QueryExpr::Table(table) => {
            let (name, from) = match &table.source {
                None | Some(TableSource::Name(_)) => {
                    (Some(table.table.as_str()), From::Table(&table.table))
                }
                Some(TableSource::Subquery(inner)) => (None, From::Query(inner)),
                Some(TableSource::SetOperation { left, .. }) => (None, From::Query(left)),
                Some(_) => (None, From::Unknown),
            };
            found.push(Side {
                table: name,
                alias: table.alias.as_deref(),
                from,
            });
        }
        QueryExpr::Join(join) => {
            join_side(&join.left, found);
            join_side(&join.right, found);
        }
        _ => {}
    }
}

/// A side of a join has no select list, unless it is the SELECT of a `WITH`
/// that took the place of its name.
fn join_side<'q>(query: &'q QueryExpr, found: &mut Vec<Side<'q>>) {
    let is_select = match query {
        QueryExpr::Table(table) => {
            matches!(table.source, None | Some(TableSource::Name(_)))
                && !(table.select_items.is_empty() && table.columns.is_empty())
        }
        QueryExpr::Join(join) => !join.return_items.is_empty(),
        _ => false,
    };
    if is_select {
        found.push(Side {
            table: None,
            alias: None,
            from: From::Query(query),
        });
    } else {
        sides(query, found);
    }
}

fn items(query: &QueryExpr) -> &[SelectItem] {
    match query {
        QueryExpr::Table(table) => &table.select_items,
        QueryExpr::Join(join) => &join.return_items,
        _ => &[],
    }
}

fn reads_all_columns(items: &[SelectItem]) -> bool {
    items.is_empty() || matches!(items, [SelectItem::Wildcard])
}

fn names_of(column: &DeclaredColumnContract) -> Option<Names> {
    names(&column.enum_variants)
}

fn names(variants: &[String]) -> Option<Names> {
    (!variants.is_empty()).then(|| variants.to_vec())
}

/// Whether the places mean the same value. Values that one list only adds at
/// its end change no place.
pub(super) fn fit(left: &[String], right: &[String]) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

/// Functions that return one of their arguments.
fn returns_an_argument(name: &str) -> bool {
    ["MIN", "MAX", "COALESCE", "NULLIF"]
        .iter()
        .any(|known| name.eq_ignore_ascii_case(known))
}

impl Lists<'_> {
    fn contract(&self, table: &str) -> Option<Arc<CollectionContract>> {
        self.runtime.db().collection_contract_arc(table)
    }

    /// Only for a name that is no table. The lock of the views is free again
    /// when this returns: a table is looked up without it.
    fn view(&self, name: &str) -> Option<Arc<CreateViewQuery>> {
        let views = self.runtime.inner.views.read();
        views.get(name).cloned()
    }

    /// The list of a column, and `Some(None)` for a column that has none.
    fn column(&self, side: Side<'_>, column: &str, depth: usize) -> Option<Option<Names>> {
        if depth > MAX_DEPTH {
            return None;
        }
        match side.from {
            From::Table(table) => match self.contract(table) {
                Some(contract) => contract
                    .declared_columns
                    .iter()
                    .find(|declared| declared.name == column)
                    .map(names_of),
                None => self.output(&self.view(table)?.query, column, depth + 1),
            },
            From::Query(query) => self.output(query, column, depth + 1),
            From::Columns(columns) => columns
                .iter()
                .find(|declared| declared.name == column)
                .map(|declared| names(&declared.enum_variants)),
            From::Unknown => None,
        }
    }

    /// The list of the column that a query returns under this name.
    fn output(&self, query: &QueryExpr, column: &str, depth: usize) -> Option<Option<Names>> {
        let mut inner = Vec::new();
        sides(query, &mut inner);
        let items = items(query);
        for item in items {
            let SelectItem::Expr { expr, alias } = item else {
                continue;
            };
            let name = match (alias, expr) {
                (Some(alias), _) => alias,
                (
                    None,
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    },
                ) => column,
                _ => continue,
            };
            if name == column {
                return Some(self.of(expr, &inner, depth));
            }
        }
        (items.is_empty() || items.contains(&SelectItem::Wildcard))
            .then(|| self.find(&inner, "", column, depth))
            .flatten()
    }

    /// The list of the column that a query returns at this place.
    fn nth_output(&self, query: &QueryExpr, place: usize, depth: usize) -> Option<Names> {
        if depth > MAX_DEPTH {
            return None;
        }
        let mut inner = Vec::new();
        sides(query, &mut inner);
        let items = items(query);
        if !reads_all_columns(items) {
            return match items.get(..=place)? {
                items if items.contains(&SelectItem::Wildcard) => None,
                [.., SelectItem::Expr { expr, .. }] => self.of(expr, &inner, depth),
                _ => None,
            };
        }
        let [side] = inner.as_slice() else {
            return None;
        };
        match side.from {
            From::Table(table) => match self.contract(table) {
                Some(contract) => names_of(contract.declared_columns.get(place)?),
                None => self.nth_output(&self.view(table)?.query, place, depth + 1),
            },
            From::Query(query) => self.nth_output(query, place, depth + 1),
            From::Columns(_) | From::Unknown => None,
        }
    }

    /// How many columns a query returns, or 0 when it isn't known here.
    fn width(&self, query: &QueryExpr, depth: usize) -> usize {
        let items = items(query);
        if !reads_all_columns(items) || depth > MAX_DEPTH {
            return items.len();
        }
        let mut inner = Vec::new();
        sides(query, &mut inner);
        match inner.as_slice() {
            [Side {
                from: From::Table(table),
                ..
            }] => match self.contract(table) {
                Some(contract) => contract.declared_columns.len(),
                None => self
                    .view(table)
                    .map_or(0, |view| self.width(&view.query, depth + 1)),
            },
            [Side {
                from: From::Query(query),
                ..
            }] => self.width(query, depth + 1),
            _ => 0,
        }
    }

    /// Both queries fill the same columns, as in a `UNION`.
    fn combine(&self, left: &QueryExpr, right: &QueryExpr, depth: usize) -> Option<RedDBError> {
        (0..self.width(left, depth)).find_map(|place| {
            self.compare(
                self.nth_output(left, place, depth),
                self.nth_output(right, place, depth),
            )
        })
    }

    fn find(
        &self,
        scope: &[Side<'_>],
        qualifier: &str,
        column: &str,
        depth: usize,
    ) -> Option<Option<Names>> {
        let is_named =
            |side: &Side<'_>| side.alias == Some(qualifier) || side.table == Some(qualifier);
        // The name of a `WITH` query is gone when its SELECT took its place.
        let is_lost = !scope.iter().any(is_named);
        let has_no_name = |side: &Side<'_>| side.alias.is_none() && side.table.is_none();
        scope
            .iter()
            .rev()
            .filter(|side| qualifier.is_empty() || is_named(side) || is_lost && has_no_name(side))
            .find_map(|side| self.column(*side, column, depth))
    }

    fn field(&self, field: &FieldRef, scope: &[Side<'_>], depth: usize) -> Option<Names> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        self.find(scope, table, column, depth).flatten()
    }

    /// The list that the value of an expression belongs to.
    fn of(&self, expr: &Expr, scope: &[Side<'_>], depth: usize) -> Option<Names> {
        match expr {
            Expr::Column { field, .. } => self.field(field, scope, depth),
            Expr::Subquery { query, .. } => self.nth_output(&query.query, 0, depth + 1),
            // As text, a value is `enum(1)` in every list.
            Expr::Cast {
                inner,
                target: DataType::Text,
                ..
            } => self.of(inner, scope, depth),
            Expr::FunctionCall { name, args, .. } if returns_an_argument(name) => {
                args.iter().find_map(|arg| self.of(arg, scope, depth))
            }
            Expr::Case {
                branches, else_, ..
            } => branches
                .iter()
                .map(|(_, value)| value)
                .chain(else_.as_deref())
                .find_map(|value| self.of(value, scope, depth)),
            _ => None,
        }
    }

    fn compare(&self, left: Option<Names>, right: Option<Names>) -> Option<RedDBError> {
        (!fit(&left?, &right?)).then(|| {
            RedDBError::Query(
                "two ENUM columns with different lists of values cannot be compared or combined. \
                 Give both columns the same list, or name the values: (a.s = 'new' AND b.s = \
                 'new') OR (a.s = 'paid' AND b.s = 'paid')"
                    .into(),
            )
        })
    }

    /// The values that become one column, as in `COALESCE(a, b)`.
    fn mixed<'e>(
        &self,
        values: impl Iterator<Item = &'e Expr>,
        scope: &[Side<'_>],
        depth: usize,
    ) -> Option<RedDBError> {
        let mut lists = values.filter_map(|value| self.of(value, scope, depth));
        let first = lists.next()?;
        lists.find_map(|list| self.compare(Some(first.clone()), Some(list)))
    }

    fn pair(
        &self,
        left: &Expr,
        right: &Expr,
        scope: &[Side<'_>],
        depth: usize,
    ) -> Option<RedDBError> {
        // Most comparisons are with a literal.
        let is_plain = |expr: &Expr| matches!(expr, Expr::Literal { .. } | Expr::Parameter { .. });
        if is_plain(left) || is_plain(right) {
            return None;
        }
        self.compare(self.of(left, scope, depth), self.of(right, scope, depth))
    }

    /// `source` goes into the column `target` of a table.
    fn copy(&self, table: &str, target: &str, source: Option<Names>) -> Option<RedDBError> {
        let source = source?;
        let target_names = self.column(Side::table(table, None), target, 0)??;
        (!target_names.starts_with(&source)).then(|| {
            RedDBError::Query(format!(
                "the ENUM column '{target}' cannot take a value from an ENUM column with a \
                 different list of values. Give both columns the same list"
            ))
        })
    }

    fn expression(&self, expr: &Expr, scope: &[Side<'_>], depth: usize) -> Option<RedDBError> {
        let mut refusal = None;
        visit_expr(expr, &mut |expr| {
            if refusal.is_some() {
                return;
            }
            refusal = match expr {
                Expr::BinaryOp {
                    op: BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge,
                    lhs,
                    rhs,
                    ..
                } => self.pair(lhs, rhs, scope, depth),
                Expr::InList { target, values, .. } => values
                    .iter()
                    .find_map(|value| self.pair(target, value, scope, depth)),
                Expr::Between {
                    target, low, high, ..
                } => self
                    .pair(target, low, scope, depth)
                    .or_else(|| self.pair(target, high, scope, depth)),
                Expr::FunctionCall { name, args, .. } if returns_an_argument(name) => {
                    self.mixed(args.iter(), scope, depth)
                }
                Expr::Case {
                    branches, else_, ..
                } => self.mixed(
                    branches
                        .iter()
                        .map(|(_, value)| value)
                        .chain(else_.as_deref()),
                    scope,
                    depth,
                ),
                Expr::Subquery { query, .. } => self.statement(&query.query, scope, depth + 1),
                _ => None,
            };
        });
        refusal
    }

    fn expressions<'e>(
        &self,
        expressions: impl IntoIterator<Item = &'e Expr>,
        scope: &[Side<'_>],
        depth: usize,
    ) -> Option<RedDBError> {
        expressions
            .into_iter()
            .find_map(|expr| self.expression(expr, scope, depth))
    }

    fn assignments(
        &self,
        table: &str,
        assignments: &[(String, Expr)],
        scope: &[Side<'_>],
    ) -> Option<RedDBError> {
        assignments.iter().find_map(|(column, value)| {
            self.copy(table, column, self.of(value, scope, 0))
                .or_else(|| self.expression(value, scope, 0))
        })
    }

    fn statement(
        &self,
        statement: &QueryExpr,
        outer: &[Side<'_>],
        depth: usize,
    ) -> Option<RedDBError> {
        if depth > MAX_DEPTH {
            return None;
        }
        let mut scope = outer.to_vec();
        let selected = |items: &[SelectItem], scope: &[Side<'_>]| {
            items.iter().find_map(|item| match item {
                SelectItem::Wildcard => None,
                SelectItem::Expr { expr, .. } => self.expression(expr, scope, depth),
            })
        };
        let condition =
            |condition: Option<&Expr>, filter: Option<&Filter>, scope: &[Side<'_>]| match (
                condition, filter,
            ) {
                (Some(condition), _) => self.expression(condition, scope, depth),
                (None, Some(filter)) if compares_columns(filter) => {
                    self.expression(&filter_to_expr(filter), scope, depth)
                }
                (None, _) => None,
            };
        match statement {
            QueryExpr::Table(table) => {
                sides(statement, &mut scope);
                let order = table
                    .order_by
                    .iter()
                    .filter_map(|order| order.expr.as_ref());
                selected(&table.select_items, &scope)
                    .or_else(|| condition(table.where_expr.as_ref(), table.filter.as_ref(), &scope))
                    .or_else(|| condition(table.having_expr.as_ref(), None, &scope))
                    .or_else(|| self.expressions(order, &scope, depth))
                    .or_else(|| match &table.source {
                        Some(TableSource::Subquery(inner)) => {
                            self.statement(inner, outer, depth + 1)
                        }
                        Some(TableSource::SetOperation { left, right, .. }) => self
                            .combine(left, right, depth + 1)
                            .or_else(|| self.statement(left, outer, depth + 1))
                            .or_else(|| self.statement(right, outer, depth + 1)),
                        Some(TableSource::Recursive { anchor, term, .. }) => self
                            .combine(anchor, term, depth + 1)
                            .or_else(|| self.statement(anchor, outer, depth + 1))
                            .or_else(|| self.statement(term, outer, depth + 1)),
                        _ => None,
                    })
            }
            QueryExpr::Join(join) => {
                sides(statement, &mut scope);
                let (mut left, mut right) = (Vec::new(), Vec::new());
                join_side(&join.left, &mut left);
                join_side(&join.right, &mut right);
                let order = join.order_by.iter().filter_map(|order| order.expr.as_ref());
                self.compare(
                    self.field(&join.on.left_field, &scope, depth),
                    self.field(&join.on.right_field, &scope, depth),
                )
                .or_else(|| {
                    join.using_columns.iter().find_map(|column| {
                        self.compare(
                            self.find(&left, "", column, depth).flatten(),
                            self.find(&right, "", column, depth).flatten(),
                        )
                    })
                })
                .or_else(|| condition(None, join.filter.as_ref(), &scope))
                .or_else(|| condition(join.having.as_ref(), None, &scope))
                .or_else(|| selected(&join.return_items, &scope))
                .or_else(|| self.expressions(order, &scope, depth))
                .or_else(|| self.statement(&join.left, &scope, depth + 1))
                .or_else(|| self.statement(&join.right, &scope, depth + 1))
            }
            QueryExpr::Hybrid(hybrid) => self.statement(&hybrid.structured, outer, depth + 1),
            QueryExpr::CreateTable(create) => {
                scope.push(Side::columns(&create.columns));
                let checks = create.columns.iter().filter_map(|column| {
                    let check = column.check.as_ref()?;
                    Some(check.expression())
                });
                self.expressions(checks, &scope, depth)
                    .or_else(|| self.statement(&create.as_select.as_ref()?.query, outer, depth + 1))
            }
            QueryExpr::AlterTable(alter) => alter.operations.iter().find_map(|operation| {
                let AlterOperation::AddColumn(column) = operation else {
                    return None;
                };
                let scope = [
                    Side::table(&alter.name, None),
                    Side::columns(std::slice::from_ref(column)),
                ];
                self.expression(column.check.as_ref()?.expression(), &scope, depth)
            }),
            QueryExpr::Insert(insert) => {
                let from_source = insert.source.as_deref().and_then(|source| {
                    let contract = self.contract(&insert.table);
                    let declared: Vec<_> = contract
                        .iter()
                        .flat_map(|contract| &contract.declared_columns)
                        .map(|column| &column.name)
                        .collect();
                    let columns = if insert.columns.is_empty() {
                        declared
                    } else {
                        insert.columns.iter().collect()
                    };
                    columns
                        .iter()
                        .enumerate()
                        .find_map(|(place, column)| {
                            self.copy(&insert.table, column, self.nth_output(source, place, depth))
                        })
                        .or_else(|| self.statement(source, outer, depth + 1))
                });
                let action = insert.on_conflict.as_ref().map(|clause| &clause.action);
                let Some(OnConflictAction::DoUpdate {
                    assignments,
                    predicate,
                }) = action
                else {
                    return from_source;
                };
                scope.push(Side::table(&insert.table, Some("EXCLUDED")));
                from_source
                    .or_else(|| self.assignments(&insert.table, assignments, &scope))
                    .or_else(|| condition(predicate.as_ref(), None, &scope))
            }
            QueryExpr::Update(update) => {
                if let Some(source) = &update.source {
                    scope.push(Side::table(&source.table, source.alias.as_deref()));
                }
                let alias = update
                    .source
                    .as_ref()
                    .and_then(|s| s.target_alias.as_deref());
                scope.push(Side::table(&update.table, alias));
                let insert = update
                    .source
                    .as_ref()
                    .and_then(|source| source.merge_insert.as_ref());
                self.assignments(&update.table, &update.assignment_exprs, &scope)
                    .or_else(|| {
                        let insert = insert?;
                        insert
                            .columns
                            .iter()
                            .zip(&insert.values)
                            .find_map(|(column, value)| {
                                self.copy(&update.table, column, self.of(value, &scope, depth))
                            })
                    })
                    .or_else(|| {
                        condition(update.where_expr.as_ref(), update.filter.as_ref(), &scope)
                    })
            }
            QueryExpr::Delete(delete) => {
                if let Some(source) = &delete.source {
                    scope.push(Side::table(&source.table, source.alias.as_deref()));
                }
                let alias = delete
                    .source
                    .as_ref()
                    .and_then(|s| s.target_alias.as_deref());
                scope.push(Side::table(&delete.table, alias));
                condition(delete.where_expr.as_ref(), delete.filter.as_ref(), &scope)
            }
            _ => None,
        }
    }
}
