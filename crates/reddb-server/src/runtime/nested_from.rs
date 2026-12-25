//! What the FROM of a nested SELECT gives: the rows of a stored collection, of
//! a view or of another SELECT.

use super::having_exists::visit_table_exists;
use super::impl_core_outer_scope::{names_outer_scope, OuterScope, SelectReads};
use super::join_filter::may_have_undeclared_field;
use super::where_subquery::contains_subquery;
use super::{RedDB, RedDBRuntime};
use crate::storage::query::unified::UnifiedResult;
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::visit_query_expr;
use reddb_rql::ast::{Expr, FieldRef, QueryExpr, SelectItem, TableQuery, TableSource};
use reddb_types::Value;
use std::collections::BTreeSet;

fn query_error(message: impl Into<String>) -> RedDBError {
    RedDBError::Query(message.into())
}

/// Whether the rows of a relation have a column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Has {
    No,
    /// A field that the collection does not declare, as in a document.
    Maybe,
    Yes,
}

pub(super) struct Relation<'a> {
    pub(super) name: String,
    runtime: &'a RedDBRuntime,
    table: String,
    /// The SELECT behind a view, or the one in FROM. `None`: a collection.
    select: Option<TableSource>,
}

impl<'a> Relation<'a> {
    pub(super) fn new(runtime: &'a RedDBRuntime, query: &TableQuery) -> RedDBResult<Self> {
        let select = match &query.source {
            None | Some(TableSource::Name(_)) => runtime
                .view_select(&query.table)?
                .map(|select| TableSource::Subquery(Box::new(select))),
            source => source.clone(),
        };
        Ok(Self {
            name: query.alias.as_ref().unwrap_or(&query.table).clone(),
            runtime,
            table: query.table.clone(),
            select,
        })
    }

    /// Whether the rows come from a SELECT, so only its columns may be read.
    pub(super) fn is_select(&self) -> bool {
        self.select.is_some()
    }

    /// Whether a condition can tell the columns of this relation from others.
    pub(super) fn has_known_columns(&self) -> bool {
        self.is_select() || has_known_columns(&self.runtime.inner.db.snapshot(), &self.table)
    }

    pub(super) fn has(&self, name: &str) -> Has {
        let db = self.runtime.inner.db.snapshot();
        match &self.select {
            Some(source) => source_has(&db, source, name),
            None if has_known_columns(&db, &self.table) => collection_has(&db, &self.table, name),
            None => Has::No,
        }
    }

    /// Whether `field` of a nested SELECT over this relation is a column of the
    /// row around it. A name that both can have is refused: it must not mean
    /// one of them by chance.
    pub(super) fn leaves_to(&self, outer: &Relation, field: &FieldRef) -> RedDBResult<bool> {
        let FieldRef::TableColumn { table, column } = field else {
            return Err(query_error("EXISTS requires relational columns"));
        };
        if table.is_empty() {
            if column == "*" {
                return Ok(false);
            }
            return match (self.has(column), outer.has(column)) {
                (Has::Yes, _) | (_, Has::No) => Ok(false),
                (Has::No, _) => Ok(true),
                (Has::Maybe, _) => Err(query_error(format!(
                    "column '{column}' can be one of '{0}' or one of '{1}'; write '{0}.{column}' or '{1}.{column}'",
                    self.name, outer.name
                ))),
            };
        }
        if *table == self.name {
            Ok(false)
        } else if *table == outer.name {
            Ok(true)
        } else {
            Err(query_error(format!(
                "relation {table} does not exist in EXISTS"
            )))
        }
    }

    /// The columns of this relation that `query`, a SELECT over it, reads.
    fn columns_read(&self, query: &TableQuery) -> RedDBResult<BTreeSet<String>> {
        let reads = SelectReads::of(&QueryExpr::Table(query.clone()));
        if !reads.subqueries.is_empty() {
            return Err(query_error(
                "nested subqueries are unsupported in a correlated subquery",
            ));
        }
        let is_output = |name: &str| {
            query.select_items.iter().any(
                |item| matches!(item, SelectItem::Expr { alias: Some(alias), .. } if alias == name),
            )
        };
        let before = reads.fields.iter().map(|field| (field, false));
        let after = reads
            .fields_after_grouping
            .iter()
            .map(|field| (field, true));
        let mut columns = BTreeSet::new();
        for (field, after_grouping) in before.chain(after) {
            let FieldRef::TableColumn { table, column } = field else {
                return Err(query_error(
                    "a correlated subquery requires relational columns",
                ));
            };
            if !table.is_empty() && *table != self.name {
                return Err(query_error(format!(
                    "relation {table} does not exist in the subquery"
                )));
            }
            if column == "*" || after_grouping && table.is_empty() && is_output(column) {
                continue;
            }
            if self.has(column) == Has::No {
                return Err(query_error(format!(
                    "unknown column {}.{column}",
                    self.name
                )));
            }
            columns.insert(column.clone());
        }
        Ok(columns)
    }
}

/// Whether the columns of a collection are declared, or free as in a document.
fn has_known_columns(db: &RedDB, table: &str) -> bool {
    db.collection_contract_arc(table).is_some_and(|contract| {
        !contract.declared_columns.is_empty()
            || matches!(contract.schema_mode, crate::catalog::SchemaMode::Dynamic)
    })
}

fn collection_has(db: &RedDB, table: &str, name: &str) -> Has {
    let Some(contract) = db.collection_contract_arc(table) else {
        return Has::Maybe;
    };
    let columns = &contract.declared_columns;
    if columns.iter().any(|column| column.name == name) {
        Has::Yes
    } else if columns.is_empty() || may_have_undeclared_field(db, &contract, name) {
        Has::Maybe
    } else {
        Has::No
    }
}

fn source_has(db: &RedDB, source: &TableSource, name: &str) -> Has {
    let listed = |found: bool| if found { Has::Yes } else { Has::No };
    match source {
        TableSource::Name(table) => collection_has(db, table, name),
        TableSource::Subquery(select) => select_gives(db, select, name),
        TableSource::SetOperation { left, .. } => select_gives(db, left, name),
        TableSource::Values { columns, .. } => listed(columns.iter().any(|column| column == name)),
        TableSource::Unnest {
            column, ordinality, ..
        } => listed(column == name || ordinality.as_deref() == Some(name)),
        TableSource::Recursive {
            columns, anchor, ..
        } if columns.is_empty() => select_gives(db, anchor, name),
        TableSource::Recursive { columns, .. } => listed(columns.iter().any(|c| c == name)),
        _ => Has::Maybe,
    }
}

/// Whether the FROM of `select` has a column `name`.
fn from_has(db: &RedDB, select: &QueryExpr, name: &str) -> Has {
    match select {
        QueryExpr::Table(table) => match &table.source {
            Some(source) => source_has(db, source, name),
            None => collection_has(db, &table.table, name),
        },
        QueryExpr::Join(join) => {
            from_has(db, &join.left, name).max(from_has(db, &join.right, name))
        }
        _ => Has::Maybe,
    }
}

/// Whether `select` gives a column `name`, spelled exactly like that.
fn select_gives(db: &RedDB, select: &QueryExpr, name: &str) -> Has {
    let items = match select {
        QueryExpr::Table(table) => &table.select_items,
        QueryExpr::Join(join) => &join.return_items,
        _ => return Has::Maybe,
    };
    if items.is_empty() {
        return from_has(db, select, name);
    }
    let gives = |item: &SelectItem| match item {
        SelectItem::Wildcard => from_has(db, select, name),
        SelectItem::Expr {
            alias: Some(alias), ..
        } if alias == name => Has::Yes,
        SelectItem::Expr {
            expr:
                Expr::Column {
                    field: FieldRef::TableColumn { column, .. },
                    ..
                },
            alias: None,
        } if column == name => Has::Yes,
        // No column can be read by a name that the statement doesn't give.
        SelectItem::Expr { .. } => Has::No,
    };
    items.iter().map(gives).max().unwrap_or(Has::No)
}

fn has_parameter(query: &TableQuery) -> bool {
    let mut found = false;
    visit_query_expr(&QueryExpr::Table(query.clone()), &mut |part| {
        found |= matches!(part, Expr::Parameter { .. });
    });
    found
}

impl RedDBRuntime {
    /// `query`, a SELECT over a view, on the collection behind the view. `None`
    /// if the view does more than filter and pick columns. Parameters stand for
    /// the columns of the outer row, so none of them can mean a column that
    /// only the collection has.
    pub(super) fn select_behind_view(
        &self,
        relation: &Relation,
        query: &TableQuery,
        is_plain: impl Fn(&TableQuery) -> bool,
    ) -> RedDBResult<Option<TableQuery>> {
        relation.columns_read(query)?;
        if !matches!(query.source, None | Some(TableSource::Name(_))) {
            return Ok(None);
        }
        // The column gate knows a parameter only in WHERE.
        let mut lists = query.clone();
        lists.where_expr = None;
        lists.filter = None;
        if has_parameter(&lists) {
            return Ok(None);
        }
        let select = QueryExpr::Table(query.clone());
        let QueryExpr::Table(mut behind) = self.rewrite_view_refs(select)? else {
            return Ok(None);
        };
        // The materialized view is a collection of its own.
        if behind.table == query.table
            || !matches!(behind.source, None | Some(TableSource::Name(_)))
        {
            return Ok(None);
        }
        behind.where_expr = behind.where_expr.take().or_else(|| {
            let filter = behind.filter.as_ref();
            filter.map(reddb_rql::sql_lowering::filter_to_expr)
        });
        behind.filter = None;
        let mut nested = behind.where_expr.as_ref().is_some_and(contains_subquery);
        visit_table_exists(&behind, |_| nested = true);
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&behind.table);
        let plain = !nested
            && is_plain(&behind)
            && contract.is_some_and(|contract| !contract.declared_columns.is_empty())
            && !self.runs_as_statement(&QueryExpr::Table(behind.clone()));
        Ok(plain.then_some(behind))
    }

    /// Reads once what `query`, a SELECT over `relation`, needs of its rows.
    /// This is a SELECT of the caller like any other, with the same rights, row
    /// policies and masks.
    pub(super) fn rows_for_subquery(
        &self,
        relation: &Relation,
        query: &TableQuery,
        outer: &QueryExpr,
    ) -> RedDBResult<UnifiedResult> {
        let columns = relation.columns_read(query)?;
        let mut read = TableQuery::new(&query.table);
        read.source = query.source.clone();
        read.alias = query.alias.clone();
        if let Some(TableSource::Subquery(select)) = &read.source {
            let scope = OuterScope::of([outer]);
            if names_outer_scope(select, &scope.names) {
                return Err(query_error(
                    "NOT_YET_SUPPORTED: a SELECT in the FROM of a subquery that reads the outer row",
                ));
            }
            let select = self.rewrite_view_refs((**select).clone())?;
            self.refuse_unqualified_outer_columns(&select, &scope, &[])?;
        }
        if query.select_items.contains(&SelectItem::Wildcard) || query.select_items.is_empty() {
            // `SELECT *` needs the right to read every column.
            let mut whole = read.clone();
            whole.select_items = vec![SelectItem::Wildcard];
            whole.limit = Some(0);
            self.execute_query_expr(QueryExpr::Table(whole))?;
        }
        read.select_items = columns
            .iter()
            .map(|column| SelectItem::Expr {
                expr: Expr::col(FieldRef::column(&relation.name, column)),
                alias: Some(column.clone()),
            })
            .collect();
        if read.select_items.is_empty() {
            read.select_items.push(SelectItem::Expr {
                expr: Expr::lit(Value::Integer(1)),
                alias: Some("row".into()),
            });
        }
        let result = self.execute_query_expr(QueryExpr::Table(read))?.result;
        super::materialization_limit::guard(&self.db(), "subquery", result.records.len())?;
        super::query_budget::charge(u64::try_from(result.records.len()).unwrap_or(u64::MAX))?;
        Ok(result)
    }
}
