use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

use reddb_engine::query::runtime::field_resolution::resolve_runtime_document_path;
use reddb_rql::ast::{Expr, FieldRef, JoinQuery, Projection, QueryExpr, TableQuery, TableSource};
use reddb_types::Value;

use super::authz::denied_columns::is_path;
use super::authz::policy_columns::{
    collect_join_clause_columns, collect_projection_columns_for_table, is_stored_table,
    join_sources,
};
use super::join_filter::JoinOutput;
use super::query_exec::lateral;
use super::virtual_columns::contract_has_virtual_generated_columns;
use super::where_subquery::{is_row_field, may_read};
use super::{RedDB, RedDBRuntime};
use crate::storage::query::unified::UnifiedRecord;
use crate::RedDBResult;

pub(crate) struct OwnColumn {
    relation: String,
    column: String,
    names: Vec<String>,
    denied: bool,
    hidden: bool,
}

pub(super) const HIDDEN: &str = "_\0join_hidden:";

pub(crate) type OwnColumns = Rc<[OwnColumn]>;

struct Declared {
    relation: String,
    columns: Vec<String>,
}

#[derive(Clone)]
struct Current {
    own: OwnColumns,
    declared: Rc<[Declared]>,
    read: Rc<[Read]>,
}

struct Read {
    relation: String,
    columns: Option<BTreeSet<String>>,
}

thread_local! {
    static CURRENT: RefCell<Current> = RefCell::new(Current {
        own: Rc::new([]),
        declared: Rc::new([]),
        read: Rc::new([]),
    });
}

pub(crate) fn current() -> OwnColumns {
    CURRENT.with_borrow(|current| Rc::clone(&current.own))
}

pub(super) fn any_denied() -> bool {
    CURRENT.with_borrow(|current| current.own.iter().any(|own| own.denied))
}

pub(super) fn drop_hidden(rows: &mut [UnifiedRecord]) {
    if !CURRENT.with_borrow(|current| current.own.iter().any(|own| own.hidden)) {
        return;
    }
    for row in rows {
        let marks: Vec<_> = row
            .iter_fields()
            .filter(|(name, _)| name.starts_with(HIDDEN))
            .map(|(name, _)| std::sync::Arc::clone(name))
            .collect();
        for mark in marks {
            row.remove_column(&mark[HIDDEN.len()..]);
            row.remove_column(&mark);
        }
    }
}

pub(crate) struct Scope(Current);

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.set(self.0.clone());
    }
}

pub(crate) fn enter(runtime: &RedDBRuntime, query: &JoinQuery) -> Scope {
    let mut sources = Vec::new();
    table_sides(query, &mut sources);
    let db = runtime.inner.db.snapshot();
    Scope(CURRENT.replace(Current {
        own: own_columns(runtime, &db, query, &sources).into(),
        declared: declared_columns(&db, &sources).into(),
        read: read_columns(&db, query, &sources).into(),
    }))
}

pub(super) fn reads(relation: &str, name: &str) -> bool {
    CURRENT.with_borrow(|current| {
        current
            .read
            .iter()
            .filter(|read| read.relation == relation)
            .any(|read| {
                read.columns.as_ref().is_none_or(|columns| {
                    let is_name = |column: &String| {
                        let rest = column.strip_prefix(name);
                        rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
                    };
                    columns.iter().any(is_name)
                })
            })
    })
}

fn read_columns(db: &RedDB, query: &JoinQuery, sources: &[Side<'_>]) -> Vec<Read> {
    let projections = reddb_rql::sql_lowering::effective_join_projections(query);
    let select_all = projections.is_empty() || projections.contains(&Projection::All);
    let mut joins = Vec::new();
    nested_joins(query, &mut joins);
    let mut found = Vec::new();
    for (_, source) in sources {
        let has_virtual = db
            .collection_contract_arc(&source.table)
            .is_some_and(|contract| contract_has_virtual_generated_columns(&contract));
        if !has_virtual {
            continue;
        }
        let mut columns = BTreeSet::new();
        let mut all = select_all;
        for join in joins.iter().filter(|join| join.lateral) {
            all |= lateral::inputs(join)
                .and_then(|(left, _, inner)| {
                    lateral::replace_outer_columns(left, inner, |column| {
                        columns.insert(column.to_string());
                        Expr::lit(Value::Null)
                    })
                })
                .is_err();
        }
        let columns = (!all).then(|| {
            let (table, alias) = (source.table.as_str(), source.alias.as_deref());
            for projection in &projections {
                collect_projection_columns_for_table(projection, table, alias, &mut columns);
            }
            for join in &joins {
                collect_join_clause_columns(join, table, alias, &mut columns);
                columns.extend(join.using_columns.iter().cloned());
            }
            columns
        });
        found.push(Read {
            relation: relation(source).to_string(),
            columns,
        });
    }
    found
}

fn relation(table: &TableQuery) -> &str {
    table.alias.as_deref().unwrap_or(&table.table)
}

fn nested_joins<'a>(query: &'a JoinQuery, out: &mut Vec<&'a JoinQuery>) {
    out.push(query);
    for side in [&query.left, &query.right] {
        if let QueryExpr::Join(inner) = side.as_ref() {
            nested_joins(inner, out);
        }
    }
}

type Side<'a> = (&'a QueryExpr, &'a TableQuery);

fn table_sides<'a>(join: &'a JoinQuery, out: &mut Vec<Side<'a>>) {
    for side in [join.left.as_ref(), join.right.as_ref()] {
        match side {
            QueryExpr::Join(inner) => table_sides(inner, out),
            QueryExpr::Table(table) => out.push((side, table)),
            _ => {}
        }
    }
}

fn elsewhere(db: &RedDB, sources: &[Side<'_>], source: &TableQuery, column: &str) -> bool {
    sources
        .iter()
        .any(|(side, other)| !std::ptr::eq(*other, source) && may_read(db, side, column))
}

fn stored_columns(db: &RedDB, source: &TableQuery) -> Vec<String> {
    let whole = matches!(
        reddb_rql::sql_lowering::effective_table_projections(source).as_slice(),
        [] | [Projection::All]
    );
    if !whole || !is_stored_table(source) {
        return Vec::new();
    }
    db.collection_contract_arc(&source.table)
        .filter(|contract| contract.declared_model.is_table())
        .map(|contract| {
            let columns = contract.declared_columns.iter();
            columns.map(|column| column.name.clone()).collect()
        })
        .unwrap_or_default()
}

fn declared_columns(db: &RedDB, sources: &[Side<'_>]) -> Vec<Declared> {
    sources
        .iter()
        .map(|(_, source)| Declared {
            relation: relation(source).to_string(),
            columns: stored_columns(db, source)
                .into_iter()
                .filter(|column| elsewhere(db, sources, source, column))
                .collect(),
        })
        .filter(|declared| !declared.columns.is_empty())
        .collect()
}

pub(super) fn fill_declared(side: &QueryExpr, rows: &mut [UnifiedRecord]) {
    let QueryExpr::Table(table) = side else {
        return;
    };
    let declared = CURRENT.with_borrow(|current| Rc::clone(&current.declared));
    let Some(declared) = declared
        .iter()
        .find(|declared| declared.relation == relation(table))
    else {
        return;
    };
    let mut complete = None;
    for row in rows {
        let columns = (row.columns().as_ptr(), row.columns().len());
        if complete == Some(columns) {
            continue;
        }
        let mut lacks = false;
        for column in &declared.columns {
            if !row.contains_column(column) {
                lacks = true;
                row.set(column, Value::Null);
            }
        }
        if !lacks && row.overflow().is_none() {
            complete = Some(columns);
        }
    }
}

fn own_columns(
    runtime: &RedDBRuntime,
    db: &RedDB,
    query: &JoinQuery,
    sources: &[Side<'_>],
) -> Vec<OwnColumn> {
    let projections = reddb_rql::sql_lowering::effective_join_projections(query);
    let select_all = projections.is_empty() || projections.contains(&Projection::All);
    let denied: Vec<_> = sources
        .iter()
        .filter(|(_, source)| !select_all && is_stored_table(source))
        .filter_map(|(_, source)| Some((*source, runtime.denied_columns(&source.table)?)))
        .collect();
    let mut joins = Vec::new();
    nested_joins(query, &mut joins);
    let mut own = Vec::new();
    for (_, source) in sources {
        let (table, alias) = (source.table.as_str(), source.alias.as_deref());
        let mut read = BTreeSet::new();
        let mut paths = BTreeSet::new();
        let mut collect_path = |field: &FieldRef| {
            let FieldRef::TableColumn {
                table: owner,
                column,
            } = field
            else {
                return;
            };
            if (owner == table || Some(owner.as_str()) == alias) && is_path(column) {
                paths.insert(column.clone());
            }
        };
        for projection in &projections {
            collect_projection_columns_for_table(projection, table, alias, &mut read);
            super::join_filter::visit_projection_fields(projection, &mut collect_path);
        }
        for join in &joins {
            collect_join_clause_columns(join, table, alias, &mut read);
            if let Some(filter) = &join.filter {
                super::join_filter::visit_filter_fields(filter, &mut collect_path);
            }
            for order in &join.order_by {
                if let Some(expr) = &order.expr {
                    super::join_filter::visit_expr_fields(expr, &mut collect_path);
                } else {
                    collect_path(&order.field);
                }
            }
        }
        let stored = stored_columns(db, source);
        let can_lack = |column: &String| match &source.source {
            Some(TableSource::Values { columns, .. }) => !columns.contains(column),
            _ => !is_row_field(column) && !stored.contains(column),
        };
        for column in read {
            let nested = paths.contains(&column);
            if column == "*" || (is_path(&column) && !nested) {
                continue;
            }
            let denied = denied.iter().any(|(other, denied)| {
                !std::ptr::eq(*other, *source) && denied.may_deny(runtime, &column)
            });
            if !(nested || denied || can_lack(&column) && elsewhere(db, sources, source, &column)) {
                continue;
            }
            let table_is_free = denied
                || !sources.iter().any(|(_, other)| {
                    !std::ptr::eq(*other, *source)
                        && (relation(other) == table || other.table == table)
                });
            own.push(OwnColumn {
                relation: relation(source).to_string(),
                names: std::iter::once(table)
                    .filter(|table| {
                        alias.is_none() || table_is_free && !table.starts_with("__subq_")
                    })
                    .chain(alias)
                    .map(|name| format!("{name}.{column}"))
                    .collect(),
                column,
                denied,
                hidden: select_all,
            });
        }
    }
    own
}

pub(super) fn values<'a>(
    own: &'a OwnColumns,
    relation: &str,
    row: &UnifiedRecord,
) -> Vec<(&'a OwnColumn, Value)> {
    own.iter()
        .filter(|own| own.relation == relation)
        .map(|own| {
            let value = row.get(&own.column).cloned().or_else(|| {
                if own.denied {
                    row.iter_fields()
                        .find(|(name, _)| name.eq_ignore_ascii_case(&own.column))
                        .map(|(_, value)| value.clone())
                } else {
                    let (root, _) = own.column.split_once(['.', '['])?;
                    if root != "body" && !row.contains_column(root) {
                        return None;
                    }
                    resolve_runtime_document_path(row, &own.column)
                }
            });
            (own, value.unwrap_or(Value::Null))
        })
        .collect()
}

impl OwnColumn {
    pub(super) fn has_name(&self, name: &str) -> bool {
        self.names.iter().any(|own| own == name)
    }
    pub(super) fn set(&self, row: &mut UnifiedRecord, value: &Value) {
        for name in &self.names {
            if self.hidden && !row.contains_column(name) {
                row.set(&format!("{HIDDEN}{name}"), Value::Null);
            }
            row.set(name, value.clone());
        }
    }
}

pub(super) struct FillAbsent<'a> {
    own: OwnColumns,
    relations: Vec<&'a str>,
    output: &'a mut dyn JoinOutput,
}

impl<'a> FillAbsent<'a> {
    pub(super) fn new(query: &'a JoinQuery, output: &'a mut dyn JoinOutput) -> Self {
        let mut sources = Vec::new();
        join_sources(query, &mut sources);
        Self {
            own: current(),
            relations: sources.into_iter().map(relation).collect(),
            output,
        }
    }
}

impl JoinOutput for FillAbsent<'_> {
    fn reserve(&mut self, rows: usize) {
        self.output.reserve(rows);
    }
    fn push(&mut self, mut row: UnifiedRecord) -> RedDBResult<()> {
        for own in self.own.iter() {
            if self.relations.contains(&own.relation.as_str())
                && own.names.iter().any(|name| !row.contains_column(name))
            {
                own.set(&mut row, &Value::Null);
            }
        }
        self.output.push(row)
    }
}

#[cfg(test)]
#[path = "join_own_columns_tests.rs"]
mod tests;
