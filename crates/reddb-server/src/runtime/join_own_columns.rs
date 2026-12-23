//! Columns that a joined row must not take from another relation.
//!
//! A joined row has one plain `email`. Where the relation `o` has no value of
//! its own, `o.email` finds the one of another relation, and a policy can deny
//! the caller that column. For these columns the row also gets `o.email`, which
//! is found first and is `NULL` without a value.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

use reddb_rql::ast::{JoinQuery, Projection, QueryExpr, TableQuery};
use reddb_types::Value;

use super::authz::denied_columns::is_path;
use super::authz::policy_columns::{
    collect_join_clause_columns, collect_projection_columns_for_table, is_stored_table,
    join_sources,
};
use super::RedDBRuntime;
use crate::storage::query::unified::UnifiedRecord;

pub(super) struct OwnColumn {
    /// The alias of the relation, or its name.
    relation: String,
    column: String,
    /// The full names that a statement can use for it.
    names: Vec<String>,
}

type OwnColumns = Rc<[OwnColumn]>;

thread_local! {
    static CURRENT: RefCell<OwnColumns> = RefCell::new(Rc::new([]));
}

/// The columns of the join that runs now, also for the joins inside it.
pub(super) fn current() -> OwnColumns {
    CURRENT.with_borrow(Rc::clone)
}

/// Restores the columns of the outer statement.
pub(super) struct Scope(OwnColumns);

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.set(self.0.clone());
    }
}

pub(super) fn enter(runtime: &RedDBRuntime, query: &JoinQuery) -> Scope {
    Scope(CURRENT.replace(own_columns(runtime, query).into()))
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

fn own_columns(runtime: &RedDBRuntime, query: &JoinQuery) -> Vec<OwnColumn> {
    let mut sources = Vec::new();
    join_sources(query, &mut sources);
    let denied: Vec<_> = sources
        .iter()
        .filter(|source| is_stored_table(source))
        .filter_map(|source| Some((*source, runtime.denied_columns(&source.table)?)))
        .collect();
    let projections = reddb_rql::sql_lowering::effective_join_projections(query);
    // `*` is refused if any relation of the join has a denied column.
    if denied.is_empty() || projections.contains(&Projection::All) {
        return Vec::new();
    }
    let mut joins = Vec::new();
    nested_joins(query, &mut joins);
    let mut own = Vec::new();
    for source in &sources {
        let (table, alias) = (source.table.as_str(), source.alias.as_deref());
        let mut read = BTreeSet::new();
        for projection in &projections {
            collect_projection_columns_for_table(projection, table, alias, &mut read);
        }
        for join in &joins {
            collect_join_clause_columns(join, table, alias, &mut read);
        }
        read.retain(|column| {
            !is_path(column)
                && denied.iter().any(|(other, denied)| {
                    !std::ptr::eq(*other, *source) && denied.may_deny(runtime, column)
                })
        });
        own.extend(read.into_iter().map(|column| {
            OwnColumn {
                relation: relation(source).to_string(),
                names: std::iter::once(table)
                    .chain(alias)
                    .map(|name| format!("{name}.{column}"))
                    .collect(),
                column,
            }
        }));
    }
    own
}

/// The columns of `relation` under their full names, taken from its `row`.
pub(super) fn named(own: &OwnColumns, relation: &str, row: &UnifiedRecord) -> Vec<(String, Value)> {
    own.iter()
        .filter(|own| own.relation == relation)
        .flat_map(|own| {
            let value = row.get(&own.column).or_else(|| {
                row.iter_fields()
                    .find(|(name, _)| name.eq_ignore_ascii_case(&own.column))
                    .map(|(_, value)| value)
            });
            let value = value.cloned().unwrap_or(Value::Null);
            own.names
                .iter()
                .map(move |name| (name.clone(), value.clone()))
        })
        .collect()
}

/// Rows of `query` without a row of a relation have none of its columns.
pub(super) fn fill_absent(query: &JoinQuery, rows: &mut [UnifiedRecord]) {
    let own = current();
    if own.is_empty() {
        return;
    }
    let mut sources = Vec::new();
    join_sources(query, &mut sources);
    for own in own.iter() {
        if !sources
            .iter()
            .any(|source| relation(source) == own.relation)
        {
            continue;
        }
        for row in rows.iter_mut() {
            for name in &own.names {
                if !row.contains_column(name) {
                    row.set(name, Value::Null);
                }
            }
        }
    }
}
