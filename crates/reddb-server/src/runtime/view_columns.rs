//! Which view names a column that `ALTER TABLE ... DROP COLUMN` removes.
//!
//! Without the column it would read `NULL`, so `WHERE NOT (old = 1)` in the
//! view would accept every row, also for a DELETE that reads the view. A view
//! that only has a `*` goes on without the column.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use reddb_rql::ast::{CreateViewQuery, FieldRef, QueryExpr, SelectItem, TableQuery, TableSource};

use super::authz::privilege::collect_nested_reads;
use super::impl_core_outer_scope::{
    relation_scopes_for_query, selects_in_from, table_scopes, SelectReads,
};
use super::impl_core_result_cache_scopes::{collect_table_refs, reads_universal_source};
use super::write_names::is_output;
use super::RedDBRuntime;
use crate::storage::query::is_universal_entity_source;

/// SELECTs and views inside each other. Whatever is deeper counts as a reader.
const MAX_DEPTH: usize = 32;

type Views = HashMap<String, Arc<CreateViewQuery>>;

/// Where a name comes from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// From the column that goes away.
    Dropped,
    Elsewhere,
    Unknown,
}

/// One table, view or SELECT of a FROM.
#[derive(Clone)]
struct Side<'q> {
    names: Vec<String>,
    from: &'q QueryExpr,
    /// How many SELECTs are around it.
    depth: usize,
}

struct DroppedColumn<'a> {
    runtime: &'a RedDBRuntime,
    views: &'a Views,
    table: &'a str,
    column: &'a str,
}

impl RedDBRuntime {
    /// The views that name `column` of `table`, by their names.
    pub(super) fn views_that_name(&self, table: &str, column: &str) -> Vec<String> {
        let views = self.inner.views.read();
        let dropped = DroppedColumn {
            runtime: self,
            views: &views,
            table,
            column,
        };
        let readers = views.iter();
        let mut names: Vec<_> = readers
            .filter(|(_, view)| dropped.is_read_by(&view.query, &[], 0))
            .map(|(name, _)| name.clone())
            .collect();
        names.sort();
        names
    }

    /// Whether `table` is one of `names`, or stands behind a view among them.
    pub(super) fn is_table_behind(&self, table: &str, names: Vec<String>) -> bool {
        is_behind(&self.inner.views.read(), table, names)
    }
}

fn is_behind(views: &Views, table: &str, mut names: Vec<String>) -> bool {
    let mut seen = HashSet::new();
    while let Some(name) = names.pop() {
        if name == table || is_universal_entity_source(&name) {
            return true;
        }
        let Some(view) = views.get(&name) else {
            continue;
        };
        if seen.insert(name) {
            if reads_universal_source(&view.query) {
                return true;
            }
            names.extend(tables_read_by(&view.query));
        }
    }
    false
}

fn tables_read_by(query: &QueryExpr) -> Vec<String> {
    let mut names = collect_table_refs(query);
    collect_nested_reads(query, &mut names);
    names
}

fn add_sides<'q>(query: &'q QueryExpr, depth: usize, sides: &mut Vec<Side<'q>>) {
    let names = match query {
        QueryExpr::Join(join) => {
            add_sides(&join.left, depth, sides);
            add_sides(&join.right, depth, sides);
            return;
        }
        QueryExpr::Table(table) => {
            let mut names = table_scopes(table);
            // A WITH name is already replaced by its SELECT.
            if let Some(name) = table.table.strip_prefix("__cte_") {
                names.push(name.to_string());
            }
            names
        }
        other => relation_scopes_for_query(other),
    };
    sides.push(Side {
        names,
        from: query,
        depth,
    });
}

/// What stands after `name.` in `path`, in any case.
fn after_name<'p>(path: &'p str, name: &str) -> Option<&'p str> {
    let start = path.get(..name.len())?;
    let rest = path[name.len()..].strip_prefix('.')?;
    start.eq_ignore_ascii_case(name).then_some(rest)
}

impl DroppedColumn<'_> {
    /// Whether `path` is the column or something inside it.
    fn is_named_by(&self, path: &str) -> bool {
        let first = path.split('.').next().unwrap_or(path);
        path.eq_ignore_ascii_case(self.column) || first.eq_ignore_ascii_case(self.column)
    }

    /// Whether `query` names the column. `around`: what the SELECTs around it
    /// read, the innermost first.
    fn is_read_by(&self, query: &QueryExpr, around: &[Side<'_>], depth: usize) -> bool {
        if depth > MAX_DEPTH {
            return true;
        }
        let is_known = match query {
            QueryExpr::Table(table) => {
                let has_items = !table.select_items.is_empty() || table.columns.is_empty();
                has_items
                    && !matches!(
                        table.source,
                        Some(
                            TableSource::Recursive { .. }
                                | TableSource::Function { .. }
                                | TableSource::InlineGraphFunction { .. }
                        )
                    )
            }
            QueryExpr::Join(join) => !join.return_items.is_empty() || join.return_.is_empty(),
            _ => false,
        };
        if !is_known {
            return self.stands_in(query);
        }
        let mut sides = Vec::new();
        add_sides(query, depth, &mut sides);
        sides.extend(around.iter().cloned());

        let reads = SelectReads::of(query);
        let after = reads.fields_after_grouping.iter();
        let mut fields = reads
            .fields
            .iter()
            .chain(after.filter(|field| !is_output(query, field)));
        if fields.any(|field| self.is_field(field, &sides)) {
            return true;
        }
        let by_name: Vec<&String> = match query {
            QueryExpr::Table(TableQuery {
                sessionize: Some(sessions),
                ..
            }) => [&sessions.actor_col, &sessions.order_col]
                .into_iter()
                .flatten()
                .collect(),
            QueryExpr::Join(join) => join.using_columns.iter().collect(),
            _ => Vec::new(),
        };
        if by_name.into_iter().any(|name| self.is_path(name, &sides)) {
            return true;
        }
        let mut subqueries = reads.subqueries.iter();
        if subqueries.any(|select| self.is_read_by(select, &sides, depth + 1)) {
            return true;
        }
        let around = match query {
            QueryExpr::Join(join) if join.lateral => &sides[..],
            _ => around,
        };
        // The two sides of a join are no SELECTs inside it.
        let inside = usize::from(matches!(query, QueryExpr::Table(_)));
        selects_in_from(query)
            .into_iter()
            .any(|select| self.is_read_by(select, around, depth + inside))
    }

    fn is_field(&self, field: &FieldRef, sides: &[Side<'_>]) -> bool {
        match field {
            FieldRef::TableColumn { table, column }
            | FieldRef::NodeProperty {
                alias: table,
                property: column,
            }
            | FieldRef::EdgeProperty {
                alias: table,
                property: column,
            } => {
                if table.is_empty() {
                    self.is_path(column, sides)
                } else {
                    self.is_path(&format!("{table}.{column}"), sides)
                }
            }
            _ => false,
        }
    }

    fn is_path(&self, path: &str, sides: &[Side<'_>]) -> bool {
        for level in sides.chunk_by(|a, b| a.depth == b.depth) {
            let mut named = level.iter().filter_map(|side| {
                let mut rests = side.names.iter().filter_map(|name| after_name(path, name));
                rests.next().map(|rest| (side, rest))
            });
            if let Some((side, rest)) = named.next() {
                return self.is_named_by(rest)
                    && self.origin(side.from, side.depth) == Origin::Dropped;
            }
        }
        if !self.is_named_by(path) {
            return false;
        }
        for level in sides.chunk_by(|a, b| a.depth == b.depth) {
            match self.origin_in(level) {
                Origin::Dropped => return true,
                Origin::Elsewhere => return false,
                Origin::Unknown => {}
            }
        }
        false
    }

    fn origin_in(&self, sides: &[Side<'_>]) -> Origin {
        let mut found = Origin::Unknown;
        for side in sides {
            match self.origin(side.from, side.depth) {
                Origin::Dropped => return Origin::Dropped,
                Origin::Elsewhere => found = Origin::Elsewhere,
                Origin::Unknown => {}
            }
        }
        found
    }

    /// Where a column with this name comes from in `from`, one side of a FROM.
    fn origin(&self, from: &QueryExpr, depth: usize) -> Origin {
        if depth > MAX_DEPTH {
            return Origin::Dropped;
        }
        let QueryExpr::Table(query) = from else {
            return Origin::Unknown;
        };
        let has = |names: &[String]| {
            if names.iter().any(|name| self.is_named_by(name)) {
                Origin::Elsewhere
            } else {
                Origin::Unknown
            }
        };
        match &query.source {
            Some(TableSource::Subquery(select)) => self.output(select, depth + 1),
            Some(TableSource::SetOperation { left, right, .. }) => {
                let left = self.output(left, depth + 1);
                if left == Origin::Dropped {
                    return left;
                }
                // The names come from the left one.
                match self.output(right, depth + 1) {
                    Origin::Dropped => Origin::Dropped,
                    _ => left,
                }
            }
            Some(TableSource::Values { columns, .. }) => has(columns),
            Some(TableSource::Unnest { column, .. }) => has(std::slice::from_ref(column)),
            // `is_read_by` looks at the whole text of these.
            Some(
                TableSource::Recursive { .. }
                | TableSource::Function { .. }
                | TableSource::InlineGraphFunction { .. },
            ) => Origin::Unknown,
            Some(TableSource::Name(name)) => self.origin_of_table(name, depth),
            None => self.origin_of_table(&query.table, depth),
        }
    }

    fn origin_of_table(&self, table: &str, depth: usize) -> Origin {
        if table == self.table || is_universal_entity_source(table) {
            return Origin::Dropped;
        }
        if let Some(view) = self.views.get(table) {
            return self.output(&view.query, depth + 1);
        }
        let contract = self.runtime.db().collection_contract_arc(table);
        let declares = contract.is_some_and(|contract| {
            let mut columns = contract.declared_columns.iter();
            columns.any(|column| self.is_named_by(&column.name))
        });
        if declares {
            Origin::Elsewhere
        } else {
            Origin::Unknown
        }
    }

    /// Where a column with this name comes from in the answer of `query`. Only a
    /// `*` lets the column through: who writes its name reads it already.
    fn output(&self, query: &QueryExpr, depth: usize) -> Origin {
        if depth > MAX_DEPTH {
            return Origin::Dropped;
        }
        let items = match query {
            QueryExpr::Table(table) => &table.select_items,
            QueryExpr::Join(join) => &join.return_items,
            _ => return Origin::Unknown,
        };
        let mut has_star = items.is_empty();
        for item in items {
            let SelectItem::Expr { expr, alias } = item else {
                has_star = true;
                continue;
            };
            let name = match (alias, expr) {
                (Some(alias), _) => alias,
                (
                    None,
                    reddb_rql::ast::Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    },
                ) => column,
                _ => continue,
            };
            if name == "*" || name.ends_with(".*") {
                has_star = true;
            } else if self.is_named_by(name) {
                return Origin::Elsewhere;
            }
        }
        if !has_star {
            return Origin::Unknown;
        }
        let mut sides = Vec::new();
        add_sides(query, depth, &mut sides);
        self.origin_in(&sides)
    }

    /// Whether the column's name stands anywhere in `query`, and `query` reads
    /// the table.
    fn stands_in(&self, query: &QueryExpr) -> bool {
        let text = format!("{query:?}");
        text.split('"').any(|part| {
            part.split('.')
                .any(|part| part.eq_ignore_ascii_case(self.column))
        }) && (reads_universal_source(query)
            || is_behind(self.views, self.table, tables_read_by(query)))
    }
}
