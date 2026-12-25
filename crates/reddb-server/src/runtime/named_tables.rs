//! Which statements are known to touch only the tables they name.
//!
//! A definition waits for the statements that run (`lock_manager.rs`). For a
//! `SELECT` that is found here, only definitions of its own tables wait. Every
//! other statement can read or change tables that it doesn't name: by a row
//! policy, a subquery, a foreign key, a default value, an event, a view that
//! follows its table, a search over all collections. All definitions wait for
//! those.
//!
//! So everything here says yes only to what it knows. What is new or unknown
//! must end in `false` or `None`.

use reddb_rql::ast::{
    Expr, FieldRef, Filter, JoinQuery, OrderByClause, Projection, QueryExpr, SelectItem,
    TableQuery, TableSource,
};
use reddb_rql::known_functions::touches_no_table;

use super::lock_manager::TableFences;
use super::locking::LockerGuard;
use super::RedDBRuntime;
use crate::catalog::CollectionModel;

impl RedDBRuntime {
    /// The lock of a read that touches only the tables it names. `None` for
    /// every other statement, and while a definition runs or waits.
    pub(super) fn try_fast_read_lock(&self, expr: &QueryExpr) -> Option<LockerGuard> {
        let mut names = Names::default();
        if !reads_only_names(expr, &mut names) {
            return None;
        }
        let tables = TableFences::of(names.iter())?;
        let guard = LockerGuard::try_fast_intent_on(self.inner.lock_manager.clone(), 2, tables)?;
        // Only now: with the guard, no definition can change the answer.
        let alone = names.iter().all(|name| self.reads_itself_alone(name));
        alone.then_some(guard)
    }

    /// Whether a read of `name` finds everything in this one collection. The
    /// views of the statement are already replaced by what they select from.
    fn reads_itself_alone(&self, name: &str) -> bool {
        let Some(contract) = self.inner.db.snapshot().collection_contract_arc(name) else {
            return false;
        };
        let holds_rows = matches!(
            contract.declared_model,
            CollectionModel::TABLE | CollectionModel::Document
        );
        let is_a_list = super::record_search::is_universal_entity_source(name)
            || may_be_a_list_of_the_system(name)
            || self.inner.foreign_tables.is_foreign_table(name);
        // A policy, also the one of a table with tenancy, can ask others.
        let has_rules = self.is_rls_enabled(name)
            || self.has_masked_tables()
                && contract
                    .declared_columns
                    .iter()
                    .any(|column| column.masking.is_some());
        holds_rows && !is_a_list && !has_rules
    }
}

/// Every one of them is written like this. The exact checks compare with some
/// eighty names, which is too much for each read.
fn may_be_a_list_of_the_system(name: &str) -> bool {
    let start = name.as_bytes();
    start.starts_with(b"__")
        || (start.len() > 3
            && start[..3].eq_ignore_ascii_case(b"red")
            && matches!(start[3], b'.' | b'_'))
}

/// The tables a definition changes, if it changes nothing else that a read
/// found by [`RedDBRuntime::try_fast_read_lock`] can see.
pub(super) fn only_changed_tables(expr: &QueryExpr) -> Option<TableFences> {
    let name = match expr {
        QueryExpr::CreateTable(query) => &query.name,
        QueryExpr::AlterTable(query) => &query.name,
        QueryExpr::DropTable(query) => &query.name,
        QueryExpr::Truncate(query) => &query.name,
        QueryExpr::CreateIndex(query) => &query.table,
        QueryExpr::DropIndex(query) => &query.table,
        // Not `CREATE VIEW` and `DROP VIEW`: a read through a view holds the
        // fences of the tables behind it, and not one of the view.
        QueryExpr::RefreshMaterializedView(query) => &query.name,
        _ => return None,
    };
    TableFences::of([name.as_str()])
}

#[derive(Default)]
struct Names<'a> {
    names: [&'a str; TableFences::MOST],
    len: usize,
}

impl<'a> Names<'a> {
    fn add(&mut self, name: &'a str) -> bool {
        let Some(place) = self.names.get_mut(self.len) else {
            return false;
        };
        *place = name;
        self.len += 1;
        true
    }

    fn iter(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.names[..self.len].iter().copied()
    }
}

fn reads_only_names<'a>(expr: &'a QueryExpr, names: &mut Names<'a>) -> bool {
    match expr {
        QueryExpr::Table(table) => names.add(&table.table) && table_is_plain(table),
        QueryExpr::Join(join) => {
            join_is_plain(join)
                && reads_only_names(&join.left, names)
                && reads_only_names(&join.right, names)
        }
        _ => false,
    }
}

/// Every field is named, so a new one has to be thought about here.
fn table_is_plain(query: &TableQuery) -> bool {
    let TableQuery {
        table,
        source,
        alias: _,
        select_items,
        columns,
        where_expr,
        filter,
        group_by_exprs,
        group_by,
        having_expr,
        having,
        order_by,
        limit: _,
        limit_param: _,
        offset: _,
        offset_param: _,
        expand,
        as_of,
        sessionize,
        distinct: _,
        distinct_on,
        grouping_sets,
    } = query;
    match source {
        None => {}
        Some(TableSource::Name(name)) if name == table => {}
        Some(_) => return false,
    }
    expand.is_none()
        && as_of.is_none()
        && sessionize.is_none()
        && select_items.iter().all(item_is_plain)
        && columns.iter().all(projection_is_plain)
        && where_expr.iter().all(expr_is_plain)
        && filter.iter().all(filter_is_plain)
        && group_by_exprs.iter().all(expr_is_plain)
        && (group_by.is_empty() || !group_by_exprs.is_empty())
        && having_expr.iter().all(expr_is_plain)
        && having.iter().all(filter_is_plain)
        && order_by.iter().all(order_is_plain)
        && distinct_on.iter().all(expr_is_plain)
        && grouping_sets.iter().flatten().all(expr_is_plain)
}

fn join_is_plain(join: &JoinQuery) -> bool {
    let JoinQuery {
        left: _,
        right: _,
        join_type: _,
        lateral,
        using_columns: _,
        on,
        filter,
        group_by,
        having,
        order_by,
        limit: _,
        limit_param: _,
        offset: _,
        offset_param: _,
        return_items,
        return_,
    } = join;
    !lateral
        && field_is_plain(&on.left_field)
        && field_is_plain(&on.right_field)
        && filter.iter().all(filter_is_plain)
        && group_by.iter().all(field_is_plain)
        && having.iter().all(expr_is_plain)
        && order_by.iter().all(order_is_plain)
        && return_items.iter().all(item_is_plain)
        && return_.iter().all(projection_is_plain)
}

fn item_is_plain(item: &SelectItem) -> bool {
    match item {
        SelectItem::Wildcard => true,
        SelectItem::Expr { expr, .. } => expr_is_plain(expr),
    }
}

fn order_is_plain(order: &OrderByClause) -> bool {
    field_is_plain(&order.field) && order.expr.iter().all(expr_is_plain)
}

/// `$config.a`, `$secret.a` and `$kv.a` are written like columns.
fn name_is_plain(name: &str) -> bool {
    !name.contains('$')
}

fn field_is_plain(field: &FieldRef) -> bool {
    matches!(field, FieldRef::TableColumn { table, column }
        if name_is_plain(table) && name_is_plain(column))
}

fn projection_is_plain(projection: &Projection) -> bool {
    match projection {
        Projection::All => true,
        Projection::Column(name) | Projection::Alias(name, _) => {
            name.starts_with("LIT:") || name_is_plain(name)
        }
        Projection::Field(field, _) => field_is_plain(field),
        // The alias stands behind a colon.
        Projection::Function(name, args) => {
            touches_no_table(name.split(':').next().unwrap_or(name))
                && args.iter().all(projection_is_plain)
        }
        Projection::Expression(filter, _) => filter_is_plain(filter),
        Projection::Window { .. } => false,
    }
}

fn filter_is_plain(filter: &Filter) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => field_is_plain(field),
        Filter::CompareFields { left, right, .. } => field_is_plain(left) && field_is_plain(right),
        Filter::CompareExpr { lhs, rhs, .. } => expr_is_plain(lhs) && expr_is_plain(rhs),
        Filter::And(left, right) | Filter::Or(left, right) => {
            filter_is_plain(left) && filter_is_plain(right)
        }
        Filter::Not(inner) => filter_is_plain(inner),
    }
}

fn expr_is_plain(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => true,
        Expr::Column { field, .. } => field_is_plain(field),
        Expr::BinaryOp { lhs, rhs, .. } => expr_is_plain(lhs) && expr_is_plain(rhs),
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => expr_is_plain(operand),
        Expr::Cast { inner, .. } => expr_is_plain(inner),
        Expr::FunctionCall { name, args, .. } => {
            touches_no_table(name) && args.iter().all(expr_is_plain)
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .all(|(when, then)| expr_is_plain(when) && expr_is_plain(then))
                && else_.iter().all(|value| expr_is_plain(value))
        }
        Expr::InList { target, values, .. } => {
            expr_is_plain(target) && values.iter().all(expr_is_plain)
        }
        Expr::Between {
            target, low, high, ..
        } => expr_is_plain(target) && expr_is_plain(low) && expr_is_plain(high),
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => false,
    }
}

#[cfg(test)]
mod tests;
