//! Turns `SELECT ... FROM view` into the SELECT that runs (B-350).
//!
//! A view that only filters and picks columns is merged: the outer SELECT reads
//! the view's table with both conditions, so indexes, limits and policies work
//! as they do without the view. Any other view is read like
//! `FROM (body) AS view`.

use std::collections::{BTreeSet, HashMap, HashSet};

use reddb_engine::query::parameters::{visit_expr, visit_query_expr};
use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_rql::ast::{
    BinOp, Expr, FieldRef, Projection, QueryExpr, SelectItem, TableQuery, TableSource,
};
use reddb_rql::sql_lowering::{effective_table_projections, expr_to_filter, filter_to_expr};

use super::having_exists::{rewrite_expr, visit_table_exists};
use super::impl_core_outer_scope::{relation_scopes_for_query, table_scopes, SelectReads};
use super::query_exec::table_query_is_storage_free;

/// The names without a table that a nested SELECT may take from the row around
/// it.
pub(super) type NamesFromAround<'a> = &'a dyn Fn(&QueryExpr) -> BTreeSet<String>;

/// `body` is the SELECT of the view, with the views it reads already replaced.
pub(super) fn select_from_view(
    mut outer: TableQuery,
    body: QueryExpr,
    from_around: NamesFromAround<'_>,
) -> QueryExpr {
    let whole = selects_all(&outer) && !has_own_steps(&outer);
    let mut body = match body {
        QueryExpr::Table(body) => body,
        body if whole && outer_filter(&outer).is_none() && !has_window(&outer) => return body,
        body => return derived(outer, body),
    };

    let columns = ViewColumns::new(&outer, &body, from_around);
    let filters_rows = only_filters_and_projects(&body);
    if filters_rows {
        if let Some(filter) = outer_filter(&outer).and_then(|filter| columns.on_table(&filter)) {
            add_filter(&mut body, filter);
            outer.where_expr = None;
            outer.filter = None;
        }
    }
    let filtered = outer_filter(&outer).is_none();
    if whole && filtered && move_window(&mut outer, &mut body) {
        return QueryExpr::Table(body);
    }
    if filters_rows {
        if let Some(merged) = merged(&outer, &body, &columns) {
            return QueryExpr::Table(merged);
        }
    }
    if filtered && !has_own_steps(&outer) && !has_window_function(&outer) {
        move_window(&mut outer, &mut body);
    }
    let outer = QueryExpr::Table(outer);
    if columns.reads_row_id(&outer) {
        add_row_id(&mut body);
    }
    match outer {
        QueryExpr::Table(outer) => derived(outer, QueryExpr::Table(body)),
        other => other,
    }
}

/// A view as one side of a join, which knows it by its alias or its name.
/// `statement` is the whole join, and `may_have` tells whether a table can have
/// a column with a name.
pub(super) fn join_view(
    side: TableQuery,
    body: QueryExpr,
    statement: &QueryExpr,
    from_around: NamesFromAround<'_>,
    may_have: &dyn Fn(&TableQuery, &str) -> bool,
) -> QueryExpr {
    let mut body = body;
    if let QueryExpr::Table(body) = &mut body {
        // A policy on the table is a condition of the join, so LIMIT would
        // count rows that it hides.
        let mut same_rows = selects_all(&side)
            && outer_filter(&side).is_none()
            && !has_window(&side)
            && !has_window(body)
            && !changes_rows(body)
            && !has_window_function(body);
        visit_table_exists(body, |_| same_rows = false);
        // The join reads every column of the table, also one that a view with a
        // list leaves out.
        let same_columns = || {
            selects_all(body)
                || lists_own_columns(body)
                    && ViewColumns::new(&side, body, from_around)
                        .cover(statement, &|name| may_have(body, name))
        };
        if same_rows && same_columns() {
            let mut body = body.clone();
            body.select_items = side.select_items.clone();
            body.columns = side.columns.clone();
            let plain = match body.alias.take() {
                Some(alias) => drop_qualifier(&mut body, &alias).is_some(),
                None => true,
            };
            if plain {
                body.alias = Some(side.alias.unwrap_or(side.table));
                return QueryExpr::Table(body);
            }
        }
        if ViewColumns::new(&side, body, from_around).reads_row_id(statement) {
            add_row_id(body);
        }
    }
    derived(side, body)
}

/// Whether the list of `body` has only columns of its table, each under its own
/// name.
fn lists_own_columns(body: &TableQuery) -> bool {
    !body.select_items.is_empty()
        && body.select_items.iter().all(|item| {
            matches!(item, SelectItem::Expr {
                expr: Expr::Column { field: FieldRef::TableColumn { table, column }, .. },
                alias,
            } if (table.is_empty() || *table == body.table || Some(table) == body.alias.as_ref())
                && alias.as_ref().is_none_or(|alias| alias == column))
        })
}

fn outer_filter(query: &TableQuery) -> Option<Expr> {
    let filter = || query.filter.as_ref().map(filter_to_expr);
    query.where_expr.clone().or_else(filter)
}

fn add_filter(query: &mut TableQuery, filter: Expr) {
    let filter = match outer_filter(query) {
        Some(own) => Expr::binop(BinOp::And, own, filter),
        None => filter,
    };
    query.filter = Some(expr_to_filter(&filter));
    query.where_expr = Some(filter);
}

fn selects_all(query: &TableQuery) -> bool {
    match query.select_items.as_slice() {
        [] => query.columns.iter().all(|p| matches!(p, Projection::All)),
        items => matches!(items, [SelectItem::Wildcard]),
    }
}

/// More than a filter, a projection and LIMIT.
fn has_own_steps(query: &TableQuery) -> bool {
    !query.order_by.is_empty() || query.expand.is_some() || changes_rows(query)
}

/// Steps that need all rows of the source before the first row of the result.
pub(super) fn needs_all_rows(query: &TableQuery) -> bool {
    changes_rows(query) || has_window_function(query)
}

/// Steps whose result depends on which rows they get.
fn changes_rows(query: &TableQuery) -> bool {
    query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || !query.group_by.is_empty()
        || !query.group_by_exprs.is_empty()
        || query.having.is_some()
        || query.having_expr.is_some()
        || query.sessionize.is_some()
        || has_aggregate_projections(&effective_table_projections(query))
}

fn has_window(query: &TableQuery) -> bool {
    query.limit.is_some()
        || query.offset.is_some()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
}

/// Whether filtering the rows of the view is the same as filtering its table.
fn only_filters_and_projects(body: &TableQuery) -> bool {
    !changes_rows(body)
        && !has_window(body)
        && !table_query_is_storage_free(body)
        && !has_window_function(body)
}

fn has_window_function(query: &TableQuery) -> bool {
    effective_table_projections(query)
        .iter()
        .any(|item| matches!(item, Projection::Window { .. }))
}

/// Applies the LIMIT and OFFSET of `outer` to the rows of `body`.
fn move_window(outer: &mut TableQuery, body: &mut TableQuery) -> bool {
    if !has_window(outer) {
        return true;
    }
    if !has_window(body) {
        body.limit_param = outer.limit_param.take();
        body.offset_param = outer.offset_param.take();
        body.limit = outer.limit.take();
        body.offset = outer.offset.take();
        return true;
    }
    let bound = |query: &TableQuery| query.limit_param.is_none() && query.offset_param.is_none();
    if !bound(outer) || !bound(body) {
        return false;
    }
    let skipped = outer.offset.take().unwrap_or(0);
    let left = body.limit.map(|limit| limit.saturating_sub(skipped));
    body.limit = left.into_iter().chain(outer.limit.take()).min();
    body.offset = Some(body.offset.unwrap_or(0).saturating_add(skipped));
    true
}

/// The columns a view gives, and where each one comes from.
struct ViewColumns<'a> {
    /// The names the outer SELECT may put before a column.
    relation: [String; 2],
    /// The names of the table behind the view, which the outer SELECT may not
    /// use.
    behind: Vec<String>,
    from_around: NamesFromAround<'a>,
    /// The table column behind a name. `None`: the view computes it.
    named: HashMap<String, Option<FieldRef>>,
    /// The view has every other column of its table too.
    rest: bool,
}

impl<'a> ViewColumns<'a> {
    fn new(outer: &TableQuery, body: &TableQuery, from_around: NamesFromAround<'a>) -> Self {
        let relation = [
            outer.table.clone(),
            outer.alias.clone().unwrap_or_else(|| outer.table.clone()),
        ];
        let mut behind = table_scopes(body);
        behind.retain(|name| !relation.contains(name));
        let mut columns = Self {
            relation,
            behind,
            from_around,
            named: HashMap::new(),
            rest: selects_all(body),
        };
        for item in &body.select_items {
            let SelectItem::Expr { expr, alias } = item else {
                columns.rest = true;
                continue;
            };
            let source = match expr {
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                } if table.is_empty()
                    || *table == body.table
                    || Some(table) == body.alias.as_ref() =>
                {
                    Some(FieldRef::column("", column))
                }
                Expr::Column { field, .. } => Some(field.clone()),
                _ => None,
            };
            let name = alias.clone().or_else(|| source.as_ref().map(name_of));
            if let Some(name) = name {
                columns.named.insert(name, source);
            }
        }
        columns
    }

    fn is_relation(&self, table: &str) -> bool {
        self.relation.iter().any(|name| name == table)
    }

    /// `field` without the name of the view.
    fn unqualified(&self, field: &FieldRef) -> FieldRef {
        match field {
            FieldRef::TableColumn { table, column } if self.is_relation(table) => {
                FieldRef::column("", column)
            }
            field => field.clone(),
        }
    }

    /// The column of the table that `field` of the outer SELECT reads.
    fn source(&self, field: &FieldRef) -> Option<FieldRef> {
        let field = self.unqualified(field);
        let name = name_of(&field);
        if let Some(source) = self.named.get(&name) {
            return source.clone();
        }
        // A path into a JSON column, such as `data.city`.
        let root = name.split('.').next().unwrap_or(&name);
        match self.named.get(root) {
            Some(Some(source)) if *source == FieldRef::column("", root) => Some(field),
            Some(_) => None,
            None => self.rest.then_some(field),
        }
    }

    /// Every row of the view has the `rid` of its table row, also when the
    /// list of the view leaves it out.
    fn row_id(&self, field: &FieldRef) -> Option<FieldRef> {
        let rid = FieldRef::column("", "rid");
        (!self.named.contains_key("rid") && self.unqualified(field) == rid).then_some(rid)
    }

    /// Whether `statement` reads the `rid` of the view's rows. In a join it
    /// must say of which side.
    fn reads_row_id(&self, statement: &QueryExpr) -> bool {
        let is_join = matches!(statement, QueryExpr::Join(_));
        let reads = SelectReads::of(statement);
        reads
            .fields
            .iter()
            .chain(&reads.fields_after_grouping)
            .any(|field| {
                let named = matches!(field, FieldRef::TableColumn { table, .. }
                    if self.is_relation(table));
                (named || !is_join) && self.row_id(field).is_some()
            })
    }

    /// Whether `field` has the same name in the table. The `*` of `COUNT(*)`
    /// stands for the row.
    fn is_unchanged(&self, field: &FieldRef) -> bool {
        *field == FieldRef::column("", "*")
            || self.source(field).as_ref() == Some(&self.unqualified(field))
    }

    /// Whether the join `statement`, which has the view as one side, reads no
    /// column that only the table of the view has.
    fn cover(&self, statement: &QueryExpr, may_have: &dyn Fn(&str) -> bool) -> bool {
        let scopes = relation_scopes_for_query(statement);
        let covers = |field: &FieldRef| {
            let FieldRef::TableColumn { table, column } = field else {
                return false;
            };
            // The join also finds the table of the view by its own name.
            if self.behind.contains(table) {
                return false;
            }
            if !self.is_relation(table) && scopes.contains(table) {
                return true;
            }
            // `data.city` can be a path into the column `data`.
            let name = if table.is_empty() { column } else { table };
            let root = name.split('.').next().unwrap_or(name);
            self.is_unchanged(field) || !self.is_relation(table) && !may_have(root)
        };
        let mut joins = vec![statement];
        while let Some(QueryExpr::Join(join)) = joins.pop() {
            let every_column =
                join.return_items.is_empty() || join.return_items.contains(&SelectItem::Wildcard);
            if join.lateral || every_column {
                return false;
            }
            let reads = SelectReads::of(&QueryExpr::Join(join.clone()));
            let mut fields = reads.fields.iter().chain(&reads.fields_after_grouping);
            let shared = |name: &String| covers(&FieldRef::column("", name));
            if !fields.all(covers)
                || !join.using_columns.iter().all(shared)
                || !reads
                    .subqueries
                    .iter()
                    .all(|query| self.nested_unchanged(query, &[]))
            {
                return false;
            }
            for side in [join.left.as_ref(), join.right.as_ref()] {
                match side {
                    QueryExpr::Join(_) => joins.push(side),
                    QueryExpr::Table(_) => {}
                    _ => return false,
                }
            }
        }
        true
    }

    /// `filter` on the table of the view. A nested SELECT may read the view by
    /// its name, so a filter that has one is not moved.
    fn on_table(&self, filter: &Expr) -> Option<Expr> {
        let mut filter = filter.clone();
        let mut known = true;
        let moved = rewrite_expr(&mut filter, &mut |part| {
            if let Expr::Column { field, .. } = part {
                match self.source(field).or_else(|| self.row_id(field)) {
                    Some(source) => *field = source,
                    None => known = false,
                }
            }
            Ok(false)
        });
        (known && moved.is_ok()).then_some(filter)
    }

    /// Whether every column in `expr` has the same name in the table. `outputs`
    /// are the names the outer SELECT gives to its own columns.
    fn all_unchanged(&self, expr: &Expr, outputs: &HashSet<&str>) -> bool {
        let mut unchanged = true;
        visit_expr(expr, &mut |part| match part {
            Expr::Column { field, .. } => {
                unchanged &= self.is_unchanged(field)
                    || matches!(field, FieldRef::TableColumn { table, column }
                        if table.is_empty() && outputs.contains(column.as_str()));
            }
            Expr::Subquery { query, .. } => unchanged &= self.nested_unchanged(&query.query, &[]),
            _ => {}
        });
        unchanged
    }

    /// A nested SELECT has columns of its own, so only names that mean another
    /// column of the table count, and those that only the table has: the row
    /// around it must not give a column that the view leaves out. `around` are
    /// the tables of the SELECTs between this one and the view.
    fn nested_unchanged(&self, query: &QueryExpr, around: &[String]) -> bool {
        let mut scopes = relation_scopes_for_query(query);
        scopes.extend_from_slice(around);
        let left_out = |name: &String| self.source(&FieldRef::column("", name)).is_none();
        let mut unchanged = self.rest || !(self.from_around)(query).iter().any(left_out);
        visit_query_expr(query, &mut |part| match part {
            Expr::Column { field, .. } => {
                let FieldRef::TableColumn { table, column } = field else {
                    return;
                };
                let may_read_view = self.is_relation(table)
                    || table.is_empty() && self.named.contains_key(column.as_str());
                let reads_behind = self.behind.contains(table) && !scopes.contains(table);
                unchanged &= !reads_behind && (!may_read_view || self.is_unchanged(field));
            }
            Expr::Subquery { query, .. } => {
                unchanged &= self.nested_unchanged(&query.query, &scopes);
            }
            _ => {}
        });
        unchanged
    }
}

fn name_of(field: &FieldRef) -> String {
    super::join_filter::field_ref_name(field)
}

/// The outer SELECT on the table of the view, when each column it reads is a
/// plain column of that table.
fn merged(outer: &TableQuery, body: &TableQuery, columns: &ViewColumns) -> Option<TableQuery> {
    let whole = selects_all(outer);
    let keeps_order = whole && !changes_rows(outer);
    if !body.order_by.is_empty() && !keeps_order {
        return None;
    }
    // UNION sorts by the names of its own columns only.
    if body.expand.is_some() || matches!(body.source, Some(TableSource::SetOperation { .. })) {
        return None;
    }
    if !columns_unchanged(outer, columns) {
        return None;
    }

    let mut body = body.clone();
    let mut merged = outer.clone();
    merged.alias = body.alias.clone();
    if names_relation(outer, &columns.relation) {
        // The columns of the body lose their table name to the view.
        if let Some(alias) = body.alias.take() {
            drop_qualifier(&mut body, &alias)?;
        } else if nested_selects_name(&body, &body.table) {
            return None;
        }
        merged.alias = Some(columns.relation[1].clone());
    }
    merged.table = body.table.clone();
    merged.source = body.source.clone();
    merged.as_of = outer.as_of.clone().or(body.as_of.clone());
    if whole {
        merged.select_items = body.select_items.clone();
        merged.columns = body.columns.clone();
    }
    if merged.order_by.is_empty() {
        merged.order_by = std::mem::take(&mut body.order_by);
    }
    if let Some(filter) = outer_filter(outer) {
        add_filter(&mut body, filter);
    }
    merged.where_expr = body.where_expr;
    merged.filter = body.filter;
    Some(merged)
}

/// Whether `query` writes one of `names` before a column.
fn names_relation(query: &TableQuery, names: &[String]) -> bool {
    let is_named = |field: &FieldRef| matches!(field, FieldRef::TableColumn { table, .. } if names.contains(table));
    query.order_by.iter().any(|clause| is_named(&clause.field))
        || expr_names_relation(&QueryExpr::Table(query.clone()), names)
}

fn expr_names_relation(query: &QueryExpr, names: &[String]) -> bool {
    let mut found = false;
    visit_query_expr(query, &mut |part| match part {
        Expr::Column {
            field: FieldRef::TableColumn { table, .. },
            ..
        } => found |= names.contains(table),
        Expr::Subquery { query, .. } => found |= expr_names_relation(&query.query, names),
        _ => {}
    });
    found
}

/// Whether a nested SELECT in the WHERE of `query` reads its row as `name`.
fn nested_selects_name(query: &TableQuery, name: &str) -> bool {
    let names = [name.to_string()];
    let mut found = false;
    if let Some(filter) = outer_filter(query) {
        visit_expr(&filter, &mut |part| {
            if let Expr::Subquery { query, .. } = part {
                found |= expr_names_relation(&query.query, &names);
            }
        });
    }
    found
}

fn columns_unchanged(outer: &TableQuery, columns: &ViewColumns) -> bool {
    let none = HashSet::new();
    let outputs: HashSet<&str> = outer
        .select_items
        .iter()
        .filter_map(|item| match item {
            SelectItem::Expr { alias, .. } => alias.as_deref(),
            SelectItem::Wildcard => None,
        })
        .collect();
    // Only a statement built in code has these without the expressions.
    if outer.select_items.is_empty() && !selects_all(outer)
        || outer.group_by_exprs.is_empty() && !outer.group_by.is_empty()
    {
        return false;
    }
    let having = || outer.having.as_ref().map(filter_to_expr);
    outer.select_items.iter().all(|item| match item {
        SelectItem::Expr { expr, .. } => columns.all_unchanged(expr, &none),
        SelectItem::Wildcard => true,
    }) && outer_filter(outer).is_none_or(|filter| columns.all_unchanged(&filter, &none))
        && outer
            .group_by_exprs
            .iter()
            .chain(outer.grouping_sets.iter().flatten())
            .all(|expr| columns.all_unchanged(expr, &none))
        && outer
            .distinct_on
            .iter()
            .all(|expr| columns.all_unchanged(expr, &outputs))
        && outer
            .having_expr
            .clone()
            .or_else(having)
            .is_none_or(|expr| columns.all_unchanged(&expr, &outputs))
        && outer.order_by.iter().all(|clause| {
            let field = Expr::col(clause.field.clone());
            columns.all_unchanged(clause.expr.as_ref().unwrap_or(&field), &outputs)
        })
        && outer.sessionize.iter().all(|clause| {
            [&clause.actor_col, &clause.order_col]
                .into_iter()
                .flatten()
                .all(|column| columns.is_unchanged(&FieldRef::column("", column)))
        })
}

/// Removes `alias` from the columns of `body`. A nested SELECT may need it.
fn drop_qualifier(body: &mut TableQuery, alias: &str) -> Option<()> {
    let drop_from = |field: &mut FieldRef| {
        if let FieldRef::TableColumn { table, .. } = field {
            if table == alias {
                table.clear();
            }
        }
    };
    let drop_from_expr = |expr: &mut Expr| {
        rewrite_expr(expr, &mut |part| {
            if let Expr::Column { field, .. } = part {
                drop_from(field);
            }
            Ok(false)
        })
        .ok()
    };
    for item in &mut body.select_items {
        if let SelectItem::Expr { expr, .. } = item {
            drop_from_expr(expr)?;
        }
    }
    if let Some(mut filter) = outer_filter(body) {
        drop_from_expr(&mut filter)?;
        body.filter = Some(expr_to_filter(&filter));
        body.where_expr = Some(filter);
    }
    for clause in &mut body.order_by {
        drop_from(&mut clause.field);
        if let Some(expr) = &mut clause.expr {
            drop_from_expr(expr)?;
        }
    }
    if !body.select_items.is_empty() {
        body.columns.clear();
    }
    Some(())
}

/// Lets each row of `body` keep its `rid`. A computed or renamed column makes a
/// new row, which has only what the list names. A group is no row of a table.
fn add_row_id(body: &mut TableQuery) -> bool {
    if changes_rows(body) || table_query_is_storage_free(body) {
        return false;
    }
    let has_rid = match &mut body.source {
        None | Some(TableSource::Name(_)) => true,
        Some(TableSource::Subquery(inner)) => match inner.as_mut() {
            QueryExpr::Table(inner) => add_row_id(inner),
            _ => false,
        },
        Some(_) => false,
    };
    let listed = |item: &SelectItem| match item {
        SelectItem::Wildcard => false,
        SelectItem::Expr { expr, alias } => match (alias, expr) {
            (Some(alias), _) => alias == "rid",
            (None, Expr::Column { field, .. }) => name_of(field) == "rid",
            (None, _) => false,
        },
    };
    if has_rid && !selects_all(body) && !body.select_items.iter().any(listed) {
        body.select_items.push(SelectItem::Expr {
            expr: Expr::col(FieldRef::column("", "rid")),
            alias: None,
        });
        body.columns.clear();
    }
    has_rid
}

/// `SELECT ... FROM (body) AS view`.
fn derived(mut outer: TableQuery, body: QueryExpr) -> QueryExpr {
    let view = std::mem::take(&mut outer.table);
    outer.table = format!("__subq_{view}");
    outer.alias.get_or_insert(view);
    outer.source = Some(TableSource::Subquery(Box::new(body)));
    QueryExpr::Table(outer)
}

/// A join and GROUP BY give `SELECT b.n` the name `b.n`, but the query on
/// `FROM (SELECT b.n ...) AS q` reads it as `n` or `q.n`. `SELECT *` keeps the
/// names, except as one side of a join.
pub(super) fn name_columns(outer: &mut TableQuery, is_join_side: bool) {
    if !matches!(outer.source, Some(TableSource::Subquery(_))) {
        return;
    }
    let relation = [
        outer.table.clone(),
        outer.alias.clone().unwrap_or_else(|| outer.table.clone()),
    ];
    let whole = selects_all(outer) && !is_join_side;
    let Some(TableSource::Subquery(body)) = &mut outer.source else {
        return;
    };
    let body = body.as_mut();
    let relations = relation_scopes_for_query(body);
    // Without GROUP BY, a table gives its own columns their short names.
    let short = match body {
        QueryExpr::Table(body) if body.group_by_exprs.is_empty() && body.group_by.is_empty() => {
            Some(body.alias.clone().unwrap_or_else(|| body.table.clone()))
        }
        _ => None,
    };
    let items = match body {
        QueryExpr::Table(body) => &mut body.select_items,
        QueryExpr::Join(body) => &mut body.return_items,
        _ => return,
    };
    let mut taken: HashSet<String> = items
        .iter()
        .filter_map(|item| match item {
            SelectItem::Expr {
                alias: Some(alias), ..
            } => Some(alias.clone()),
            SelectItem::Expr {
                expr:
                    Expr::Column {
                        field: FieldRef::TableColumn { table, column },
                        ..
                    },
                ..
            } if table.is_empty() => Some(column.clone()),
            _ => None,
        })
        .collect();
    let mut qualified = HashMap::new();
    for item in items {
        let SelectItem::Expr {
            expr:
                Expr::Column {
                    field: field @ FieldRef::TableColumn { .. },
                    ..
                },
            alias: alias @ None,
        } = item
        else {
            continue;
        };
        let FieldRef::TableColumn { table, column } = &*field else {
            continue;
        };
        if !relations.contains(table)
            || !taken.insert(column.clone())
            || short.as_ref() == Some(table)
        {
            continue;
        }
        if whole {
            qualified.insert(column.clone(), field.clone());
        } else {
            *alias = Some(column.clone());
        }
    }
    if qualified.is_empty() {
        return;
    }
    let rename = |field: &mut FieldRef| {
        if let FieldRef::TableColumn { table, column } = field {
            if table.is_empty() || relation.contains(table) {
                if let Some(name) = qualified.get(column) {
                    *field = name.clone();
                }
            }
        }
    };
    let rename_in = |expr: &mut Expr| {
        // A nested SELECT stays as it is.
        let _ = rewrite_expr(expr, &mut |part| {
            if let Expr::Column { field, .. } = part {
                rename(field);
            }
            Ok(matches!(part, Expr::Subquery { .. }))
        });
    };
    if let Some(mut filter) = outer_filter(outer) {
        rename_in(&mut filter);
        outer.filter = Some(expr_to_filter(&filter));
        outer.where_expr = Some(filter);
    }
    for clause in &mut outer.order_by {
        rename(&mut clause.field);
        if let Some(expr) = &mut clause.expr {
            rename_in(expr);
        }
    }
}
