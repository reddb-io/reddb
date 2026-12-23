//! Turns `SELECT ... FROM view` into the SELECT that runs, or refuses it (B-350).
//!
//! A view that only filters and picks columns is merged: the outer SELECT reads
//! the view's table with both conditions, so indexes, limits and policies work
//! as they do without the view. For any other view the outer SELECT can pick
//! columns, filter by what the view groups by, and limit the rows; it can filter
//! a DISTINCT or a UNION by any column. The rest gets an error, because the
//! answer would be wrong.

use std::collections::{HashMap, HashSet};

use reddb_engine::query::parameters::{visit_expr, visit_query_expr};
use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_rql::ast::{
    BinOp, Expr, FieldRef, Filter, JoinQuery, Projection, QueryExpr, SelectItem, TableQuery,
    TableSource,
};
use reddb_rql::sql_lowering::{effective_table_projections, expr_to_filter, filter_to_expr};

use super::having_exists::{rewrite_expr, visit_table_exists};
use super::query_exec::table_query_is_storage_free;
use crate::{RedDBError, RedDBResult};

/// `body` is the SELECT of the view, with the views it reads already replaced.
pub(super) fn select_from_view(mut outer: TableQuery, body: QueryExpr) -> RedDBResult<QueryExpr> {
    let names = output_names(&body);
    let picks = !has_own_steps(&outer) && !has_window_function(&outer);
    let relation = [
        outer.table.clone(),
        outer.alias.clone().unwrap_or_else(|| outer.table.clone()),
    ];
    let mut body = match body {
        QueryExpr::Table(body) => body,
        _ if !picks || outer_filter(&outer).is_some() || has_window(&outer) => {
            return Err(refused(&outer, &relation, &names));
        }
        QueryExpr::Join(mut body) if !selects_all(&outer) => {
            let later = names_of_join(&body);
            if !pick_columns(&outer, &relation, &mut body.return_items, false, &later) {
                return Err(refused(&outer, &relation, &names));
            }
            return Ok(QueryExpr::Join(body));
        }
        body if selects_all(&outer) => return Ok(body),
        _ => return Err(refused(&outer, &relation, &names)),
    };
    // These run on `FROM (body)`, which has no EXISTS.
    if !outer.distinct_on.is_empty() || !outer.grouping_sets.is_empty() {
        if has_exists(&body) {
            return Err(refused(&outer, &relation, &names));
        }
        outer.source = Some(TableSource::Subquery(Box::new(QueryExpr::Table(body))));
        return Ok(QueryExpr::Table(outer));
    }

    let columns = ViewColumns::new(&outer, &body);
    let filters_rows = only_filters_and_projects(&body);
    if let Some(filter) = outer_filter(&outer) {
        if filters_rows || keeps_rows_apart(&body, &columns, &filter) {
            if let Some(filter) = columns.on_table(&filter) {
                add_filter(&mut body, filter);
                outer.where_expr = None;
                outer.filter = None;
            }
        }
    }
    if filters_rows {
        if let Some(merged) = merged(&outer, &body, &columns) {
            return Ok(QueryExpr::Table(merged));
        }
    }
    let is_union = matches!(body.source, Some(TableSource::SetOperation { .. }));
    if picks
        && (body.distinct || is_union)
        && (!selects_all(&outer) || outer_filter(&outer).is_some())
        && !has_exists(&body)
        && missing_column(&outer, &relation, &names).is_none()
        && names.is_some()
    {
        outer.source = Some(TableSource::Subquery(Box::new(QueryExpr::Table(body))));
        return Ok(QueryExpr::Table(outer));
    }
    if picks
        && outer_filter(&outer).is_none()
        && (selects_all(&outer) || !is_union && pick_from_table(&outer, &columns, &mut body))
        && move_window(&mut outer, &mut body)
    {
        return Ok(QueryExpr::Table(body));
    }
    Err(refused(&outer, &relation, &names))
}

/// `names` are the columns of the view, if its SELECT lists them.
fn refused(
    outer: &TableQuery,
    relation: &[String; 2],
    names: &Option<HashSet<String>>,
) -> RedDBError {
    let view = &outer.table;
    if let Some(name) = missing_column(outer, relation, names) {
        return RedDBError::Query(format!(
            "the view '{view}' has no column '{name}'; add it to the SELECT of the view"
        ));
    }
    let mut keys = Vec::new();
    for key in &outer.group_by_exprs {
        add_fields(key, &mut keys);
    }
    if let Some(name) = first_missing(&keys, relation, names) {
        return RedDBError::Query(format!(
            "NOT_YET_SUPPORTED: GROUP BY '{name}' over the view '{view}', which has no column with this name; write the expression itself in GROUP BY"
        ));
    }
    RedDBError::Query(format!(
        "NOT_YET_SUPPORTED: this SELECT over the view '{view}' would give a wrong answer; run the SELECT of the view with these changes, or use a materialized view"
    ))
}

/// A column that `outer` selects or filters by, and that the view doesn't have.
fn missing_column(
    outer: &TableQuery,
    relation: &[String; 2],
    names: &Option<HashSet<String>>,
) -> Option<String> {
    let items = outer.select_items.iter().filter_map(|item| match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        SelectItem::Wildcard => None,
    });
    let mut fields = Vec::new();
    for expr in items.chain(&outer_filter(outer)) {
        visit_expr(expr, &mut |part| {
            if let Expr::Column { field, .. } = part {
                fields.push(field.clone());
            }
        });
    }
    first_missing(&fields, relation, names)
}

fn first_missing(
    fields: &[FieldRef],
    relation: &[String; 2],
    names: &Option<HashSet<String>>,
) -> Option<String> {
    let names = names.as_ref()?;
    fields.iter().find_map(|field| match field {
        FieldRef::TableColumn { table, column }
            if (table.is_empty() || relation.contains(table)) && column != "*" =>
        {
            let root = column.split('.').next().unwrap_or(column);
            (!names.contains(column) && !names.contains(root)).then(|| column.clone())
        }
        _ => None,
    })
}

/// The names of the columns that `body` gives. `None`: it has a `*` or a column
/// without a name.
fn output_names(body: &QueryExpr) -> Option<HashSet<String>> {
    let items = match body {
        QueryExpr::Table(body) => match &body.source {
            Some(TableSource::SetOperation { left, .. }) => return output_names(left),
            _ => &body.select_items,
        },
        QueryExpr::Join(body) => &body.return_items,
        _ => return None,
    };
    let names: Option<HashSet<String>> = items.iter().map(|i| output_name(i).cloned()).collect();
    names.filter(|names| !names.is_empty())
}

fn has_exists(body: &TableQuery) -> bool {
    let mut found = false;
    visit_table_exists(body, |_| found = true);
    found
}

/// Whether `filter` can run before the rows of `body` are grouped: it reads only
/// columns that have one value in each group.
fn keeps_rows_apart(body: &TableQuery, columns: &ViewColumns, filter: &Expr) -> bool {
    if has_window(body)
        || has_window_function(body)
        || !body.distinct_on.is_empty()
        || !body.grouping_sets.is_empty()
        || body.sessionize.is_some()
        || matches!(body.source, Some(TableSource::SetOperation { .. }))
    {
        return false;
    }
    let aggregates = has_aggregate_projections(&effective_table_projections(body));
    if body.group_by_exprs.is_empty() {
        return body.distinct && body.group_by.is_empty() && !aggregates;
    }
    let keys: HashSet<String> = body
        .group_by_exprs
        .iter()
        .filter_map(|key| match key {
            Expr::Column {
                field: FieldRef::TableColumn { column, .. },
                ..
            } => Some(column.clone()),
            _ => None,
        })
        .collect();
    let mut grouped = true;
    visit_expr(filter, &mut |part| {
        if let Expr::Column { field, .. } = part {
            grouped &= columns
                .source(field)
                .is_some_and(|source| keys.contains(&name_of(&source)));
        }
    });
    grouped
}

fn pick_from_table(outer: &TableQuery, columns: &ViewColumns, body: &mut TableQuery) -> bool {
    let later = names_of_table(body);
    let before = body.select_items.len();
    let aggregates = has_aggregate_projections(&effective_table_projections(body));
    if !pick_columns(
        outer,
        &columns.relation,
        &mut body.select_items,
        columns.rest,
        &later,
    ) {
        return false;
    }
    body.columns.clear();
    // DISTINCT and aggregates without GROUP BY depend on the select list.
    let same_rows = aggregates == has_aggregate_projections(&effective_table_projections(body));
    same_rows && (!body.distinct || !columns.rest && body.select_items.len() == before)
}

/// Keeps the columns in `items` that `outer` names, in its order. `later` are
/// the names that the view needs after its select list.
fn pick_columns(
    outer: &TableQuery,
    relation: &[String; 2],
    items: &mut Vec<SelectItem>,
    rest: bool,
    later: &HashSet<String>,
) -> bool {
    let mut picked = Vec::new();
    let mut seen = HashSet::new();
    for item in &outer.select_items {
        let SelectItem::Expr {
            expr:
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                },
            alias,
        } = item
        else {
            return false;
        };
        if !table.is_empty() && !relation.contains(table) || !seen.insert(column.clone()) {
            return false;
        }
        let own = items.iter().find(|item| output_name(item) == Some(column));
        let mut item = match own {
            Some(item) => item.clone(),
            None if rest => SelectItem::Expr {
                expr: Expr::col(FieldRef::column("", column)),
                alias: None,
            },
            None => return false,
        };
        let name = alias.as_ref().unwrap_or(column);
        if let SelectItem::Expr { alias, .. } = &mut item {
            // A new name must not change what these clauses read.
            let loses_name = alias.is_some() && later.contains(column);
            if name != column && (loses_name || later.contains(name)) {
                return false;
            }
            *alias = Some(name.clone());
        }
        picked.push(item);
    }
    let dropped = items.iter().any(|item| {
        matches!(item, SelectItem::Expr { alias: Some(alias), .. }
            if later.contains(alias) && !seen.contains(alias))
    });
    if picked.is_empty() || dropped {
        return false;
    }
    *items = picked;
    true
}

fn output_name(item: &SelectItem) -> Option<&String> {
    match item {
        SelectItem::Expr {
            alias: Some(alias), ..
        } => Some(alias),
        SelectItem::Expr {
            expr:
                Expr::Column {
                    field: FieldRef::TableColumn { column, .. },
                    ..
                },
            ..
        } => Some(column),
        _ => None,
    }
}

/// The unqualified names in the clauses that can read the select list.
fn names_of_table(body: &TableQuery) -> HashSet<String> {
    let mut names = HashSet::from_iter(body.group_by.iter().cloned());
    let having = || body.having.as_ref().map(filter_to_expr);
    let having = body.having_expr.clone().or_else(having);
    for expr in body.group_by_exprs.iter().chain(&having) {
        add_unqualified(expr, &mut names);
    }
    for expr in body
        .distinct_on
        .iter()
        .chain(body.grouping_sets.iter().flatten())
    {
        add_unqualified(expr, &mut names);
    }
    for clause in &body.order_by {
        let field = Expr::col(clause.field.clone());
        add_unqualified(clause.expr.as_ref().unwrap_or(&field), &mut names);
    }
    names
}

fn names_of_join(body: &JoinQuery) -> HashSet<String> {
    let mut names = HashSet::new();
    for field in &body.group_by {
        add_unqualified(&Expr::col(field.clone()), &mut names);
    }
    if let Some(expr) = &body.having {
        add_unqualified(expr, &mut names);
    }
    for clause in &body.order_by {
        let field = Expr::col(clause.field.clone());
        add_unqualified(clause.expr.as_ref().unwrap_or(&field), &mut names);
    }
    names
}

fn add_unqualified(expr: &Expr, names: &mut HashSet<String>) {
    visit_expr(expr, &mut |part| {
        if let Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } = part
        {
            if table.is_empty() {
                names.insert(column.clone());
            }
        }
    });
}

/// The columns that a join reads after it has matched the rows, and in ON.
#[derive(Default, Clone)]
pub(super) struct JoinReads {
    /// `SELECT *`.
    all: bool,
    rows: Vec<FieldRef>,
    on: Vec<FieldRef>,
}

impl JoinReads {
    /// `outer` is what the joins around this one read.
    pub(super) fn new(join: &JoinQuery, outer: Option<&Self>) -> Self {
        let mut reads = Self {
            on: vec![join.on.left_field.clone(), join.on.right_field.clone()],
            ..Self::default()
        };
        match outer {
            Some(outer) => {
                reads.all = outer.all;
                reads
                    .rows
                    .extend(outer.rows.iter().chain(&outer.on).cloned());
            }
            None => {
                reads.all = join.return_items.is_empty()
                    || join.return_items.contains(&SelectItem::Wildcard);
            }
        }
        let columns = join.using_columns.iter();
        reads
            .on
            .extend(columns.map(|name| FieldRef::column("", name)));
        reads.rows.extend(join.group_by.iter().cloned());
        let filter = join.filter.as_ref().map(filter_to_expr);
        let items = join.return_items.iter().filter_map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            SelectItem::Wildcard => None,
        });
        for expr in items.chain(&filter).chain(&join.having) {
            add_fields(expr, &mut reads.rows);
        }
        for clause in &join.order_by {
            reads.rows.push(clause.field.clone());
            if let Some(expr) = &clause.expr {
                add_fields(expr, &mut reads.rows);
            }
        }
        reads
    }
}

fn add_fields(expr: &Expr, fields: &mut Vec<FieldRef>) {
    let mut nested = Vec::new();
    visit_expr(expr, &mut |part| match part {
        Expr::Column { field, .. } => fields.push(field.clone()),
        Expr::Subquery { query, .. } => nested.push(query.query.clone()),
        _ => {}
    });
    for query in nested {
        visit_query_expr(&query, &mut |part| add_fields_of(part, fields));
    }
}

/// A nested SELECT reads its own columns by their plain names.
fn add_fields_of(part: &Expr, fields: &mut Vec<FieldRef>) {
    match part {
        Expr::Column { field, .. } => {
            if matches!(field, FieldRef::TableColumn { table, .. } if !table.is_empty()) {
                fields.push(field.clone());
            }
        }
        Expr::Subquery { .. } => add_fields(part, fields),
        _ => {}
    }
}

/// A view as one side of a join. The join reads the columns of the view's table,
/// so it may only read those that the view gives unchanged. The side on the right
/// can also match the rows by a changed column. `table_has` says whether a table
/// has a column.
pub(super) fn join_view(
    side: TableQuery,
    body: QueryExpr,
    reads: &JoinReads,
    is_left: bool,
    table_has: impl Fn(&str, &str) -> bool,
) -> RedDBResult<QueryExpr> {
    let refuse = || {
        RedDBError::Query(format!(
            "NOT_YET_SUPPORTED: this JOIN with the view '{}' would give a wrong answer; join its tables, or use a materialized view",
            side.table
        ))
    };
    if !selects_all(&side) || outer_filter(&side).is_some() || has_window(&side) {
        return Err(refuse());
    }
    let relation = [
        side.table.clone(),
        side.alias.clone().unwrap_or_else(|| side.table.clone()),
    ];
    let names_view = |field: &FieldRef| matches!(field, FieldRef::TableColumn { table, .. } if relation.contains(table));
    match body {
        QueryExpr::Table(mut body)
            if !matches!(body.source, Some(TableSource::SetOperation { .. })) =>
        {
            let columns = ViewColumns::new(&side, &body);
            let is_changed = |name: &str| {
                columns
                    .named
                    .get(name)
                    .is_some_and(|source| source.as_ref() != Some(&FieldRef::column("", name)))
            };
            let reads_changed = reads.rows.iter().chain(&reads.on).any(|field| match field {
                FieldRef::TableColumn { table, column } => {
                    let root = column.split('.').next().unwrap_or(column);
                    (table.is_empty() || relation.contains(table))
                        && (is_changed(column) || is_changed(root))
                }
                _ => false,
            });
            if changes_rows(&body) || has_exists(&body) {
                return Err(refuse());
            }
            if reads_changed || reads.all && columns.named.keys().any(|name| is_changed(name)) {
                // These rows keep the name of the table instead of the view's,
                // and all of its columns.
                let table = body.alias.as_ref().unwrap_or(&body.table);
                let reads_table = |field: &FieldRef| match field {
                    FieldRef::TableColumn {
                        table: name,
                        column,
                    } if name.is_empty() => is_changed(column) && table_has(&body.table, column),
                    FieldRef::TableColumn { table: name, .. } => name == table,
                    _ => false,
                };
                let has_subquery = |item: &SelectItem| {
                    let mut found = false;
                    if let SelectItem::Expr { expr, .. } = item {
                        visit_expr(expr, &mut |part| {
                            found |= matches!(part, Expr::Subquery { .. })
                        });
                    }
                    found
                };
                let starts_with_view = matches!(&reads.on[0], FieldRef::TableColumn { table, column }
                    if relation.contains(table) || table.is_empty() && columns.named.contains_key(column));
                if is_left
                    || starts_with_view
                    || reads.rows.iter().any(names_view)
                    || reads.rows.iter().chain(&reads.on).any(reads_table)
                    || body.select_items.iter().any(has_subquery)
                {
                    return Err(refuse());
                }
                return Ok(QueryExpr::Table(body));
            }
            if let Some(alias) = body.alias.take() {
                drop_qualifier(&mut body, &alias).ok_or_else(refuse)?;
            }
            body.alias = Some(relation[1].clone());
            Ok(QueryExpr::Table(body))
        }
        body => {
            // The names of the rows are those of the SELECT, without the view's.
            let named = match &body {
                QueryExpr::Join(body) => body.return_items.iter().all(|item| {
                    matches!(item, SelectItem::Expr { alias: Some(_), .. })
                        || matches!(item, SelectItem::Expr {
                            expr: Expr::Column { field: FieldRef::TableColumn { table, .. }, .. }, ..
                        } if table.is_empty())
                }),
                _ => !reads.all,
            };
            if !named
                || reads.rows.iter().any(names_view)
                || is_left && reads.on.iter().any(names_view)
            {
                return Err(refuse());
            }
            Ok(body)
        }
    }
}

/// Whether the rows of `side` still have each column that `policy` tests.
pub(super) fn keeps_columns_of(side: &TableQuery, policy: &Filter) -> bool {
    let mut fields = Vec::new();
    add_fields(&filter_to_expr(policy), &mut fields);
    let columns = ViewColumns::new(side, side);
    fields.iter().all(|field| columns.is_unchanged(field))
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
struct ViewColumns {
    /// The names the outer SELECT may put before a column.
    relation: [String; 2],
    /// The table column behind a name. `None`: the view computes it.
    named: HashMap<String, Option<FieldRef>>,
    /// The view has every other column of its table too.
    rest: bool,
}

impl ViewColumns {
    fn new(outer: &TableQuery, body: &TableQuery) -> Self {
        let mut columns = Self {
            relation: [
                outer.table.clone(),
                outer.alias.clone().unwrap_or_else(|| outer.table.clone()),
            ],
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

    /// Whether `field` has the same name in the table. The `*` of `COUNT(*)`
    /// stands for the row.
    fn is_unchanged(&self, field: &FieldRef) -> bool {
        *field == FieldRef::column("", "*")
            || self.source(field).as_ref() == Some(&self.unqualified(field))
    }

    /// `filter` on the table of the view. A nested SELECT may read the view by
    /// its name, so a filter that has one is not moved.
    fn on_table(&self, filter: &Expr) -> Option<Expr> {
        let mut filter = filter.clone();
        let mut known = true;
        let moved = rewrite_expr(&mut filter, &mut |part| {
            if let Expr::Column { field, .. } = part {
                match self.source(field) {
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
            Expr::Subquery { query, .. } => unchanged &= self.nested_unchanged(&query.query),
            _ => {}
        });
        unchanged
    }

    /// A nested SELECT has columns of its own, so only names that mean another
    /// column of the table count.
    fn nested_unchanged(&self, query: &QueryExpr) -> bool {
        let mut unchanged = true;
        visit_query_expr(query, &mut |part| match part {
            Expr::Column { field, .. } => {
                let FieldRef::TableColumn { table, column } = field else {
                    return;
                };
                let may_read_view = self.is_relation(table)
                    || table.is_empty() && self.named.contains_key(column.as_str());
                unchanged &= !may_read_view || self.is_unchanged(field);
            }
            Expr::Subquery { query, .. } => unchanged &= self.nested_unchanged(&query.query),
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
