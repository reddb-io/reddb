//! `JOIN (SELECT ...) AS name`: what a statement may do with the columns of
//! such a SELECT. A name that it doesn't have would read as NULL when the join
//! runs, so it is refused here.

use crate::ast::{visit_expr, Expr, FieldRef, JoinQuery, QueryExpr, SelectItem, TableSource};
use crate::sql_lowering::filter_to_expr;

/// Begins the table name of a SELECT that is written after JOIN. The SELECT of
/// a view or of WITH has another one.
pub const JOINED_SELECT: &str = "__subq_joined_";

pub(super) fn project_asof_lookup(query: &mut QueryExpr) -> Result<(), String> {
    let QueryExpr::Join(join) = query else {
        return Err("expected ASOF JOIN".into());
    };
    let (QueryExpr::Table(left), QueryExpr::Table(right)) = (&*join.left, &mut *join.right) else {
        return Err("ASOF JOIN needs two named inputs".into());
    };
    let Some(TableSource::Subquery(inner)) = &mut right.source else {
        return Err("ASOF JOIN needs a lookup".into());
    };
    let QueryExpr::Table(lookup) = &mut **inner else {
        return Err("ASOF JOIN needs a table lookup".into());
    };
    if join.return_items.is_empty() || join.return_items.contains(&SelectItem::Wildcard) {
        lookup.select_items.push(SelectItem::Wildcard);
        return Ok(());
    }
    let left_name = left.alias.as_deref().unwrap_or(&left.table);
    let right_name = lookup.alias.as_deref().unwrap_or(&lookup.table);
    let mut columns = std::collections::BTreeSet::new();
    let mut unsupported = false;
    let mut collect = |part: Part<'_>| {
        let Part::Field(field) = part else {
            unsupported = true;
            return;
        };
        match qualified(field) {
            Some((table, column))
                if table == right_name && !column.contains('.') && column != "*" =>
            {
                columns.insert(column.to_string());
            }
            Some((table, column))
                if table == left_name && !column.contains('.') && column != "*" => {}
            _ => unsupported = true,
        }
    };
    let filter = join.filter.as_ref().map(filter_to_expr);
    visit_exprs(
        [&lookup.where_expr, &filter].into_iter().flatten(),
        &mut collect,
    );
    for item in &join.return_items {
        if let SelectItem::Expr { expr, .. } = item {
            visit_exprs([expr], &mut collect);
        }
    }
    for order in lookup.order_by.iter().chain(&join.order_by) {
        match &order.expr {
            Some(expr) => visit_exprs([expr], &mut collect),
            None => collect(Part::Field(&order.field)),
        }
    }
    if unsupported {
        return Err("ASOF JOIN needs qualified columns without nested paths or subqueries".into());
    }
    lookup.select_items = columns
        .into_iter()
        .map(|column| SelectItem::Expr {
            expr: Expr::col(FieldRef::column(right_name, &column)),
            alias: None,
        })
        .collect();
    Ok(())
}

/// One input of a join: its name, and the SELECT if it is written after JOIN.
struct Input<'a> {
    name: &'a str,
    select: Option<&'a QueryExpr>,
}

/// What a query reads by itself, and the SELECTs inside it.
enum Part<'a> {
    Field(&'a FieldRef),
    Select(&'a QueryExpr),
}

pub(super) fn check_joined_selects(query: &QueryExpr) -> Result<(), String> {
    let QueryExpr::Join(join) = query else {
        return Ok(());
    };
    let mut inputs = Vec::new();
    collect_inputs(join, &mut inputs);
    let selects: Vec<_> = inputs
        .iter()
        .filter_map(|input| Some((input.name, input.select?)))
        .collect();
    if selects.is_empty() {
        return Ok(());
    }
    for (name, select) in selects {
        let same_name = |input: &&Input| input.name.eq_ignore_ascii_case(name);
        if inputs.iter().filter(same_name).count() > 1 {
            return Err(format!("the join has the name '{name}' twice"));
        }
        let others: Vec<&str> = inputs
            .iter()
            .filter(|input| !same_name(input))
            .map(|input| input.name)
            .collect();
        if let Some(other) = table_from_outside(select, &others) {
            return Err(format!(
                "the SELECT '{name}' reads '{other}', which is outside of it; \
                 write JOIN LATERAL (SELECT ...) for a SELECT that reads each row of '{other}'"
            ));
        }
        let Some(columns) = output_names(select) else {
            continue;
        };
        for (index, column) in columns.iter().enumerate() {
            if columns[..index].contains(column) {
                return Err(format!(
                    "the SELECT '{name}' has two columns '{column}'; name one of them with AS"
                ));
            }
        }
        if let Some(missing) = missing_column(query, name, &columns) {
            return Err(format!(
                "the SELECT '{name}' has no column '{missing}'; it has {}. \
                 A computed column gets a name with AS",
                columns.join(", ")
            ));
        }
    }
    Ok(())
}

fn collect_inputs<'a>(join: &'a JoinQuery, inputs: &mut Vec<Input<'a>>) {
    for (side, is_right) in [(&*join.left, false), (&*join.right, true)] {
        match side {
            QueryExpr::Join(inner) => collect_inputs(inner, inputs),
            QueryExpr::Table(table) => {
                let select = match &table.source {
                    Some(TableSource::Subquery(select)) if is_right && !join.lateral => {
                        Some(&**select)
                    }
                    _ => None,
                };
                inputs.push(Input {
                    name: table.alias.as_ref().unwrap_or(&table.table),
                    select,
                });
            }
            QueryExpr::Vector(vector) => inputs.extend(
                vector
                    .alias
                    .as_deref()
                    .map(|name| Input { name, select: None }),
            ),
            _ => {}
        }
    }
}

/// The names of the columns that `select` gives. A computed column without a
/// name has none. `None`: it has a `*`, so only the tables know them.
fn output_names(select: &QueryExpr) -> Option<Vec<String>> {
    let items = match select {
        QueryExpr::Table(table) => match &table.source {
            // The left side names the columns.
            Some(TableSource::SetOperation { left, .. }) if table.select_items.is_empty() => {
                return output_names(left);
            }
            _ => &table.select_items,
        },
        QueryExpr::Join(join) => &join.return_items,
        _ => return None,
    };
    if items.is_empty() {
        return None;
    }
    let mut names = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard => return None,
            SelectItem::Expr {
                alias: Some(alias), ..
            } => names.push(alias.clone()),
            SelectItem::Expr {
                expr: Expr::Column { field, .. },
                ..
            } => match qualified(field) {
                Some((_, "*")) => return None,
                Some((_, column)) => names.push(column.to_string()),
                None => {}
            },
            SelectItem::Expr { .. } => {}
        }
    }
    Some(names)
}

/// A column of `name` that the clauses of the join read, and that isn't one of
/// `columns`.
fn missing_column(query: &QueryExpr, name: &str, columns: &[String]) -> Option<String> {
    let mut missing = None;
    let mut joins = vec![query];
    while let Some(join) = joins.pop() {
        visit_parts(join, &mut |part| match part {
            Part::Field(field) => {
                let Some((table, column)) = qualified(field) else {
                    return;
                };
                // `w.address.city` is a path into the column `address`.
                let is_known = |known: &String| {
                    column
                        .strip_prefix(known.as_str())
                        .is_some_and(|path| path.is_empty() || path.starts_with('.'))
                };
                if table.eq_ignore_ascii_case(name)
                    && column != "*"
                    && !columns.iter().any(is_known)
                {
                    missing.get_or_insert_with(|| column.to_string());
                }
            }
            Part::Select(_) => {}
        });
        if let QueryExpr::Join(join) = join {
            let inner = [&*join.left, &*join.right];
            joins.extend(
                inner
                    .into_iter()
                    .filter(|q| matches!(q, QueryExpr::Join(_))),
            );
        }
    }
    missing
}

/// One of `outside` that `select`, or a SELECT inside it, names as the table of
/// a column. A table of its own hides an outer one with the same name.
fn table_from_outside(select: &QueryExpr, outside: &[&str]) -> Option<String> {
    let mut own = Vec::new();
    match select {
        QueryExpr::Table(table) => own.push(table.alias.as_ref().unwrap_or(&table.table).as_str()),
        QueryExpr::Join(join) => {
            let mut inputs = Vec::new();
            collect_inputs(join, &mut inputs);
            own.extend(inputs.iter().map(|input| input.name));
        }
        _ => {}
    }
    let outside: Vec<&str> = outside
        .iter()
        .filter(|name| !own.iter().any(|own| own.eq_ignore_ascii_case(name)))
        .copied()
        .collect();
    if outside.is_empty() {
        return None;
    }
    let mut found = None;
    visit_parts(select, &mut |part| {
        if found.is_some() {
            return;
        }
        found = match part {
            Part::Field(field) => qualified(field).and_then(|(table, _)| {
                let named = outside
                    .iter()
                    .find(|name| name.eq_ignore_ascii_case(table))?;
                Some(named.to_string())
            }),
            Part::Select(select) => table_from_outside(select, &outside),
        };
    });
    found
}

/// The table and the column of a field that has both.
fn qualified(field: &FieldRef) -> Option<(&str, &str)> {
    match field {
        FieldRef::TableColumn { table, column } => Some((table, column)),
        FieldRef::NodeProperty { alias, property } => Some((alias, property)),
        _ => None,
    }
}

fn visit_parts(query: &QueryExpr, visit: &mut dyn FnMut(Part<'_>)) {
    let (items, order_by) = match query {
        QueryExpr::Table(table) => {
            let filter = table.filter.as_ref().map(filter_to_expr);
            let having = table.having.as_ref().map(filter_to_expr);
            let exprs = [&table.where_expr, &filter, &table.having_expr, &having];
            visit_exprs(exprs.into_iter().flatten(), visit);
            visit_exprs(&table.group_by_exprs, visit);
            visit_exprs(&table.distinct_on, visit);
            visit_exprs(table.grouping_sets.iter().flatten(), visit);
            match &table.source {
                Some(TableSource::Subquery(select)) => visit(Part::Select(select)),
                Some(TableSource::SetOperation { left, right, .. }) => {
                    visit(Part::Select(left));
                    visit(Part::Select(right));
                }
                Some(TableSource::Recursive { anchor, term, .. }) => {
                    visit(Part::Select(anchor));
                    visit(Part::Select(term));
                }
                Some(TableSource::Values { rows, .. }) => visit_exprs(rows.iter().flatten(), visit),
                Some(TableSource::Unnest { array, .. }) => visit_exprs([&**array], visit),
                _ => {}
            }
            (&table.select_items, &table.order_by)
        }
        QueryExpr::Join(join) => {
            visit(Part::Select(&join.left));
            visit(Part::Select(&join.right));
            visit(Part::Field(&join.on.left_field));
            visit(Part::Field(&join.on.right_field));
            let filter = join.filter.as_ref().map(filter_to_expr);
            visit_exprs([&filter, &join.having].into_iter().flatten(), visit);
            for field in &join.group_by {
                visit(Part::Field(field));
            }
            (&join.return_items, &join.order_by)
        }
        _ => return,
    };
    for item in items {
        if let SelectItem::Expr { expr, .. } = item {
            visit_exprs([expr], visit);
        }
    }
    for clause in order_by {
        match &clause.expr {
            Some(expr) => visit_exprs([expr], visit),
            None => visit(Part::Field(&clause.field)),
        }
    }
}

fn visit_exprs<'a>(exprs: impl IntoIterator<Item = &'a Expr>, visit: &mut dyn FnMut(Part<'_>)) {
    for expr in exprs {
        visit_expr(expr, &mut |part| match part {
            Expr::Column { field, .. } => visit(Part::Field(field)),
            Expr::Subquery { query, .. } => visit(Part::Select(&query.query)),
            _ => {}
        });
    }
}
