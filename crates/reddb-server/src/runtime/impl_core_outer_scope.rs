use super::*;
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{Expr, FieldRef, TableQuery};
use reddb_rql::sql_lowering::filter_to_expr;

pub(super) fn relation_scopes_for_query(query: &QueryExpr) -> Vec<String> {
    let mut scopes = Vec::new();
    collect_relation_scopes(query, &mut scopes);
    scopes.sort();
    scopes.dedup();
    scopes
}

/// The names that a nested SELECT can give to a row of `table`.
pub(super) fn table_scopes(table: &TableQuery) -> Vec<String> {
    let mut scopes = Vec::from_iter(table.alias.clone());
    if !table.table.is_empty() {
        scopes.push(table.table.clone());
    }
    scopes
}

fn collect_relation_scopes(query: &QueryExpr, scopes: &mut Vec<String>) {
    match query {
        QueryExpr::Table(table) => scopes.extend(table_scopes(table)),
        QueryExpr::Join(join) => {
            collect_relation_scopes(&join.left, scopes);
            collect_relation_scopes(&join.right, scopes);
        }
        QueryExpr::Graph(graph) => {
            scopes.extend(graph.alias.clone());
            scopes.extend(graph.pattern.nodes.iter().map(|node| node.alias.clone()));
            scopes.extend(graph.pattern.edges.iter().flat_map(|e| e.alias.clone()));
        }
        QueryExpr::Path(path) => scopes.extend(path.alias.clone()),
        QueryExpr::Vector(vector) => scopes.extend(vector.alias.clone()),
        QueryExpr::Hybrid(hybrid) => scopes.extend(hybrid.alias.clone()),
        _ => {}
    }
}

/// What a subquery could read from the statement around it: the FROM of a
/// SELECT, or the table that a statement writes.
pub(super) struct OuterScope<'a> {
    pub(super) names: Vec<String>,
    pub(super) from: Vec<&'a QueryExpr>,
}

impl<'a> OuterScope<'a> {
    pub(super) fn of(from: impl IntoIterator<Item = &'a QueryExpr>) -> Self {
        let from: Vec<_> = from.into_iter().collect();
        Self {
            names: from
                .iter()
                .flat_map(|query| relation_scopes_for_query(query))
                .collect(),
            from,
        }
    }
}

pub(super) fn written_table(table: &str, alias: Option<&str>) -> QueryExpr {
    let mut query = TableQuery::new(table);
    query.alias = alias.map(str::to_string);
    QueryExpr::Table(query)
}

/// `relation` with the columns of a row that no collection holds.
pub(super) fn derived_row(relation: &str, columns: &[String]) -> QueryExpr {
    let mut query = TableQuery::new(relation);
    query.source = Some(reddb_rql::ast::TableSource::Values {
        columns: columns.to_vec(),
        rows: Vec::new(),
    });
    QueryExpr::Table(query)
}

pub(super) fn selects_in_from(query: &QueryExpr) -> Vec<&QueryExpr> {
    use reddb_rql::ast::TableSource;
    match query {
        QueryExpr::Table(table) => match &table.source {
            Some(TableSource::Subquery(select)) => vec![select],
            Some(TableSource::SetOperation { left, right, .. }) => vec![left, right],
            Some(TableSource::Recursive { anchor, term, .. }) => vec![anchor, term],
            _ => Vec::new(),
        },
        QueryExpr::Join(join) => vec![&join.left, &join.right],
        _ => Vec::new(),
    }
}

/// What a SELECT reads, without what the SELECTs inside it read.
#[derive(Default)]
pub(super) struct SelectReads {
    pub(super) fields: Vec<FieldRef>,
    /// In GROUP BY, HAVING and ORDER BY a name can also be an output column.
    pub(super) fields_after_grouping: Vec<FieldRef>,
    /// The SELECTs in expressions.
    pub(super) subqueries: Vec<QueryExpr>,
}

impl SelectReads {
    pub(super) fn of(query: &QueryExpr) -> Self {
        use reddb_rql::ast::{SelectItem, TableSource};
        let mut reads = Self::default();
        let (items, order_by) = match query {
            QueryExpr::Table(table) => {
                reads.add(&table.where_expr, false);
                reads.add(&table.filter.as_ref().map(filter_to_expr), false);
                reads.add(&table.group_by_exprs, true);
                reads.add(&table.distinct_on, true);
                reads.add(table.grouping_sets.iter().flatten(), true);
                reads.add(&table.having_expr, true);
                reads.add(&table.having.as_ref().map(filter_to_expr), true);
                match &table.source {
                    Some(TableSource::Values { rows, .. }) => {
                        reads.add(rows.iter().flatten(), false)
                    }
                    Some(TableSource::Unnest { array, .. }) => reads.add([array.as_ref()], false),
                    _ => {}
                }
                (&table.select_items, &table.order_by)
            }
            QueryExpr::Join(join) => {
                reads.fields.push(join.on.left_field.clone());
                reads.fields.push(join.on.right_field.clone());
                reads.add(&join.filter.as_ref().map(filter_to_expr), false);
                reads.fields_after_grouping.extend(join.group_by.clone());
                reads.add(&join.having, true);
                (&join.return_items, &join.order_by)
            }
            QueryExpr::Graph(graph) => {
                reads.add(&graph.filter.as_ref().map(filter_to_expr), false);
                return reads;
            }
            _ => return reads,
        };
        for item in items {
            if let SelectItem::Expr { expr, .. } = item {
                reads.add([expr], false);
            }
        }
        for clause in order_by {
            match &clause.expr {
                Some(expr) => reads.add([expr], true),
                None => reads.fields_after_grouping.push(clause.field.clone()),
            }
        }
        reads
    }

    fn add<'a>(&mut self, exprs: impl IntoIterator<Item = &'a Expr>, after_grouping: bool) {
        for expr in exprs {
            visit_expr(expr, &mut |part| match part {
                Expr::Column { field, .. } if after_grouping => {
                    self.fields_after_grouping.push(field.clone())
                }
                Expr::Column { field, .. } => self.fields.push(field.clone()),
                Expr::Subquery { query, .. } => self.subqueries.push((*query.query).clone()),
                _ => {}
            });
        }
    }
}

/// The names that `query` takes from the statement around it. `FROM emp e`
/// leaves the name `emp` to that statement.
fn hidden_names(query: &QueryExpr) -> Vec<String> {
    match query {
        QueryExpr::Table(table) => vec![table.alias.as_ref().unwrap_or(&table.table).clone()],
        QueryExpr::Join(join) => {
            let mut names = hidden_names(&join.left);
            names.extend(hidden_names(&join.right));
            names
        }
        _ => relation_scopes_for_query(query),
    }
}

/// Whether `query` names a table of the outer query, or a subquery in its
/// expressions names one of its own tables. Neither can run on its own.
pub(super) fn query_references_outer_scope(query: &QueryExpr, outer_scopes: &[String]) -> bool {
    names_scope(query, outer_scopes, true)
}

/// Whether `query`, or a SELECT inside it, names a table of the outer query.
pub(super) fn names_outer_scope(query: &QueryExpr, outer_scopes: &[String]) -> bool {
    names_scope(query, outer_scopes, false)
}

fn names_scope(query: &QueryExpr, outer_scopes: &[String], or_own_rows: bool) -> bool {
    let named = |scopes: &[String], name: &str| scopes.iter().any(|s| s.eq_ignore_ascii_case(name));
    let hidden = hidden_names(query);
    let mut visible: Vec<String> = outer_scopes
        .iter()
        .filter(|scope| !named(&hidden, scope))
        .cloned()
        .collect();
    let reads = SelectReads::of(query);
    let mut fields = reads.fields.iter().chain(&reads.fields_after_grouping);
    if fields.any(|field| {
        matches!(field, FieldRef::TableColumn { table, .. }
            if !table.is_empty() && named(&visible, table))
    }) || selects_in_from(query)
        .into_iter()
        .any(|select| names_scope(select, &visible, or_own_rows))
    {
        return true;
    }
    if or_own_rows {
        visible.extend(relation_scopes_for_query(query));
    }
    reads
        .subqueries
        .iter()
        .any(|select| names_scope(select, &visible, or_own_rows))
}

pub(super) fn first_column_values(
    result: crate::storage::query::unified::UnifiedResult,
) -> RedDBResult<Vec<Value>> {
    if result.columns.len() > 1 {
        return Err(RedDBError::Query(
            "expression subquery must return exactly one column".to_string(),
        ));
    }
    let fallback_column = result
        .records
        .first()
        .and_then(|record| record.column_names().into_iter().next())
        .map(|name| name.to_string());
    let column = result.columns.first().cloned().or(fallback_column);
    let Some(column) = column else {
        // Rows without the column are NULL, which is not the same as no rows.
        return Ok(vec![Value::Null; result.records.len()]);
    };
    Ok(result
        .records
        .iter()
        .map(|record| record.get(column.as_str()).cloned().unwrap_or(Value::Null))
        .collect())
}
