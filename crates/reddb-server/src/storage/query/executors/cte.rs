//! CTE (Common Table Expression) AST inlining.
//!
//! Rewrites `WITH ... AS (...) SELECT ...` into a plain `QueryExpr` by
//! substituting CTE references with subquery/recursive sources so the runtime
//! statement executor handles them directly.

use std::collections::HashMap;

use super::super::unified::ExecutionError;
use reddb_rql::ast::{
    Expr, Filter, Projection, QueryExpr, QueryWithCte, SelectItem, TableSource,
};

/// Maximum recursion depth to prevent infinite loops
pub(crate) const MAX_RECURSION_DEPTH: usize = 1000;

/// Maximum total rows across all iterations
pub(crate) const MAX_RECURSIVE_ROWS: usize = 100_000;

/// Inline an ordinary CTE and preserve the anchor and term of recursive ones.
pub fn inline_ctes(query: QueryWithCte) -> Result<QueryExpr, ExecutionError> {
    let Some(with_clause) = query.with_clause else {
        return Ok(query.query);
    };
    // Inline each CTE into its successors first so chained CTEs
    // (`WITH a AS (...), b AS (... a ...)`) end up with fully resolved
    // bodies before they're substituted into the outer query.
    let mut resolved: HashMap<String, QueryExpr> = HashMap::new();
    for cte in &with_clause.ctes {
        let mut body = (*cte.query).clone();
        if !matches!(body, QueryExpr::Table(_) | QueryExpr::Join(_)) {
            return Err(ExecutionError::new("CTE body must be a SELECT"));
        }
        rewrite(&mut body, &resolved);
        if let Some(term) = &cte.recursive_term {
            let mut term = (**term).clone();
            let mut preceding = resolved.clone();
            preceding.remove(&cte.name);
            rewrite(&mut term, &preceding);
            let mut table = reddb_rql::ast::TableQuery::new("__subq_recursive");
            table.source = Some(TableSource::Recursive {
                name: cte.name.clone(),
                columns: cte.columns.clone(),
                anchor: Box::new(body),
                term: Box::new(term),
            });
            body = QueryExpr::Table(table);
        }
        resolved.insert(cte.name.clone(), body);
    }

    let mut outer = query.query;
    rewrite(&mut outer, &resolved);
    Ok(outer)
}

/// Walk a `QueryExpr` and replace any table reference whose name
/// matches a key in `ctes` with the inlined CTE body. Recurses
/// through `Join` and nested `Subquery` sources so CTE refs inside
/// JOINs and subqueries resolve too. Mirrors the view-rewrite
/// convention: when the outer table reference carries filter / limit
/// / offset constraints we wrap the body in a `Subquery` to preserve
/// them; otherwise we replace the whole `Table` node verbatim with
/// the CTE body so dispatchers that key off `QueryExpr::Table` (like
/// the JOIN executor) see the right shape.
pub(crate) fn rewrite(expr: &mut QueryExpr, ctes: &HashMap<String, QueryExpr>) {
    match expr {
        QueryExpr::Table(tq) => {
            let lookup_name = match &tq.source {
                Some(
                    TableSource::Subquery(_)
                    | TableSource::SetOperation { .. }
                    | TableSource::Values { .. }
                    | TableSource::Unnest { .. }
                    | TableSource::Recursive { .. },
                ) => None,
                Some(TableSource::Name(n)) => Some(n.clone()),
                // Table-valued functions are not CTE references (issue #795);
                // the inline-graph form likewise references no CTE (issue #799).
                Some(TableSource::Function { .. } | TableSource::InlineGraphFunction { .. }) => {
                    None
                }
                None => Some(tq.table.clone()),
            };

            if let Some(name) = lookup_name {
                if let Some(body) = ctes.get(&name) {
                    if let QueryExpr::Table(values_query) = body {
                        if let Some(
                            source @ (TableSource::Values { .. } | TableSource::Recursive { .. }),
                        ) = &values_query.source
                        {
                            tq.alias.get_or_insert_with(|| name.clone());
                            tq.table = format!("__subq_{name}");
                            tq.source = Some(source.clone());
                            rewrite_table_query_parts(tq, ctes);
                            return;
                        }
                    }
                    let outer_has_constraints = tq.filter.is_some()
                        || tq.where_expr.is_some()
                        || tq.limit.is_some()
                        || tq.offset.is_some()
                        || !tq.columns.is_empty()
                        || !tq.select_items.is_empty()
                        || !tq.group_by.is_empty()
                        || !tq.order_by.is_empty();

                    if outer_has_constraints {
                        // Outer ref carries projections / filters /
                        // limits — keep those by wrapping the body in
                        // a subquery source. Sentinel name so legacy
                        // `table` consumers can't resolve it against
                        // the real schema.
                        tq.source = Some(TableSource::Subquery(Box::new(body.clone())));
                        tq.table = format!("__cte_{name}");
                    } else {
                        // Bare `FROM cte` (possibly with alias) —
                        // replace verbatim so JOIN / dispatch paths
                        // see the CTE body's natural shape.
                        *expr = body.clone();
                    }
                    return;
                }
            }

            match tq.source.as_mut() {
                Some(TableSource::Subquery(body)) => rewrite(body, ctes),
                Some(TableSource::SetOperation { left, right, .. }) => {
                    rewrite(left, ctes);
                    rewrite(right, ctes);
                }
                Some(TableSource::InlineGraphFunction { nodes, edges, .. }) => {
                    rewrite(nodes, ctes);
                    rewrite(edges, ctes);
                }
                _ => {}
            }
            rewrite_table_query_parts(tq, ctes);
        }
        QueryExpr::Insert(iq) => {
            if let Some(source) = &mut iq.source {
                rewrite(source, ctes);
            }
        }
        QueryExpr::Join(jq) => {
            rewrite(&mut jq.left, ctes);
            rewrite(&mut jq.right, ctes);
            if let Some(filter) = jq.filter.as_mut() {
                rewrite_filter(filter, ctes);
            }
            for item in &mut jq.order_by {
                if let Some(expr) = item.expr.as_mut() {
                    rewrite_expr(expr, ctes);
                }
            }
            for item in &mut jq.return_items {
                rewrite_select_item(item, ctes);
            }
            for projection in &mut jq.return_ {
                rewrite_projection(projection, ctes);
            }
        }
        QueryExpr::Graph(gq) => {
            if let Some(filter) = gq.filter.as_mut() {
                rewrite_filter(filter, ctes);
            }
            for projection in &mut gq.return_ {
                rewrite_projection(projection, ctes);
            }
        }
        _ => {}
    }
}

fn rewrite_table_query_parts(
    tq: &mut reddb_rql::ast::TableQuery,
    ctes: &HashMap<String, QueryExpr>,
) {
    for item in &mut tq.select_items {
        rewrite_select_item(item, ctes);
    }
    for projection in &mut tq.columns {
        rewrite_projection(projection, ctes);
    }
    if let Some(expr) = tq.where_expr.as_mut() {
        rewrite_expr(expr, ctes);
    }
    if let Some(filter) = tq.filter.as_mut() {
        rewrite_filter(filter, ctes);
    }
    for expr in &mut tq.group_by_exprs {
        rewrite_expr(expr, ctes);
    }
    if let Some(expr) = tq.having_expr.as_mut() {
        rewrite_expr(expr, ctes);
    }
    if let Some(filter) = tq.having.as_mut() {
        rewrite_filter(filter, ctes);
    }
    for item in &mut tq.order_by {
        if let Some(expr) = item.expr.as_mut() {
            rewrite_expr(expr, ctes);
        }
    }
}

fn rewrite_select_item(item: &mut SelectItem, ctes: &HashMap<String, QueryExpr>) {
    if let SelectItem::Expr { expr, .. } = item {
        rewrite_expr(expr, ctes);
    }
}

fn rewrite_projection(projection: &mut Projection, ctes: &HashMap<String, QueryExpr>) {
    match projection {
        Projection::Function(_, args) => {
            for arg in args {
                rewrite_projection(arg, ctes);
            }
        }
        Projection::Expression(filter, _) => rewrite_filter(filter, ctes),
        Projection::Window { args, window, .. } => {
            for arg in args {
                rewrite_projection(arg, ctes);
            }
            for expr in &mut window.partition_by {
                rewrite_expr(expr, ctes);
            }
            for item in &mut window.order_by {
                rewrite_expr(&mut item.expr, ctes);
            }
        }
        Projection::All
        | Projection::Column(_)
        | Projection::Alias(_, _)
        | Projection::Field(_, _) => {}
    }
}

fn rewrite_filter(filter: &mut Filter, ctes: &HashMap<String, QueryExpr>) {
    match filter {
        Filter::CompareExpr { lhs, rhs, .. } => {
            rewrite_expr(lhs, ctes);
            rewrite_expr(rhs, ctes);
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            rewrite_filter(left, ctes);
            rewrite_filter(right, ctes);
        }
        Filter::Not(inner) => rewrite_filter(inner, ctes),
        Filter::Compare { .. }
        | Filter::CompareFields { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => {}
    }
}

fn rewrite_expr(expr: &mut Expr, ctes: &HashMap<String, QueryExpr>) {
    match expr {
        Expr::BinaryOp { lhs, rhs, .. } => {
            rewrite_expr(lhs, ctes);
            rewrite_expr(rhs, ctes);
        }
        Expr::UnaryOp { operand, .. } => rewrite_expr(operand, ctes),
        Expr::Cast { inner, .. } => rewrite_expr(inner, ctes),
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                rewrite_expr(arg, ctes);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, value) in branches {
                rewrite_expr(condition, ctes);
                rewrite_expr(value, ctes);
            }
            if let Some(value) = else_ {
                rewrite_expr(value, ctes);
            }
        }
        Expr::IsNull { operand, .. } => rewrite_expr(operand, ctes),
        Expr::InList { target, values, .. } => {
            rewrite_expr(target, ctes);
            for value in values {
                rewrite_expr(value, ctes);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            rewrite_expr(target, ctes);
            rewrite_expr(low, ctes);
            rewrite_expr(high, ctes);
        }
        Expr::Subquery { query, .. } => rewrite(&mut query.query, ctes),
        Expr::WindowFunctionCall { args, window, .. } => {
            for arg in args {
                rewrite_expr(arg, ctes);
            }
            for expr in &mut window.partition_by {
                rewrite_expr(expr, ctes);
            }
            for item in &mut window.order_by {
                rewrite_expr(&mut item.expr, ctes);
            }
        }
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::{CteDefinition, CteQueryBuilder, WithClause};

    #[test]
    fn inline_ctes_substitutes_chained_and_recursive_ctes() {
        let query = CteQueryBuilder::new()
            .cte_with_columns(
                "nums",
                vec!["n".to_string()],
                QueryExpr::table("numbers").build(),
            )
            .build(QueryExpr::table("nums").build());
        let inlined = inline_ctes(query).expect("inline simple cte");
        assert!(matches!(inlined, QueryExpr::Table(t) if t.table == "numbers"));

        let rec = CteDefinition {
            name: "paths".to_string(),
            columns: vec!["n".to_string()],
            query: Box::new(QueryExpr::table("base").build()),
            recursive: true,
            recursive_term: Some(Box::new(QueryExpr::table("paths").build())),
        };
        let rec_q = QueryWithCte::with_ctes(
            WithClause::new().add(rec),
            QueryExpr::table("paths").build(),
        );
        let inlined_rec = inline_ctes(rec_q).expect("inline recursive cte");
        assert!(matches!(
            inlined_rec,
            QueryExpr::Table(t) if matches!(t.source, Some(TableSource::Recursive { .. }))
        ));
    }
}
