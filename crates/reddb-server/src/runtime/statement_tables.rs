//! The tables that a statement reads, for a server that may have only a part of
//! their rows. See `LiveClusterCoordinator::check_every_row_is_here`.

use reddb_rql::ast::{
    BinOp, Expr, FieldRef, QueryExpr, SearchCommand, SelectItem, TableQuery, TableSource, UnaryOp,
    VectorSource, EXISTS_EXPR,
};
use reddb_types::Value;

use super::authz::privilege::collect_nested_reads;
use super::impl_core::collect_table_refs;
use super::RedDBRuntime;
use crate::RedDBResult;

/// The column that places the rows of a table.
pub(crate) struct PlacingKey {
    pub(crate) column: String,
    pub(crate) data_type: String,
    /// It is never `NULL`.
    pub(crate) primary: bool,
}

impl RedDBRuntime {
    /// Every table that a statement reads. None for a statement that finds its
    /// rows in another way, as a full-text search does. The collection of a
    /// vector search is not one of them: every server is asked for its vectors.
    pub(crate) fn tables_of_statement(
        &self,
        sql: &str,
        expr: Option<&QueryExpr>,
    ) -> RedDBResult<Vec<String>> {
        let parsed;
        let expr = match expr {
            Some(expr) => expr,
            None => match super::query_request::parse_client_statement(sql) {
                Some(expr) => {
                    parsed = expr;
                    &parsed
                }
                None => return Ok(Vec::new()),
            },
        };
        let mut names = match expr {
            QueryExpr::Table(_) | QueryExpr::Join(_) => collect_table_refs(expr),
            QueryExpr::Update(_) | QueryExpr::Delete(_) | QueryExpr::Vector(_) => Vec::new(),
            _ => return Ok(Vec::new()),
        };
        names.extend(collection_of_query_vector(expr));
        collect_nested_reads(expr, &mut names);
        self.stored_tables(names)
    }

    /// The tables that the subqueries of a statement read.
    pub(crate) fn tables_of_subqueries(&self, expr: &QueryExpr) -> RedDBResult<Vec<String>> {
        let mut names = Vec::from_iter(collection_of_query_vector(expr));
        if matches!(
            expr,
            QueryExpr::Table(_)
                | QueryExpr::Update(_)
                | QueryExpr::Delete(_)
                | QueryExpr::Vector(_)
        ) {
            collect_nested_reads(expr, &mut names);
        }
        if names.is_empty() {
            return Ok(names);
        }
        self.stored_tables(names)
    }

    /// The same names, with the tables behind each view in its place.
    fn stored_tables(&self, names: Vec<String>) -> RedDBResult<Vec<String>> {
        let mut tables = Vec::new();
        for name in names {
            let read = self.rewrite_view_refs(QueryExpr::Table(TableQuery::new(&name)))?;
            let mut behind = collect_table_refs(&read);
            collect_nested_reads(&read, &mut behind);
            for table in behind {
                if !tables.contains(&table) {
                    tables.push(table);
                }
            }
        }
        Ok(tables)
    }
}

/// The collection of a vector search and how many vectors it asks for.
pub(crate) fn vector_search(expr: Option<&QueryExpr>) -> Option<(&str, usize)> {
    match expr? {
        QueryExpr::Vector(query) => Some((&query.collection, query.k.max(1))),
        QueryExpr::SearchCommand(SearchCommand::Similar {
            collection, limit, ..
        }) => Some((collection, (*limit).max(1))),
        _ => None,
    }
}

/// The collection of the stored vector that a search takes as its start.
fn collection_of_query_vector(expr: &QueryExpr) -> Option<String> {
    match expr {
        QueryExpr::Vector(query) => match &query.query_vector {
            VectorSource::Reference { collection, .. } => Some(collection.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// `expr` without the conditions that compare the key of its table with the key
/// of the table in a subquery. `key` gives the placing key of a table whose rows
/// are placed as those of the statement's own table, and `None` for any other.
///
/// Rows with the same key are then on the same server, so each server finds all
/// the partners of its own rows.
pub(crate) fn without_conditions_on_the_same_key(
    expr: &QueryExpr,
    key: &dyn Fn(&str) -> Option<PlacingKey>,
) -> QueryExpr {
    let mut rest = expr.clone();
    let (table, alias, condition) = match &mut rest {
        QueryExpr::Table(query) => (
            query.table.clone(),
            query.alias.clone(),
            &mut query.where_expr,
        ),
        QueryExpr::Delete(query) if query.source.is_none() => {
            (query.table.clone(), None, &mut query.where_expr)
        }
        QueryExpr::Update(query) if query.source.is_none() => {
            (query.table.clone(), None, &mut query.where_expr)
        }
        _ => return rest,
    };
    let Some(own) = key(&table) else {
        return rest;
    };
    let outer = Scope {
        table: &table,
        alias: alias.as_deref(),
    };
    if let Some(whole) = condition.take() {
        let mut parts = Vec::new();
        split_and(whole, &mut parts);
        *condition = parts
            .into_iter()
            .filter(|part| !compares_keys(part, &outer, &own, key))
            .reduce(|left, right| Expr::binop(BinOp::And, left, right));
    }
    rest
}

/// The names that a column of one table can start with.
struct Scope<'a> {
    table: &'a str,
    alias: Option<&'a str>,
}

impl Scope<'_> {
    fn is_named(&self, name: &str) -> bool {
        match self.alias {
            Some(alias) => alias == name,
            None => self.table == name,
        }
    }

    fn has_column(&self, expr: &Expr, column: &str, must_be_qualified: bool) -> bool {
        matches!(expr, Expr::Column { field: FieldRef::TableColumn { table, column: name }, .. }
            if name == column
                && (self.is_named(table) || (table.is_empty() && !must_be_qualified)))
    }
}

fn split_and(expr: Expr, parts: &mut Vec<Expr>) {
    match expr {
        Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } => {
            split_and(*lhs, parts);
            split_and(*rhs, parts);
        }
        other => parts.push(other),
    }
}

/// The parser stores the condition `x IN (…)` as `x IN (…) = TRUE`.
fn tested(part: &Expr) -> &Expr {
    match part {
        Expr::BinaryOp {
            op: BinOp::Eq,
            lhs,
            rhs,
            ..
        } if matches!(
            rhs.as_ref(),
            Expr::Literal {
                value: Value::Boolean(true),
                ..
            }
        ) =>
        {
            lhs
        }
        _ => part,
    }
}

fn compares_keys(
    part: &Expr,
    outer: &Scope<'_>,
    own: &PlacingKey,
    key: &dyn Fn(&str) -> Option<PlacingKey>,
) -> bool {
    match tested(part) {
        Expr::UnaryOp {
            op: UnaryOp::Not,
            operand,
            ..
        } => match tested(operand) {
            exists @ Expr::FunctionCall { .. } => compares_keys(exists, outer, own, key),
            _ => false,
        },
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => {
            let [Expr::Subquery { query, .. }] = values.as_slice() else {
                return false;
            };
            let Some((inner, scope, other)) = plain_subquery(&query.query, own, key) else {
                return false;
            };
            let [SelectItem::Expr { expr, .. }] = inner.select_items.as_slice() else {
                return false;
            };
            // One `NULL`, wherever it is stored, changes the answer of `NOT IN`.
            (!negated || (own.primary && other.primary))
                && outer.has_column(target, &own.column, false)
                && scope.has_column(expr, &other.column, false)
        }
        Expr::FunctionCall { name, args, .. } if name == EXISTS_EXPR => {
            let [Expr::Subquery { query, .. }] = args.as_slice() else {
                return false;
            };
            let Some((inner, scope, other)) = plain_subquery(&query.query, own, key) else {
                return false;
            };
            if [Some(outer.table), outer.alias].contains(&scope.alias.or(Some(scope.table))) {
                return false;
            }
            let Some(condition) = inner.where_expr.clone() else {
                return false;
            };
            let mut parts = Vec::new();
            split_and(condition, &mut parts);
            parts.iter().any(|part| {
                let Expr::BinaryOp {
                    op: BinOp::Eq,
                    lhs,
                    rhs,
                    ..
                } = part
                else {
                    return false;
                };
                [(lhs, rhs), (rhs, lhs)].iter().any(|(left, right)| {
                    outer.has_column(left, &own.column, true)
                        && scope.has_column(right, &other.column, true)
                })
            })
        }
        _ => false,
    }
}

/// A subquery that picks rows of one table, each for itself, together with the
/// placing key of that table.
fn plain_subquery<'a>(
    query: &'a QueryExpr,
    own: &PlacingKey,
    key: &dyn Fn(&str) -> Option<PlacingKey>,
) -> Option<(&'a TableQuery, Scope<'a>, PlacingKey)> {
    let QueryExpr::Table(inner) = query else {
        return None;
    };
    let own_name = match &inner.source {
        None => true,
        Some(TableSource::Name(name)) => *name == inner.table,
        Some(_) => false,
    };
    let plain = own_name
        && inner.group_by.is_empty()
        && inner.group_by_exprs.is_empty()
        && inner.grouping_sets.is_empty()
        && inner.having.is_none()
        && inner.having_expr.is_none()
        && inner.limit.is_none()
        && inner.limit_param.is_none()
        && inner.offset.is_none()
        && inner.offset_param.is_none()
        && inner.distinct_on.is_empty()
        && inner.expand.is_none()
        && inner.sessionize.is_none()
        && inner.as_of.is_none();
    // Without its own name as the source, only the reads inside it are left. One
    // of the same table needs all rows too.
    let mut inside = inner.clone();
    inside.source = None;
    let mut nested = Vec::new();
    collect_nested_reads(&QueryExpr::Table(inside), &mut nested);
    if !plain || !nested.is_empty() || has_call(inner) {
        return None;
    }
    let other = key(&inner.table)?;
    let scope = Scope {
        table: &inner.table,
        alias: inner.alias.as_deref(),
    };
    own.data_type
        .eq_ignore_ascii_case(&other.data_type)
        .then_some((inner, scope, other))
}

/// Whether the select list has more than columns and constants. An aggregate
/// gives one row where a server has none.
fn has_call(query: &TableQuery) -> bool {
    query.select_items.is_empty()
        || query.select_items.iter().any(|item| {
            !matches!(
                item,
                SelectItem::Wildcard
                    | SelectItem::Expr {
                        expr: Expr::Column { .. } | Expr::Literal { .. },
                        ..
                    }
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What is left to refuse, with `t` and `n` placed by their key `id`.
    fn left(sql: &str) -> Vec<String> {
        let expr = reddb_rql::modes::parse_multi(sql).expect(sql);
        let rest = without_conditions_on_the_same_key(&expr, &|table| {
            matches!(table, "t" | "n" | "loose" | "words").then(|| PlacingKey {
                column: "id".into(),
                data_type: if table == "words" { "TEXT" } else { "BIGINT" }.into(),
                primary: table != "loose",
            })
        });
        let mut names = Vec::new();
        collect_nested_reads(&rest, &mut names);
        names.dedup();
        names
    }

    #[test]
    fn a_comparison_of_the_placing_keys_needs_no_other_server() {
        for sql in [
            "SELECT v FROM t WHERE id IN (SELECT id FROM n)",
            "SELECT v FROM t WHERE v = 'a' AND id IN (SELECT n.id FROM n WHERE v = 'b')",
            "SELECT v FROM t WHERE t.id NOT IN (SELECT id FROM n)",
            "SELECT v FROM t WHERE id IN (SELECT id FROM loose)",
            "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM n WHERE n.id = t.id)",
            "SELECT v FROM t a WHERE NOT EXISTS (SELECT 1 FROM n b WHERE a.id = b.id AND b.v = 'x')",
            "DELETE FROM t WHERE id = 3 AND id IN (SELECT id FROM n)",
        ] {
            assert_eq!(left(sql), Vec::<String>::new(), "{sql}");
        }
    }

    #[test]
    fn any_other_subquery_needs_all_rows() {
        for sql in [
            "SELECT v FROM t WHERE id IN (SELECT other FROM n)",
            "SELECT v FROM t WHERE v IN (SELECT id FROM n)",
            "SELECT v FROM t WHERE id = 1 OR id IN (SELECT id FROM n)",
            "SELECT v FROM t WHERE id IN (SELECT id FROM n LIMIT 1)",
            "SELECT v FROM t WHERE id IN (SELECT MAX(id) FROM n)",
            "SELECT v FROM t WHERE id IN (SELECT id FROM n GROUP BY id)",
            "SELECT v FROM t WHERE id IN (SELECT id FROM n WHERE v = (SELECT MAX(v) FROM n))",
            "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM n)",
            "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM n WHERE n.other = t.id)",
            "SELECT v FROM t WHERE EXISTS (SELECT COUNT(*) FROM n WHERE n.id = t.id)",
            "SELECT v, (SELECT COUNT(*) FROM n) FROM t",
            "SELECT v FROM t WHERE 30 = (SELECT COUNT(*) FROM n)",
            "SELECT v FROM t WHERE id IN (SELECT id FROM n) AND 30 = (SELECT COUNT(*) FROM n)",
            "DELETE FROM t WHERE id = 3 AND 30 > (SELECT COUNT(*) FROM n)",
        ] {
            assert_eq!(left(sql), ["n"], "{sql}");
        }
        for (sql, table) in [
            // `NULL` in one of the keys.
            (
                "SELECT v FROM t WHERE id NOT IN (SELECT id FROM loose)",
                "loose",
            ),
            (
                "SELECT v FROM loose WHERE id NOT IN (SELECT id FROM t)",
                "t",
            ),
            // `1` and `'1'` can be equal, but are not placed alike.
            (
                "SELECT v FROM t WHERE id IN (SELECT id FROM words)",
                "words",
            ),
            (
                "SELECT v FROM t WHERE id IN (SELECT id FROM elsewhere)",
                "elsewhere",
            ),
        ] {
            assert_eq!(left(sql), [table], "{sql}");
        }
    }
}
