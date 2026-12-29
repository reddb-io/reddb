//! Measures a statement before its views and `WITH` parts are filled in.
//!
//! Each of them is replaced by its body wherever it is named, and every level
//! of nesting takes stack while the statement runs. A few short definitions can
//! therefore grow into a statement that overflows the stack, or, when every
//! part names the previous one twice, into one that fills the memory. Measuring
//! needs neither: the size of a name is worked out once.
//!
//! The same walk finds an `AS OF` below the statement. A statement reads one
//! version of the tables, that of its own `AS OF`, so any other is refused.

use std::collections::HashMap;
use std::sync::Arc;

use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    AsOfClause, CreateViewQuery, Expr, OnConflictAction, QueryExpr, QueryWithCte, SelectItem,
    TableQuery, TableSource, VectorSource,
};
use reddb_rql::limits::MAX_CHAINED_JOINS;

/// Views, `WITH` parts and subqueries that may be nested in each other.
///
/// A level takes up to 21 KiB of stack in a release build.
pub(crate) const MAX_NESTED_LEVELS: usize = 32;

/// Tables and subqueries a statement may read once every name is replaced.
pub(crate) const MAX_EXPANDED_SOURCES: usize = 4096;

/// Stack of every thread that parses or runs statements.
///
/// The largest statement within [`MAX_NESTED_LEVELS`] and [`MAX_CHAINED_JOINS`]
/// takes a little over half of it.
pub(crate) const STATEMENT_STACK_BYTES: usize = 8 * 1024 * 1024;

pub(crate) type Views = HashMap<String, Arc<CreateViewQuery>>;

/// The size of a view or `WITH` part, or `None` for any other name.
type Named<'n> = dyn FnMut(&str) -> Result<Option<Extent>, String> + 'n;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Extent {
    /// Levels below this statement.
    levels: usize,
    /// Tables and subqueries it reads, those of the levels below included.
    sources: usize,
    /// Joins on the longest way down, a set operation counting as two.
    chained: usize,
}

impl Extent {
    /// Add a statement that is read below `above` joins of this one.
    fn add_nested(&mut self, nested: Extent, above: usize) {
        self.levels = self.levels.max(nested.levels.saturating_add(1));
        self.sources = self.sources.saturating_add(nested.sources);
        self.chained = self.chained.max(above.saturating_add(nested.chained));
    }

    fn within_limits(self) -> Result<Self, String> {
        if self.levels > MAX_NESTED_LEVELS {
            return Err(too_deep());
        }
        if self.sources > MAX_EXPANDED_SOURCES {
            return Err(format!(
                "the query reads more than {MAX_EXPANDED_SOURCES} tables and subqueries once its views and WITH parts are filled in"
            ));
        }
        if self.chained > MAX_CHAINED_JOINS {
            return Err(format!(
                "the query chains more than {MAX_CHAINED_JOINS} joins once its views and WITH parts are filled in; UNION, INTERSECT and EXCEPT count as two"
            ));
        }
        Ok(self)
    }
}

fn too_deep() -> String {
    format!(
        "the query nests more than {MAX_NESTED_LEVELS} levels of views, WITH parts and subqueries"
    )
}

/// The version of the tables that the statement reads, if it names one.
fn version(statement: &QueryExpr) -> Option<&AsOfClause> {
    match statement {
        QueryExpr::Table(table) => table.as_of.as_ref(),
        QueryExpr::Explain(explain) => version(&explain.inner),
        _ => None,
    }
}

/// Refuse a statement with an `AS OF` that would have no effect.
pub(crate) fn check_versions(query: &QueryWithCte) -> Result<(), String> {
    check_with_parts(query)?;
    measure(&query.query, &mut |_| Ok(None), version(&query.query)).map(drop)
}

/// Check a statement that is about to have its `WITH` parts filled in.
pub(crate) fn check_with_parts(query: &QueryWithCte) -> Result<(), String> {
    let Some(with_clause) = &query.with_clause else {
        return Ok(());
    };
    let read = version(&query.query);
    // A part sees the parts before it. Its own name still means the table,
    // except in the recursive term, where it means the rows found so far.
    let mut parts: HashMap<&str, Extent> = HashMap::new();
    for part in &with_clause.ctes {
        let mut extent = measure(&part.query, &mut |name| Ok(parts.get(name).copied()), read)?;
        if let Some(term) = &part.recursive_term {
            let term = measure(
                term,
                &mut |name| Ok(parts.get(name).copied().filter(|_| name != part.name)),
                read,
            )?;
            let anchor = std::mem::take(&mut extent);
            extent.add_nested(anchor, 0);
            extent.add_nested(term, 0);
        }
        parts.insert(&part.name, extent.within_limits()?);
    }
    measure(&query.query, &mut |name| Ok(parts.get(name).copied()), read).map(drop)
}

/// Check a statement that is about to have its views filled in.
pub(crate) fn check_views(statement: &QueryExpr, views: &Views) -> Result<(), String> {
    let read = version(statement);
    let mut sizes = ViewSizes::new(views, read);
    measure(statement, &mut |name| sizes.of(name), read).map(drop)
}

/// Check that a statement may still read `view` once it is defined.
pub(crate) fn check_new_view(view: &CreateViewQuery, views: &Views) -> Result<(), String> {
    let mut sizes = ViewSizes::new(views, None);
    // A materialized view is read from its stored rows, so it may read itself.
    if !view.materialized {
        sizes.open.push(&view.name);
    }
    let body = measure(&view.query, &mut |name| sizes.of(name), None)?;
    let mut reader = Extent::default();
    reader.add_nested(body, 0);
    reader.within_limits().map(drop)
}

struct ViewSizes<'v> {
    views: &'v Views,
    /// The version of the tables that the statement reads.
    read: Option<&'v AsOfClause>,
    /// The views being measured, each named by the one before it.
    open: Vec<&'v str>,
    known: HashMap<&'v str, Extent>,
}

impl<'v> ViewSizes<'v> {
    fn new(views: &'v Views, read: Option<&'v AsOfClause>) -> Self {
        Self {
            views,
            read,
            open: Vec::new(),
            known: HashMap::new(),
        }
    }

    fn of(&mut self, name: &str) -> Result<Option<Extent>, String> {
        if let Some(first) = self.open.iter().position(|open| *open == name) {
            let mut cycle = self.open[first..].join(" -> ");
            cycle.push_str(" -> ");
            cycle.push_str(name);
            return Err(format!("view `{name}` reads itself ({cycle})"));
        }
        let Some((name, view)) = self.views.get_key_value(name) else {
            return Ok(None);
        };
        if view.materialized {
            return Ok(None);
        }
        if let Some(extent) = self.known.get(name.as_str()) {
            return Ok(Some(*extent));
        }
        // Replacing a view can make the ones above it deeper than they were
        // when they were created, so this must not rely on earlier checks.
        if self.open.len() >= MAX_NESTED_LEVELS {
            return Err(too_deep());
        }
        self.open.push(name);
        let read = self.read;
        let extent = measure(&view.query, &mut |name| self.of(name), read)?;
        self.open.pop();
        self.known.insert(name, extent);
        Ok(Some(extent))
    }
}

fn measure(
    statement: &QueryExpr,
    named: &mut Named<'_>,
    read: Option<&AsOfClause>,
) -> Result<Extent, String> {
    let mut walk = Walk {
        named,
        read,
        extent: Extent::default(),
        above: 0,
    };
    // The operands of joins and set operations are on the level of the
    // statement that combines them.
    let mut pending = vec![(statement, 0)];
    while let Some((part, above)) = pending.pop() {
        walk.above = above;
        walk.extent.chained = walk.extent.chained.max(above);
        match part {
            QueryExpr::Table(table) => {
                if let Some(TableSource::SetOperation { left, right, .. }) = &table.source {
                    pending.extend([(left.as_ref(), above + 2), (right.as_ref(), above + 2)]);
                }
                walk.table(table)?;
            }
            QueryExpr::Join(join) => {
                pending.extend([
                    (join.left.as_ref(), above + 1),
                    (join.right.as_ref(), above + 1),
                ]);
                walk.expressions(join.return_items.iter().filter_map(selected))?;
                walk.expressions(&join.having)?;
                walk.expressions(join.order_by.iter().filter_map(|item| item.expr.as_ref()))?;
                if let Some(filter) = &join.filter {
                    walk.expressions([&reddb_rql::sql_lowering::filter_to_expr(filter)])?;
                }
            }
            QueryExpr::Insert(insert) => {
                pending.extend(insert.source.as_deref().map(|source| (source, above)));
                walk.expressions(insert.value_exprs.iter().flatten())?;
                if let Some(OnConflictAction::DoUpdate {
                    assignments,
                    predicate,
                }) = insert.on_conflict.as_ref().map(|clause| &clause.action)
                {
                    walk.expressions(assignments.iter().map(|(_, value)| value))?;
                    walk.expressions(predicate)?;
                }
            }
            QueryExpr::Update(update) => {
                walk.expressions(update.assignment_exprs.iter().map(|(_, value)| value))?;
                walk.expressions(&update.where_expr)?;
                walk.expressions(update.order_by.iter().filter_map(|item| item.expr.as_ref()))?;
                if let Some(source) = &update.source {
                    walk.name(&source.table)?;
                    if let Some(insert) = &source.merge_insert {
                        walk.expressions(&insert.values)?;
                    }
                }
            }
            QueryExpr::Delete(delete) => {
                walk.expressions(&delete.where_expr)?;
                if let Some(source) = &delete.source {
                    walk.name(&source.table)?;
                }
            }
            QueryExpr::Hybrid(hybrid) => {
                pending.push((hybrid.structured.as_ref(), above));
                walk.vector(&hybrid.vector.query_vector)?;
            }
            QueryExpr::Vector(vector) => walk.vector(&vector.query_vector)?,
            QueryExpr::CreateTable(table) => {
                let source = table.as_select.as_ref();
                pending.extend(source.map(|source| (source.query.as_ref(), above)));
            }
            QueryExpr::Explain(explain) => pending.push((explain.inner.as_ref(), above)),
            _ => {}
        }
    }
    walk.extent.within_limits()
}

fn selected(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        _ => None,
    }
}

struct Walk<'w, 'n> {
    named: &'w mut Named<'n>,
    /// The version of the tables that the statement reads.
    read: Option<&'w AsOfClause>,
    extent: Extent,
    /// Joins of this statement above the part being measured.
    above: usize,
}

impl Walk<'_, '_> {
    fn nested(&mut self, statement: &QueryExpr) -> Result<(), String> {
        let nested = measure(statement, self.named, self.read)?;
        self.extent.add_nested(nested, self.above);
        Ok(())
    }

    fn name(&mut self, name: &str) -> Result<(), String> {
        if let Some(body) = (self.named)(name)? {
            self.extent.add_nested(body, self.above);
        }
        Ok(())
    }

    /// The subqueries inside expressions.
    fn expressions<'e>(
        &mut self,
        expressions: impl IntoIterator<Item = &'e Expr>,
    ) -> Result<(), String> {
        let mut result = Ok(());
        for expression in expressions {
            visit_expr(expression, &mut |part| {
                if let (Expr::Subquery { query, .. }, true) = (part, result.is_ok()) {
                    result = self.nested(&query.query);
                }
            });
        }
        result
    }

    fn vector(&mut self, source: &VectorSource) -> Result<(), String> {
        match source {
            VectorSource::Subquery(statement) => self.nested(statement),
            _ => Ok(()),
        }
    }

    fn table(&mut self, table: &TableQuery) -> Result<(), String> {
        self.extent.sources = self.extent.sources.saturating_add(1);
        if table.as_of.is_some() && table.as_of.as_ref() != self.read {
            return Err(
                "NOT_YET_SUPPORTED: AS OF works only in a SELECT that reads one table directly, not in a subquery, a WITH part, a view, a UNION or an INSERT ... SELECT; run SELECT ... AS OF ... first, then use the values it returned"
                    .to_string(),
            );
        }
        match &table.source {
            None | Some(TableSource::Name(_)) => self.name(&table.table)?,
            Some(TableSource::Subquery(statement)) => self.nested(statement)?,
            Some(TableSource::InlineGraphFunction { nodes, edges, .. }) => {
                self.nested(nodes)?;
                self.nested(edges)?;
            }
            Some(TableSource::Recursive {
                name, anchor, term, ..
            }) => {
                self.nested(anchor)?;
                let named = &mut *self.named;
                let term = measure(
                    term,
                    &mut |reference| {
                        if reference == name {
                            Ok(None)
                        } else {
                            named(reference)
                        }
                    },
                    self.read,
                )?;
                self.extent.add_nested(term, self.above);
            }
            Some(TableSource::Values { rows, .. }) => self.expressions(rows.iter().flatten())?,
            Some(TableSource::Unnest { array, .. }) => self.expressions([array.as_ref()])?,
            Some(TableSource::SetOperation { .. } | TableSource::Function { .. }) => {}
        }
        self.expressions(table.select_items.iter().filter_map(selected))?;
        self.expressions(&table.where_expr)?;
        self.expressions(&table.group_by_exprs)?;
        self.expressions(&table.having_expr)?;
        self.expressions(&table.distinct_on)?;
        self.expressions(table.grouping_sets.iter().flatten())?;
        self.expressions(table.order_by.iter().filter_map(|item| item.expr.as_ref()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn views(definitions: &[(&str, &str)]) -> Views {
        definitions
            .iter()
            .map(|(name, body)| (name.to_string(), Arc::new(view(name, body))))
            .collect()
    }

    fn view(name: &str, body: &str) -> CreateViewQuery {
        match reddb_rql::parse(&format!("CREATE VIEW {name} AS {body}"))
            .unwrap_or_else(|error| panic!("{body}: {error}"))
            .query
        {
            QueryExpr::CreateView(view) => view,
            other => panic!("not a view: {other:?}"),
        }
    }

    fn check(sql: &str, views: &Views) -> Result<(), String> {
        check_views(&reddb_rql::parse(sql).expect(sql).query, views)
    }

    #[test]
    fn a_version_below_the_statement_is_refused() {
        let views = views(&[
            ("now", "SELECT id FROM t"),
            ("old", "SELECT id FROM t AS OF TAG 'v1'"),
        ]);
        let refused = |sql: &str| {
            let query = reddb_rql::parse(sql).expect(sql);
            let error = check_versions(&query)
                .and_then(|()| check_views(&query.query, &views))
                .err();
            assert!(
                error.iter().all(|e| e.contains("AS OF works only")),
                "{sql}: {error:?}"
            );
            error.is_some()
        };
        for sql in [
            "SELECT id FROM (SELECT id FROM t AS OF TAG 'v1') q",
            "WITH q AS (SELECT id FROM t AS OF TAG 'v1') SELECT id FROM q",
            "SELECT id FROM t WHERE id IN (SELECT id FROM t AS OF TAG 'v1')",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS OF TAG 'v1')",
            "SELECT id, (SELECT id FROM t AS OF TAG 'v1' LIMIT 1) AS x FROM t",
            "SELECT id FROM t AS OF TAG 'v2' WHERE id IN (SELECT id FROM t AS OF TAG 'v1')",
            "SELECT id FROM t AS OF TAG 'v1' UNION ALL SELECT id FROM t",
            "SELECT id FROM t UNION ALL SELECT id FROM t AS OF TAG 'v1'",
            "INSERT INTO o (id) SELECT id FROM t AS OF TAG 'v1'",
            "DELETE FROM t WHERE id IN (SELECT id FROM t AS OF TAG 'v1')",
            "DELETE FROM t WHERE id NOT IN (SELECT id FROM t AS OF TAG 'v1')",
            "UPDATE t SET n = 1 WHERE id IN (SELECT id FROM t AS OF TAG 'v1')",
            "SELECT id FROM old",
            "DELETE FROM t WHERE id IN (SELECT id FROM old)",
        ] {
            assert!(refused(sql), "{sql}");
        }
        for sql in [
            "SELECT id FROM t AS OF TAG 'v1'",
            "SELECT id FROM t AS OF TAG 'v1' WHERE id IN (SELECT id FROM t)",
            // The statement reads this version everywhere.
            "SELECT id FROM t AS OF TAG 'v1' WHERE id IN (SELECT id FROM t AS OF TAG 'v1')",
            "SELECT id FROM t AS OF TAG 'v1' WHERE id IN (SELECT id FROM old)",
            "EXPLAIN SELECT id FROM t AS OF TAG 'v1'",
            "SELECT id FROM now",
        ] {
            assert!(!refused(sql), "{sql}");
        }
        assert!(check_new_view(&view("w", "SELECT id FROM t AS OF TAG 'v1'"), &views).is_err());
    }

    /// `v1` reads `t`, and every later view reads the one before it.
    fn chain(length: usize, body: &str) -> Views {
        (1..=length)
            .map(|n| {
                let previous = if n == 1 {
                    "t".to_string()
                } else {
                    format!("v{}", n - 1)
                };
                let name = format!("v{n}");
                let definition = view(&name, &body.replace("{p}", &previous));
                (name, Arc::new(definition))
            })
            .collect()
    }

    #[test]
    fn a_chain_of_views_stops_at_the_limit_whatever_the_views_contain() {
        for (body, levels) in [
            ("SELECT * FROM {p}", 1),
            ("SELECT * FROM {p} WHERE id > 0", 1),
            ("SELECT DISTINCT ON (id) * FROM {p}", 1),
            ("SELECT * FROM t JOIN {p} ON t.id = {p}.id", 1),
            ("SELECT id FROM t UNION ALL SELECT id FROM {p}", 1),
            ("SELECT id FROM t WHERE id IN (SELECT id FROM {p})", 2),
            ("SELECT id, (SELECT id FROM {p} LIMIT 1) AS x FROM t", 2),
            ("SELECT id FROM t ORDER BY (SELECT id FROM {p} LIMIT 1)", 2),
            ("SELECT * FROM (SELECT * FROM {p}) s", 2),
        ] {
            let last = MAX_NESTED_LEVELS / levels;
            let views = chain(last + 1, body);
            check(&format!("SELECT * FROM v{last}"), &views)
                .unwrap_or_else(|error| panic!("{body}: {error}"));
            let error = check(&format!("SELECT * FROM v{}", last + 1), &views).expect_err(body);
            assert!(error.contains("nests more than 32 levels"), "{error}");
        }
    }

    #[test]
    fn subqueries_of_the_statement_count_together_with_views() {
        let views = chain(MAX_NESTED_LEVELS, "SELECT * FROM {p}");
        let below = MAX_NESTED_LEVELS - 1;
        assert!(check(&format!("SELECT * FROM (SELECT * FROM v{below}) s"), &views).is_ok());
        assert!(check("SELECT * FROM (SELECT * FROM v32) s", &views).is_err());
    }

    #[test]
    fn a_new_view_is_refused_when_nothing_could_read_it() {
        let views = chain(MAX_NESTED_LEVELS, "SELECT * FROM {p}");
        let below = format!("SELECT * FROM v{}", MAX_NESTED_LEVELS - 1);
        assert!(check_new_view(&view("w", &below), &views).is_ok());
        let error = check_new_view(&view("w", "SELECT * FROM v32"), &views).expect_err("too deep");
        assert!(error.contains("nests more than 32 levels"), "{error}");
    }

    #[test]
    fn a_view_that_reads_itself_is_named_with_the_way_back() {
        for body in [
            "SELECT * FROM {p}",
            "SELECT * FROM t JOIN {p} ON t.id = {p}.id",
            "SELECT id FROM t WHERE id IN (SELECT id FROM {p})",
            "SELECT id FROM t WHERE id > 0 AND NOT id IN (SELECT id FROM {p})",
            "SELECT id, (SELECT id FROM {p} LIMIT 1) AS x FROM t",
            "SELECT id FROM t ORDER BY (SELECT id FROM {p} LIMIT 1)",
            "SELECT id FROM t UNION ALL SELECT id FROM {p}",
            "SELECT * FROM (SELECT * FROM {p}) s",
            "SELECT id FROM t WHERE EXISTS (SELECT id FROM {p})",
        ] {
            let one = views(&[("a", &body.replace("{p}", "a"))]);
            let error = check("SELECT * FROM a", &one).expect_err(body);
            assert_eq!(error, "view `a` reads itself (a -> a)", "{body}");

            let two = views(&[
                ("a", &body.replace("{p}", "b")),
                ("b", &body.replace("{p}", "a")),
            ]);
            let error = check("SELECT * FROM a", &two).expect_err(body);
            assert_eq!(error, "view `a` reads itself (a -> b -> a)", "{body}");
        }
    }

    #[test]
    fn a_new_view_may_not_close_a_cycle() {
        let existing = views(&[("a", "SELECT * FROM t"), ("b", "SELECT * FROM a")]);
        for body in ["SELECT * FROM a", "SELECT * FROM b"] {
            let error = check_new_view(&view("a", body), &existing).expect_err(body);
            assert!(error.contains("view `a` reads itself"), "{error}");
        }
        assert!(check_new_view(&view("a", "SELECT * FROM u"), &existing).is_ok());
    }

    #[test]
    fn a_materialized_view_ends_the_nesting() {
        let mut existing = views(&[("a", "SELECT * FROM b"), ("b", "SELECT * FROM a")]);
        let stored = CreateViewQuery {
            materialized: true,
            ..view("b", "SELECT * FROM a")
        };
        assert!(check_new_view(&stored, &views(&[("a", "SELECT * FROM b")])).is_ok());
        existing.insert("b".into(), Arc::new(stored));
        assert!(check("SELECT * FROM a", &existing).is_ok());
    }

    #[test]
    fn every_statement_that_reads_a_view_is_checked() {
        let cycle = views(&[("a", "SELECT * FROM a")]);
        for sql in [
            "SELECT * FROM a",
            "SELECT * FROM t JOIN a ON t.id = a.id",
            "SELECT * FROM (SELECT * FROM a) s",
            "SELECT id FROM t WHERE id IN (SELECT id FROM a)",
            "INSERT INTO t (id) SELECT id FROM a",
            "UPDATE t SET note = 'x' WHERE id IN (SELECT id FROM a)",
            "UPDATE t SET id = (SELECT id FROM a LIMIT 1)",
            "UPDATE t SET note = a.note FROM a WHERE t.id = a.id",
            "DELETE FROM t WHERE id IN (SELECT id FROM a)",
            "DELETE FROM t USING a WHERE t.id = a.id",
            "EXPLAIN SELECT * FROM a",
        ] {
            assert!(check(sql, &cycle).is_err(), "{sql}");
        }
        // Writing to the name does not read the view.
        assert!(check("INSERT INTO a (id) VALUES (1)", &cycle).is_ok());
    }

    #[test]
    fn views_that_double_are_refused_without_being_filled_in() {
        let body = "SELECT * FROM {p} l JOIN {p} r ON l.id = r.id";
        let views = chain(MAX_NESTED_LEVELS, body);
        assert!(check("SELECT * FROM v11", &views).is_ok());
        let error = check("SELECT * FROM v32", &views).expect_err("4 billion tables");
        assert!(error.contains("more than 4096 tables"), "{error}");
    }

    #[test]
    fn joins_of_views_that_read_each_other_count_together() {
        let per_view = 16;
        let joins = (0..per_view)
            .map(|n| format!(" JOIN u u{n} ON {{p}}.id = u{n}.id"))
            .collect::<String>();
        let unions = " UNION ALL SELECT id FROM u".repeat(per_view / 2);
        for body in [
            format!("SELECT * FROM {{p}}{joins}"),
            format!("SELECT id FROM {{p}}{unions}"),
        ] {
            let last = MAX_CHAINED_JOINS / per_view;
            let views = chain(last + 1, &body);
            check(&format!("SELECT * FROM v{last}"), &views)
                .unwrap_or_else(|error| panic!("{body}: {error}"));
            let error = check(&format!("SELECT * FROM v{}", last + 1), &views).expect_err(&body);
            assert!(error.contains("chains more than 256 joins"), "{error}");
        }
    }

    #[test]
    fn joins_next_to_each_other_do_not_add_up() {
        // 192 joins below the last view, and only one of them is open at a time.
        let joins = (0..16)
            .map(|n| format!(" CROSS JOIN u u{n}"))
            .collect::<String>();
        let views = chain(12, &format!("SELECT * FROM {{p}}{joins}"));
        for sql in [
            "SELECT * FROM v12 UNION ALL SELECT * FROM v12 UNION ALL SELECT * FROM v12",
            "SELECT * FROM v12 x JOIN v12 y ON x.id = y.id",
            "SELECT id FROM t WHERE id IN (SELECT id FROM v12) AND id IN (SELECT id FROM v12)",
        ] {
            check(sql, &views).unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }

    fn with_chain(parts: usize, body: &str) -> QueryWithCte {
        let mut sql = "WITH c0 AS (SELECT * FROM t)".to_string();
        for n in 1..parts {
            let body = body.replace("{p}", &format!("c{}", n - 1));
            sql.push_str(&format!(", c{n} AS ({body})"));
        }
        sql.push_str(&format!(" SELECT * FROM c{}", parts - 1));
        reddb_rql::parse(&sql).expect(&sql)
    }

    #[test]
    fn with_parts_have_the_same_limits() {
        let body = "SELECT * FROM {p}";
        assert!(check_with_parts(&with_chain(MAX_NESTED_LEVELS, body)).is_ok());
        let error = check_with_parts(&with_chain(MAX_NESTED_LEVELS + 1, body)).expect_err("deep");
        assert!(error.contains("nests more than 32 levels"), "{error}");

        let doubling = "SELECT l.id FROM {p} l JOIN {p} r ON l.id = r.id";
        let error = check_with_parts(&with_chain(30, doubling)).expect_err("wide");
        assert!(error.contains("more than 4096 tables"), "{error}");
    }

    #[test]
    fn a_with_part_named_like_its_table_is_not_a_cycle() {
        for sql in [
            "WITH t AS (SELECT * FROM t WHERE id > 0) SELECT * FROM t",
            "WITH t AS (SELECT * FROM t), t2 AS (SELECT * FROM t) SELECT * FROM t2",
            "WITH RECURSIVE n(id) AS (SELECT id FROM t UNION ALL SELECT id + 1 FROM n WHERE id < 5) SELECT * FROM n",
        ] {
            check_with_parts(&reddb_rql::parse(sql).expect(sql)).expect(sql);
        }
    }
}
