//! Decides whether a stored statement may be used again with other values.
//!
//! The plan cache keeps one form for all statements that differ only in their
//! values, and fills in the values it finds in the text. That is wrong when the
//! form and the text disagree on which values there are, or on their order:
//!
//! - the parser adds values that are not in the text, such as the TRUE in
//!   `(x IN (SELECT ...)) = TRUE`;
//! - the form can keep a value of its first statement, as in a subquery;
//! - the form can list its values in another order than the text.
//!
//! A value in the wrong place reads, changes or deletes the wrong rows without
//! an error (B-353). Counting the values, or trying the form with the values it
//! came from, does not find every case: a hidden TRUE looks right next to
//! `active = true`, and so do two equal values that changed places. So the form
//! is tried once with a different value in every place, and must then equal what
//! the parser makes of that text.

use reddb_rql::ast::{QueryExpr, TableSource};
use reddb_rql::modes::parse_multi;
use reddb_types::Value;

use super::cache_key::{normalize_and_extract, with_other_values};
use super::shape::{bind_parameterized_query, ParameterizedQuery};

/// Whether `form`, made from the statement `sql`, takes other values correctly.
pub fn takes_other_values(sql: &str, form: &QueryExpr, parameter_count: usize) -> bool {
    let (text, values) = with_other_values(sql);
    let Some(bound) = bind_parameterized_query(form, &values, parameter_count) else {
        return false;
    };
    parse_multi(&text).is_ok_and(|parsed| content(bound) == content(parsed))
}

/// Whether a client that fills in the values of `sql` in the order of its text
/// could put one in the wrong place, or lose its sign.
pub fn mixes_up_values(sql: &str, form: &ParameterizedQuery) -> bool {
    // The form of `n = -5` is `n = -(value)`. A client that sends -7 would
    // look for 7.
    if format!("{:?}", form.shape).contains("op: Neg, operand: Parameter") {
        return true;
    }
    let (key, values) = normalize_and_extract(sql);
    if values.len() == form.parameter_count && !key.contains(['{', '[']) {
        return !takes_other_values(sql, &form.shape, form.parameter_count);
    }
    // Here the two lists cannot be compared: a JSON document is one value of
    // the form and several in the text, and the 1 of `ORDER BY 1` is only in
    // the text. The order is the same, except in the cases below.
    let has_inner_select = key
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .skip(1)
        .any(|word| word == "SELECT");
    has_inner_select
        || match &form.shape {
            QueryExpr::Join(_) => true,
            QueryExpr::Table(query) => {
                !query.distinct_on.is_empty() || !query.grouping_sets.is_empty()
            }
            _ => false,
        }
}

/// Whether the parser treats both lists of values alike. It rejects some
/// statements by the kind of a value (`LIKE 5`), and builds `NOT IN` in another
/// way when a value is NULL. A plain INSERT takes any kind, and its values are
/// often NULL, so it stays reusable.
pub fn same_kinds(statement: &QueryExpr, first: &[Value], other: &[Value]) -> bool {
    let any_kind = matches!(statement, QueryExpr::Insert(_));
    first.len() == other.len()
        && first.iter().zip(other).all(|(first, other)| {
            std::mem::discriminant(first) == std::mem::discriminant(other)
                || (any_kind && !matches!(other, Value::UnsignedInteger(_)))
        })
}

/// The statement as text, without positions and repeated fields.
fn content(mut statement: QueryExpr) -> String {
    drop_repeated_fields(&mut statement);
    let text = format!("{statement:?}");
    let mut content = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(start) = rest.find("Span { start: ") {
        content.push_str(&rest[..start]);
        let Some(end) = rest[start..].find("} }") else {
            break;
        };
        rest = &rest[start + end + 3..];
    }
    content.push_str(rest);
    content
}

/// The parser fills some clauses twice, in an older and a newer form. A stored
/// statement keeps only the newer one, so compare only that one.
fn drop_repeated_fields(statement: &mut QueryExpr) {
    match statement {
        QueryExpr::Table(query) => {
            if !query.select_items.is_empty() {
                query.columns.clear();
            }
            if query.where_expr.is_some() {
                query.filter = None;
            }
            if !query.group_by_exprs.is_empty() {
                query.group_by.clear();
            }
            if query.having_expr.is_some() {
                query.having = None;
            }
            if let Some(TableSource::Subquery(inner)) = &mut query.source {
                drop_repeated_fields(inner);
            }
        }
        QueryExpr::Join(query) => {
            drop_repeated_fields(&mut query.left);
            drop_repeated_fields(&mut query.right);
        }
        QueryExpr::Insert(query) if !query.value_exprs.is_empty() => query.values.clear(),
        QueryExpr::Update(query) => {
            if !query.assignment_exprs.is_empty() {
                query.assignments.clear();
            }
            if query.where_expr.is_some() {
                query.filter = None;
            }
        }
        QueryExpr::Delete(query) if query.where_expr.is_some() => query.filter = None,
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::super::shape::parameterize_query_expr;
    use super::*;

    fn reusable(sql: &str) -> bool {
        let parsed = parse_multi(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        parameterize_query_expr(&parsed)
            .is_some_and(|form| takes_other_values(sql, &form.shape, form.parameter_count))
    }

    #[test]
    fn common_statements_stay_reusable() {
        for sql in [
            "SELECT * FROM t WHERE id = 5",
            "SELECT id, name FROM t WHERE id = 5 AND name = 'a' ORDER BY id LIMIT 10",
            "SELECT id FROM t WHERE active = true AND n > 1.5",
            "SELECT id FROM t WHERE n = 5 AND m = 5",
            "SELECT id FROM t WHERE n BETWEEN 1 AND 2 OR n IN (3, 4)",
            "SELECT id FROM t WHERE name LIKE 'a%'",
            "SELECT id FROM t WHERE (n + 1) IN (3, 4)",
            "SELECT id FROM t WHERE n NOT IN (3, 4)",
            "SELECT id FROM t WHERE n = 5 AND name IS NULL",
            "SELECT id FROM t WHERE name IS NOT NULL AND n = 5",
            "SELECT id FROM t WHERE LOWER(name) IS NULL AND n = 5",
            "SELECT id FROM t WHERE (n = 10) IS NOT NULL",
            "SELECT id FROM t WHERE COALESCE(name, NULL) IS NULL",
            "SELECT name, COUNT(*) FROM t WHERE n > 5 GROUP BY name HAVING COUNT(*) > 2",
            "SELECT id FROM (SELECT id FROM t WHERE n > 5) q WHERE id < 9",
            "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE b.n = 5",
            "INSERT INTO t (id, name, n) VALUES (1, 'a', NULL)",
            "UPDATE t SET n = 5, name = 'a' WHERE id = 1",
            "UPDATE t SET n = n + 5 WHERE id = 1",
            "DELETE FROM t WHERE id = 5",
        ] {
            assert!(reusable(sql), "{sql}");
        }
    }

    #[test]
    fn a_form_that_mixes_up_values_is_refused() {
        for sql in [
            // The subquery keeps its first value. TRUE equals the hidden one.
            "SELECT id FROM t WHERE who IN (SELECT id FROM u WHERE active = false)",
            "SELECT id FROM t WHERE who IN (SELECT id FROM u WHERE active = true)",
            "SELECT id FROM t WHERE who NOT IN (SELECT id FROM u WHERE n = 1)",
            "SELECT id FROM t WHERE n > 5 AND who IN (SELECT id FROM u WHERE active = true)",
            "SELECT id FROM t WHERE who = (SELECT MAX(id) FROM u WHERE n = 1)",
            "DELETE FROM t WHERE who IN (SELECT id FROM u WHERE active = true)",
            "UPDATE t SET n = 1 WHERE who IN (SELECT id FROM u WHERE active = true)",
            "DELETE FROM t WHERE who IN (SELECT id FROM u WHERE n = 1) AND name IS NULL",
            // Another order than in the text, also with equal values.
            "SELECT id, 7 AS v FROM (SELECT id FROM t WHERE n = 2) q",
            "SELECT id, 2 AS v FROM (SELECT id FROM t WHERE n = 2) q",
            "SELECT a.n, COUNT(*) FROM a JOIN b ON a.id = b.id WHERE a.n > 5 GROUP BY a.n HAVING COUNT(*) > 1",
            "SELECT DISTINCT ON (n % 20) id FROM t WHERE n > 5",
            "SELECT DISTINCT ON (n % 5) id FROM t WHERE n > 5",
        ] {
            assert!(!reusable(sql), "{sql}");
        }
    }

    #[test]
    fn prepared_statements_ask_only_for_values_with_a_clear_place() {
        let asks = |sql: &str| {
            let parsed = parse_multi(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            parameterize_query_expr(&parsed)
                .filter(|form| !mixes_up_values(sql, form))
                .map_or(0, |form| form.parameter_count)
        };
        for (values, sql) in [
            (1, "SELECT id FROM t WHERE n = 5"),
            (1, "SELECT id FROM t WHERE n = 5 ORDER BY 1"),
            (1, "SELECT id FROM t WHERE n = 5 /* job 6 */"),
            (2, "SELECT id FROM t WHERE n - 5 > 6"),
            (2, "SELECT id FROM t WHERE n = 5 AND name IS NULL AND m = 6"),
            (2, "SELECT id FROM t WHERE tags = [1, 2] AND n = 5"),
            (2, r#"INSERT INTO t (id, body) VALUES (1, {"a": 2})"#),
            // A minus belongs to the value that the client sends.
            (0, "SELECT id FROM t WHERE n = -5"),
            (0, "INSERT INTO t (id, n) VALUES (1, -5)"),
            // The subquery keeps its first value, whatever else is in the text.
            (
                0,
                "DELETE FROM t WHERE who IN (SELECT id FROM u WHERE n = 1) AND name IS NULL",
            ),
            (
                0,
                "DELETE FROM t WHERE who IN (SELECT id FROM u WHERE n = 1) AND name IS NOT NULL",
            ),
            (
                0,
                "DELETE FROM t WHERE who IN (SELECT id FROM u WHERE n = 1) /* job 5 */",
            ),
            (
                0,
                r#"DELETE FROM t WHERE who IN (SELECT id FROM u WHERE body = {"a": 1})"#,
            ),
            // Another order than in the text.
            (
                0,
                "SELECT DISTINCT ON (n % 5) id FROM t WHERE tags = [1, 2] AND n > 5",
            ),
            (
                0,
                "SELECT a.id + 5 AS v FROM a JOIN b ON a.id = b.id WHERE b.n = 6 ORDER BY 1",
            ),
        ] {
            assert_eq!(asks(sql), values, "{sql}");
        }
    }

    #[test]
    fn values_of_another_kind_need_their_own_statement() {
        let select = parse_multi("SELECT id FROM t WHERE n NOT IN (1, 2)").expect("select");
        let insert = parse_multi("INSERT INTO t (id, n) VALUES (1, 2)").expect("insert");
        let values = |sql: &str| normalize_and_extract(sql).1;
        let first = values("1, 2");
        assert!(same_kinds(&select, &first, &values("3, 4")));
        for other in ["3, NULL", "3, 'a'", "3, true", "3, 4.5", "3"] {
            assert!(!same_kinds(&select, &first, &values(other)), "{other}");
        }
        assert!(same_kinds(&insert, &first, &values("3, NULL")));
        assert!(same_kinds(&insert, &first, &values("3, 'a'")));
        assert!(!same_kinds(
            &insert,
            &first,
            &values("3, 18446744073709551615")
        ));
    }
}
