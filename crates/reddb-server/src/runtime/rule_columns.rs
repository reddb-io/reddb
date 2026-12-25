//! Columns of a row policy that a row can hold in another spelling.
//!
//! A column that the table does not declare is stored as each row wrote it:
//! `level` in one row, `LEVEL` in the next. A policy finds a column by its
//! exact name first. When a row has no column of that name, the policy tests the
//! value under the other spelling. Statements differ in how they store a keyword
//! as a column name, so for these the policy tests both cases, also when the
//! table declares the column.
//!
//! The exact name always comes first. A row with several other spellings is
//! not admitted: no answer may depend on the order of its fields. A row can
//! have a keyword in both cases, for example when the exact name holds the
//! `DEFAULT`. A policy that a missing column could satisfy must then admit both
//! values.

use std::collections::BTreeSet;

use reddb_engine::query::runtime::field_resolution;
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter, Span};
use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};
use reddb_types::Value;

use super::authz::policy_columns::{collect_expr_columns, collect_filter_columns};
use super::*;
use crate::storage::query::unified::UnifiedRecord;

/// The function that tests the other spellings. A statement cannot name it,
/// and a reader that does not know it rejects the row.
pub(crate) const FUNCTION: &str = "ROW POLICY COLUMNS";

/// The function that admits a row by a column in another spelling.
pub(crate) const ADMITS: &str = "ROW POLICY OTHER COLUMNS";

/// The function that tests the second value of a keyword column.
pub(crate) const BOTH: &str = "ROW POLICY BOTH COLUMNS";

/// The function around a part of a policy that a stored value can make fail.
/// The condition is then unknown: an error would tell the caller of a row that
/// the policy may hide, and quote its value.
pub(crate) const GUARD: &str = "ROW POLICY VALUE";

/// `policy` with every part that can fail inside a [`GUARD`].
pub(super) fn guarded(mut policy: Filter) -> Filter {
    guard(&mut policy);
    policy
}

fn guard(filter: &mut Filter) {
    // `NOT (...)` and `LIKE` are unknown without a value, which other
    // comparisons are not. The second argument keeps that.
    let truth = reddb_rql::sql_lowering::boolean_column_test(filter)
        .map(|(operand, expected)| (operand.clone(), expected));
    if let Some((operand, expected)) = truth {
        // `closed` and `NOT closed` are known by their form, and cannot fail.
        if !can_fail(&operand) {
            return;
        }
        *filter = Filter::CompareExpr {
            lhs: guard_call(vec![operand, Expr::lit(Value::Boolean(true))]),
            op: CompareOp::Eq,
            rhs: Expr::lit(Value::Boolean(expected)),
        };
        return;
    }
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            guard(left);
            guard(right);
        }
        Filter::Not(inner) => guard(inner),
        // A test of a distance has an operation of its own, which needs its form.
        Filter::CompareExpr { lhs, op, rhs } if !super::query_exec::is_geo_test(lhs, *op, rhs) => {
            guard_part(lhs);
            guard_part(rhs);
        }
        _ => {}
    }
}

fn guard_part(part: &mut Expr) {
    // `= ANY (...)` is known by its form.
    if let Expr::FunctionCall { name, args, .. } = part {
        if name.eq_ignore_ascii_case("ANY") {
            args.iter_mut().for_each(guard_part);
            return;
        }
    }
    if can_fail(part) {
        let inner = std::mem::replace(part, Expr::lit(Value::Null));
        *part = guard_call(vec![inner]);
    }
}

fn guard_call(args: Vec<Expr>) -> Expr {
    Expr::FunctionCall {
        name: GUARD.to_string(),
        args,
        span: Span::synthetic(),
    }
}

/// Whether a stored value can make `part` fail. A function without a column,
/// such as `CURRENT_TENANT()`, gives every row the same.
fn can_fail(part: &Expr) -> bool {
    use reddb_engine::query::parameters::visit_expr;
    let reads_column = |part: &Expr| {
        let mut found = false;
        visit_expr(part, &mut |part| {
            found |= matches!(part, Expr::Column { .. });
        });
        found
    };
    let mut fails = false;
    visit_expr(part, &mut |operation| {
        fails |= match operation {
            Expr::Cast { .. }
            | Expr::FunctionCall { .. }
            | Expr::BinaryOp { .. }
            | Expr::UnaryOp { .. } => reads_column(operation),
            Expr::Subquery { .. } => reads_column(part),
            _ => false,
        };
    });
    fails
}

/// The part of a policy that a [`GUARD`] holds, and whether only TRUE and FALSE
/// are values of it.
pub(super) fn guarded_part(expr: &Expr) -> Option<(&Expr, bool)> {
    match expr {
        Expr::FunctionCall { name, args, .. } if name == GUARD => {
            args.first().map(|part| (part, args.len() > 1))
        }
        _ => None,
    }
}

/// The condition `part` with one [`GUARD`] around the whole instead of those
/// inside it, for a reader that tests a condition with NULL logic.
pub(super) fn guarded_whole(mut part: Expr) -> Filter {
    // A guard that stays inside has no value, which hides the row.
    let _ = super::having_exists::rewrite_expr(&mut part, &mut |part| {
        let inner = guarded_part(part).map(|(inner, _)| inner.clone());
        let found = inner.is_some();
        if let Some(inner) = inner {
            *part = inner;
        }
        Ok(found)
    });
    let truth = || Expr::lit(Value::Boolean(true));
    Filter::CompareExpr {
        lhs: guard_call(vec![part, truth()]),
        op: CompareOp::Eq,
        rhs: truth(),
    }
}

/// Whether `expr` holds a [`GUARD`].
pub(super) fn holds_guard(expr: &Expr) -> bool {
    let mut found = false;
    reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
        found |= guarded_part(part).is_some();
    });
    found
}

/// `policy` for the rows of `table`, with a test of the other spellings when
/// a missing column could admit a row, or hide one because of a keyword.
pub(super) fn with_other_spellings(db: &RedDB, table: &str, policy: Filter) -> Filter {
    let mut names = BTreeSet::new();
    collect_filter_columns(&policy, table, None, &mut names);
    if names.is_empty() {
        return policy;
    }
    let mut admitting = BTreeSet::new();
    collect_admitting(&policy, table, &mut admitting);
    let first = |name: &str| name.split('.').next().unwrap_or(name).to_string();
    let is_keyword = |name: &String| reddb_rql::lexer::is_keyword_or_special_token(&first(name));
    if let Some(contract) = db.collection_contract_arc(table) {
        names.retain(|name| {
            let column = first(name);
            let mut declared = contract.declared_columns.iter();
            !declared.any(|declared| declared.name == column)
        });
    }
    admitting.retain(|name| names.contains(name) || is_keyword(name));
    // An EXISTS runs once per statement and place, so it has no second test.
    let subquery = super::where_subquery::any_expr(&policy, &|expr| {
        super::where_subquery::contains_subquery(expr)
    });
    let keyword = !subquery && names.iter().any(is_keyword);
    let again = if subquery {
        Expr::lit(Value::Boolean(false))
    } else {
        filter_to_expr(&policy)
    };
    let test = |function: &str, names: &BTreeSet<String>| Filter::CompareExpr {
        lhs: Expr::FunctionCall {
            name: function.to_string(),
            args: std::iter::once(again.clone())
                .chain(
                    names
                        .iter()
                        .map(|name| Expr::lit(Value::text(name.clone()))),
                )
                .collect(),
            span: Span::synthetic(),
        },
        op: CompareOp::Eq,
        rhs: Expr::lit(Value::Boolean(true)),
    };
    let restricts = !admitting.is_empty();
    let mut twice = admitting.clone();
    twice.retain(is_keyword);
    let policy = if keyword {
        let admits = test(ADMITS, &names);
        admitting.append(&mut names);
        Filter::Or(Box::new(policy), Box::new(admits))
    } else {
        policy
    };
    if !restricts {
        return policy;
    }
    let policy = Filter::And(Box::new(policy), Box::new(test(FUNCTION, &admitting)));
    if twice.is_empty() {
        return policy;
    }
    Filter::And(Box::new(policy), Box::new(test(BOTH, &twice)))
}

/// Whether `filter` holds the test of [`with_other_spellings`] or a [`GUARD`].
/// Only the reader of a whole row of its table knows them.
pub(super) fn needs_own_row(filter: &Filter) -> bool {
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            needs_own_row(left) || needs_own_row(right)
        }
        Filter::Not(inner) => needs_own_row(inner),
        Filter::CompareExpr { lhs, rhs, .. } if holds_guard(lhs) || holds_guard(rhs) => true,
        Filter::CompareExpr { lhs, .. } => test_of(lhs).is_some(),
        _ => false,
    }
}

/// The other names that statements give an entry named `key`: a part that is a
/// keyword is stored in capitals by some and in lower case by others.
pub(super) fn other_key_names(key: &str) -> Vec<String> {
    let mut names = vec![
        with_keywords(key, str::to_ascii_lowercase),
        with_keywords(key, str::to_ascii_uppercase),
    ];
    names.retain(|name| name != key);
    names
}

/// `name` with a change to those of its parts that are keywords.
fn with_keywords(name: &str, change: impl Fn(&str) -> String) -> String {
    let part = |part: &str| {
        if reddb_rql::lexer::is_keyword_or_special_token(part) {
            change(part)
        } else {
            part.to_string()
        }
    };
    name.split('.').map(part).collect::<Vec<_>>().join(".")
}

/// Prepare the names in a policy of `table`. The tenancy column is a keyword in
/// lower case, as the statements of a user name it. A test that refuses the
/// `key` of an entry refuses it under its other names too; a test that admits a
/// `key` stays exact.
pub(super) fn with_statement_names(
    db: &RedDB,
    table: &str,
    policy_name: &str,
    policy: &mut Filter,
) {
    use crate::catalog::CollectionModel;
    let contract = db.collection_contract_arc(table);
    if policy_name == "__tenant_iso" {
        let (Filter::Compare { field, .. }
        | Filter::CompareExpr {
            lhs: Expr::Column { field, .. },
            ..
        }) = policy
        else {
            return;
        };
        let FieldRef::TableColumn { column, .. } = field else {
            return;
        };
        let declared = contract.is_some_and(|contract| {
            let first = column.split('.').next();
            let mut declared = contract.declared_columns.iter();
            declared.any(|declared| Some(declared.name.as_str()) == first)
        });
        if !declared {
            *column = with_keywords(column, |part| {
                if part.bytes().any(|byte| byte.is_ascii_lowercase()) {
                    part.to_string()
                } else {
                    part.to_ascii_lowercase()
                }
            });
        }
    } else if contract.is_some_and(|contract| {
        matches!(
            contract.declared_model,
            CollectionModel::KV | CollectionModel::VAULT
        )
    }) {
        refuse_other_key_names(policy, false);
    }
}

fn refuse_other_key_names(filter: &mut Filter, negated: bool) {
    let is_key =
        |field: &FieldRef| matches!(field, FieldRef::TableColumn { column, .. } if column == "key");
    let refuses = if negated {
        CompareOp::Eq
    } else {
        CompareOp::Ne
    };
    let mut others = Vec::new();
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            refuse_other_key_names(left, negated);
            refuse_other_key_names(right, negated);
        }
        Filter::Not(inner) => refuse_other_key_names(inner, !negated),
        Filter::In { field, values } if negated && is_key(field) => {
            for value in values.iter() {
                if let Value::Text(key) = value {
                    others.extend(other_key_names(key).into_iter().map(Value::text));
                }
            }
            values.append(&mut others);
        }
        Filter::Compare {
            field,
            op,
            value: Value::Text(key),
        } if *op == refuses && is_key(field) => {
            others.extend(other_key_names(key).into_iter().map(Value::text));
        }
        Filter::CompareExpr {
            lhs: Expr::Column { field, .. },
            op,
            rhs:
                Expr::Literal {
                    value: Value::Text(key),
                    ..
                },
        } if *op == refuses && is_key(field) => {
            others.extend(other_key_names(key).into_iter().map(Value::text));
        }
        _ => {}
    }
    for other in others {
        let mut test = filter.clone();
        while let Filter::And(left, _) | Filter::Or(left, _) = test {
            test = *left;
        }
        match &mut test {
            Filter::Compare { value, .. }
            | Filter::CompareExpr {
                rhs: Expr::Literal { value, .. },
                ..
            } => *value = other,
            _ => return,
        }
        let first = Box::new(filter.clone());
        *filter = match negated {
            true => Filter::Or(first, Box::new(test)),
            false => Filter::And(first, Box::new(test)),
        };
    }
}

/// The columns of `filter` whose absence can make a condition true.
fn collect_admitting(filter: &Filter, table: &str, names: &mut BTreeSet<String>) {
    let is_constant = |expr: &Expr| {
        let mut columns = BTreeSet::new();
        collect_expr_columns(expr, table, None, &mut columns);
        columns.is_empty() && !super::where_subquery::contains_subquery(expr)
    };
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            collect_admitting(left, table, names);
            collect_admitting(right, table, names);
        }
        // Never true without a value.
        Filter::Compare { .. }
        | Filter::CompareFields { .. }
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. }
        | Filter::IsNotNull(_) => {}
        Filter::CompareExpr { lhs, rhs, .. }
            if (matches!(lhs, Expr::Column { .. }) && is_constant(rhs))
                || (matches!(rhs, Expr::Column { .. }) && is_constant(lhs)) => {}
        Filter::CompareExpr {
            lhs:
                Expr::InList {
                    target,
                    values,
                    negated: false,
                    ..
                },
            op: CompareOp::Eq,
            rhs:
                Expr::Literal {
                    value: Value::Boolean(true),
                    ..
                },
        } if matches!(**target, Expr::Column { .. }) && values.iter().all(is_constant) => {}
        Filter::CompareExpr { .. } | Filter::IsNull(_) | Filter::Not(_) => {
            collect_filter_columns(filter, table, None, names);
        }
    }
}

/// The policy and the column names that `expr` tests, and the result for a row
/// that has no column in another spelling.
fn test_of(expr: &Expr) -> Option<(&Expr, impl Iterator<Item = &str>, bool)> {
    let Expr::FunctionCall { name, args, .. } = expr else {
        return None;
    };
    let otherwise = name != ADMITS;
    let known = [FUNCTION, ADMITS, BOTH].contains(&name.as_str());
    let (policy, names) = args.split_first().filter(|_| known)?;
    let names = names.iter().filter_map(|name| match name {
        Expr::Literal {
            value: Value::Text(name),
            ..
        } => Some(name.as_ref()),
        _ => None,
    });
    Some((policy, names, otherwise))
}

/// Whether `expr` is a test of [`with_other_spellings`].
pub(super) fn is_test(expr: &Expr) -> bool {
    test_of(expr).is_some()
}

fn tests_both(expr: &Expr) -> bool {
    matches!(expr, Expr::FunctionCall { name, .. } if name == BOTH)
}

/// The result of the test in `filter` for a row that has every column under
/// its exact name, and no keyword a second time. `None` when the other
/// spellings matter.
pub(super) fn with_exact_names(filter: &Filter, has: impl Fn(&FieldRef) -> bool) -> Option<bool> {
    let Filter::CompareExpr { lhs, .. } = filter else {
        return None;
    };
    let (_, mut names, otherwise) = test_of(lhs)?;
    let has = |name: &str| has(&FieldRef::column("", name));
    let exact = match tests_both(lhs) {
        true => names.all(|name| {
            !other_key_names(name)
                .iter()
                .any(|other| has(other.as_str()))
        }),
        false => names.all(has),
    };
    exact.then_some(otherwise)
}

/// The result of the test in `expr` for a whole row; `None` for any other
/// expression. `evaluate` tests a policy on a row.
pub(super) fn evaluate(
    expr: &Expr,
    record: &UnifiedRecord,
    evaluate: impl Fn(&Filter, &UnifiedRecord) -> RedDBResult<bool>,
) -> RedDBResult<Option<bool>> {
    let Some((policy, names, otherwise)) = test_of(expr) else {
        return Ok(None);
    };
    if tests_both(expr) {
        let policy = expr_to_filter(policy);
        for name in names {
            for other in other_key_names(name) {
                let other = FieldRef::column("", &other);
                let value = field_resolution::resolve_runtime_field(record, &other, None, None);
                let Some(value) = value else {
                    continue;
                };
                let mut second = record.clone();
                second.set(name, value);
                if !evaluate(&policy, &second)? {
                    return Ok(Some(false));
                }
            }
        }
        return Ok(Some(true));
    }
    let mut renamed = None;
    for name in names {
        let path = field_resolution::parse_runtime_document_path(name);
        // The NULL of a field whose object the row lacks is no value of it.
        let absent = path.len() > 1
            && record.get(&path[0]).is_none()
            && matches!(record.get(name), Some(Value::Null));
        if !absent
            && field_resolution::resolve_runtime_field(
                record,
                &FieldRef::column("", name),
                None,
                None,
            )
            .is_some()
        {
            continue;
        }
        let Some((column, inside)) = path.split_first() else {
            continue;
        };
        let mut others = record
            .iter_fields()
            .filter(|(other, _)| other.eq_ignore_ascii_case(column) && ***other != **column)
            .collect::<Vec<_>>();
        others.dedup_by(|left, right| left.0 == right.0);
        match others[..] {
            [] => {}
            [(_, value)] => {
                let value =
                    field_resolution::resolve_runtime_document_path_from_value(value, inside);
                if let Some(value) = value {
                    renamed
                        .get_or_insert_with(|| record.clone())
                        .set(name, value);
                }
            }
            _ => return Ok(Some(false)),
        }
    }
    let Some(renamed) = renamed else {
        return Ok(Some(otherwise));
    };
    evaluate(&expr_to_filter(policy), &renamed).map(Some)
}

#[cfg(test)]
mod tests {
    use super::super::masking::tests::{as_user, setup_auth_runtime};
    use super::super::rls_injection::entity_passes_rls_action;
    use super::*;
    use crate::auth::Role;
    use reddb_rql::ast::PolicyAction;

    const POLICIES: [&str; 6] = [
        "NOT (level = 'shut')",
        "level IS NULL OR level = 'open'",
        "level NOT IN ('shut', 'gone')",
        "COALESCE(level, 'open') = 'open'",
        "NOT (LOWER(level) = 'shut')",
        "id > 0 AND NOT (level = 'shut')",
    ];
    /// Rows 1, 3 and 5 are admitted, whatever the name of their column.
    const ROWS: [&str; 7] = [
        r#"(id, note, level) VALUES (1, 'n', 'open')"#,
        r#"(id, note, level) VALUES (2, 'n', 'shut')"#,
        r#"(id, note, "LEVEL") VALUES (3, 'n', 'open')"#,
        r#"(id, note, "LEVEL") VALUES (4, 'n', 'shut')"#,
        r#"(id, note) VALUES (5, 'n')"#,
        r#"(id, note, "LEVEL", "Level") VALUES (6, 'n', 'open', 'shut')"#,
        r#"(id, note, level, "LEVEL") VALUES (7, 'n', 'open', 'shut')"#,
    ];

    fn table(runtime: &RedDBRuntime, name: &str, policy: &str) {
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        admin(&format!("CREATE TABLE {name} (id INT, note TEXT)"));
        for row in ROWS {
            // The first name in quotes is stored as it is written.
            let row = row.replace("level", "\"level\"");
            admin(&format!("INSERT INTO {name} {row}"));
        }
        admin(&format!("CREATE POLICY few ON {name} USING ({policy})"));
        admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
    }

    fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
        let result = as_user("writer", Role::Write, || runtime.execute_query(sql)).expect(sql);
        let mut ids: Vec<i64> = result
            .result
            .records
            .iter()
            .map(|record| match record.get("id") {
                Some(Value::Integer(id) | Value::BigInt(id)) => *id,
                Some(Value::UnsignedInteger(id)) => *id as i64,
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    #[test]
    fn a_policy_finds_a_column_in_another_spelling() {
        let (runtime, _auth) = setup_auth_runtime();
        as_user("admin", Role::Admin, || {
            runtime.execute_query("CREATE TABLE own (id INT)").unwrap();
            runtime
                .execute_query("INSERT INTO own (id) VALUES (1), (2), (3), (4), (5), (6), (7)")
                .unwrap();
        });
        let mut wrong = Vec::new();
        for (number, policy) in POLICIES.iter().enumerate() {
            let name = format!("t{number}");
            table(&runtime, &name, policy);
            for read in [
                "SELECT id FROM {t}",
                "SELECT * FROM {t}",
                "SELECT id FROM {t} WHERE note = 'n'",
                "SELECT id FROM {t} WHERE id > 0 ORDER BY id LIMIT 9",
                "SELECT id, COUNT(*) AS n FROM {t} GROUP BY id",
                "SELECT DISTINCT id FROM {t}",
                "SELECT q.id FROM {t} q WHERE q.note = 'n'",
                "WITH q AS (SELECT * FROM {t}) SELECT id FROM q",
                "SELECT own.id AS id FROM own JOIN {t} ON own.id = {t}.id",
                "SELECT {t}.id AS id FROM {t} JOIN own ON own.id = {t}.id",
                "SELECT own.id AS id FROM own LEFT JOIN {t} ON own.id = {t}.id WHERE {t}.note = 'n'",
                "SELECT id FROM own WHERE id IN (SELECT id FROM {t})",
                "SELECT id FROM own WHERE EXISTS (SELECT 1 FROM {t} WHERE {t}.id = own.id)",
            ] {
                let sql = read.replace("{t}", &name);
                let seen = ids(&runtime, &sql);
                // In a correlated subquery, NOT of a missing value is not true.
                let expected: &[i64] = match read.contains("EXISTS") && policy.contains("NOT") {
                    true => &[1, 3],
                    false => &[1, 3, 5],
                };
                if seen != expected {
                    wrong.push(format!("{policy}: {sql}: {seen:?}"));
                }
            }
            let db = runtime.db();
            let manager = db.store().get_collection(&name).expect("collection");
            as_user("writer", Role::Write, || {
                let admitted = manager
                    .query_all(|_| true)
                    .iter()
                    .filter(|row| {
                        entity_passes_rls_action(&runtime, &name, PolicyAction::Select, row)
                            .expect("policy")
                    })
                    .count();
                if admitted != 3 {
                    wrong.push(format!("{policy}: {admitted} rows one by one"));
                }
            });
            for (row, accepted) in ROWS
                .iter()
                .zip([true, false, true, false, true, false, false])
            {
                let sql = format!("INSERT INTO {name} {}", row.replace("level", "\"level\""))
                    .replace("VALUES (", "VALUES (1");
                let inserted =
                    as_user("writer", Role::Write, || runtime.execute_query(&sql)).is_ok();
                if inserted != accepted {
                    wrong.push(format!("{policy}: {sql}: accepted {inserted}"));
                }
            }
            for write in [
                "UPDATE {t} SET note = 'w' WHERE id < 10",
                "DELETE FROM {t} WHERE id < 10",
            ] {
                let sql = write.replace("{t}", &name);
                let changed = as_user("writer", Role::Write, || runtime.execute_query(&sql))
                    .expect(&sql)
                    .affected_rows;
                if changed != 3 {
                    wrong.push(format!("{policy}: {sql}: {changed} rows"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    #[test]
    fn a_policy_finds_a_document_field_in_another_spelling() {
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        for (name, policy, keys) in [
            ("flat", "NOT (level = 'shut')", ["level", "LEVEL", "Level"]),
            ("deep", "NOT (box.level = 'shut')", ["box", "BOX", "Box"]),
        ] {
            admin(&format!("CREATE DOCUMENT {name}"));
            for (id, level) in [(1, "open"), (2, "shut")] {
                for (step, key) in keys.iter().enumerate() {
                    let id = id + 10 * step;
                    let value = if name == "flat" {
                        format!(r#""{level}""#)
                    } else {
                        format!(r#"{{"level": "{level}"}}"#)
                    };
                    admin(&format!(
                        r#"INSERT INTO {name} DOCUMENT VALUES ({{"id": {id}, "{key}": {value}}})"#
                    ));
                }
            }
            admin(&format!(
                "CREATE POLICY few ON DOCUMENTS OF {name} USING ({policy})"
            ));
            admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
            assert_eq!(
                ids(&runtime, &format!("SELECT id FROM {name}")),
                [1, 11, 21],
                "{name}"
            );
            assert_eq!(
                ids(&runtime, &format!("SELECT id FROM {name} WHERE id > 1")),
                [11, 21],
                "{name}"
            );
        }
    }

    /// The object has another spelling, and the document has a field of the
    /// same name as the one inside it.
    #[test]
    fn a_policy_finds_an_object_in_another_spelling_beside_a_field() {
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        for (name, policy) in [
            ("negated", "NOT (box.state = 'shut')"),
            ("filled", "COALESCE(box.state, 'open') = 'open'"),
        ] {
            admin(&format!("CREATE DOCUMENT {name}"));
            for (id, state, inside) in [(1, "open", "shut"), (2, "shut", "open")] {
                admin(&format!(
                    r#"INSERT INTO {name} DOCUMENT VALUES ({{"id": {id}, "state": "{state}", "BOX": {{"state": "{inside}"}}}})"#
                ));
            }
            admin(&format!(
                "CREATE POLICY few ON DOCUMENTS OF {name} USING ({policy})"
            ));
            admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
            assert_eq!(
                ids(&runtime, &format!("SELECT id FROM {name}")),
                [2],
                "{policy}"
            );
        }
    }

    /// A stored point keeps its tags in another collection.
    #[test]
    fn a_condition_reads_the_tags_of_stored_points() {
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        let left = |name: &str| {
            let mut left: Vec<String> = as_user("admin", Role::Admin, || {
                runtime.execute_query(&format!("SELECT metric FROM {name}"))
            })
            .expect("read")
            .result
            .records
            .iter()
            .filter_map(|row| Some(row.get("metric")?.as_text()?.to_string()))
            .collect();
            left.sort();
            left.join(" ")
        };
        admin("CREATE TABLE own (id INT)");
        admin("INSERT INTO own (id) VALUES (1)");
        let mut wrong = Vec::new();
        for (number, (policy, delete, expected)) in [
            ("", "tags.org = 'a'", "b c"),
            ("", "NOT (tags.org = 'a')", "a"),
            ("", "tags.org IS NULL", "a b"),
            ("", "value = 1 AND tags.org IN ('a', 'b')", "c"),
            ("tags.org = 'a'", "value = 1", "b c"),
            ("NOT (tags.org = 'b')", "value = 1", "b"),
            ("tags.org IS NULL OR tags.org = 'a'", "value = 1", "b"),
            ("COALESCE(tags.org, 'a') = 'a'", "value = 1", "b"),
            (
                "NOT (tags.org = 'b')",
                "EXISTS (SELECT 1 FROM own WHERE own.id = 1)",
                "b",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("s{number}");
            admin(&format!("CREATE TIMESERIES {name} RETENTION 3650 d"));
            admin(&format!("ALTER TABLE {name} SET APPEND_ONLY = false"));
            for (metric, tags) in [
                ("a", r#"{"org": "a"}"#),
                ("b", r#"{"org": "b"}"#),
                ("c", r#"{"host": "h"}"#),
            ] {
                admin(&format!(
                    "INSERT INTO {name} (metric, value, tags) VALUES ('{metric}', 1, {tags})"
                ));
            }
            if !policy.is_empty() {
                admin(&format!("CREATE POLICY few ON {name} USING ({policy})"));
                admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
                let manager = runtime.db().store().get_collection(&name).expect("series");
                let shown = as_user("writer", Role::Write, || {
                    let rows = manager.query_all(|_| true);
                    let shown = rows.iter().filter(|row| {
                        entity_passes_rls_action(&runtime, &name, PolicyAction::Select, row)
                            .expect("policy")
                    });
                    shown.count()
                });
                if shown != 3 - expected.split(' ').count() {
                    wrong.push(format!("{policy}: {shown} rows one by one"));
                }
            }
            let sql = format!("DELETE FROM {name} WHERE {delete}");
            if let Err(error) = as_user("writer", Role::Write, || runtime.execute_query(&sql)) {
                wrong.push(format!("{policy}: {sql}: {error}"));
            }
            if !policy.is_empty() {
                admin(&format!("ALTER TABLE {name} DISABLE ROW LEVEL SECURITY"));
            }
            if left(&name) != expected {
                wrong.push(format!("{policy}: {sql}: left {}", left(&name)));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// Points and vectors are tested with their tags and their metadata, one by
    /// one and when they are new.
    #[test]
    fn a_policy_tests_what_is_stored_beside_the_row() {
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        let mut wrong = Vec::new();
        for (number, policy) in [
            "{c}.org = 'a'",
            "NOT ({c}.org = 'b')",
            "{c}.org NOT IN ('b')",
            "{c}.org IS NULL OR {c}.org = 'a'",
            "COALESCE({c}.org, 'a') = 'a'",
        ]
        .into_iter()
        .enumerate()
        {
            let (points, vectors) = (format!("p{number}"), format!("v{number}"));
            admin(&format!("CREATE TIMESERIES {points} RETENTION 3650 d"));
            admin(&format!("CREATE VECTOR {vectors} DIM 2 METRIC cosine"));
            let insert = |name: &str, org: &str| {
                match name.starts_with('p') {
                true => format!(
                    r#"INSERT INTO {name} (metric, value, tags) VALUES ('{org}', 1, {{"org": "{org}"}})"#
                ),
                false => format!(
                    "INSERT INTO {name} VECTOR (dense, content, metadata) VALUES ([0.1, 0.2], '{org}', {{org: '{org}'}})"
                ),
            }
            };
            for (name, column) in [(&points, "tags"), (&vectors, "metadata")] {
                admin(&insert(name, "a"));
                admin(&insert(name, "b"));
                let policy = policy.replace("{c}", column);
                admin(&format!("CREATE POLICY few ON {name} USING ({policy})"));
                admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
                let manager = runtime.db().store().get_collection(name).expect("rows");
                let answers = as_user("writer", Role::Write, || {
                    let rows = manager.query_all(|_| true);
                    let shown = rows.iter().filter(|row| {
                        entity_passes_rls_action(&runtime, name, PolicyAction::Select, row)
                            .expect("policy")
                    });
                    (
                        shown.count(),
                        runtime.execute_query(&insert(name, "a")).is_ok(),
                        runtime.execute_query(&insert(name, "b")).is_ok(),
                    )
                });
                if answers != (1, true, false) {
                    wrong.push(format!("{policy}: {answers:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// Nobody changes or deletes a foreign point or vector, or hands their own
    /// vector to someone else.
    #[test]
    fn a_policy_covers_every_change_of_points_and_vectors() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::application::{
            DeleteEntityInput, PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
        };
        use crate::json::Value as JsonValue;
        use crate::storage::EntityData;

        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        let json = |text: &str| crate::json::from_str::<JsonValue>(text).expect("json");
        let mut wrong = Vec::new();
        for (number, policy) in [
            "{c}.org = 'a'",
            "NOT ({c}.org = 'b')",
            "{c}.org NOT IN ('b')",
            "{c}.org IS NULL OR {c}.org = 'a'",
            "COALESCE({c}.org, 'a') = 'a'",
        ]
        .into_iter()
        .enumerate()
        {
            let (points, vectors) = (format!("p{number}"), format!("v{number}"));
            admin(&format!("CREATE TIMESERIES {points} RETENTION 3650 d"));
            admin(&format!("ALTER TABLE {points} SET APPEND_ONLY = false"));
            admin(&format!("CREATE VECTOR {vectors} DIM 2 METRIC cosine"));
            for org in ["a", "b"] {
                admin(&format!(
                    r#"INSERT INTO {points} (metric, value, tags) VALUES ('{org}', 1, {{"org": "{org}"}})"#
                ));
                admin(&format!(
                    "INSERT INTO {vectors} VECTOR (dense, content, metadata) VALUES ([0.1, 0.2], '{org}', {{org: '{org}'}})"
                ));
            }
            for (name, column) in [(&points, "tags"), (&vectors, "metadata")] {
                let policy = policy.replace("{c}", column);
                admin(&format!("CREATE POLICY few ON {name} USING ({policy})"));
                admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
            }
            // The name and the number of each row, in the order of the names.
            let rows = |name: &str| {
                let manager = runtime.db().store().get_collection(name).expect("rows");
                let mut rows: Vec<_> = manager
                    .query_all(|_| true)
                    .into_iter()
                    .map(|row| match &row.data {
                        EntityData::Vector(vector) => {
                            (vector.content.clone().expect("content"), row.id)
                        }
                        EntityData::TimeSeries(point) => (point.metric.to_string(), row.id),
                        other => panic!("{other:?}"),
                    })
                    .collect();
                rows.sort_by(|left, right| left.0.cmp(&right.0));
                rows
            };
            let names = |name: &str| -> Vec<String> {
                rows(name).into_iter().map(|(name, _)| name).collect()
            };
            let delete = |name: &str, id| {
                let input = DeleteEntityInput {
                    collection: name.to_string(),
                    id,
                };
                as_user("writer", Role::Write, || runtime.delete_entity(input))
                    .is_ok_and(|answer| answer.deleted)
            };
            let patch = |id, payload: &str, org: Option<&str>| {
                let operation = org.map(|org| PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec!["metadata".to_string(), "org".to_string()],
                    value: Some(JsonValue::String(org.to_string())),
                });
                let input = PatchEntityInput {
                    collection: vectors.clone(),
                    id,
                    payload: json(payload),
                    operations: operation.into_iter().collect(),
                };
                as_user("writer", Role::Write, || runtime.patch_entity(input)).is_ok()
            };
            let (own, foreign) = (rows(&vectors)[0].1, rows(&vectors)[1].1);
            let (own_point, foreign_point) = (rows(&points)[0].1, rows(&points)[1].1);
            let content = |text: &str| format!(r#"{{"fields": {{"content": "{text}"}}}}"#);
            let org = |org: &str| format!(r#"{{"metadata": {{"org": "{org}"}}}}"#);
            for (what, done, expected) in [
                (
                    "foreign content",
                    patch(foreign, &content("x"), None),
                    false,
                ),
                ("foreign metadata", patch(foreign, &org("a"), None), false),
                ("own given away", patch(own, &org("b"), None), false),
                ("own given away by path", patch(own, "{}", Some("b")), false),
                ("own content", patch(own, &content("a2"), None), true),
                ("own metadata", patch(own, &org("a"), None), true),
                ("foreign vector deleted", delete(&vectors, foreign), false),
                (
                    "foreign point deleted",
                    delete(&points, foreign_point),
                    false,
                ),
            ] {
                if done != expected {
                    wrong.push(format!("{policy}: {what}: {done}"));
                }
            }
            // `DELETE` can't read the metadata, so it must not guess.
            for condition in ["", " WHERE content = 'b'"] {
                let sql = format!("DELETE FROM {vectors}{condition}");
                match as_user("writer", Role::Write, || runtime.execute_query(&sql)) {
                    Err(error) if error.to_string().contains("metadata") => {}
                    Err(error) => wrong.push(format!("{policy}: {sql}: {error}")),
                    Ok(answer) => {
                        wrong.push(format!("{policy}: {sql}: {} rows", answer.affected_rows))
                    }
                }
            }
            let left = (names(&vectors), names(&points));
            if left.0 != ["a2", "b"] || left.1 != ["a", "b"] {
                wrong.push(format!("{policy}: left {left:?}"));
            }
            if !delete(&vectors, own) || !delete(&points, own_point) {
                wrong.push(format!("{policy}: own rows stay"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// Groups, counts and extremes of vectors come only from admitted vectors.
    #[test]
    fn an_aggregate_tests_the_metadata_of_vectors() {
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        let mut wrong = Vec::new();
        for (number, policy) in [
            "metadata.org = 'a'",
            "NOT (metadata.org = 'b')",
            "metadata.org NOT IN ('b')",
            "metadata.org IS NULL OR metadata.org = 'a'",
            "COALESCE(metadata.org, 'a') = 'a'",
            "NOT (metadata.org = 'b') OR metadata.org = 'a'",
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("v{number}");
            admin(&format!("CREATE VECTOR {name} DIM 2 METRIC cosine"));
            for (content, org) in [("m1", "a"), ("m2", "a"), ("a0", "b"), ("z9", "b")] {
                admin(&format!(
                    "INSERT INTO {name} VECTOR (dense, content, metadata) VALUES ([0.1, 0.2], '{content}', {{org: '{org}'}})"
                ));
            }
            admin(&format!("CREATE POLICY few ON {name} USING ({policy})"));
            admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
            for (sql, expected) in [
                ("SELECT content AS n FROM v", vec!["m1", "m2"]),
                (
                    "SELECT content AS n FROM v WHERE content > 'm1'",
                    vec!["m2"],
                ),
                (
                    "SELECT content AS n FROM v WHERE metadata.org = 'a'",
                    vec!["m1", "m2"],
                ),
                ("SELECT content AS n FROM v WHERE metadata IS NULL", vec![]),
                ("SELECT DISTINCT content AS n FROM v", vec!["m1", "m2"]),
                ("SELECT COUNT(*) AS n FROM v", vec!["2"]),
                ("SELECT COUNT(content) AS n FROM v", vec!["2"]),
                ("SELECT COUNT(DISTINCT content) AS n FROM v", vec!["2"]),
                (
                    "SELECT COUNT(*) AS n FROM v WHERE content = 'z9'",
                    vec!["0"],
                ),
                ("SELECT MIN(content) AS n FROM v", vec!["m1"]),
                ("SELECT MAX(content) AS n FROM v", vec!["m2"]),
                (
                    "SELECT content AS n FROM v GROUP BY content",
                    vec!["m1", "m2"],
                ),
                (
                    "SELECT content AS n FROM v GROUP BY content HAVING COUNT(*) > 0",
                    vec!["m1", "m2"],
                ),
                (
                    "SELECT q.n AS n FROM (SELECT MAX(content) AS n FROM v) AS q",
                    vec!["m2"],
                ),
                (
                    "WITH q AS (SELECT COUNT(*) AS n FROM v) SELECT n FROM q",
                    vec!["2"],
                ),
            ] {
                let sql = sql.replace("FROM v", &format!("FROM {name}"));
                let answer = as_user("writer", Role::Write, || runtime.execute_query(&sql));
                let shown = answer.map(|answer| {
                    let mut shown: Vec<String> = answer
                        .result
                        .records
                        .iter()
                        .map(|record| match record.get("n") {
                            Some(value) => value
                                .as_text()
                                .map_or_else(|| value.display_string(), str::to_string),
                            None => "nothing".to_string(),
                        })
                        .collect();
                    shown.sort_unstable();
                    shown
                });
                if !matches!(&shown, Ok(shown) if *shown == expected) {
                    wrong.push(format!("{policy}, {sql}: {shown:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// A rule finds a keyword column in both cases, whichever of them the rule
    /// and the row have. The exact name decides about a row with both when the
    /// rule needs a value.
    #[test]
    fn a_keyword_column_belongs_to_the_rule_in_both_cases() {
        let mut wrong = Vec::new();
        for (rule, expected) in [
            (r#"ALTER TABLE t ENABLE TENANCY ON ("level")"#, [1, 3, 5]),
            (r#"ALTER TABLE t ENABLE TENANCY ON ("LEVEL")"#, [1, 3, 5]),
            (
                "CREATE POLICY few ON t USING (level = CURRENT_TENANT())",
                [1, 3, 5],
            ),
            (
                "CREATE POLICY few ON t USING (id > 0 AND level IN (CURRENT_TENANT()))",
                [1, 3, 5],
            ),
        ] {
            let (runtime, _auth) = setup_auth_runtime();
            let admin = |sql: &str| {
                as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
            };
            admin("CREATE TABLE t (id INT, note TEXT)");
            let row = |id: i64, columns: &str, values: &str| {
                format!("INSERT INTO t (id, {columns}) VALUES ({id}, {values})")
            };
            admin(&row(1, r#""level""#, "'a'"));
            admin(&row(2, r#""level""#, "'b'"));
            admin(&row(3, r#""LEVEL""#, "'a'"));
            admin(&row(4, r#""LEVEL""#, "'b'"));
            admin(&row(5, r#""level", "LEVEL""#, "'a', 'b'"));
            admin(&row(6, r#""level", "LEVEL""#, "'b', 'a'"));
            admin(rule);
            if rule.starts_with("CREATE POLICY") {
                admin("ALTER TABLE t ENABLE ROW LEVEL SECURITY");
            }
            let member = |sql: &str| {
                crate::runtime::impl_core::set_current_tenant("a".to_string());
                let result = as_user("writer", Role::Write, || runtime.execute_query(sql));
                crate::runtime::impl_core::clear_current_tenant();
                result
            };
            let seen = |sql: &str| {
                let mut ids: Vec<i64> = member(sql)
                    .expect(sql)
                    .result
                    .records
                    .iter()
                    .filter_map(|row| row.get("id").and_then(Value::as_integer))
                    .collect();
                ids.sort_unstable();
                ids
            };
            for sql in [
                "SELECT id FROM t",
                "SELECT * FROM t WHERE id < 10",
                "SELECT q.id AS id FROM t q JOIN t r ON q.id = r.id",
            ] {
                if seen(sql) != expected {
                    wrong.push(format!("{rule}: {sql}: {:?}", seen(sql)));
                }
            }
            for (columns, value, accepted) in [
                (r#""level""#, "'a'", true),
                (r#""LEVEL""#, "'a'", true),
                (r#""level""#, "'b'", false),
                (r#""LEVEL""#, "'b'", false),
            ] {
                let sql = row(20, columns, value);
                if member(&sql).is_ok() != accepted {
                    wrong.push(format!("{rule}: {sql}: not {accepted}"));
                }
            }
            // The change would hand the row to another tenant.
            for id in [1, 3] {
                let sql = format!(r#"UPDATE t SET "level" = 'b' WHERE id = {id}"#);
                if member(&sql).is_ok_and(|result| result.affected_rows > 0) {
                    wrong.push(format!("{rule}: {sql}: accepted"));
                }
            }
            let sql = "DELETE FROM t WHERE id < 10";
            let deleted = member(sql).expect(sql).affected_rows;
            if deleted != 3 {
                wrong.push(format!("{rule}: {sql}: {deleted} rows"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// `INSERT` without quotes can store the declared column `level` as `LEVEL`,
    /// next to an empty value or the `DEFAULT` under the exact name.
    #[test]
    fn a_policy_finds_a_declared_keyword_column_in_capitals() {
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        let mut wrong = Vec::new();
        for (number, policy) in POLICIES.iter().enumerate() {
            for (step, declared_first) in [true, false].into_iter().enumerate() {
                let name = format!("d{number}{step}");
                let declare = format!(r#"ALTER TABLE {name} ADD COLUMN "level" TEXT"#);
                if declared_first {
                    admin(&format!(r#"CREATE TABLE {name} (id INT, "level" TEXT)"#));
                } else {
                    admin(&format!("CREATE TABLE {name} (id INT)"));
                }
                for row in [
                    r#"(id, "level") VALUES (1, 'open')"#,
                    r#"(id, "level") VALUES (2, 'shut')"#,
                    r#"(id, "LEVEL") VALUES (3, 'open')"#,
                    r#"(id, "LEVEL") VALUES (4, 'shut')"#,
                    "(id) VALUES (5)",
                    r#"(id, "level", "LEVEL") VALUES (6, NULL, 'shut')"#,
                    r#"(id, "level", "LEVEL") VALUES (7, 'open', 'shut')"#,
                    r#"(id, "level", "LEVEL") VALUES (8, 'open', 'open')"#,
                ] {
                    admin(&format!("INSERT INTO {name} {row}"));
                }
                if !declared_first {
                    admin(&declare);
                }
                admin(&format!("CREATE POLICY few ON {name} USING ({policy})"));
                admin(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
                for sql in [
                    format!("SELECT id FROM {name}"),
                    format!("SELECT * FROM {name} WHERE id < 10"),
                ] {
                    let seen = ids(&runtime, &sql);
                    if seen != [1, 3, 5, 8] {
                        wrong.push(format!("{policy}: {sql}: {seen:?}"));
                    }
                }
                for (value, accepted) in [("open", true), ("shut", false)] {
                    let sql = format!(r#"INSERT INTO {name} (id, "LEVEL") VALUES (20, '{value}')"#);
                    let inserted = as_user("writer", Role::Write, || runtime.execute_query(&sql));
                    if inserted.is_ok() != accepted {
                        wrong.push(format!("{policy}: {sql}: not {accepted}"));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// A denial covers an entry under both names of a keyword. A permission
    /// stays exact, and an ordinary name has only one spelling.
    #[test]
    fn a_denied_key_is_denied_in_both_cases() {
        let mut wrong = Vec::new();
        for (policy, expected) in [
            ("key <> 'level'", "Salary pub salary"),
            ("key <> 'LEVEL'", "Salary pub salary"),
            ("NOT (key = 'level')", "Salary pub salary"),
            ("key NOT IN ('level', 'pub')", "Salary salary"),
            ("key <> 'salary'", "LEVEL Salary level pub"),
            ("key = 'LEVEL'", "LEVEL"),
            ("key = 'level' OR key = 'pub'", "level pub"),
            ("NOT (key <> 'LEVEL')", "LEVEL"),
        ] {
            let (runtime, _auth) = setup_auth_runtime();
            let admin = |sql: &str| {
                as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
            };
            admin("CREATE KV c");
            for key in ["level", "LEVEL", "pub", "salary", "Salary"] {
                admin(&format!("KV PUT c.'{key}' = 'v'"));
            }
            admin(&format!("CREATE POLICY few ON c USING ({policy})"));
            admin("ALTER TABLE c ENABLE ROW LEVEL SECURITY");
            let result = as_user("writer", Role::Write, || runtime.execute_query("KV LIST c"))
                .expect("KV LIST c");
            let mut keys: Vec<String> = result
                .result
                .records
                .iter()
                .filter_map(|row| Some(row.get("key")?.as_text()?.to_string()))
                .collect();
            keys.sort();
            if keys.join(" ") != expected {
                wrong.push(format!("{policy}: {keys:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    #[test]
    fn a_denied_vault_entry_is_denied_in_both_cases() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;
        let mut wrong = Vec::new();
        for (effect, named, allowed) in [
            ("deny", "level", vec!["salary", "SALARY"]),
            ("deny", "LEVEL", vec!["salary", "SALARY"]),
            ("deny", "salary", vec!["level", "LEVEL", "SALARY"]),
            ("allow", "level", vec!["level"]),
            ("allow", "LEVEL", vec!["LEVEL"]),
        ] {
            let (runtime, auth) = setup_auth_runtime();
            auth.set_enforcement_mode(
                crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
            );
            let rule = |effect: &str, resource: &str| {
                format!(
                    r#"{{"effect":"{effect}","actions":["vault:reveal"],"resources":["{resource}"]}}"#
                )
            };
            let mut rules = vec![rule(effect, &format!("vault:s.{named}"))];
            if effect == "deny" {
                rules.push(rule("allow", "vault:s.*"));
            }
            let policy = format!(
                r#"{{"id":"few","version":1,"statements":[{}]}}"#,
                rules.join(",")
            );
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("stored");
            auth.attach_policy(PrincipalRef::User(UserId::platform("writer")), "few")
                .expect("attached");
            let seen: Vec<&str> = as_user("writer", Role::Write, || {
                ["level", "LEVEL", "salary", "SALARY"]
                    .into_iter()
                    .filter(|key| {
                        let checked = runtime.check_vault_capability("vault:reveal", "s", key);
                        checked.is_ok()
                    })
                    .collect()
            });
            if seen != allowed {
                wrong.push(format!("{effect} {named}: {seen:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// A policy on ordinary declared columns, or one that needs a value, stays as
    /// it is.
    #[test]
    fn other_policies_do_not_change() {
        let (runtime, _auth) = setup_auth_runtime();
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query(r#"CREATE TABLE t (id INT, salary TEXT, "level" TEXT)"#)
                .unwrap();
        });
        let filter = |sql: &str| reddb_rql::Parser::new(sql).unwrap().parse_filter().unwrap();
        for (policy, changes) in [
            ("NOT (salary = 'shut')", false),
            ("level = 'open' AND level <> 'shut'", false),
            ("NOT (level = 'shut')", true),
            ("org = 'open' AND org <> 'shut'", false),
            ("org = CURRENT_TENANT()", false),
            ("org IN (CURRENT_TENANT())", false),
            ("org NOT IN (CURRENT_TENANT())", true),
            ("org IS NOT NULL OR org LIKE 'a%'", false),
            ("org IS NULL", true),
            ("NOT (org = 'shut')", true),
            ("COALESCE(org, 'a') = 'a'", true),
            ("path = 'open'", true),
            ("path = CURRENT_TENANT()", true),
        ] {
            let changed = with_other_spellings(&runtime.db(), "t", filter(policy));
            assert_eq!(needs_own_row(&changed), changes, "{policy}");
            assert_eq!(changed != filter(policy), changes, "{policy}");
        }
    }
}
