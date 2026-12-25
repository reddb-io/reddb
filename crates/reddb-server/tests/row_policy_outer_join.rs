//! Row policies in outer joins. A row that a policy hides must look exactly
//! like a row that does not exist: the other side stays, with `NULL` columns.
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

type Row = (Option<i64>, Option<i64>);

fn root(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn as_clerk(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
            clear_current_tenant();
        }
    }
    set_current_auth_identity("clerk".to_string(), Role::Write);
    let _reset = Reset;
    root(runtime, sql)
}

/// The columns `a` and `b` of every row, sorted.
fn pairs(result: RuntimeQueryResult) -> Vec<Row> {
    let number = |value: Option<&Value>| match value {
        None | Some(Value::Null) => None,
        Some(Value::Integer(value) | Value::BigInt(value)) => Some(*value),
        Some(Value::UnsignedInteger(value)) => Some(*value as i64),
        other => panic!("expected a number, found {other:?}"),
    };
    let mut rows: Vec<Row> = result
        .result
        .records
        .iter()
        .map(|row| (number(row.get("a")), number(row.get("b"))))
        .collect();
    rows.sort_unstable();
    rows
}

/// `l` holds 1 to 4, `r` holds 2 to 5 and `x` holds 2 and 3. The rows that a
/// policy of `hidden` names are missing altogether when `delete` is set.
fn database(index: bool, hidden: &[(&str, &str)], delete: bool) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for (table, ids) in [("l", 1..=4), ("r", 2..=5), ("x", 2..=3)] {
        root(
            &runtime,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, n INT)"),
        );
        let rows: Vec<_> = ids.map(|id| format!("({id}, {id})")).collect();
        root(
            &runtime,
            &format!("INSERT INTO {table} (id, n) VALUES {}", rows.join(", ")),
        );
        if index {
            root(
                &runtime,
                &format!("CREATE INDEX {table}_n ON {table} (n) USING HASH"),
            );
        }
    }
    for (table, shown) in hidden {
        if delete {
            root(
                &runtime,
                &format!("DELETE FROM {table} WHERE NOT ({shown})"),
            );
        } else {
            root(
                &runtime,
                &format!("CREATE POLICY p_{table} ON {table} USING ({shown})"),
            );
            root(
                &runtime,
                &format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            );
        }
    }
    runtime
}

#[test]
fn the_row_without_a_visible_partner_stays() {
    for index in [false, true] {
        let runtime = database(index, &[("r", "n = 3")], false);
        for (join, expected) in [
            (
                "l LEFT JOIN r ON l.n = r.n",
                vec![
                    (Some(1), None),
                    (Some(2), None),
                    (Some(3), Some(3)),
                    (Some(4), None),
                ],
            ),
            ("l RIGHT JOIN r ON l.n = r.n", vec![(Some(3), Some(3))]),
            (
                "l FULL OUTER JOIN r ON l.n = r.n",
                vec![
                    (Some(1), None),
                    (Some(2), None),
                    (Some(3), Some(3)),
                    (Some(4), None),
                ],
            ),
            ("l JOIN r ON l.n = r.n", vec![(Some(3), Some(3))]),
        ] {
            let sql = format!("SELECT l.id AS a, r.id AS b FROM {join}");
            assert_eq!(pairs(as_clerk(&runtime, &sql)), expected, "{sql} {index}");
        }
    }
}

#[test]
fn a_hidden_row_is_the_same_as_a_missing_row() {
    let policies: &[&[(&str, &str)]] = &[
        &[("r", "n <> 3")],
        &[("l", "n <> 3")],
        &[("l", "n < 4"), ("r", "n > 2")],
        &[("l", "n = 1"), ("r", "n = 5")],
        &[("r", "n IN (2, 5)"), ("x", "n = 3")],
        &[("l", "n > 0"), ("r", "n > 100")],
        &[("l", "n > 100"), ("r", "n > 0")],
    ];
    let mut queries = Vec::new();
    for kind in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"] {
        for tail in [
            "",
            " WHERE r.id IS NULL",
            " WHERE l.id > 1",
            " WHERE r.id > 2",
        ] {
            queries.push(format!(
                "SELECT l.id AS a, r.id AS b FROM l {kind} r ON l.n = r.n{tail}"
            ));
        }
        queries.push(format!(
            "SELECT COUNT(*) AS a, COUNT(r.id) AS b FROM l {kind} r ON l.n = r.n"
        ));
        for second in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"] {
            queries.push(format!(
                "SELECT l.id AS a, x.id AS b FROM l {kind} r ON l.n = r.n \
                 {second} x ON l.n = x.n"
            ));
        }
    }
    for index in [false, true] {
        for hidden in policies {
            let protected = database(index, hidden, false);
            let deleted = database(index, hidden, true);
            for sql in &queries {
                assert_eq!(
                    pairs(as_clerk(&protected, sql)),
                    pairs(root(&deleted, sql)),
                    "{sql} with {hidden:?}, index {index}"
                );
            }
        }
    }
}

#[test]
fn a_table_without_a_policy_for_the_caller_is_an_empty_side() {
    for index in [false, true] {
        let runtime = database(index, &[], false);
        root(&runtime, "ALTER TABLE r ENABLE ROW LEVEL SECURITY");
        let left_only: Vec<Row> = (1..=4).map(|id| (Some(id), None)).collect();
        for (join, expected) in [
            ("l LEFT JOIN r ON l.n = r.n", left_only.clone()),
            ("l FULL OUTER JOIN r ON l.n = r.n", left_only.clone()),
            ("l RIGHT JOIN r ON l.n = r.n", vec![]),
            ("l JOIN r ON l.n = r.n", vec![]),
        ] {
            let sql = format!("SELECT l.id AS a, r.id AS b FROM {join}");
            assert_eq!(pairs(as_clerk(&runtime, &sql)), expected, "{sql} {index}");
        }
    }
}

/// The four joins of `l` with `r`, when the caller sees only row 3 of `r`.
fn assert_only_row_3(runtime: &RedDBRuntime, read: impl Fn(&str) -> RuntimeQueryResult) {
    let left = vec![
        (Some(1), None),
        (Some(2), None),
        (Some(3), Some(3)),
        (Some(4), None),
    ];
    let both = vec![(Some(3), Some(3))];
    for index in [false, true] {
        if index {
            root(runtime, "CREATE INDEX r_n ON r (n) USING HASH");
        }
        for (kind, expected) in [
            ("JOIN", &both),
            ("LEFT JOIN", &left),
            ("RIGHT JOIN", &both),
            ("FULL OUTER JOIN", &left),
        ] {
            let sql = format!("SELECT l.id AS a, r.id AS b FROM l {kind} r ON l.n = r.n");
            assert_eq!(&pairs(read(&sql)), expected, "{sql}, index {index}");
        }
    }
}

fn with_left(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(&runtime, "CREATE TABLE l (id INT PRIMARY KEY, n INT)");
    root(
        &runtime,
        "INSERT INTO l (id, n) VALUES (1, 1), (2, 2), (3, 3), (4, 4)",
    );
    for sql in statements {
        root(&runtime, sql);
    }
    runtime
}

#[test]
fn a_policy_with_a_subquery_hides_rows_of_the_optional_side() {
    let runtime = with_left(&[
        "CREATE TABLE r (id INT PRIMARY KEY, n INT)",
        "INSERT INTO r (id, n) VALUES (2, 2), (3, 3), (4, 4)",
        "CREATE TABLE block (b INT)",
        "INSERT INTO block (b) VALUES (2), (4)",
        "CREATE POLICY p ON r USING (n NOT IN (SELECT b FROM block))",
        "ALTER TABLE r ENABLE ROW LEVEL SECURITY",
    ]);
    assert_only_row_3(&runtime, |sql| as_clerk(&runtime, sql));
}

#[test]
fn rows_of_another_tenant_are_missing_rows() {
    let runtime = with_left(&[
        "CREATE TABLE r (id INT PRIMARY KEY, n INT, org TEXT) TENANT BY (org)",
        "INSERT INTO r (id, n, org) VALUES (2, 2, 'globex'), (3, 3, 'acme'), (4, 4, 'globex')",
    ]);
    assert_only_row_3(&runtime, |sql| {
        set_current_tenant("acme".to_string());
        as_clerk(&runtime, sql)
    });
}

#[test]
fn a_masked_column_of_the_optional_side_stays_masked() {
    let runtime = with_left(&[
        "CREATE TABLE r (id INT PRIMARY KEY, n INT, pin TEXT MASKED WITH DEFAULT)",
        "INSERT INTO r (id, n, pin) VALUES (2, 2, 'S3ONE'), (3, 3, 'S3TWO'), (4, 4, 'S3SIX')",
        "CREATE POLICY p ON r USING (n = 3)",
        "ALTER TABLE r ENABLE ROW LEVEL SECURITY",
    ]);
    assert_only_row_3(&runtime, |sql| as_clerk(&runtime, sql));
    for kind in ["LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"] {
        for columns in ["l.id, r.pin", "*"] {
            let sql = format!("SELECT {columns} FROM l {kind} r ON l.n = r.n");
            let rows = format!("{:?}", as_clerk(&runtime, &sql).result.records);
            assert!(!rows.contains("S3"), "{sql}: {rows}");
        }
        // A right guess must look like a wrong one.
        let guess = |pin: &str| {
            pairs(as_clerk(
                &runtime,
                &format!(
                    "SELECT l.id AS a, r.id AS b FROM l {kind} r ON l.n = r.n WHERE r.pin = '{pin}'"
                ),
            ))
        };
        assert_eq!(guess("S3TWO"), guess("S3NONE"), "{kind}");
    }
}
