//! A user who may not read a column must not be able to test, sort, join or
//! copy it either, at any depth of a statement.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::{document_body_codec::decode_container_to_json, Value};
use std::sync::Arc;

/// `clerk` reads and writes every table, but may not read `frozen.reason`,
/// `pay.salary` and three fields of `docs`. `writer` may not read anything,
/// and `guest` may not read `words`.
fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE stock (id INT PRIMARY KEY, amount INT)",
        "INSERT INTO stock (id, amount) VALUES (1, 10), (2, 10)",
        "CREATE TABLE frozen (s_id INT, reason TEXT)",
        "INSERT INTO frozen (s_id, reason) VALUES (1, 'audit'), (2, 'other')",
        "CREATE TABLE third (id INT, note TEXT)",
        "INSERT INTO third (id, note) VALUES (1, 'n'), (2, 'm')",
        "CREATE TABLE words (w TEXT)",
        "INSERT INTO words (w) VALUES ('audit')",
        "CREATE TABLE pay (id INT PRIMARY KEY, note TEXT, salary TEXT)",
        "INSERT INTO pay (id, note, salary) VALUES (1, 'a', '9000'), (2, 'b', '100')",
        "CREATE VIEW audited AS SELECT s_id FROM frozen WHERE reason = 'audit'",
        "CREATE VIEW one_row AS SELECT s_id FROM frozen WHERE s_id = 1",
        "CREATE DOCUMENT docs",
        // The denied fields are in the second document only.
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":1,"word":"a"})"#,
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":2,"word":"b","salary":"9000",
           "payload":{"secret":"s3","ok":1},"open":{"a":"5","b":"6"}})"#,
        "CREATE VIEW all_docs AS SELECT * FROM docs",
        "CREATE DOCUMENT clean",
        r#"INSERT INTO clean DOCUMENT VALUES ({"n":1,"word":"a"})"#,
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, denied) in [
        (
            "clerk",
            r#""column:frozen.reason","column:pay.salary","column:docs.salary",
               "column:docs.payload","column:docs.body.open.a""#,
        ),
        ("writer", r#""*""#),
        ("guest", r#""table:words""#),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["select","insert","update","delete"],
                  "resources":["database:*","table:*","collection:*"]}},
                {{"effect":"deny","actions":["select"],"resources":[{denied}]}}]}}"#
        );
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
    runtime
}

/// The number of rows that the clerk gets or changes, or the error.
fn clerk(runtime: &RedDBRuntime, sql: &str) -> Result<usize, String> {
    run(runtime, "clerk", sql)
}

fn run(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<usize, String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity(user.to_string(), Role::Write);
    runtime
        .execute_query(sql)
        .map(|result| result.result.records.len() + result.affected_rows as usize)
        .map_err(|error| error.to_string())
}

/// Whether `error` is the refusal of a denied column. It names the column if
/// the statement does, and otherwise says only that there is one.
fn is_refusal(sql: &str, error: &str) -> bool {
    let Some((_, denied)) = error.split_once("permission denied: a policy denies you ") else {
        return false;
    };
    let named = match denied.strip_prefix("column `") {
        Some(rest) => {
            let column = rest.split('`').next().unwrap_or_default();
            // `audited` is a view, and the name is in its definition.
            sql.to_lowercase().contains(&column.to_lowercase()) || sql.contains("audited")
        }
        None => denied.starts_with("a column of") && (sql.contains('*') || sql.contains("body")),
    };
    let mut tables = ["frozen", "pay", "docs"].iter();
    named && tables.any(|table| denied.contains(&format!(" of `{table}`")))
}

fn assert_refused(runtime: &RedDBRuntime, statements: &[&str]) {
    let kept: Vec<_> = statements
        .iter()
        .filter_map(|sql| match clerk(runtime, sql) {
            Err(error) if is_refusal(sql, &error) => None,
            other => Some(format!("{sql}\n    {other:?}")),
        })
        .collect();
    assert!(kept.is_empty(), "not refused:\n{}", kept.join("\n"));
}

fn assert_rows(runtime: &RedDBRuntime, statements: &[(&str, usize)]) {
    let wrong: Vec<_> = statements
        .iter()
        .filter_map(|(sql, rows)| match clerk(runtime, sql) {
            Ok(seen) if seen == *rows => None,
            other => Some(format!("{sql}\n    {other:?}, expected {rows}")),
        })
        .collect();
    assert!(wrong.is_empty(), "wrong result:\n{}", wrong.join("\n"));
}

#[test]
fn a_subquery_cannot_use_a_denied_column() {
    let runtime = runtime();
    assert_refused(
        &runtime,
        &[
            "SELECT s_id FROM frozen WHERE reason = 'audit'",
            "SELECT id FROM stock WHERE id IN (SELECT s_id FROM frozen WHERE reason = 'audit')",
            "SELECT id, (SELECT s_id FROM frozen WHERE reason = 'audit') AS x FROM stock",
            "SELECT * FROM (SELECT s_id FROM frozen WHERE reason = 'audit') d",
            "SELECT * FROM (SELECT f.s_id FROM frozen f WHERE f.reason = 'audit') d",
            "SELECT * FROM (SELECT s_id FROM frozen WHERE UPPER(reason) = 'AUDIT') d",
            "WITH d AS (SELECT s_id FROM frozen WHERE reason = 'audit') SELECT * FROM d",
            "SELECT id FROM stock WHERE id IN (SELECT s_id FROM frozen ORDER BY reason LIMIT 1)",
            "SELECT id FROM stock WHERE id IN (SELECT MAX(s_id) FROM frozen GROUP BY reason)",
            "SELECT id FROM stock WHERE id IN \
             (SELECT s_id FROM frozen GROUP BY s_id HAVING MAX(reason) = 'audit')",
            "SELECT id FROM stock WHERE id IN \
             (SELECT CASE WHEN reason = 'audit' THEN s_id ELSE 0 END FROM frozen)",
            "SELECT s_id FROM audited",
        ],
    );
    assert_rows(
        &runtime,
        &[
            (
                "SELECT id FROM stock WHERE id IN (SELECT s_id FROM frozen WHERE s_id = 1)",
                1,
            ),
            (
                "SELECT * FROM (SELECT s_id FROM frozen ORDER BY s_id) d WHERE s_id = 1",
                1,
            ),
            ("SELECT s_id FROM one_row", 1),
        ],
    );
}

#[test]
fn a_window_cannot_use_a_denied_column() {
    let runtime = runtime();
    assert_refused(
        &runtime,
        &[
            "SELECT s_id, ROW_NUMBER() OVER (ORDER BY reason) AS n FROM frozen",
            "SELECT * FROM (SELECT s_id, ROW_NUMBER() OVER (ORDER BY reason) AS n FROM frozen) d",
            "SELECT * FROM (SELECT s_id, COUNT(*) OVER (PARTITION BY reason) AS n FROM frozen) d",
        ],
    );
    assert_rows(
        &runtime,
        &[(
            "SELECT s_id, ROW_NUMBER() OVER (ORDER BY s_id) AS n FROM frozen",
            2,
        )],
    );
}

#[test]
fn a_subquery_in_any_clause_needs_the_right_to_what_it_reads() {
    let runtime = runtime();
    let mut kept = Vec::new();
    for (user, secret) in [
        ("guest", "s.id = (SELECT COUNT(*) FROM words)"),
        (
            "clerk",
            "s.id = (SELECT MAX(s_id) FROM frozen WHERE reason = 'audit')",
        ),
        (
            "clerk",
            "s.id IN (SELECT p.id FROM pay p JOIN third w ON p.id = w.id WHERE p.salary = '9000')",
        ),
    ] {
        for from in ["stock s", "stock s JOIN third t ON s.id = t.id"] {
            for select in [
                format!("SELECT ({secret}) AS x FROM {from}"),
                format!("SELECT s.id FROM {from} WHERE {secret}"),
                format!("SELECT s.id FROM {from} WHERE NOT ({secret})"),
                format!("SELECT s.id FROM {from} ORDER BY {secret}"),
                format!("SELECT COUNT(*) OVER (PARTITION BY {secret}) AS r FROM {from}"),
                format!("SELECT ROW_NUMBER() OVER (ORDER BY {secret}) AS r FROM {from}"),
            ] {
                match run(&runtime, user, &select) {
                    Err(error) if error.contains("permission denied") => {}
                    other => kept.push(format!("{user}: {select}\n    {other:?}")),
                }
            }
        }
    }
    assert!(kept.is_empty(), "not refused:\n{}", kept.join("\n"));
    for user in ["guest", "clerk"] {
        let sql = "SELECT s.id FROM stock s JOIN third t ON s.id = t.id WHERE s.id IN (SELECT id FROM third)";
        assert_eq!(run(&runtime, user, sql), Ok(2), "{user}: {sql}");
        // Not for a missing right: a join has no window functions yet (B-885).
        let sql =
            "SELECT ROW_NUMBER() OVER (ORDER BY s.id) AS r FROM stock s JOIN third t ON s.id = t.id";
        let error = run(&runtime, user, sql).expect_err(sql);
        assert!(
            error.contains("a window function in the select list"),
            "{user}: {error}"
        );
    }
}

#[test]
fn a_join_cannot_use_a_denied_column() {
    let runtime = runtime();
    let two = "FROM stock s JOIN frozen f ON s.id = f.s_id";
    let three = format!("{two} JOIN third t ON t.id = s.id");
    let refused = [
        format!("SELECT s.id, f.reason {two}"),
        format!("SELECT * {two}"),
        format!("SELECT s.id {two} WHERE f.reason = 'audit'"),
        format!("SELECT s.id {two} WHERE reason = 'audit'"),
        format!("SELECT s.id {two} WHERE UPPER(f.reason) = 'AUDIT'"),
        format!("SELECT s.id {two} ORDER BY f.reason LIMIT 1"),
        format!("SELECT COUNT(*) AS n {two} GROUP BY f.reason"),
        format!("SELECT s.id {two} GROUP BY s.id HAVING MAX(f.reason) = 'audit'"),
        format!("SELECT s.id, f.reason = 'audit' AS x {two}"),
        format!("SELECT s.id, CASE WHEN f.reason = 'audit' THEN 1 ELSE 0 END AS x {two}"),
        format!("SELECT s.id {two} AND f.reason = 'audit'"),
        "SELECT w.w FROM words w JOIN frozen f ON w.w = f.reason".to_string(),
        format!("SELECT s.id, f.reason {three}"),
        format!("SELECT * {three}"),
        format!("SELECT s.id {three} WHERE f.reason = 'audit'"),
        format!("SELECT s.id {three} ORDER BY f.reason LIMIT 1"),
        format!("SELECT id FROM stock WHERE id IN (SELECT s.id {two} WHERE f.reason = 'audit')"),
        // The left side of a LATERAL join.
        "SELECT f.s_id FROM frozen f CROSS JOIN LATERAL \
         (SELECT s.id FROM stock s WHERE s.id = f.s_id) x WHERE f.reason = 'audit'"
            .to_string(),
        "SELECT f.s_id FROM frozen f CROSS JOIN LATERAL \
         (SELECT s.id FROM stock s WHERE s.id = f.s_id) x ORDER BY f.reason"
            .to_string(),
        // A CTE or a view keeps its own projection and filter in a join.
        "WITH d AS (SELECT s_id, UPPER(reason) AS r FROM frozen) \
         SELECT s.id, r FROM stock s JOIN d ON frozen.s_id = s.id"
            .to_string(),
        "WITH d AS (SELECT s_id FROM frozen WHERE reason = 'audit') \
         SELECT s.id FROM stock s JOIN d ON d.s_id = s.id"
            .to_string(),
        "SELECT s.id FROM stock s JOIN audited v ON v.s_id = s.id".to_string(),
    ];
    assert_refused(&runtime, &refused.each_ref().map(String::as_str));
}

#[test]
fn joins_on_allowed_columns_keep_working() {
    let runtime = runtime();
    let two = "FROM stock s JOIN frozen f ON s.id = f.s_id";
    let three = format!("{two} JOIN third t ON t.id = s.id");
    for (sql, rows) in [
        (format!("SELECT s.id, f.s_id {two}"), 2),
        (
            format!("SELECT s.id {two} WHERE f.s_id = 1 AND s.amount = 10"),
            1,
        ),
        (format!("SELECT s.id {two} ORDER BY f.s_id LIMIT 1"), 1),
        (format!("SELECT s.id, f.s_id, t.note {three}"), 2),
        (
            format!("SELECT s.id {three} WHERE f.s_id = 1 AND t.note = 'n'"),
            1,
        ),
        (
            "SELECT x.id, y.s_id FROM stock x JOIN frozen y ON x.id = y.s_id".into(),
            2,
        ),
        (
            "SELECT f.s_id FROM frozen f CROSS JOIN LATERAL \
             (SELECT s.id FROM stock s WHERE s.id = f.s_id) x"
                .into(),
            2,
        ),
        (
            "WITH d(x) AS (VALUES (1), (2)) SELECT s.id, d.x FROM stock s JOIN d ON d.x = s.id"
                .into(),
            2,
        ),
    ] {
        assert_rows(&runtime, &[(sql.as_str(), rows)]);
    }
}

/// A name must stand for one table of the join, whatever the columns are. The
/// name of a table counts as well when another table has it as its alias.
#[test]
fn a_join_needs_a_name_of_its_own_for_each_table() {
    let runtime = runtime();
    for sql in [
        "SELECT x.id, stock.s_id FROM stock x JOIN frozen stock ON x.id = stock.s_id",
        "SELECT stock.reason FROM stock x JOIN frozen stock ON x.id = stock.s_id",
        "SELECT x.id FROM stock x JOIN frozen stock ON x.id = stock.s_id \
         WHERE stock.reason = 'audit'",
        "SELECT s.id FROM stock s JOIN frozen s ON s.id = s.s_id",
    ] {
        // An error is all that the caller gets, and it holds no stored value.
        let error = clerk(&runtime, sql).expect_err(sql);
        assert!(error.contains("give each its own alias"), "{sql}: {error}");
        for value in ["audit", "other"] {
            assert!(!error.contains(value), "{sql}: {error}");
        }
    }
    // With a name of its own for each table, the column decides.
    assert_refused(
        &runtime,
        &[
            "SELECT y.reason FROM stock x JOIN frozen y ON x.id = y.s_id",
            "SELECT x.id FROM stock x JOIN frozen y ON x.id = y.s_id WHERE y.reason = 'audit'",
        ],
    );
    let rows = |sql: &str| {
        set_current_auth_identity("clerk".to_string(), Role::Write);
        let result = runtime.execute_query(sql).expect(sql).result;
        clear_current_auth_identity();
        let mut rows: Vec<_> = result
            .records
            .iter()
            .map(|row| format!("{:?} {:?}", row.get("a"), row.get("b")))
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(
        rows("SELECT x.id AS a, y.s_id AS b FROM stock x JOIN frozen y ON x.id = y.s_id"),
        rows("SELECT id AS a, id AS b FROM stock"),
    );
    // None of these tables has a column that is denied to the caller.
    let sql = "SELECT x.id FROM stock x JOIN third stock ON x.id = stock.id";
    assert_eq!(clerk(&runtime, sql), Ok(2));
}

/// An inner join moves the conditions of `ON` to the filter of that join, also
/// when it is the inner one of three tables.
#[test]
fn a_condition_in_on_is_checked_like_one_in_where() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE card (id INT, pin TEXT MASKED WITH DEFAULT)",
        "INSERT INTO card (id, pin) VALUES (1, '4711'), (2, '1234')",
        "CREATE TABLE letters (id INT, owner TEXT, phrase TEXT)",
        "INSERT INTO letters (id, owner, phrase) VALUES (1, 'boss', 'raise'), (2, 'clerk', 'hello')",
        "CREATE POLICY own ON letters USING (owner = 'clerk')",
        "ALTER TABLE letters ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let tail = [
        "",
        " JOIN third t ON t.id = s.id",
        " LEFT JOIN third t ON t.id = s.id",
    ];
    let refused: Vec<_> = tail
        .iter()
        .flat_map(|tail| {
            [
                "s.id = f.s_id AND f.reason = 'audit'",
                "s.id = f.s_id AND UPPER(f.reason) = 'AUDIT'",
                "s.id = f.s_id AND (f.s_id = 2 OR reason = 'audit')",
                "f.reason = 'audit'",
            ]
            .map(|on| format!("SELECT s.id FROM stock s JOIN frozen f ON {on}{tail}"))
        })
        .collect();
    assert_refused(
        &runtime,
        &refused.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    for tail in tail {
        for (from, rows) in [
            ("frozen x ON s.id = x.s_id AND x.s_id > 1", 1),
            // The real value of a masked column finds nothing.
            ("card x ON s.id = x.id AND x.id > 0", 2),
            ("card x ON s.id = x.id AND x.pin = '4711'", 0),
            ("card x ON s.id = x.id AND x.pin LIKE '47%'", 0),
            ("card x ON x.pin = '4711'", 0),
            // Neither does a value in a row that a policy hides.
            ("letters x ON s.id = x.id AND x.id > 0", 1),
            ("letters x ON s.id = x.id AND x.phrase = 'raise'", 0),
            ("letters x ON s.id = x.id AND x.phrase = 'hello'", 1),
            (
                "letters x ON s.id = x.id AND (x.id = 1 OR x.phrase = 'raise')",
                0,
            ),
            ("letters x ON x.phrase = 'raise'", 0),
        ] {
            let sql = format!("SELECT s.id FROM stock s JOIN {from}{tail}");
            assert_rows(&runtime, &[(sql.as_str(), rows)]);
        }
    }
}

/// Grouping inside `FROM` and `WITH` runs like the same statement on its own.
#[test]
fn groups_inside_from_and_with_are_checked_like_a_statement() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE card (id INT, pin TEXT MASKED WITH DEFAULT)",
        "INSERT INTO card (id, pin) VALUES (1, '4711'), (2, '1234')",
        "CREATE TABLE letters (id INT, owner TEXT, phrase TEXT)",
        "INSERT INTO letters (id, owner, phrase) VALUES (1, 'boss', 'raise'), (2, 'clerk', 'hello')",
        "CREATE POLICY own ON letters USING (owner = 'clerk')",
        "ALTER TABLE letters ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let forms = |inner: &str, tail: &str| {
        [
            format!("SELECT * FROM ({inner}) q{tail}"),
            format!("WITH q AS ({inner}) SELECT * FROM q{tail}"),
        ]
    };
    for inner in [
        "SELECT reason, COUNT(*) AS c FROM frozen GROUP BY reason",
        "SELECT COUNT(*) AS c FROM frozen GROUP BY reason",
        "SELECT s_id, COUNT(*) AS c FROM frozen GROUP BY s_id HAVING MAX(reason) = 'audit'",
        "SELECT MAX(reason) AS m FROM frozen",
        "SELECT DISTINCT reason FROM frozen",
    ] {
        let forms = forms(inner, "");
        assert_refused(&runtime, &[forms[0].as_str(), forms[1].as_str()]);
    }
    for (inner, tail, rows) in [
        // Both values look the same behind the mask, so they are one group.
        ("SELECT pin, COUNT(*) AS c FROM card GROUP BY pin", "", 1),
        (
            "SELECT pin, COUNT(*) AS c FROM card GROUP BY pin",
            " WHERE pin = '4711'",
            0,
        ),
        ("SELECT MAX(pin) AS m FROM card", " WHERE m = '4711'", 0),
        ("SELECT DISTINCT pin FROM card", "", 1),
        (
            "SELECT phrase, COUNT(*) AS c FROM letters GROUP BY phrase",
            "",
            1,
        ),
        ("SELECT COUNT(*) AS c FROM letters", " WHERE c = 1", 1),
        (
            "SELECT MAX(phrase) AS m FROM letters",
            " WHERE m = 'raise'",
            0,
        ),
        (
            "SELECT DISTINCT phrase FROM letters",
            " WHERE phrase = 'raise'",
            0,
        ),
    ] {
        for sql in forms(inner, tail) {
            assert_rows(&runtime, &[(sql.as_str(), rows)]);
        }
    }
}

#[test]
fn an_update_or_delete_cannot_select_its_rows_by_a_denied_column() {
    let runtime = runtime();
    assert_refused(
        &runtime,
        &[
            "UPDATE stock SET amount = 1 WHERE id IN \
             (SELECT s_id FROM frozen WHERE reason = 'audit')",
            "UPDATE stock SET amount = 1 FROM frozen \
             WHERE stock.id = frozen.s_id AND frozen.reason = 'audit'",
            "DELETE FROM stock WHERE id IN (SELECT s_id FROM frozen WHERE reason = 'audit')",
        ],
    );
    assert_rows(&runtime, &[("SELECT id FROM stock WHERE amount = 10", 2)]);
    assert_rows(
        &runtime,
        &[
            (
                "UPDATE stock SET amount = 1 WHERE id IN (SELECT s_id FROM frozen WHERE s_id = 1)",
                1,
            ),
            (
                "UPDATE stock SET amount = 2 FROM frozen WHERE stock.id = frozen.s_id",
                2,
            ),
            (
                "DELETE FROM stock WHERE id IN (SELECT s_id FROM frozen WHERE s_id = 1)",
                1,
            ),
        ],
    );
}

#[test]
fn a_write_cannot_copy_or_test_a_denied_column_of_its_own_table() {
    let runtime = runtime();
    assert_refused(
        &runtime,
        &[
            "UPDATE pay SET note = salary",
            "UPDATE pay SET note = UPPER(pay.salary) WHERE id = 1",
            "UPDATE pay SET note = 'x' WHERE salary = '9000'",
            "UPDATE pay SET note = 'x' ORDER BY salary LIMIT 1",
            "UPDATE pay SET note = 'x' WHERE id = 1 RETURNING salary",
            "UPDATE pay SET note = salary FROM stock WHERE stock.id = pay.id",
            "DELETE FROM pay WHERE salary = '9000'",
            "DELETE FROM pay WHERE id = 1 RETURNING salary",
            "DELETE FROM pay WHERE id = 1 RETURNING *",
            "DELETE FROM pay USING stock WHERE stock.id = pay.id AND pay.salary = '9000'",
            "INSERT INTO pay (id, note, salary) VALUES (1, 'x', '1') \
             ON CONFLICT (id) DO UPDATE SET note = pay.salary",
            "INSERT INTO pay (id, note, salary) VALUES (1, 'x', '1') \
             ON CONFLICT (id) DO UPDATE SET note = 'x' WHERE pay.salary = '9000'",
            "INSERT INTO pay (id, note, salary) VALUES (1, 'x', '1') \
             ON CONFLICT (id) DO UPDATE SET note = 'x' RETURNING salary",
            "INSERT INTO pay (id, note, salary) VALUES (1, 'x', '1') \
             ON CONFLICT (id) DO UPDATE SET note = 'x' RETURNING *",
            "INSERT INTO stock (id) SELECT id + 50 FROM pay WHERE salary = '9000'",
            "MERGE INTO stock USING pay ON stock.id = pay.id AND pay.salary = '9000' \
             WHEN MATCHED THEN UPDATE SET amount = 5 \
             WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (pay.id, 1)",
        ],
    );
    assert_rows(
        &runtime,
        &[
            ("SELECT id FROM pay WHERE note IN ('a', 'b')", 2),
            ("SELECT id FROM stock WHERE amount = 10", 2),
            // Writing the column needs no right to read it.
            ("UPDATE pay SET salary = '9500' WHERE id = 1", 1),
            ("UPDATE pay SET note = 'c' WHERE note = 'a'", 1),
            (
                "INSERT INTO pay (id, note, salary) VALUES (1, 'd', '1') \
                 ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note",
                1,
            ),
            ("SELECT id FROM pay WHERE note = 'd'", 1),
            ("DELETE FROM pay WHERE id = 1", 1),
        ],
    );
}

#[test]
fn a_table_name_or_alias_in_another_case_changes_nothing() {
    let runtime = runtime();
    assert_refused(
        &runtime,
        &[
            "SELECT PAY.salary FROM pay",
            "SELECT P.salary FROM pay p",
            "SELECT p.SALARY FROM pay p",
            "SELECT CONCAT(P.salary, '') AS x FROM pay p",
            "SELECT MAX(P.salary) AS x FROM pay p",
            "SELECT id FROM pay p WHERE P.salary = '9000'",
            "SELECT s.id, P.salary FROM stock s JOIN pay p ON s.id = p.id",
            "INSERT INTO stock (id) SELECT P.salary FROM pay p",
            "UPDATE pay SET note = PAY.salary",
            "DELETE FROM pay WHERE PAY.salary = '9000'",
        ],
    );
    assert_rows(
        &runtime,
        &[
            ("SELECT PAY.note FROM pay", 2),
            ("SELECT P.note FROM pay p", 2),
        ],
    );
}

#[test]
fn a_path_in_a_document_counts_as_its_field() {
    let runtime = runtime();
    let join = "FROM stock s JOIN docs d ON s.id = d.n";
    assert_refused(
        &runtime,
        &[
            "SELECT salary FROM docs",
            "SELECT body.salary FROM docs",
            "SELECT d.body.salary FROM docs d",
            "SELECT D.body.salary FROM docs d",
            "SELECT docs.body.salary FROM docs",
            "SELECT payload FROM docs",
            "SELECT payload.secret FROM docs",
            "SELECT d.payload.secret FROM docs d",
            "SELECT body.payload FROM docs",
            "SELECT body.payload.secret FROM docs",
            "SELECT open.a FROM docs",
            "SELECT open.A FROM docs",
            "SELECT JSON_EXTRACT(payload, '$.secret') AS x FROM docs",
            "SELECT CONCAT(body.salary, '') AS x FROM docs",
            "SELECT MAX(d.body.salary) AS x FROM docs d",
            "SELECT n FROM docs WHERE body.salary = '9000'",
            "SELECT n FROM docs WHERE payload.secret = 's3'",
            "SELECT n FROM docs d WHERE d.body.payload.secret = 's3'",
            "SELECT n FROM docs ORDER BY payload.secret",
            "SELECT COUNT(*) AS c FROM docs GROUP BY body.salary",
            "SELECT CASE WHEN body.salary = '9000' THEN 1 ELSE 0 END AS x FROM docs",
            "SELECT * FROM (SELECT payload.secret AS x FROM docs) q",
            "SELECT id FROM stock WHERE id IN (SELECT n FROM docs WHERE body.salary = '9000')",
            &format!("SELECT s.id, d.body.salary {join}"),
            &format!("SELECT s.id, d.payload.secret {join}"),
            &format!("SELECT s.id {join} WHERE d.payload.secret = 's3'"),
            &format!("SELECT s.id {join} ORDER BY d.body.salary"),
            "UPDATE docs SET word = body.salary",
            "UPDATE docs SET word = 'x' WHERE payload.secret = 's3'",
            "UPDATE docs SET word = 'x' WHERE n = 2 RETURNING payload",
            "DELETE FROM docs WHERE body.salary = '9000'",
        ],
    );
    assert_rows(
        &runtime,
        &[
            ("SELECT n, word FROM docs WHERE body.n = 2", 1),
            ("SELECT open.b FROM docs WHERE open.b = '6'", 1),
            ("SELECT d.body.word FROM docs d", 2),
            (&format!("SELECT s.id, d.word {join}"), 2),
        ],
    );
}

/// A field inside an object can have the name of a denied column, and a row
/// without that object must not show the column instead.
#[test]
fn a_field_of_an_object_does_not_show_a_denied_column_of_the_same_name() {
    let runtime = runtime();
    for sql in [
        "ALTER TABLE pay ADD COLUMN deep JSON",
        r#"UPDATE pay SET deep = {"n":1} WHERE id = 1"#,
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    assert_refused(
        &runtime,
        &[
            "SELECT deep.salary FROM pay",
            "SELECT LOWER(deep.salary) AS x FROM pay",
            "SELECT LOWER(p.deep.salary) AS x FROM pay p",
            "SELECT CONCAT(deep.salary, '') AS x FROM pay",
            "SELECT MAX(LOWER(deep.salary)) AS x FROM pay",
            "SELECT CASE WHEN LOWER(deep.salary) = '9000' THEN 1 ELSE 0 END AS x FROM pay",
            "SELECT id FROM pay WHERE LOWER(deep.salary) = '9000'",
            "SELECT id FROM pay ORDER BY LOWER(deep.salary)",
            "SELECT LOWER(p.deep.salary) AS x FROM pay p JOIN stock s ON s.id = p.id",
        ],
    );
    assert_rows(&runtime, &[("SELECT deep.n FROM pay", 2)]);
}

#[test]
fn a_whole_row_with_a_denied_column_is_refused() {
    let runtime = runtime();
    let join = "FROM stock s JOIN docs d ON s.id = d.n";
    assert_refused(
        &runtime,
        &[
            "SELECT * FROM pay",
            "SELECT * FROM docs",
            // This document has none of the denied fields.
            "SELECT * FROM docs WHERE n = 1",
            "SELECT body FROM docs",
            "SELECT d.body FROM docs d",
            "SELECT D.body FROM docs d",
            "SELECT DISTINCT body FROM docs",
            "SELECT JSON_EXTRACT(body, '$.salary') AS x FROM docs",
            "SELECT COALESCE(body, 1) AS x FROM docs",
            "SELECT n FROM docs WHERE body LIKE '%9000%'",
            "SELECT * FROM (SELECT body FROM docs) q",
            "WITH q AS (SELECT * FROM docs) SELECT n FROM q",
            "SELECT body FROM clean UNION ALL SELECT body FROM docs",
            "SELECT * FROM all_docs",
            "SELECT id, (SELECT body FROM docs WHERE n = 2) AS x FROM stock",
            &format!("SELECT * {join}"),
            &format!("SELECT s.id, d.body {join}"),
            "UPDATE docs SET word = 'x' WHERE n = 2 RETURNING *",
            "UPDATE docs SET word = 'x' WHERE n = 2 RETURNING body",
            "DELETE FROM docs WHERE n = 2 RETURNING *",
            "DELETE FROM docs WHERE n = 2 RETURNING body",
        ],
    );
    assert_rows(
        &runtime,
        &[
            ("SELECT * FROM clean", 1),
            ("SELECT body FROM clean", 1),
            ("SELECT COUNT(*) AS c FROM docs", 1),
            ("SELECT n FROM docs WHERE word IN ('a', 'b')", 2),
            ("SELECT * FROM (SELECT n, word FROM docs) q", 2),
            // Writing the fields needs no right to read them.
            (
                r#"INSERT INTO docs DOCUMENT VALUES ({"n":3,"salary":"1"})"#,
                1,
            ),
            ("UPDATE docs SET salary = '2' WHERE n = 3", 1),
        ],
    );
    let returned = |sql: &str| {
        set_current_auth_identity("clerk".to_string(), Role::Write);
        let result = runtime.execute_query(sql);
        clear_current_auth_identity();
        let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(result.result.records.len(), 1, "{sql}");
        format!("{:?}", result.result.records[0].get("word"))
    };
    let updated = returned("UPDATE docs SET word = 'c' WHERE n = 2 RETURNING word");
    assert!(updated.contains('c'), "{updated}");
    let deleted = returned("DELETE FROM docs WHERE n = 2 RETURNING n, word");
    assert!(deleted.contains('c'), "{deleted}");
}

/// A MATCH reads every graph at once, so it leaves a denied property out. It
/// is refused only if it names the property.
#[test]
fn a_match_does_not_show_or_test_a_denied_property() {
    let runtime = runtime();
    for sql in [
        "INSERT INTO net NODE (label, name, salary) VALUES ('ana', 'Ana', '9000')",
        "INSERT INTO net NODE (label, name, salary) VALUES ('bob', 'Bob', '100')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, denied) in [
        ("free", "column:other.salary"),
        ("one", "column:net.salary"),
        ("all", "column:graph.salary"),
        ("any", "column:*.salary"),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["*"],"resources":["*"]}},
                {{"effect":"deny","actions":["select"],"resources":["{denied}"]}}]}}"#
        );
        let policy = Policy::from_json_str(&policy).expect("policy");
        store.put_policy(policy).expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
    let read = |user: &str, sql: &str| {
        set_current_auth_identity(user.to_string(), Role::Write);
        let result = runtime.execute_query(sql);
        clear_current_auth_identity();
        result
            .map(|result| format!("{:?}", result.result.records))
            .map_err(|error| error.to_string())
    };
    for user in ["one", "all", "any"] {
        for sql in [
            "MATCH (m) RETURN m.salary",
            "MATCH (m) WHERE m.salary = '9000' RETURN m.name",
            "MATCH (m {salary: '9000'}) RETURN m.name",
        ] {
            let error = read(user, sql).expect_err(sql);
            assert!(error.contains("column `salary`"), "{user}: {sql}: {error}");
        }
        // This statement names no property, so the refusal doesn't either.
        let sql = "GRAPH PROPERTIES 'ana'";
        let error = read(user, sql).expect_err(sql);
        assert!(error.contains("a column of `net`"), "{user}: {error}");
        assert!(!error.contains("salary"), "{user}: {error}");
        let nodes = read(user, "MATCH (m) RETURN m").expect("the other properties");
        assert!(nodes.contains("Ana") && nodes.contains("Bob"), "{nodes}");
        assert!(!nodes.contains("9000"), "{user}: {nodes}");
        assert!(read(user, "SELECT * FROM net").is_err(), "{user}");
    }
    for sql in [
        "MATCH (m) RETURN m",
        "MATCH (m) RETURN m.salary",
        "MATCH (m) WHERE m.name = 'Ana' RETURN m.salary",
        "GRAPH PROPERTIES 'ana'",
        "SELECT * FROM net",
    ] {
        let seen = read("free", sql).expect(sql);
        assert!(seen.contains("9000"), "{sql}: {seen}");
    }
}

/// An object shows the denied fields inside it, whether a policy names them for
/// this collection or by a pattern.
#[test]
fn an_object_with_a_denied_field_inside_is_refused() {
    let runtime = runtime();
    let holds = r#"{"n":2,"word":"b","payload":{"ok":2,"salary":"9000",
        "address":{"city":"x","salary":"9000"}},"items":[{"id":1},{"id":2,"salary":"9000"}],
        "plain":{"ok":3}}"#;
    for sql in [
        "CREATE DOCUMENT staff",
        r#"INSERT INTO staff DOCUMENT VALUES ({"n":1,"word":"a","payload":{"ok":1},"plain":{"ok":1}})"#,
        &format!("INSERT INTO staff DOCUMENT VALUES ({holds})"),
        "CREATE VIEW payloads AS SELECT n, payload FROM staff",
        "CREATE TABLE tab (id INT, j JSON, note TEXT)",
        &format!("INSERT INTO tab (id, j, note) VALUES (2, {holds}, 'z')"),
        "CREATE TABLE copied (id INT, j JSON)",
        r#"INSERT INTO net NODE (label, name, extra) VALUES ('ana', 'Ana', {"salary":"9000"})"#,
        "CREATE TIMESERIES cpu",
        "INSERT INTO cpu (metric, value, tags) VALUES ('m', 1.5, {salary: '9000', zone: 'z'})",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    let exact = [
        "staff.payload.salary",
        "staff.payload.address.salary",
        "staff.items.salary",
        "tab.j.payload.salary",
        "tab.j.payload.address.salary",
        "tab.j.items.salary",
        "net.extra.salary",
        "cpu.salary",
    ];
    for (user, denied) in [
        ("free", &["other.salary"][..]),
        ("exact", &exact[..]),
        ("any", &["*.salary"][..]),
        (
            "inside",
            &[
                "staff.*.salary",
                "tab.*.salary",
                "net.*.salary",
                "cpu.*.salary",
            ][..],
        ),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let denied: Vec<_> = denied
            .iter()
            .map(|name| format!("\"column:{name}\""))
            .collect();
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["*"],"resources":["*"]}},
                {{"effect":"deny","actions":["select"],"resources":[{}]}}]}}"#,
            denied.join(",")
        );
        let policy = Policy::from_json_str(&policy).expect("policy");
        store.put_policy(policy).expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
    let join = "FROM stock s JOIN staff d ON s.id = d.n";
    let mut wrong = Vec::new();
    for sql in [
        "SELECT payload FROM staff",
        "SELECT body.payload FROM staff",
        "SELECT staff.payload FROM staff",
        "SELECT d.payload FROM staff d",
        "SELECT D.payload FROM staff d",
        "SELECT d.body.payload FROM staff d",
        "SELECT PAYLOAD FROM staff",
        "SELECT payload AS p FROM staff",
        "SELECT payload.address FROM staff",
        "SELECT payload.salary FROM staff",
        "SELECT items FROM staff",
        "SELECT items.1 FROM staff",
        "SELECT items.1.salary FROM staff",
        // The document without the field counts too, as with the whole row.
        "SELECT payload FROM staff WHERE n = 1",
        "SELECT JSON_EXTRACT(payload, '$.salary') AS x FROM staff",
        "SELECT JSON_EXTRACT(payload, CONCAT('$.', 'salary')) AS x FROM staff",
        "SELECT MAX(payload) AS x FROM staff",
        "SELECT COALESCE(payload, 1) AS x FROM staff",
        "SELECT DISTINCT payload FROM staff",
        "SELECT CASE WHEN payload IS NULL THEN 1 ELSE payload END AS x FROM staff",
        "SELECT n FROM staff WHERE CAST(payload AS TEXT) LIKE '%9000%'",
        "SELECT n FROM staff ORDER BY payload",
        "SELECT COUNT(*) AS c FROM staff GROUP BY payload",
        "SELECT word FROM staff GROUP BY word HAVING MAX(payload) IS NOT NULL",
        "SELECT n, LAG(payload) OVER (ORDER BY n) AS x FROM staff",
        "SELECT * FROM (SELECT payload FROM staff) q",
        "WITH q AS (SELECT payload AS x FROM staff) SELECT x FROM q",
        "SELECT payload FROM payloads",
        "SELECT * FROM payloads",
        "SELECT id, (SELECT payload FROM staff WHERE n = 2) AS x FROM stock",
        &format!("SELECT s.id, d.payload {join}"),
        &format!("SELECT s.id {join} ORDER BY d.payload"),
        &format!("SELECT s.id {join} WHERE d.payload LIKE '%9000%'"),
        &format!("SELECT s.id {join} AND d.payload LIKE '%9000%'"),
        "SELECT * FROM staff",
        "SELECT body FROM staff",
        "SELECT j FROM tab",
        "SELECT t.j FROM tab t",
        "SELECT j.payload FROM tab",
        "SELECT j.items FROM tab",
        "SELECT * FROM tab",
        // How a client with a fixed list of columns reads whole rows.
        "SELECT id, j, note FROM tab",
        "INSERT INTO copied (id, j) SELECT id, j FROM tab",
        "UPDATE tab SET note = 'q' WHERE id = 2 RETURNING j",
        "UPDATE staff SET word = payload WHERE n = 1",
        "UPDATE staff SET word = 'q' WHERE payload LIKE '%9000%'",
        "UPDATE staff SET word = 'q' WHERE n = 2 RETURNING payload",
        "DELETE FROM staff WHERE payload LIKE '%9000%'",
        "SELECT extra FROM net",
        "SELECT tags FROM cpu",
        "SELECT tags.salary FROM cpu",
        "SELECT * FROM cpu",
    ] {
        for user in ["exact", "any", "inside"] {
            match run(&runtime, user, sql) {
                Err(error) if error.contains("permission denied: a policy denies you ") => {}
                other => wrong.push(format!("{user}: {sql}\n    {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "not refused:\n{}", wrong.join("\n"));

    let error = run(&runtime, "any", "SELECT payload FROM staff").expect_err("denied");
    assert!(
        error.contains("column `payload` of `staff`") && !error.contains("salary"),
        "{error}"
    );
    for (sql, rows) in [
        ("SELECT n, word FROM staff", 2),
        ("SELECT payload.ok FROM staff", 2),
        ("SELECT body.payload.ok FROM staff", 2),
        ("SELECT payload.address.city FROM staff", 2),
        ("SELECT items.0.id FROM staff", 2),
        ("SELECT plain FROM staff", 2),
        ("SELECT plain FROM staff WHERE payload.ok = 2", 1),
        ("SELECT rid, n FROM staff WHERE n = 1", 1),
        ("SELECT id, note FROM tab", 1),
        ("SELECT j.plain FROM tab", 1),
        ("SELECT j.payload.ok FROM tab", 1),
        ("SELECT name FROM net", 1),
        ("SELECT metric, value FROM cpu", 1),
        ("SELECT tags.zone FROM cpu", 1),
        ("UPDATE staff SET word = 'w' WHERE n = 1", 1),
        // Writing the object needs no right to read it.
        (
            r#"UPDATE staff SET payload = {"salary":"1"} WHERE n = 1"#,
            1,
        ),
    ] {
        for user in ["exact", "any", "inside", "free"] {
            let seen = run(&runtime, user, sql);
            if seen != Ok(rows) {
                wrong.push(format!("{user}: {sql}\n    {seen:?}, expected {rows}"));
            }
        }
    }
    for sql in [
        "SELECT payload FROM staff WHERE n = 2",
        "SELECT j FROM tab",
        "SELECT tags FROM cpu",
    ] {
        let seen = run(&runtime, "free", sql);
        if seen != Ok(1) {
            wrong.push(format!("free: {sql}\n    {seen:?}, expected 1"));
        }
    }
    assert!(wrong.is_empty(), "wrong result:\n{}", wrong.join("\n"));
}

/// The values of a result as text. JSON prints as a list of numbers with
/// `{:?}`, and nothing is found in that.
fn values_of(result: &reddb_server::RuntimeQueryResult) -> String {
    let records = result.result.records.iter();
    records
        .flat_map(|record| record.iter_fields())
        .map(|(_, value)| match value {
            Value::Json(bytes) => match decode_container_to_json(bytes) {
                Some(json) => json.to_string_compact(),
                None => String::from_utf8_lossy(bytes).into_owned(),
            },
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Rows can hold values from before an `ALTER TABLE`, so the type of a column
/// that came later does not tell what they hold.
///
/// Up to v1.62.28, `DROP COLUMN contact` left the values in the rows. Renaming
/// the column and dropping the new name gives the same rows and the same
/// definition, because no row has a value under the new name.
#[test]
fn a_dropped_object_stays_refused_under_a_new_type() {
    let dir = tempfile::tempdir().expect("folder");
    let options = || RedDBOptions::persistent(dir.path().join("data.rdb"));
    let holds = r#"{"ok":1,"salary":"9000"}"#;
    let mut setup = vec!["CREATE TABLE plain (n INT)".to_string()];
    setup.push("INSERT INTO plain (n) VALUES (1)".to_string());
    setup.push("ALTER TABLE plain ADD COLUMN late INT".to_string());
    for (table, strict, change) in [
        ("as_int", "", "ADD COLUMN contact INT"),
        ("as_text", "", "ADD COLUMN contact TEXT"),
        ("as_decimal", "", "ADD COLUMN contact DECIMAL"),
        ("renamed", "", "RENAME COLUMN other TO contact"),
        ("dropped", "", ""),
        ("strict_int", " STRICT", "ADD COLUMN contact INT"),
        ("strict_dropped", " STRICT", ""),
    ] {
        setup.push(format!(
            "CREATE TABLE {table} (n INT, other INT, contact JSON){strict}"
        ));
        setup.push(format!(
            "INSERT INTO {table} (n, other, contact) VALUES (1, 5, {holds})"
        ));
        setup.push(format!(
            "ALTER TABLE {table} RENAME COLUMN contact TO earlier"
        ));
        setup.push(format!("ALTER TABLE {table} DROP COLUMN earlier"));
        if !change.is_empty() {
            setup.push(format!("ALTER TABLE {table} {change}"));
        }
    }
    let policy = || {
        let store = Arc::new(AuthStore::new(AuthConfig::default()));
        store.create_user("any", "p", Role::Write).expect("user");
        let policy = r#"{"id":"any","version":1,"statements":[
            {"effect":"allow","actions":["*"],"resources":["*"]},
            {"effect":"deny","actions":["select"],"resources":["column:*.salary"]}]}"#;
        store
            .put_policy(Policy::from_json_str(policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform("any")), "any")
            .expect("attach policy");
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        store
    };
    let check = |runtime: &RedDBRuntime, when: &str| {
        let mut wrong = Vec::new();
        let mut still_there = 0;
        for table in [
            "as_int",
            "as_text",
            "as_decimal",
            "renamed",
            "dropped",
            "strict_int",
            "strict_dropped",
        ] {
            for sql in [
                format!("SELECT contact FROM {table}"),
                format!("SELECT * FROM {table}"),
                format!("SELECT MAX(contact) AS x FROM {table}"),
                format!("SELECT contact FROM (SELECT contact FROM {table}) q"),
                format!("SELECT p.n, t.contact FROM plain p JOIN {table} t ON t.n = p.n"),
            ] {
                set_current_auth_identity("any".to_string(), Role::Write);
                let seen = runtime.execute_query(&sql);
                clear_current_auth_identity();
                if seen.is_ok_and(|seen| values_of(&seen).contains("9000")) {
                    wrong.push(format!("{when}: {sql}"));
                }
                // Without a login the value is there, so this test can find it.
                let all = runtime.execute_query(&sql);
                still_there += usize::from(all.is_ok_and(|all| values_of(&all).contains("9000")));
            }
            let sql = format!("SELECT n, other FROM {table}");
            if table != "renamed" && run(runtime, "any", &sql) != Ok(1) {
                wrong.push(format!("{when}: {sql} does not work"));
            }
        }
        assert!(still_there > 0, "{when}: no statement shows the old value");
        // A new column without old values keeps working.
        for sql in ["SELECT late FROM plain", "SELECT * FROM plain"] {
            if run(runtime, "any", sql) != Ok(1) {
                wrong.push(format!("{when}: {sql} does not work"));
            }
        }
        assert!(wrong.is_empty(), "wrong:\n{}", wrong.join("\n"));
    };
    let runtime = RedDBRuntime::with_options(options()).expect("runtime");
    for sql in &setup {
        runtime.execute_query(sql).expect(sql);
    }
    runtime.set_auth_store(policy());
    check(&runtime, "at once");
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options()).expect("runtime");
    runtime.set_auth_store(policy());
    check(&runtime, "after a restart");
}

/// A search asks for the tags once per row, so each thread keeps the last
/// answer. It must never be an old one. All of this runs on one thread.
#[test]
fn kept_tag_names_are_never_old() {
    fn open(path: &std::path::Path) -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime");
        let store = Arc::new(AuthStore::new(AuthConfig::default()));
        store.create_user("any", "p", Role::Write).expect("user");
        let policy = r#"{"id":"any","version":1,"statements":[
            {"effect":"allow","actions":["*"],"resources":["*"]},
            {"effect":"deny","actions":["select"],"resources":["column:*.city"]}]}"#;
        store
            .put_policy(Policy::from_json_str(policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform("any")), "any")
            .expect("attach policy");
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(store);
        runtime
    }
    let must = |runtime: &RedDBRuntime, sql: &str| {
        runtime.execute_query(sql).expect(sql);
    };
    let add = |runtime: &RedDBRuntime, table: &str, tag: &str| {
        must(
            runtime,
            &format!("INSERT INTO {table} (metric, value, tags) VALUES ('m', 1.5, {{{tag}: 'z'}})"),
        );
    };
    let shows = |runtime: &RedDBRuntime, table: &str, rows: usize| {
        let seen = run(runtime, "any", &format!("SELECT tags FROM {table}"));
        assert_eq!(seen, Ok(rows), "{table}");
    };
    let refuses = |runtime: &RedDBRuntime, table: &str| {
        let seen = run(runtime, "any", &format!("SELECT tags FROM {table}"));
        assert!(
            seen.as_ref()
                .is_err_and(|error| error.contains("a policy denies you ")),
            "{table}: {seen:?}"
        );
    };
    let dir = tempfile::tempdir().expect("folder");
    let path = dir.path().join("data.rdb");
    let runtime = open(&path);
    for table in ["cpu", "net", "disk", "again", "undone"] {
        must(&runtime, &format!("CREATE TIMESERIES {table}"));
        add(&runtime, table, "zone");
    }

    // A new series counts at once, and only for its own collection.
    shows(&runtime, "net", 1);
    add(&runtime, "net", "city");
    for _ in 0..2 {
        refuses(&runtime, "net");
        shows(&runtime, "cpu", 1);
    }

    // A checkpoint moves the series to disk, and none is left in memory.
    let in_memory = || {
        let store = runtime.db().store();
        let series = store.get_collection("red.timeseries.series");
        series.expect("series").checkpoint_revisions()
    };
    runtime.checkpoint().expect("checkpoint");
    shows(&runtime, "disk", 1);
    let before = in_memory();
    add(&runtime, "disk", "city");
    runtime.checkpoint().expect("checkpoint");
    assert_eq!(in_memory(), before, "the checkpoint left series in memory");
    refuses(&runtime, "disk");

    // The same name and the same number of series, with another tag.
    shows(&runtime, "again", 1);
    must(&runtime, "DROP TIMESERIES again");
    must(&runtime, "CREATE TIMESERIES again");
    add(&runtime, "again", "city");
    refuses(&runtime, "again");

    // A series that was rolled back comes again.
    shows(&runtime, "undone", 1);
    must(&runtime, "BEGIN");
    add(&runtime, "undone", "city");
    must(&runtime, "ROLLBACK");
    let _ = run(&runtime, "any", "SELECT tags FROM undone");
    add(&runtime, "undone", "city");
    refuses(&runtime, "undone");

    // Another database with the same names.
    let other = open(&dir.path().join("other.rdb"));
    must(&other, "CREATE TIMESERIES cpu");
    add(&other, "cpu", "city");
    for _ in 0..2 {
        shows(&runtime, "cpu", 1);
        refuses(&other, "cpu");
    }
    drop(other);

    // The same database after a restart.
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let runtime = open(&path);
    shows(&runtime, "cpu", 1);
    for table in ["net", "disk", "again", "undone"] {
        refuses(&runtime, table);
    }
    add(&runtime, "cpu", "city");
    refuses(&runtime, "cpu");
}

/// A caller who may write a table but not read any of it keeps working.
#[test]
fn a_write_without_the_right_to_read_keeps_working() {
    let runtime = runtime();
    assert!(run(&runtime, "writer", "SELECT id FROM pay").is_err());
    for sql in [
        "UPDATE pay SET note = 'x' WHERE id = 1",
        "INSERT INTO pay (id, note, salary) VALUES (1, 'y', '1') \
         ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note",
        "DELETE FROM pay WHERE id = 1",
    ] {
        assert_eq!(run(&runtime, "writer", sql), Ok(1), "{sql}");
    }
}

/// The user isn't asked for the columns of a row policy, only for their own.
/// A join with `frozen` as an input is still refused, as in v1.62.23: it reads
/// the whole rows of a table with row policies.
#[test]
fn a_row_policy_may_use_a_column_that_the_user_cannot_read() {
    let runtime = runtime();
    for sql in [
        "CREATE POLICY audits ON frozen FOR SELECT USING (reason = 'audit')",
        "ALTER TABLE frozen ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    assert_rows(
        &runtime,
        &[
            ("SELECT s_id FROM frozen", 1),
            ("SELECT * FROM (SELECT s_id FROM frozen) d", 1),
            (
                "SELECT id FROM stock WHERE id IN (SELECT s_id FROM frozen)",
                1,
            ),
            (
                "SELECT id, (SELECT f.s_id FROM frozen f WHERE f.s_id = s.id) AS x FROM stock s",
                2,
            ),
            (
                "SELECT s.id, d.s_id FROM stock s CROSS JOIN LATERAL \
                 (SELECT f.s_id FROM frozen f WHERE f.s_id = s.id) d",
                1,
            ),
        ],
    );
}

/// `RETURNING` needs the right to read, for tables and documents.
#[test]
fn returning_everything_needs_the_right_to_read() {
    let runtime = runtime();
    let store = runtime.auth_store().expect("users");
    store.create_user("blind", "p", Role::Write).expect("user");
    let policy = r#"{"id":"blind","version":1,"statements":[{"effect":"allow",
        "actions":["insert","update","delete"],
        "resources":["database:*","table:*","collection:*"]}]}"#;
    store
        .put_policy(Policy::from_json_str(policy).expect("policy"))
        .expect("store policy");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("blind")), "blind")
        .expect("attach policy");
    for sql in [
        "UPDATE clean SET word = 'x' WHERE n = 1 RETURNING *",
        "UPDATE clean SET word = 'x' WHERE n = 1 RETURNING word",
        "DELETE FROM clean WHERE n = 1 RETURNING *",
        "UPDATE stock SET amount = 1 WHERE id = 1 RETURNING *",
    ] {
        let answer = run(&runtime, "blind", sql);
        assert!(answer.is_err(), "{sql}: {answer:?}");
    }
    assert_rows(
        &runtime,
        &[
            ("SELECT n FROM clean WHERE word = 'a'", 1),
            ("SELECT id FROM stock WHERE amount = 10", 2),
        ],
    );
    let changed = run(&runtime, "blind", "UPDATE clean SET word = 'x' WHERE n = 1");
    assert_eq!(changed, Ok(1));
    let read_back = "UPDATE clean SET word = 'y' WHERE n = 1 RETURNING *";
    assert_eq!(clerk(&runtime, read_back), Ok(2));
}
