//! A row policy that reads a masked column tests the stored value, whatever the
//! caller may see of it.

use super::tests::{as_user, seen, setup_auth_runtime, MASKED, RAW};
use crate::auth::Role;
use crate::runtime::RedDBRuntime;
use reddb_types::Value;

const POLICIES: [&str; 7] = [
    "email = 'alice@example.com'",
    "email IN ('alice@example.com')",
    "email <> 'boss@example.com'",
    "NOT (email = 'boss@example.com')",
    "email NOT LIKE 'boss%'",
    "LOWER(email) <> 'boss@example.com'",
    "email = 'alice@example.com' AND n > 0",
];

fn run(runtime: &RedDBRuntime, name: &str, statement: &str) -> Result<String, String> {
    let role = match name {
        "admin" => Role::Admin,
        _ => Role::Write,
    };
    as_user(name, role, || runtime.execute_query(statement))
        .map(|result| seen(&result))
        .map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, name: &str, statement: &str) -> String {
    run(runtime, name, statement).unwrap_or_else(|error| panic!("{name} {statement}: {error}"))
}

/// What is stored in `t`. Its policies apply to an administrator too.
fn without_policies(runtime: &RedDBRuntime, statement: &str) -> String {
    ok(runtime, "admin", "ALTER TABLE t DISABLE ROW LEVEL SECURITY");
    let rows = ok(runtime, "admin", statement);
    ok(runtime, "admin", "ALTER TABLE t ENABLE ROW LEVEL SECURITY");
    rows
}

/// Boss (`n` = 1) and Ana (`n` = 2) in `t`. `trusted` may read `email`,
/// `writer` may not.
fn setup(create: &[&str], insert: &str) -> RedDBRuntime {
    let (runtime, auth) = setup_auth_runtime();
    auth.create_user("trusted", "trusted-pw", Role::Write)
        .expect("create trusted");
    for statement in create {
        ok(&runtime, "admin", statement);
    }
    for (n, name, email) in [(1, "Boss", "boss@example.com"), (2, "Ana", RAW)] {
        let insert = insert
            .replace("{n}", &n.to_string())
            .replace("{name}", name)
            .replace("{email}", email);
        ok(&runtime, "admin", &insert);
    }
    for statement in [
        "CREATE TABLE side (n INT PRIMARY KEY, tag TEXT)",
        "INSERT INTO side (n, tag) VALUES (1, 'one'), (2, 'two')",
        "GRANT UNMASK (email) ON TABLE t TO trusted",
        // After the first grant, a user without any loses the rights of the role.
        "GRANT UNMASK (tag) ON TABLE side TO writer",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&runtime, "admin", statement);
    }
    runtime
}

fn setup_rows() -> RedDBRuntime {
    setup(
        &[
            "CREATE TABLE t (n INT PRIMARY KEY, name TEXT, email TEXT MASKED WITH EMAIL)",
            "CREATE INDEX idx_t_email ON t (email)",
        ],
        "INSERT INTO t (n, name, email) VALUES ({n}, '{name}', '{email}')",
    )
}

fn setup_documents(binary: bool) -> RedDBRuntime {
    setup(
        &[
            &format!("SET CONFIG storage.binary_document_body = {binary}"),
            "CREATE DOCUMENT t",
            "ALTER TABLE t ADD COLUMN email TEXT MASKED WITH EMAIL",
            "CREATE INDEX idx_t_email ON t (email)",
            "CREATE INDEX idx_t_n ON t (n)",
        ],
        r#"INSERT INTO t DOCUMENT VALUES ({"n":{n},"name":"{name}","email":"{email}"})"#,
    )
}

fn setup_nodes() -> RedDBRuntime {
    setup(
        &[
            "CREATE GRAPH t",
            "ALTER TABLE t ADD COLUMN email TEXT MASKED WITH EMAIL",
        ],
        "INSERT INTO t NODE (label, n, name, email) VALUES ('{name}', {n}, '{name}', '{email}')",
    )
}

/// `writer` and `trusted` read Ana and nothing of Boss.
fn check_reads(runtime: &RedDBRuntime, policies: &[&str], joins: bool) {
    for policy in policies {
        ok(
            runtime,
            "admin",
            &format!("CREATE POLICY own ON t USING ({policy})"),
        );
        for user in ["writer", "trusted"] {
            let check = |statement: &str, shown: &str, hidden: &str| {
                let rows = ok(runtime, user, statement);
                assert!(
                    rows.contains(shown) && !rows.contains(hidden),
                    "{user}, {policy}, {statement}: {rows}"
                );
                assert!(
                    user == "trusted" || !rows.contains(RAW),
                    "{policy}, {statement}: {rows}"
                );
            };
            for statement in [
                "SELECT name FROM t",
                "SELECT name, email FROM t",
                "SELECT * FROM t",
                "SELECT name FROM t WHERE n > 0",
                "SELECT name FROM t WHERE n IN (1, 2)",
                "SELECT name FROM t ORDER BY n LIMIT 1",
                "SELECT name FROM t LIMIT 1",
                "SELECT DISTINCT name FROM t",
                "SELECT name, COUNT(*) FROM t GROUP BY name",
                "SELECT MAX(name) FROM t",
                "SELECT x.name FROM t x WHERE x.n > 0",
            ] {
                check(statement, "Ana", "Boss");
            }
            check("SELECT COUNT(*) AS total FROM t", "total=1 ", "total=2 ");
            check(
                "SELECT COUNT(*) AS total FROM t WHERE n > 0",
                "total=1 ",
                "total=2 ",
            );
            check("SELECT SUM(n) AS total FROM t", "total=2", "total=3");
            if joins {
                for join in [
                    "SELECT side.tag, t.name FROM side JOIN t ON side.n = t.n",
                    "SELECT side.tag, t.name FROM t JOIN side ON t.n = side.n",
                    "SELECT s.tag, x.name FROM side s JOIN t x ON s.n = x.n WHERE x.n > 0",
                ] {
                    check(join, "Ana", "Boss");
                    check(join, "two", "one");
                }
                check(
                    "SELECT tag FROM side WHERE n IN (SELECT n FROM t)",
                    "two",
                    "one",
                );
                check(
                    "SELECT tag FROM side WHERE n NOT IN (SELECT n FROM t)",
                    "one",
                    "two",
                );
            }
        }
        // Only the policy sees the stored value.
        for guess in [RAW, "boss@example.com"] {
            for statement in [
                format!("SELECT name FROM t WHERE email = '{guess}'"),
                format!("SELECT name FROM t WHERE email IN ('{guess}')"),
            ] {
                assert_eq!(ok(runtime, "writer", &statement), "", "{policy}");
            }
        }
        let emails = ok(runtime, "writer", "SELECT email FROM t");
        assert!(emails.contains(MASKED), "{policy}: {emails}");
        ok(runtime, "admin", "DROP POLICY own ON t");
        let all = without_policies(runtime, "SELECT name FROM t");
        assert!(all.contains("Ana") && all.contains("Boss"), "{all}");
    }
}

#[test]
fn a_row_policy_on_a_masked_column_of_a_table_tests_the_stored_value() {
    let runtime = setup_rows();
    check_reads(&runtime, &POLICIES, true);
    // EXISTS needs declared columns, and LIKE is always false in it (B-418).
    for policy in POLICIES.iter().filter(|policy| !policy.contains("LIKE")) {
        let create = format!("CREATE POLICY own ON t USING ({policy})");
        ok(&runtime, "admin", &create);
        for user in ["writer", "trusted"] {
            for (exists, shown, hidden) in [("EXISTS", "two", "one"), ("NOT EXISTS", "one", "two")]
            {
                let statement = format!(
                    "SELECT tag FROM side WHERE {exists} (SELECT 1 FROM t WHERE t.n = side.n)"
                );
                let tags = ok(&runtime, user, &statement);
                assert!(
                    tags.contains(shown) && !tags.contains(hidden),
                    "{user}, {policy}, {statement}: {tags}"
                );
            }
        }
        ok(&runtime, "admin", "DROP POLICY own ON t");
    }
}

#[test]
fn a_row_policy_on_a_masked_field_of_a_document_tests_the_stored_value() {
    let runtime = setup_documents(true);
    check_reads(&runtime, &POLICIES, true);
    check_reads(&runtime, &["body.email <> 'boss@example.com'"], false);
    ok(
        &runtime,
        "admin",
        "CREATE POLICY own ON t USING (email <> 'boss@example.com')",
    );
    // A subquery finds the field `n` of a document. It must not find Boss.
    let exists = "SELECT tag FROM side WHERE EXISTS (SELECT 1 FROM t WHERE t.n = side.n)";
    let answer = run(&runtime, "writer", exists).unwrap_or_else(|error| error);
    assert!(!answer.contains("one"), "{answer}");
}

/// A query does not find the fields of a plain JSON body by their name yet.
/// A policy on one may hide too much, never too little.
#[test]
fn a_row_policy_on_a_plain_json_document_never_shows_too_much() {
    for field in ["email", "body.email"] {
        let runtime = setup_documents(false);
        ok(
            &runtime,
            "admin",
            &format!("CREATE POLICY own ON t USING ({field} <> 'boss@example.com')"),
        );
        for statement in ["SELECT * FROM t", "SELECT body FROM t"] {
            let rows = ok(&runtime, "writer", statement);
            assert!(!rows.contains("Boss"), "{field}, {statement}: {rows}");
        }
        let count = ok(&runtime, "writer", "SELECT COUNT(*) AS total FROM t");
        assert!(!count.contains("total=2 "), "{field}: {count}");
        for statement in ["UPDATE t SET name = 'Eva'", "DELETE FROM t"] {
            let _ = run(&runtime, "writer", statement);
            let rows = without_policies(&runtime, "SELECT * FROM t");
            assert!(rows.contains("Boss"), "{field}, {statement}: {rows}");
        }
    }
}

#[test]
fn a_row_policy_on_a_masked_property_of_a_node_tests_the_stored_value() {
    let runtime = setup_nodes();
    check_reads(&runtime, &POLICIES, false);
    // No condition finds a property by this name. Such a policy may hide too
    // much, never too little.
    ok(
        &runtime,
        "admin",
        "CREATE POLICY own ON t USING (properties.email <> 'boss@example.com')",
    );
    for user in ["writer", "trusted"] {
        for statement in ["SELECT name FROM t", "SELECT name FROM t WHERE n > 0"] {
            let rows = ok(&runtime, user, statement);
            assert!(!rows.contains("Boss"), "{user}, {statement}: {rows}");
        }
        let count = ok(&runtime, user, "SELECT COUNT(*) AS total FROM t");
        assert!(!count.contains("total=2 "), "{user}: {count}");
    }
}

#[test]
fn a_row_policy_on_a_masked_field_of_the_other_models_tests_the_stored_value() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "INSERT INTO vecs VECTOR (dense, content) VALUES ([1.0, 0.0], 'boss@example.com')",
        "INSERT INTO vecs VECTOR (dense, content) VALUES ([1.0, 0.0], 'alice@example.com')",
        "ALTER TABLE vecs ADD COLUMN content TEXT MASKED WITH EMAIL",
        "CREATE POLICY own ON vecs USING (content <> 'boss@example.com')",
        "ALTER TABLE vecs ENABLE ROW LEVEL SECURITY",
        "CREATE TIMESERIES readings RETENTION 700 d",
        "ALTER TABLE readings ADD COLUMN owner TEXT MASKED WITH EMAIL",
        "INSERT INTO readings (metric, value, tags, timestamp) VALUES ('hidden', 1.5, '{\"owner\":\"boss@example.com\"}', 100)",
        "INSERT INTO readings (metric, value, tags, timestamp) VALUES ('cpu', 1.5, '{\"owner\":\"alice@example.com\"}', 100)",
        "CREATE POLICY own ON readings USING (tags.owner <> 'boss@example.com')",
        "ALTER TABLE readings ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&runtime, "admin", statement);
    }
    for statement in [
        "SELECT metric FROM readings",
        "SELECT metric FROM readings WHERE value > 1",
        "SELECT metric, COUNT(*) FROM readings GROUP BY metric",
    ] {
        let rows = ok(&runtime, "writer", statement);
        assert!(
            rows.contains("cpu") && !rows.contains("hidden"),
            "{statement}: {rows}"
        );
    }
    for statement in [
        "SELECT COUNT(*) AS total FROM readings",
        "SELECT COUNT(*) AS total FROM vecs",
        "SELECT COUNT(*) AS total FROM vecs WHERE dimension = 2",
    ] {
        let count = ok(&runtime, "writer", statement);
        assert!(count.contains("total=1 "), "{statement}: {count}");
    }
}

/// `writer` changes Ana and nothing of Boss.
fn check_changes(runtime: &RedDBRuntime, policy: &str) {
    ok(
        runtime,
        "admin",
        &format!("CREATE POLICY own ON t USING ({policy})"),
    );
    ok(
        runtime,
        "writer",
        "UPDATE side SET tag = t.name FROM t WHERE side.n = t.n",
    );
    let tags = ok(runtime, "admin", "SELECT tag FROM side");
    assert!(tags.contains("one") && tags.contains("Ana"), "{tags}");
    // Whether these are refused or leave the row out, Boss stays as he is.
    for statement in [
        "MERGE INTO t USING side ON t.n = side.n WHEN MATCHED THEN UPDATE SET name = 'merged'",
        "INSERT INTO t (n, name, email) VALUES (1, 'taken', 'x@example.com') ON CONFLICT (n) DO UPDATE SET name = 'taken'",
        "UPDATE t SET name = 'found' WHERE n = 1",
        "DELETE FROM t WHERE n = 1",
        "DELETE FROM t WHERE n IN (SELECT n FROM side WHERE tag = 'one')",
    ] {
        let _ = run(runtime, "writer", statement);
        let rows = without_policies(runtime, "SELECT name FROM t WHERE n = 1");
        assert!(rows.contains("\"Boss\""), "{policy}, {statement}: {rows}");
    }
    ok(
        runtime,
        "writer",
        "UPDATE t SET name = side.tag || '!' FROM side WHERE t.n = side.n",
    );
    // A policy on `n` itself refuses the new value.
    let renumber = !policy.starts_with("n ");
    if renumber {
        ok(runtime, "writer", "UPDATE t SET n = n + 10 WHERE n > 0");
    }
    let rows = without_policies(runtime, "SELECT name, n FROM t");
    assert!(
        rows.contains("\"Boss\"") && rows.contains("n=1 "),
        "{policy}: {rows}"
    );
    assert!(
        rows.contains("\"Ana!\"") && rows.contains("n=12 ") == renumber,
        "{policy}: {rows}"
    );
    ok(runtime, "writer", "DELETE FROM t WHERE n > 0");
    let rows = without_policies(runtime, "SELECT name FROM t");
    assert!(rows.contains("Boss") && !rows.contains("Ana"), "{rows}");
}

#[test]
fn a_change_reaches_only_the_rows_that_a_policy_on_a_masked_column_admits() {
    for policy in ["email <> 'boss@example.com'", "email = 'alice@example.com'"] {
        check_changes(&setup_rows(), policy);
        let runtime = setup_documents(true);
        ok(
            &runtime,
            "admin",
            &format!("CREATE POLICY own ON t USING ({policy})"),
        );
        ok(&runtime, "writer", "UPDATE t SET name = 'Eva' WHERE n > 0");
        let rows = without_policies(&runtime, "SELECT name FROM t");
        assert!(rows.contains("Boss") && rows.contains("Eva"), "{rows}");
        ok(&runtime, "writer", "DELETE FROM t WHERE n > 0");
        let rows = without_policies(&runtime, "SELECT name FROM t");
        assert!(rows.contains("Boss") && !rows.contains("Eva"), "{rows}");
    }
}

/// A policy can look up its rows in another table, by a column that is masked
/// there.
#[test]
fn a_subquery_of_a_row_policy_reads_stored_values() {
    let policies = [
        "email NOT IN (SELECT mail FROM marks WHERE flag = 'blocked')",
        "email IN (SELECT mail FROM marks WHERE flag = 'allowed')",
        "n NOT IN (SELECT n FROM marks WHERE mail = 'boss@example.com')",
        "n IN (SELECT n FROM marks WHERE mail LIKE 'alice%')",
    ];
    let with_marks = |runtime: RedDBRuntime| {
        for statement in [
            "CREATE TABLE marks (n INT PRIMARY KEY, mail TEXT MASKED WITH EMAIL, flag TEXT)",
            "INSERT INTO marks (n, mail, flag) VALUES (1, 'boss@example.com', 'blocked'), (2, 'alice@example.com', 'allowed')",
            "GRANT UNMASK (mail) ON TABLE marks TO trusted",
        ] {
            ok(&runtime, "admin", statement);
        }
        runtime
    };
    let runtime = with_marks(setup_rows());
    check_reads(&runtime, &policies, true);
    check_reads(&with_marks(setup_documents(true)), &policies, true);
    let mails = ok(&runtime, "writer", "SELECT mail FROM marks");
    assert!(
        mails.contains(MASKED) && !mails.contains(RAW) && !mails.contains("boss@"),
        "{mails}"
    );
    // The mask is back after the policy, also in the same statement.
    ok(
        &runtime,
        "admin",
        &format!("CREATE POLICY own ON t USING ({})", policies[0]),
    );
    let both = "SELECT t.name, marks.mail FROM t JOIN marks ON t.n = marks.n";
    let rows = ok(&runtime, "writer", both);
    assert!(rows.contains(MASKED) && !rows.contains(RAW), "{rows}");
    for policy in policies {
        check_changes(&with_marks(setup_rows()), policy);
    }
    // An error does not quote what the policy read.
    ok(&runtime, "admin", "DROP POLICY own ON t");
    ok(
        &runtime,
        "admin",
        "CREATE POLICY own ON t USING (n NOT IN (SELECT CAST(mail AS INT) FROM marks))",
    );
    for statement in ["SELECT name FROM t", "UPDATE t SET name = 'x' WHERE n > 0"] {
        let answer = run(&runtime, "writer", statement).unwrap_or_else(|error| error);
        assert!(
            !answer.contains("boss@") && !answer.contains(RAW),
            "{statement}: {answer}"
        );
    }
}

/// The reads that take another way than a plain `SELECT`.
#[test]
fn the_other_reads_follow_a_row_policy_on_a_masked_column() {
    for runtime in [setup_rows(), setup_documents(true)] {
        for statement in [
            "CREATE VIEW listed AS SELECT n, name FROM t",
            "CREATE POLICY own ON t USING (email <> 'boss@example.com')",
        ] {
            ok(&runtime, "admin", statement);
        }
        // Twice, as the second one can use what the first one left behind.
        for statement in [
            "SELECT name FROM listed",
            "SELECT name FROM listed WHERE n > 0",
            "SELECT side.tag, t.name FROM side LEFT JOIN t ON side.n = t.n",
            "SELECT name FROM (SELECT name, n FROM t) AS d WHERE n > 0",
            "WITH c AS (SELECT name FROM t) SELECT name FROM c",
            "SELECT tag FROM side UNION SELECT name FROM t",
            "SELECT name, ROW_NUMBER() OVER (ORDER BY n) AS place FROM t",
        ]
        .into_iter()
        .flat_map(|statement| [statement, statement])
        {
            let rows = ok(&runtime, "writer", statement);
            assert!(
                rows.contains("Ana") && !rows.contains("Boss"),
                "{statement}: {rows}"
            );
        }
        for (statement, value, expected) in [
            ("SELECT name FROM t WHERE n > $1", 0, true),
            ("SELECT name FROM t WHERE n > $1", 0, true),
            ("SELECT name FROM t WHERE n = $1", 2, true),
            ("SELECT name FROM t WHERE n = $1", 1, false),
            ("SELECT name FROM t WHERE n = $1", 2, true),
        ] {
            let result = as_user("writer", Role::Write, || {
                runtime.execute_query_with_params(statement, &[Value::Integer(value)])
            })
            .expect(statement);
            let rows = seen(&result);
            assert!(
                rows.contains("Ana") == expected && !rows.contains("Boss"),
                "{statement}, {value}: {rows}"
            );
        }
        // Neither a plan nor a search tells about the policy or the hidden row.
        for statement in [
            "EXPLAIN SELECT name FROM t",
            "EXPLAIN SELECT name FROM t WHERE n > 0",
            "EXPLAIN ANALYZE SELECT name FROM t",
            "EXPLAIN ANALYZE SELECT COUNT(*) FROM t",
        ] {
            let answer = run(&runtime, "writer", statement).unwrap_or_else(|error| error);
            assert!(
                !answer.contains("boss@") && !answer.contains("Boss"),
                "{statement}: {answer}"
            );
        }
        let (plan, found, context) = as_user("writer", Role::Write, || {
            (
                runtime.explain_query("SELECT name FROM t"),
                runtime.search_text("boss".into(), None, None, None, None, None, true),
                runtime.search_context(crate::application::SearchContextInput {
                    query: "example.com".to_string(),
                    field: None,
                    vector: None,
                    collections: None,
                    graph_depth: None,
                    graph_max_edges: None,
                    max_cross_refs: None,
                    follow_cross_refs: None,
                    expand_graph: None,
                    global_scan: Some(true),
                    reindex: Some(true),
                    limit: None,
                    min_score: None,
                }),
            )
        });
        assert!(!format!("{:?}", plan.expect("plan")).contains("boss@"));
        assert!(found.expect("text search").matches.is_empty());
        let context = format!("{:?}", context.expect("context search"));
        assert!(!context.contains("Boss"), "{context}");
        ok(
            &runtime,
            "writer",
            "INSERT INTO side (n, tag) SELECT n + 10, name FROM t",
        );
        let copied = ok(&runtime, "admin", "SELECT tag FROM side");
        assert!(
            copied.contains("Ana") && !copied.contains("Boss"),
            "{copied}"
        );
    }
}

/// B-846: a policy found no value in a document that is saved as text, so
/// `NOT` and `IS NULL` admitted every row wherever a rule tests a stored row.
#[test]
fn b846_every_rule_finds_the_fields_of_a_document_saved_as_text() {
    use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
    use crate::application::ports::RuntimeEntityPort;
    for binary in [true, false] {
        for (policy, admits_ana) in [
            ("n = 2", true),
            ("n <> 1", true),
            ("NOT (n = 1)", true),
            ("n NOT IN (1)", true),
            ("COALESCE(n, 2) = 2", true),
            ("n IS NULL", false),
            // The mask takes these out of the query.
            ("NOT (email = 'boss@example.com')", true),
            ("email IS NULL", false),
        ] {
            let place = format!("{policy}, binary {binary}");
            let runtime = setup_documents(binary);
            let mut boss = None;
            let manager = runtime.db().store().get_collection("t").expect("t");
            manager
                .try_scan_for_each(None, usize::MAX, |entity| {
                    let id = entity.logical_id();
                    if boss.is_none_or(|first: crate::storage::EntityId| id.raw() < first.raw()) {
                        boss = Some(id);
                    }
                    true
                })
                .expect("scan");
            let boss = boss.expect("the first document");
            ok(
                &runtime,
                "admin",
                &format!("CREATE POLICY own ON t USING ({policy})"),
            );
            let expected = usize::from(admits_ana);
            let writer = |work: &dyn Fn()| as_user("writer", Role::Write, work);

            let rows = ok(&runtime, "writer", "SELECT name FROM t");
            assert!(!rows.contains("Boss"), "query, {place}: {rows}");
            assert_eq!(rows.contains("Ana"), admits_ana, "query, {place}: {rows}");
            writer(&|| {
                let page = runtime.scan_collection("t", None, 10).expect("scan");
                assert_eq!(
                    (page.total, page.items.len()),
                    (expected, expected),
                    "{place}"
                );
                let one = runtime.get_collection_entity("t", boss).expect("get");
                assert!(one.is_none(), "one document, {place}");
                let changed = runtime.patch_entity(PatchEntityInput {
                    collection: "t".into(),
                    id: boss,
                    payload: crate::json::Value::Object(Default::default()),
                    operations: Vec::new(),
                });
                assert!(
                    matches!(changed, Err(crate::RedDBError::NotFound(_))),
                    "change, {place}"
                );
                let removed = runtime
                    .delete_entity(DeleteEntityInput {
                        collection: "t".into(),
                        id: boss,
                    })
                    .expect("delete");
                assert!(!removed.deleted, "delete, {place}");
            });
            // The same rule decides which documents may be stored.
            let hidden = r#"{"n":1,"name":"Copy","email":"boss@example.com"}"#;
            let insert = format!("INSERT INTO t DOCUMENT VALUES ({hidden})");
            assert!(run(&runtime, "writer", &insert).is_err(), "insert, {place}");
            let all = without_policies(&runtime, "SELECT * FROM t");
            assert!(
                all.contains("Boss") && !all.contains("Copy"),
                "{place}: {all}"
            );

            ok(&runtime, "admin", "ALTER TABLE t ENABLE EVENTS TO changes");
            let sent = as_user("admin", Role::Admin, || {
                runtime.execute_query("EVENTS BACKFILL t TO changes")
            });
            let sent = sent.unwrap_or_else(|error| panic!("backfill, {place}: {error}"));
            assert_eq!(sent.affected_rows as usize, expected, "backfill, {place}");
        }
    }
}

/// A table with a JSON column named `body` is no document.
#[test]
fn b846_a_json_column_named_body_of_a_table_gives_a_policy_no_fields() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE t (id INT PRIMARY KEY, body JSON)",
        r#"INSERT INTO t (id, body) VALUES (1, {"n":1})"#,
        "CREATE POLICY own ON t USING (n = 1)",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
    ] {
        // Refusing a policy on a column that the table lacks is right too.
        if let Err(error) = run(&runtime, "admin", statement) {
            assert!(
                statement.starts_with("CREATE POLICY"),
                "{statement}: {error}"
            );
            return;
        }
    }
    as_user("writer", Role::Write, || {
        let page = runtime.scan_collection("t", None, 10).expect("scan");
        assert_eq!(page.total, 0);
    });
}

/// A list or a plain value has no fields, so a field of it is missing. What is
/// not JSON could hold anything, so no policy admits it.
#[test]
fn b846_no_policy_admits_a_document_that_cannot_be_read() {
    use crate::runtime::rls_injection::entity_passes_rls_action;
    use crate::storage::EntityData;

    let runtime = setup_documents(false);
    let manager = runtime.db().store().get_collection("t").expect("t");
    let mut document = None;
    manager
        .try_scan_for_each(None, usize::MAX, |entity| {
            document = Some(entity.clone());
            false
        })
        .expect("scan");
    let mut document = document.expect("a document");
    for policy in ["n IS NULL", "NOT (n = 1)", "COALESCE(n, 2) = 2"] {
        ok(
            &runtime,
            "admin",
            &format!("CREATE POLICY own ON t USING ({policy})"),
        );
        for (body, admitted) in [
            ("[1, 2]", true),
            ("7", true),
            ("{}", true),
            (r#"{"n":1}"#, false),
            (r#"{"n":1"#, false),
            ("", false),
        ] {
            let EntityData::Row(row) = &mut document.data else {
                panic!("a document is a row");
            };
            let fields = row.named.as_mut().expect("named fields");
            fields.insert("body".into(), Value::Json(body.as_bytes().to_vec()));
            let passes = as_user("writer", Role::Write, || {
                let action = reddb_rql::ast::PolicyAction::Select;
                entity_passes_rls_action(&runtime, "t", action, &document)
            });
            assert_eq!(passes.expect("test"), admitted, "{policy}: {body}");
        }
        ok(&runtime, "admin", "DROP POLICY own ON t");
    }
}

/// The document after an `UPDATE` has to satisfy the policy as well.
#[test]
fn b846_an_update_cannot_store_a_document_that_the_policy_forbids() {
    for binary in [true, false] {
        for (policy, change) in [
            ("n <> 1", "n = 1"),
            ("NOT (n = 1)", "n = 1"),
            ("n NOT IN (1)", "n = 1"),
            ("COALESCE(n, 2) = 2", "n = 1"),
            // The mask takes this one out of the query.
            (
                "NOT (email = 'boss@example.com')",
                "email = 'boss@example.com'",
            ),
        ] {
            let place = format!("{policy}, binary {binary}");
            let runtime = setup_documents(binary);
            ok(
                &runtime,
                "admin",
                &format!("CREATE POLICY own ON t USING ({policy})"),
            );
            // The control: this user can change this document.
            ok(
                &runtime,
                "trusted",
                "UPDATE t SET note = 'seen' WHERE name = 'Ana'",
            );
            let update = format!("UPDATE t SET {change} WHERE name = 'Ana'");
            let answer = run(&runtime, "trusted", &update);
            assert!(answer.is_err(), "{place}: {answer:?}");
            let stored =
                without_policies(&runtime, "SELECT name, n, email, note FROM t WHERE n = 2");
            assert!(
                stored.contains("Ana") && stored.contains(RAW) && stored.contains("seen"),
                "{place}: {stored}"
            );
        }
    }
}

/// The document that a new one conflicts with can be hidden from the caller.
/// `DO SELECT` works on tables only.
#[test]
fn b846_a_conflict_does_not_change_a_hidden_document() {
    let insert = r#"INSERT INTO t DOCUMENT VALUES ({"n":3,"name":"Boss","email":"new@example.com"}) ON CONFLICT (name) DO UPDATE SET note = 'taken'"#;
    for binary in [true, false] {
        for policy in [
            "n <> 1",
            "NOT (n = 1)",
            "n NOT IN (1)",
            "NOT (email = 'boss@example.com')",
        ] {
            let place = format!("{policy}, binary {binary}");
            let runtime = setup_documents(binary);
            for statement in [
                "CREATE UNIQUE INDEX one_name ON t (name) USING HASH",
                &format!("CREATE POLICY own ON t USING ({policy})"),
            ] {
                ok(&runtime, "admin", statement);
            }
            let answer = run(&runtime, "trusted", insert);
            let stored = without_policies(&runtime, "SELECT n, name, note FROM t");
            assert!(!stored.contains("taken"), "{place}: {answer:?}, {stored}");
            // The control: without the policy the same statement changes it.
            ok(
                &runtime,
                "admin",
                "ALTER TABLE t DISABLE ROW LEVEL SECURITY",
            );
            ok(&runtime, "trusted", insert);
            let stored = ok(&runtime, "admin", "SELECT n, name, note FROM t");
            assert!(stored.contains("taken"), "{place}: {stored}");
        }
    }
}

/// A policy whose condition joins a view admits the rows that the condition
/// names, however the view is written (B-911).
#[test]
fn b911_a_policy_that_joins_a_view_admits_only_its_rows() {
    const VIEWS: [(&str, &str); 3] = [
        ("plain_v", "SELECT o_id, n FROM base WHERE o_id IN (7, 9)"),
        (
            "join_as",
            "SELECT b.o_id AS o_id, b.n AS n FROM base b JOIN s ON s.w = b.o_id",
        ),
        (
            "join_v",
            "SELECT b.o_id, b.n FROM base b JOIN s ON s.w = b.o_id",
        ),
    ];
    const CASES: [(&str, &[i64]); 5] = [
        ("id IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n)", &[1, 3]),
        (
            "id NOT IN (SELECT y.n FROM s JOIN {} y ON s.id = y.n)",
            &[2],
        ),
        (
            "id IN (SELECT s.id FROM s LEFT JOIN {} y ON s.id = y.n WHERE y.n IS NULL)",
            &[2],
        ),
        (
            "id NOT IN (SELECT COALESCE(y.n, 0) FROM s LEFT JOIN {} y ON s.id = y.n)",
            &[2],
        ),
        ("(SELECT COUNT(*) FROM s JOIN {} y ON s.id = y.n) = 0", &[]),
    ];
    let ids = |runtime: &RedDBRuntime, name: &str, role: Role, sql: &str| -> Vec<i64> {
        let result = as_user(name, role, || runtime.execute_query(sql))
            .unwrap_or_else(|error| panic!("{name} {sql}: {error}"));
        let mut ids: Vec<i64> = result
            .result
            .records
            .iter()
            .map(|row| match row.get("id") {
                Some(Value::Integer(id)) => *id,
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    };

    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE base (o_id INT, n INT)",
        "INSERT INTO base (o_id, n) VALUES (7, 1), (8, 2), (9, 3), (10, 3)",
        "CREATE TABLE s (id INT, w INT)",
        "INSERT INTO s (id, w) VALUES (1, 7), (2, 9), (3, 11)",
    ] {
        ok(&runtime, "admin", statement);
    }
    let mut wrong = Vec::new();
    for (view, select) in VIEWS {
        ok(
            &runtime,
            "admin",
            &format!("CREATE VIEW {view} AS {select}"),
        );
        for (number, (condition, admitted)) in CASES.into_iter().enumerate() {
            let table = format!("{view}_{number}");
            let condition = condition.replace("{}", view);
            for statement in [
                format!("CREATE TABLE {table} (id INT, mark INT)"),
                format!("INSERT INTO {table} (id, mark) VALUES (1, 0), (2, 0), (3, 0)"),
                format!("CREATE POLICY own ON {table} USING ({condition})"),
                format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            ] {
                ok(&runtime, "admin", &statement);
            }
            let select = format!("SELECT id FROM {table}");
            let read = ids(&runtime, "writer", Role::Write, &select);
            ok(&runtime, "writer", &format!("UPDATE {table} SET mark = 1"));
            ok(
                &runtime,
                "writer",
                &format!("DELETE FROM {table} WHERE mark = 0"),
            );
            ok(
                &runtime,
                "admin",
                &format!("ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"),
            );
            let all = ids(&runtime, "admin", Role::Admin, &select);
            let select = format!("SELECT id FROM {table} WHERE mark = 1");
            let changed = ids(&runtime, "admin", Role::Admin, &select);
            if read != admitted || changed != admitted || all != [1, 2, 3] {
                wrong.push(format!(
                    "{condition}: read {read:?}, changed {changed:?}, left {all:?}, admitted {admitted:?}"
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{}",
        wrong.join(
            "
"
        )
    );
}
