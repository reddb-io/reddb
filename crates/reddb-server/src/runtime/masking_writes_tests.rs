use super::super::masking::tests::{
    as_user, seen, setup_auth_runtime, setup_documents, MASKED, RAW,
};
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{Role, UserId};
use crate::runtime::RedDBRuntime;
use reddb_types::Value;

type User = (&'static str, Role);
const ADMIN: User = ("admin", Role::Admin);
const WRITER: User = ("writer", Role::Write);

fn run(runtime: &RedDBRuntime, (name, role): User, statement: &str) -> Result<String, String> {
    as_user(name, role, || runtime.execute_query(statement))
        .map(|result| seen(&result))
        .map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, user: User, statement: &str) -> String {
    run(runtime, user, statement).unwrap_or_else(|error| panic!("{} {statement}: {error}", user.0))
}

fn refused(runtime: &RedDBRuntime, user: User, statement: &str, reason: &str) {
    match run(runtime, user, statement) {
        Ok(rows) => panic!("{} {statement} is not refused: {rows}", user.0),
        Err(error) => assert!(error.contains(reason), "{} {statement}: {error}", user.0),
    }
}

/// `people` and `others` with a masked `email`, and `copies` without a mask.
fn setup_tables(runtime: &RedDBRuntime) {
    for statement in [
        "CREATE TABLE people (n INT PRIMARY KEY, email TEXT MASKED WITH EMAIL, note TEXT, total INT)",
        "CREATE TABLE others (n INT PRIMARY KEY, email TEXT MASKED WITH EMAIL, note TEXT, total INT)",
        "CREATE TABLE copies (n INT PRIMARY KEY, note TEXT)",
        "INSERT INTO people (n, email, note, total) VALUES (1, 'alice@example.com', 'one', 1), (2, 'alice@example.com', 'two', 2)",
        "INSERT INTO others (n, email, note, total) VALUES (1, 'alice@example.com', 'three', 3)",
        "INSERT INTO copies (n, note) VALUES (1, 'four'), (2, 'five')",
        "CREATE VIEW people_view AS SELECT n, email FROM people",
    ] {
        ok(runtime, ADMIN, statement);
    }
}

/// What is stored, as an administrator reads it.
fn stored(runtime: &RedDBRuntime, tables: &[&str]) -> Vec<String> {
    let mut rows = Vec::new();
    for table in tables {
        let all = as_user("admin", Role::Admin, || {
            runtime.execute_query(&format!("SELECT * FROM {table}"))
        })
        .expect("stored");
        for record in &all.result.records {
            let mut row: Vec<String> = record
                .iter_fields()
                .filter(|(name, _)| ["n", "email", "note", "total"].contains(&name.as_ref()))
                .map(|(name, value)| format!("{name}={}", value.to_json().to_string_compact()))
                .collect();
            row.sort();
            rows.push(format!("{table}: {}", row.join(" ")));
        }
    }
    rows.sort();
    rows
}

const COPIES: &[&str] = &[
    "UPDATE people SET note = email WHERE n = 1",
    "UPDATE people SET note = people.email WHERE n = 1",
    "UPDATE people SET note = PEOPLE.EMAIL WHERE n = 1",
    "UPDATE people SET note = LOWER(email) WHERE n = 1",
    "UPDATE people SET note = zz.email WHERE n = 1",
    "UPDATE people SET note = a.b.email WHERE n = 1",
    "UPDATE people SET note = copies.email WHERE n = 1",
    "UPDATE people SET note = CONCAT(zz.email, '') WHERE n = 1",
    "UPDATE people SET note = CASE WHEN zz.email LIKE 'alice%' THEN 'yes' ELSE 'no' END",
    "DELETE FROM people WHERE LOWER(zz.email) = 'alice@example.com'",
    "UPDATE people SET note = 'x' WHERE zz.email LIKE 'alice%'",
    "INSERT INTO people (n, email, note) VALUES (1, 'z', 'z') ON CONFLICT (n) DO UPDATE SET note = zz.email",
    "UPDATE people SET note = note || email",
    "UPDATE people SET note = CASE WHEN n = 1 THEN email ELSE note END",
    "UPDATE people SET note = CASE WHEN email LIKE 'alice%' THEN 'yes' ELSE 'no' END",
    "UPDATE people SET note = 'x', email = email",
    "UPDATE people SET email = UPPER(email)",
    "UPDATE copies SET note = p.email FROM people p WHERE copies.n = p.n",
    "UPDATE people SET note = o.email FROM others o WHERE people.n = o.n",
    "MERGE INTO copies c USING people p ON c.n = p.n WHEN MATCHED THEN UPDATE SET note = p.email WHEN NOT MATCHED THEN INSERT (n, note) VALUES (p.n, p.note)",
    "INSERT INTO people (n, email, note) VALUES (1, 'z', 'z') ON CONFLICT (n) DO UPDATE SET note = email",
    "INSERT INTO people (n, email, note) VALUES (1, 'z', 'z') ON CONFLICT (n) DO UPDATE SET note = people.email",
    "INSERT INTO people (n, email, note) SELECT n, email, note FROM people ON CONFLICT (n) DO UPDATE SET email = EXCLUDED.email",
    "INSERT INTO people (n, email, note) SELECT n, email, note FROM others ON CONFLICT (n) DO UPDATE SET email = EXCLUDED.email",
    "INSERT INTO people (n, email, note) SELECT n, LOWER(email) AS low, note FROM others ON CONFLICT (n) DO UPDATE SET email = EXCLUDED.email",
    "INSERT INTO people (n, email) SELECT n, email FROM people_view ON CONFLICT (n) DO UPDATE SET email = EXCLUDED.email",
];

/// Statements that read no masked column, or read one as every query does.
const PLAIN_WRITES: &[&str] = &[
    "UPDATE people SET note = 'x' WHERE n = 1",
    "UPDATE people SET note = UPPER(note), total = total + 1",
    "UPDATE copies SET note = p.note FROM people p WHERE copies.n = p.n",
    "INSERT INTO people (n, email, note) VALUES (2, 'new@example.com', 'n') ON CONFLICT (n) DO UPDATE SET email = EXCLUDED.email, note = EXCLUDED.note",
    "INSERT INTO people (n, note) SELECT n, note FROM others ON CONFLICT (n) DO UPDATE SET note = EXCLUDED.note",
    "UPDATE people SET email = 'other@example.com' WHERE n = 2",
];

#[test]
fn a_write_does_not_copy_a_masked_column() {
    let (runtime, _auth) = setup_auth_runtime();
    setup_tables(&runtime);
    let tables = ["people", "others", "copies"];
    let before = stored(&runtime, &tables);
    for statement in COPIES {
        refused(&runtime, WRITER, statement, "masked for you");
        assert_eq!(stored(&runtime, &tables), before, "{statement}");
    }
    // The engine cannot run these yet. Whoever adds them must keep the mask.
    for statement in [
        "UPDATE people SET note = (SELECT email FROM people WHERE n = 2) WHERE n = 1",
        "UPDATE copies SET note = (SELECT email FROM people WHERE n = 2) WHERE n = 1",
        "UPDATE people SET note = (SELECT people.email) WHERE n = 1",
        "INSERT INTO people (n, email, note) VALUES (1, 'z', 'z') ON CONFLICT (n) DO UPDATE SET note = (SELECT email FROM people WHERE n = 2)",
    ] {
        let _ = run(&runtime, WRITER, statement);
        for row in stored(&runtime, &tables) {
            let note = row.split("note=").nth(1).unwrap_or_default();
            assert!(!note.contains(RAW), "{statement}: {row}");
        }
    }
    for returning in ["*", "email"] {
        let statement = format!("INSERT INTO people (n, email, note) VALUES (1, 'z', 'z') ON CONFLICT (n) DO SELECT RETURNING {returning}");
        let row = ok(&runtime, WRITER, &statement);
        assert!(
            !row.contains(RAW) && row.contains(MASKED),
            "{statement}: {row}"
        );
    }
    for statement in PLAIN_WRITES {
        ok(&runtime, WRITER, statement);
    }
    let people = stored(&runtime, &["people"]).join("\n");
    assert!(
        people.contains(RAW) && people.contains("other@example.com"),
        "{people}"
    );
    assert!(!people.contains("***"), "{people}");
    // Copying what the caller sees anyway stays allowed.
    ok(
        &runtime,
        WRITER,
        "INSERT INTO copies (n, note) SELECT 7, email FROM people WHERE n = 1",
    );
    let copies = stored(&runtime, &["copies"]).join("\n");
    assert!(copies.contains(MASKED) && !copies.contains(RAW), "{copies}");

    // Administrators and holders of UNMASK write as before.
    ok(
        &runtime,
        ADMIN,
        "GRANT UNMASK (email) ON TABLE people TO writer",
    );
    for user in [WRITER, ADMIN] {
        ok(&runtime, user, "UPDATE people SET note = email WHERE n = 1");
        ok(&runtime, user, "INSERT INTO people (n, email, note) VALUES (1, 'z', 'z') ON CONFLICT (n) DO UPDATE SET note = people.email");
    }
    refused(
        &runtime,
        WRITER,
        "UPDATE others SET note = email WHERE n = 1",
        "masked for you",
    );
}

/// How many rows such a write changes would confirm a guess.
#[test]
fn a_write_does_not_choose_rows_by_a_masked_column() {
    let (runtime, _auth) = setup_auth_runtime();
    setup_tables(&runtime);
    ok(
        &runtime,
        ADMIN,
        "CREATE INDEX people_email ON people (email) USING HASH",
    );
    let tables = ["people", "others", "copies"];
    let before = stored(&runtime, &tables);
    let conditions = [
        "email = 'alice@example.com'",
        "email = 'nobody'",
        "email LIKE 'al%'",
        "EMAIL LIKE 'al%'",
        "people.email LIKE 'al%'",
        "PEOPLE.email LIKE 'al%'",
        "UPPER(email) = 'ALICE@EXAMPLE.COM'",
        "n = 1 AND NOT (email <> 'alice@example.com')",
        "email IN ('alice@example.com')",
        "email BETWEEN 'a' AND 'b'",
        "email IS NOT NULL",
        "note = email",
        "CASE WHEN email LIKE 'al%' THEN 1 ELSE 0 END = 1",
        "email IN (SELECT note FROM copies)",
    ];
    let mut statements = Vec::new();
    for condition in conditions {
        statements.extend([
            format!("UPDATE people SET note = 'x' WHERE {condition}"),
            format!("DELETE FROM people WHERE {condition}"),
        ]);
    }
    for condition in &conditions[..8] {
        statements.push(format!("INSERT INTO people (n, note) VALUES (1, 'z') ON CONFLICT (n) DO UPDATE SET note = 'x' WHERE {condition}"));
    }
    statements.extend(
        [
            "UPDATE people SET note = 'x' ORDER BY email LIMIT 1",
            "UPDATE people SET note = 'x' ORDER BY n, email DESC LIMIT 1",
            "UPDATE copies SET note = 'x' FROM people p WHERE copies.n = p.n AND p.email = 'alice@example.com'",
            "UPDATE people SET note = 'x' FROM copies c WHERE c.n = people.n AND people.email = 'alice@example.com'",
            "DELETE FROM copies USING people p WHERE copies.n = p.n AND p.email = 'alice@example.com'",
            "DELETE FROM people USING copies c WHERE c.n = people.n AND people.email = 'alice@example.com'",
            "MERGE INTO copies c USING people p ON c.n = p.n AND p.email = 'alice@example.com' WHEN MATCHED THEN UPDATE SET note = 'x' WHEN NOT MATCHED THEN INSERT (n, note) VALUES (p.n, 'x')",
            "MERGE INTO people p USING copies c ON c.n = p.n AND p.email = 'alice@example.com' WHEN MATCHED THEN UPDATE SET note = 'x' WHEN NOT MATCHED THEN INSERT (n, note) VALUES (c.n, 'x')",
        ]
        .map(str::to_string),
    );
    for statement in &statements {
        refused(
            &runtime,
            WRITER,
            statement,
            "which is masked for you; it needs UNMASK",
        );
        assert_eq!(stored(&runtime, &tables), before, "{statement}");
    }

    // Only `EXISTS` can take a column from the row that is deleted.
    for condition in [
        "people.email = 'alice@example.com'",
        "people.email = 'nobody'",
        "email > 'al' AND email < 'am'",
    ] {
        for exists in ["EXISTS", "NOT EXISTS"] {
            let statement = format!(
                "DELETE FROM people WHERE {exists} (SELECT 1 FROM copies WHERE copies.n = 1 AND {condition})"
            );
            refused(&runtime, WRITER, &statement, "masked for you");
            assert_eq!(stored(&runtime, &tables), before, "{statement}");
        }
    }

    // A subquery sees the masked text, so it confirms nothing.
    let affected = |user: User, statement: &str| {
        as_user(user.0, user.1, || runtime.execute_query(statement))
            .unwrap_or_else(|error| panic!("{} {statement}: {error}", user.0))
            .affected_rows
    };
    let nested =
        "UPDATE copies SET note = 'x' WHERE n IN (SELECT n FROM people WHERE email LIKE 'al%')";
    assert_eq!(affected(WRITER, nested), 0);
    // A policy may use the column: the user did not write it.
    for statement in [
        "CREATE POLICY own_mail ON people USING (email IS NOT NULL)",
        "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    let by_id = "UPDATE people SET note = 'mine' WHERE n = 1 AND note = 'one'";
    assert_eq!(affected(WRITER, by_id), 1);
    ok(
        &runtime,
        ADMIN,
        "ALTER TABLE people DISABLE ROW LEVEL SECURITY",
    );
    // Without a mask, or with UNMASK, the column selects rows as before.
    ok(
        &runtime,
        WRITER,
        "UPDATE copies SET note = 'x' WHERE note = 'four'",
    );
    ok(
        &runtime,
        ADMIN,
        "GRANT UNMASK (email) ON TABLE people TO writer",
    );
    let by_mail = "UPDATE people SET note = 'x' WHERE email = 'alice@example.com'";
    for user in [WRITER, ADMIN] {
        assert_eq!(affected(user, by_mail), 2, "{}", user.0);
    }
    refused(
        &runtime,
        WRITER,
        "DELETE FROM others WHERE email LIKE 'al%'",
        "masked for you",
    );
}

/// `FOR UPDATE` needs the right to change the table, not to read its columns.
#[test]
fn a_row_with_a_masked_first_column_can_be_locked() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE keyed (email TEXT MASKED WITH EMAIL, n INT PRIMARY KEY)",
        "INSERT INTO keyed (email, n) VALUES ('alice@example.com', 1)",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    let query = reddb_rql::modes::parse_multi("SELECT * FROM keyed WHERE n = 1").expect("query");
    let rows = as_user(WRITER.0, WRITER.1, || {
        runtime.select_for_update(&query, None, false)
    })
    .expect("a writer may lock the row");
    let rows = seen(&rows);
    assert!(rows.contains(MASKED) && !rows.contains(RAW), "{rows}");
    as_user("analyst", Role::Read, || {
        runtime.select_for_update(&query, None, false)
    })
    .expect_err("a reader may not");
}

#[test]
fn a_write_does_not_choose_rows_by_a_masked_field_of_a_document() {
    for binary in [true, false] {
        let (runtime, _auth) = setup_auth_runtime();
        setup_documents(&runtime, binary);
        // The fields of a row come in any order.
        let bodies = || {
            let rows = ok(&runtime, ADMIN, "SELECT body FROM docs");
            let mut fields: Vec<_> = rows.split_whitespace().map(str::to_string).collect();
            fields.sort();
            fields
        };
        let before = bodies();
        for condition in [
            "email LIKE 'al%'",
            "body.email LIKE 'al%'",
            "docs.body.email LIKE 'al%'",
            "JSON_EXTRACT(body, '$.email') = 'x'",
            "body LIKE '%alice%'",
        ] {
            for statement in [
                format!("UPDATE docs SET note = 'x' WHERE {condition}"),
                format!("DELETE FROM docs WHERE {condition}"),
            ] {
                refused(&runtime, WRITER, &statement, "masked for you");
            }
        }
        assert_eq!(bodies(), before);
        for statement in [
            "UPDATE docs SET note = 'mine' WHERE body.n = 1",
            "UPDATE docs SET note = body.contact.city WHERE docs.body.n = 2",
            "DELETE FROM docs WHERE body.note = 'mine'",
        ] {
            ok(&runtime, WRITER, statement);
        }
        let left = ok(&runtime, ADMIN, "SELECT body FROM docs");
        assert!(left.contains("4222") && !left.contains("4111"), "{left}");
    }
}

#[test]
fn a_write_does_not_copy_a_masked_field_of_a_document() {
    for binary in [true, false] {
        let (runtime, _auth) = setup_auth_runtime();
        setup_documents(&runtime, binary);
        ok(&runtime, ADMIN, "CREATE UNIQUE INDEX docs_n ON docs (n)");
        for statement in [
            "UPDATE docs SET note = email WHERE n = 1",
            "UPDATE docs SET note = body.email WHERE n = 1",
            "UPDATE docs SET note = docs.body.email WHERE n = 1",
            "UPDATE docs SET note = body WHERE n = 1",
            "UPDATE docs SET note = JSON_EXTRACT(body, '$.email') WHERE n = 1",
            "INSERT INTO docs DOCUMENT VALUES ({\"n\":1,\"note\":\"z\"}) ON CONFLICT (n) DO UPDATE SET note = email",
            "INSERT INTO docs DOCUMENT VALUES ({\"n\":1,\"note\":\"z\"}) ON CONFLICT (n) DO UPDATE SET note = docs.email",
        ] {
            refused(&runtime, WRITER, statement, "masked for you");
        }
        ok(
            &runtime,
            WRITER,
            "UPDATE docs SET note = 'mine' WHERE n = 1",
        );
        let bodies = ok(&runtime, ADMIN, "SELECT body FROM docs");
        assert!(
            bodies.contains(RAW) && !bodies.contains("***"),
            "{binary}: {bodies}"
        );
    }
}

#[test]
fn events_do_not_carry_a_masked_column() {
    let (runtime, _auth) = setup_auth_runtime();
    setup_tables(&runtime);
    setup_documents(&runtime, true);
    for statement in [
        "ALTER TABLE people ENABLE EVENTS TO seen_events",
        "ALTER TABLE people ENABLE EVENTS (INSERT) TO seen_events REDACT (note)",
        "ALTER TABLE people ADD SUBSCRIPTION s1 TO seen_events",
        "ALTER TABLE docs ENABLE EVENTS TO seen_events",
        "ALTER TABLE docs ENABLE EVENTS TO seen_events REDACT (email)",
        "ALTER TABLE docs ENABLE EVENTS TO seen_events REDACT (email, body.note)",
        "CREATE TABLE fresh (n INT PRIMARY KEY, email TEXT MASKED WITH EMAIL) WITH EVENTS TO seen_events",
    ] {
        refused(&runtime, WRITER, statement, "masked for you");
    }
    assert!(run(&runtime, ADMIN, "SELECT * FROM fresh").is_err());
    let write = |table: &str| {
        ok(
            &runtime,
            ADMIN,
            &format!("UPDATE {table} SET note = 'changed' WHERE n = 1"),
        );
        ok(&runtime, WRITER, "SELECT * FROM seen_events")
    };
    for (statement, table) in [
        (
            "ALTER TABLE people ENABLE EVENTS TO seen_events REDACT (email)",
            "people",
        ),
        (
            "ALTER TABLE people ENABLE EVENTS TO seen_events REDACT (EMAIL)",
            "people",
        ),
        (
            "ALTER TABLE people ENABLE EVENTS TO seen_events REDACT (*)",
            "people",
        ),
        (
            "ALTER TABLE docs ENABLE EVENTS TO seen_events REDACT (email, card)",
            "docs",
        ),
        (
            "ALTER TABLE docs ENABLE EVENTS TO seen_events REDACT (body)",
            "docs",
        ),
        (
            "ALTER TABLE docs ENABLE EVENTS TO seen_events REDACT (body.email, body.card)",
            "docs",
        ),
    ] {
        ok(&runtime, WRITER, statement);
        let events = write(table);
        assert!(events.contains("REDACTED"), "{statement}: {events}");
        assert!(
            !events.contains(RAW) && !events.contains("4111"),
            "{statement}: {events}"
        );
    }
    // Nor can the redaction be taken away afterwards.
    ok(
        &runtime,
        ADMIN,
        "ALTER TABLE people ENABLE EVENTS TO seen_events REDACT (email)",
    );
    refused(
        &runtime,
        WRITER,
        "ALTER TABLE people ENABLE EVENTS TO seen_events",
        "masked for you",
    );
    assert!(!write("people").contains(RAW));
    ok(
        &runtime,
        WRITER,
        "ALTER TABLE copies ENABLE EVENTS TO seen_events",
    );
    ok(
        &runtime,
        ADMIN,
        "ALTER TABLE people ENABLE EVENTS TO admin_events",
    );
}

/// `REDACT` takes the value out of the event, however the field is named.
#[test]
fn redact_removes_the_value() {
    const ROW: &str =
        "INSERT INTO t (id, n, email, note) VALUES ('k', 1, 'alice@example.com', 'x')";
    const DOCUMENT: &str =
        "INSERT INTO t DOCUMENT VALUES ({\"n\":1,\"email\":\"alice@example.com\",\"note\":\"x\"})";
    const NESTED: &str = "INSERT INTO t DOCUMENT VALUES ({\"n\":1,\"note\":\"x\",\"list\":[{\"email\":\"alice@example.com\"},{\"email\":\"alice@example.com\"}]})";
    const NAMED: &str =
        "INSERT INTO t (id, n, email, note) VALUES ('alice@example.com', 1, 'e', 'x')";
    let cases: &[(&str, &str, bool)] = &[
        (ROW, "email", false),
        (ROW, "EMAIL", false),
        (ROW, "*", false),
        (ROW, "note", true),
        (NAMED, "id", false),
        (NAMED, "*", false),
        (DOCUMENT, "email", false),
        (DOCUMENT, "Email", false),
        (DOCUMENT, "*", false),
        (DOCUMENT, "body", false),
        (DOCUMENT, "BODY.email", false),
        (DOCUMENT, "note", true),
        (NESTED, "list.email", false),
        (NESTED, "body.list.*.EMAIL", false),
        (NESTED, "email", true),
    ];
    for (insert, redact, shown) in cases {
        for binary in [true, false] {
            let runtime = RedDBRuntime::in_memory().expect("runtime");
            let run = |statement: &str| {
                let result = runtime.execute_query(statement);
                seen(&result.unwrap_or_else(|error| panic!("{statement}: {error}")))
            };
            let document = insert.contains("DOCUMENT");
            let row = if document {
                run(&format!(
                    "SET CONFIG storage.binary_document_body = {binary}"
                ));
                run("CREATE DOCUMENT t");
                "body.n = 1"
            } else {
                run("CREATE TABLE t (id TEXT, n INT, email TEXT, note TEXT)");
                "n = 1"
            };
            run(&format!(
                "ALTER TABLE t ENABLE EVENTS TO q REDACT ({redact})"
            ));
            run(insert);
            run(&format!("UPDATE t SET note = 'y' WHERE {row}"));
            run(&format!("DELETE FROM t WHERE {row}"));
            let events = run("SELECT * FROM q");
            assert!(
                events.contains("REDACTED") && events.contains("delete"),
                "{insert} {redact}: {events}"
            );
            assert_eq!(events.contains(RAW), *shown, "{insert} {redact}: {events}");
        }
    }
}

/// The value stays in the rows, so nothing but UNMASK lifts its mask.
#[test]
fn only_unmask_lifts_a_mask() {
    for policies in [false, true] {
        let (runtime, auth) = setup_auth_runtime();
        setup_tables(&runtime);
        setup_documents(&runtime, true);
        if policies {
            auth.set_enforcement_mode(
                crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
            );
            for (user, policy) in [("writer", "all"), ("admin", "all")] {
                let all = Policy::from_json_str(
                    r#"{"id":"all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
                )
                .expect("policy");
                auth.put_policy(all).expect("put");
                auth.attach_policy(PrincipalRef::User(UserId::platform(user)), policy)
                    .expect("attach");
            }
        }
        let masked = || {
            for table in ["people", "docs"] {
                let rows = ok(&runtime, WRITER, &format!("SELECT * FROM {table}"));
                assert!(
                    !rows.contains(RAW) && rows.contains(MASKED),
                    "{table}: {rows}"
                );
            }
        };
        for table in ["people", "docs"] {
            for change in [
                "ALTER COLUMN email DROP MASKED",
                "ALTER COLUMN email SET MASKED WITH LAST(64)",
                "DROP COLUMN email",
                "DROP COLUMN EMAIL",
                "RENAME COLUMN email TO contact",
                "ADD COLUMN extra TEXT, DROP COLUMN email",
            ] {
                let statement = format!("ALTER TABLE {table} {change}");
                refused(&runtime, WRITER, &statement, "needs UNMASK");
                masked();
            }
            // Not even an administrator leaves the value behind by accident.
            for change in ["DROP COLUMN email", "RENAME COLUMN email TO contact"] {
                let statement = format!("ALTER TABLE {table} {change}");
                refused(&runtime, ADMIN, &statement, "first remove the mask");
                masked();
            }
        }
        ok(&runtime, WRITER, "ALTER TABLE people ADD COLUMN extra TEXT");
        ok(
            &runtime,
            WRITER,
            "ALTER TABLE people RENAME COLUMN extra TO extra2",
        );
        ok(&runtime, WRITER, "ALTER TABLE people DROP COLUMN extra2");
        ok(
            &runtime,
            WRITER,
            "ALTER TABLE copies ALTER COLUMN note SET MASKED WITH NULL",
        );
        ok(
            &runtime,
            ADMIN,
            "ALTER TABLE people ALTER COLUMN email SET MASKED WITH EMAIL",
        );
        masked();
        ok(
            &runtime,
            ADMIN,
            "GRANT UNMASK (email) ON TABLE people TO writer",
        );
        ok(
            &runtime,
            WRITER,
            "ALTER TABLE people ALTER COLUMN email DROP MASKED",
        );
        let drop_email = "ALTER TABLE people DROP COLUMN email";
        refused(&runtime, ADMIN, drop_email, "view 'people_view'");
        ok(&runtime, ADMIN, "DROP VIEW people_view");
        ok(&runtime, ADMIN, drop_email);
        ok(
            &runtime,
            ADMIN,
            "ALTER TABLE docs ALTER COLUMN email DROP MASKED, DROP COLUMN email",
        );
    }
}

/// A materialized view keeps what its owner could read. Who may not see it
/// all is refused, also when the mask is newer than the view.
#[test]
fn a_view_does_not_show_a_masked_column() {
    const READER: User = ("analyst", Role::Read);
    let (runtime, _auth) = setup_auth_runtime();
    setup_tables(&runtime);
    setup_documents(&runtime, true);
    let holding = [
        ("star", "SELECT * FROM people"),
        ("plain", "SELECT n, email FROM people"),
        ("renamed", "SELECT n, p.email AS contact FROM people p"),
        ("computed", "SELECT n, UPPER(email) AS loud FROM people"),
        (
            "grouped",
            "SELECT email, COUNT(*) AS c FROM people GROUP BY email",
        ),
        (
            "joined",
            "SELECT * FROM copies c JOIN people p ON p.n = c.n",
        ),
        (
            "united",
            "SELECT note FROM copies UNION SELECT email FROM people",
        ),
        ("nested", "SELECT e FROM (SELECT email AS e FROM people) t"),
        (
            "scalar",
            "SELECT n, (SELECT email FROM people WHERE n = 1) AS e FROM copies",
        ),
        ("through", "SELECT * FROM people_view"),
        ("body", "SELECT body FROM docs"),
        ("path", "SELECT body.email AS e FROM docs"),
        ("again", "SELECT * FROM v_star"),
    ];
    let free = [
        ("other", "SELECT n, note FROM people"),
        ("counted", "SELECT COUNT(*) AS c FROM people"),
        ("copied", "SELECT * FROM copies"),
        ("doc", "SELECT n FROM docs"),
    ];
    for (name, body) in holding.iter().chain(&free) {
        ok(
            &runtime,
            ADMIN,
            &format!("CREATE MATERIALIZED VIEW v_{name} AS {body}"),
        );
        ok(
            &runtime,
            ADMIN,
            &format!("REFRESH MATERIALIZED VIEW v_{name}"),
        );
    }
    ok(
        &runtime,
        ADMIN,
        "CREATE VIEW over_star AS SELECT * FROM v_star",
    );
    let gate = |(user, role): User, view: &str| {
        as_user(user, role, || {
            runtime.check_collection_privilege(reddb_rql::ast::PolicyAction::Select, view)
        })
    };
    for (name, _) in &holding {
        let all = format!("SELECT * FROM v_{name}");
        let rows = ok(&runtime, ADMIN, &all).to_ascii_lowercase();
        assert!(rows.contains(RAW), "{name}: {rows}");
        for user in [READER, WRITER] {
            refused(&runtime, user, &all, "needs UNMASK");
            assert!(gate(user, &format!("v_{name}")).is_err(), "{name}");
        }
        gate(ADMIN, &format!("v_{name}")).expect("an administrator reads it");
    }
    for (name, _) in &free {
        for user in [READER, WRITER] {
            let rows = ok(&runtime, user, &format!("SELECT * FROM v_{name}"));
            assert!(!rows.is_empty() && !rows.contains(RAW), "{name}: {rows}");
            gate(user, &format!("v_{name}")).unwrap_or_else(|error| panic!("{name}: {error}"));
        }
    }
    for statement in [
        "SELECT * FROM V_STAR",
        "SELECT n FROM v_star",
        "SELECT COUNT(*) FROM v_star",
        "SELECT * FROM (SELECT * FROM v_star) t",
        "SELECT c.n FROM copies c JOIN v_star v ON v.n = c.n",
        "SELECT n FROM copies WHERE n IN (SELECT n FROM v_star)",
        "SELECT * FROM over_star",
        "INSERT INTO copies (n, note) SELECT n + 10, email FROM v_star",
        "CREATE MATERIALIZED VIEW v_mine AS SELECT * FROM v_star",
    ] {
        match run(&runtime, WRITER, statement) {
            Ok(rows) => assert!(
                !statement.contains("v_star") && rows.is_empty(),
                "{statement}: {rows}"
            ),
            Err(error) => assert!(!error.contains(RAW), "{statement}: {error}"),
        }
    }
    for user in [READER, WRITER] {
        let rows = ok(&runtime, user, "SELECT * FROM any");
        assert!(!rows.to_ascii_lowercase().contains(RAW), "{rows}");
    }
    // A search over everything leaves these views out, whatever it looks for.
    let finds_view = |(user, role): User| {
        let found = as_user(user, role, || {
            runtime.search_text("one".to_string(), None, None, None, None, Some(100), false)
        })
        .expect("search");
        let mut found = found.matches.iter();
        found.any(|found| found.entity.kind.collection() == "v_star")
    };
    assert!(finds_view(ADMIN), "the view holds the word");
    assert!(!finds_view(READER) && !finds_view(WRITER));

    // A later mask covers the rows that the view already has.
    ok(
        &runtime,
        ADMIN,
        "ALTER TABLE copies ALTER COLUMN note SET MASKED WITH NULL",
    );
    refused(&runtime, READER, "SELECT * FROM v_copied", "needs UNMASK");
    ok(
        &runtime,
        ADMIN,
        "ALTER TABLE copies ALTER COLUMN note DROP MASKED",
    );
    ok(&runtime, READER, "SELECT * FROM v_copied");

    // Nothing may take away what the check depends on.
    for statement in [
        "DROP TABLE people",
        "DROP DOCUMENT docs",
        "CREATE OR REPLACE VIEW people_view AS SELECT n, note AS email FROM copies",
        "CREATE VIEW people AS SELECT n, note AS email FROM copies",
        "CREATE OR REPLACE VIEW people_view AS SELECT n, note AS email FROM people",
    ] {
        refused(&runtime, ADMIN, statement, "drop that view first");
    }
    ok(
        &runtime,
        ADMIN,
        "CREATE OR REPLACE VIEW people_view AS SELECT n, email FROM people",
    );
    ok(&runtime, ADMIN, "DROP VIEW people_view");
    refused(&runtime, WRITER, "SELECT * FROM v_through", "needs UNMASK");

    ok(
        &runtime,
        ADMIN,
        "GRANT UNMASK (email) ON TABLE people TO writer",
    );
    let rows = ok(&runtime, WRITER, "SELECT * FROM v_star");
    assert!(rows.contains(RAW), "{rows}");
    // The first grant to anyone ends the default right to read.
    ok(&runtime, ADMIN, "GRANT SELECT ON TABLE v_star TO analyst");
    refused(&runtime, READER, "SELECT * FROM v_star", "needs UNMASK");
    for (name, _) in holding.iter().chain(&free) {
        ok(&runtime, ADMIN, &format!("DROP MATERIALIZED VIEW v_{name}"));
    }
    ok(&runtime, ADMIN, "DROP TABLE people");
}

/// A generated column keeps what it was computed from.
#[test]
fn a_generated_column_does_not_show_a_masked_column() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE made (n INT PRIMARY KEY, email TEXT MASKED WITH EMAIL, note TEXT, low TEXT GENERATED ALWAYS AS (LOWER(email)) STORED, twice TEXT GENERATED ALWAYS AS (CONCAT(low, low)) STORED, size INT GENERATED ALWAYS AS (n + 1) STORED, virt TEXT GENERATED ALWAYS AS (LOWER(email)) VIRTUAL)",
        "INSERT INTO made (n, email, note) VALUES (1, 'alice@example.com', 'x')",
        "CREATE MATERIALIZED VIEW v_virt AS SELECT n, virt FROM made",
        "REFRESH MATERIALIZED VIEW v_virt",
        "CREATE MATERIALIZED VIEW v_low AS SELECT n, low FROM made",
        "REFRESH MATERIALIZED VIEW v_low",
        "CREATE MATERIALIZED VIEW v_size AS SELECT size FROM made",
        "REFRESH MATERIALIZED VIEW v_size",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    for statement in [
        "SELECT * FROM made",
        "SELECT size, low, twice FROM made",
        "SELECT size, UPPER(low) AS loud, virt FROM made",
        "SELECT size, MAX(low) AS top FROM made GROUP BY size",
        "UPDATE made SET note = 'y' RETURNING *",
        "SELECT * FROM v_size",
    ] {
        let rows = ok(&runtime, WRITER, statement);
        assert!(
            !rows.to_ascii_lowercase().contains(RAW) && rows.contains("size=2"),
            "{statement}: {rows}"
        );
    }
    for statement in [
        "UPDATE made SET note = low",
        "UPDATE made SET note = CONCAT(twice, 'x')",
        "SELECT * FROM v_virt",
        "SELECT * FROM v_low",
    ] {
        refused(&runtime, WRITER, statement, "needs UNMASK");
    }
    ok(
        &runtime,
        ADMIN,
        "GRANT UNMASK (low) ON TABLE made TO writer",
    );
    let rows = ok(&runtime, WRITER, "SELECT low, email FROM made");
    assert!(
        rows.contains(&format!("low=\"{RAW}\"")) && rows.contains(MASKED),
        "{rows}"
    );
    ok(
        &runtime,
        ADMIN,
        "GRANT UNMASK (email) ON TABLE made TO writer",
    );
    let rows = ok(&runtime, WRITER, "SELECT twice FROM made");
    assert!(rows.contains(RAW), "{rows}");
}

/// Run `statement` while an administrator changes a definition between its
/// checks and its lock. For the statement that is the same as a wait for that
/// change.
fn run_beside(
    runtime: &RedDBRuntime,
    statement: &str,
    values: &[Value],
    change: &'static str,
) -> Result<String, String> {
    use crate::runtime::statement_frame::BEFORE_THE_LOCK;

    let administrator = runtime.clone();
    BEFORE_THE_LOCK.set(Some(Box::new(move || {
        std::thread::spawn(move || ok(&administrator, ADMIN, change))
            .join()
            .expect(change);
    })));
    let result = as_user(WRITER.0, WRITER.1, || {
        if values.is_empty() {
            runtime.execute_query(statement)
        } else {
            runtime.execute_query_with_params(statement, values)
        }
    })
    .map(|result| seen(&result))
    .map_err(|error| error.to_string());
    assert!(
        BEFORE_THE_LOCK.take().is_none(),
        "{statement} did not come to its lock: {result:?}"
    );
    assert!(
        !crate::runtime::masking::any_active_masking(),
        "{statement} left its masks behind"
    );
    result
}

/// A table that shows everything, and a policy that nothing uses yet.
fn setup_plain_table() -> RedDBRuntime {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE plain (n INT, email TEXT, note TEXT)",
        "INSERT INTO plain (n, email, note) VALUES (1, 'alice@example.com', 'one'), (2, 'alice@example.com', 'two')",
        "CREATE TABLE copies (n INT, note TEXT)",
        "INSERT INTO copies (n, note) VALUES (1, 'four'), (2, 'five')",
        "CREATE POLICY only_two ON plain USING (n = 2)",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    runtime
}

const SET_MASK: &str = "ALTER TABLE plain ALTER COLUMN email SET MASKED WITH EMAIL";

#[test]
fn a_read_that_waited_for_a_mask_keeps_it() {
    for (statement, values) in [
        ("SELECT n, email FROM plain", &[][..]),
        (
            "SELECT n, email FROM plain WHERE note = $1",
            &[Value::text("two")],
        ),
        (
            "SELECT p.email FROM plain p JOIN copies c ON p.n = c.n",
            &[],
        ),
        ("SELECT x.email FROM (SELECT email FROM plain) x", &[]),
    ] {
        let runtime = setup_plain_table();
        let rows = run_beside(&runtime, statement, values, SET_MASK).expect(statement);
        assert!(
            rows.contains(MASKED) && !rows.contains(RAW),
            "{statement}: {rows}"
        );
    }
}

#[test]
fn a_mask_that_goes_while_a_statement_waits_still_counts_for_it() {
    let read = "SELECT n, email FROM plain";
    for change in [
        "ALTER TABLE plain ALTER COLUMN email DROP MASKED",
        // Another mask comes, and the scope is not empty.
        "ALTER TABLE plain ALTER COLUMN email DROP MASKED, ALTER COLUMN note SET MASKED WITH NULL",
    ] {
        let runtime = setup_plain_table();
        ok(&runtime, ADMIN, SET_MASK);
        let rows = run_beside(&runtime, read, &[], change).expect(read);
        assert!(rows.contains(MASKED) && !rows.contains(RAW), "{rows}");
        let rows = ok(&runtime, WRITER, read);
        assert!(rows.contains(RAW), "{change}: {rows}");
    }
}

#[test]
fn a_write_that_waited_for_a_mask_does_not_copy_the_column() {
    for statement in [
        "UPDATE plain SET note = email",
        "UPDATE plain SET note = 'x' WHERE email LIKE 'alice%'",
        "DELETE FROM plain WHERE email LIKE 'alice%'",
        "UPDATE copies SET note = p.email FROM plain p WHERE copies.n = p.n",
    ] {
        let runtime = setup_plain_table();
        let before = stored(&runtime, &["plain", "copies"]);
        let error = run_beside(&runtime, statement, &[], SET_MASK).expect_err(statement);
        assert!(error.contains("masked for you"), "{statement}: {error}");
        assert_eq!(
            stored(&runtime, &["plain", "copies"]),
            before,
            "{statement}"
        );
    }
}

const SET_POLICIES: &str = "ALTER TABLE plain ENABLE ROW LEVEL SECURITY";

/// Every row of `plain`: the policies count for an administrator too.
fn stored_without_policies(runtime: &RedDBRuntime) -> Vec<String> {
    ok(
        runtime,
        ADMIN,
        "ALTER TABLE plain DISABLE ROW LEVEL SECURITY",
    );
    stored(runtime, &["plain"])
}

#[test]
fn rows_are_chosen_by_the_policies_behind_the_lock() {
    for (statement, shown, hidden) in [
        ("SELECT note FROM plain", "two", "one"),
        (
            "SELECT note FROM copies WHERE n IN (SELECT n FROM plain)",
            "five",
            "four",
        ),
        (
            "SELECT c.note FROM plain p JOIN copies c ON p.n = c.n",
            "five",
            "four",
        ),
    ] {
        let runtime = setup_plain_table();
        let rows = run_beside(&runtime, statement, &[], SET_POLICIES).expect(statement);
        assert!(
            rows.contains(shown) && !rows.contains(hidden),
            "{statement}: {rows}"
        );
    }
    for statement in ["UPDATE plain SET note = 'x'", "DELETE FROM plain"] {
        let runtime = setup_plain_table();
        run_beside(&runtime, statement, &[], SET_POLICIES).expect(statement);
        let rows = stored_without_policies(&runtime).join(" ");
        assert!(
            rows.contains("\"one\"") && !rows.contains("\"two\""),
            "{statement}: {rows}"
        );
    }
}

#[test]
fn a_change_of_a_table_that_waited_for_row_policies_is_refused() {
    for statement in [
        "TRUNCATE TABLE plain",
        "DROP TABLE plain",
        "ALTER TABLE plain DROP COLUMN note",
    ] {
        let runtime = setup_plain_table();
        let before = stored(&runtime, &["plain"]);
        let error = run_beside(&runtime, statement, &[], SET_POLICIES).expect_err(statement);
        assert!(error.contains("has row policies"), "{statement}: {error}");
        assert_eq!(stored_without_policies(&runtime), before, "{statement}");
    }
}

/// A join computes a VIRTUAL column from a row that already holds the masks.
#[test]
fn a_join_hides_a_virtual_column_of_a_masked_one() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE pay (n INT PRIMARY KEY, cents INT MASKED WITH PARTIAL(0, '***', 0), twice INT GENERATED ALWAYS AS (cents * 2) VIRTUAL, part INT GENERATED ALWAYS AS (1000 / cents) VIRTUAL, size INT GENERATED ALWAYS AS (n + 1) VIRTUAL)",
        "INSERT INTO pay (n, cents) VALUES (1, 4321)",
        "CREATE TABLE names (k1 INT, name TEXT)",
        "INSERT INTO names (k1, name) VALUES (1, 'one')",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    for statement in [
        "SELECT pay.size, pay.twice, pay.part FROM pay JOIN names ON names.k1 = pay.n",
        "SELECT * FROM pay JOIN names ON names.k1 = pay.n",
        "SELECT pay.size, l.name FROM pay CROSS JOIN LATERAL (SELECT name FROM names WHERE names.k1 = pay.n) AS l",
    ] {
        let rows = ok(&runtime, WRITER, statement);
        assert!(
            rows.contains("size=2") && !rows.contains("8642") && !rows.contains("4321"),
            "{statement}: {rows}"
        );
    }
    let found = "SELECT names.name FROM names JOIN pay ON pay.twice = names.k1 + 8641";
    assert!(!ok(&runtime, WRITER, found).contains("one"));
    assert!(ok(&runtime, ADMIN, found).contains("one"));
    let all = "SELECT pay.twice FROM pay JOIN names ON names.k1 = pay.n";
    assert!(ok(&runtime, ADMIN, all).contains("8642"));
}

/// A mask can also be on a VIRTUAL column, whose sources are not masked.
#[test]
fn a_mask_on_a_virtual_column_holds() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE TABLE cards (n INT PRIMARY KEY, email TEXT, note TEXT, low TEXT GENERATED ALWAYS AS (CONCAT('id-', LOWER(email))) VIRTUAL MASKED WITH EMAIL, code TEXT GENERATED ALWAYS AS (CONCAT('k-', email)) VIRTUAL MASKED WITH PARTIAL(1, '\"*:*', 0), plus INT GENERATED ALWAYS AS (n + 7000) VIRTUAL MASKED WITH DEFAULT, gone TEXT GENERATED ALWAYS AS (CONCAT('g-', email)) VIRTUAL MASKED WITH NULL, twice TEXT GENERATED ALWAYS AS (CONCAT(low, low)) VIRTUAL, size INT GENERATED ALWAYS AS (n + 1) VIRTUAL)",
        "INSERT INTO cards (n, email, note) VALUES (1, 'alice@example.com', 'a')",
        "CREATE TABLE names (k1 INT, name TEXT, word TEXT)",
        "INSERT INTO names (k1, name, word) VALUES (1, 'one', 'id-alice@example.com')",
        "CREATE TABLE copies (n INT PRIMARY KEY, low TEXT)",
        "INSERT INTO copies (n, low) VALUES (1, 'kept')",
        "CREATE VIEW cards_view AS SELECT size, low, code, plus, gone, twice FROM cards",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    let hidden = |rows: &str| {
        let values = ["id-alice", "k-alice", "7001", "g-alice", "ID-ALICE"];
        !values.iter().any(|value| rows.contains(value))
    };
    for statement in [
        "SELECT * FROM cards",
        "SELECT size, low, code, plus, gone, twice FROM cards",
        "SELECT c.size, c.low, c.plus FROM cards c",
        "SELECT * FROM cards_view",
        "SELECT size, UPPER(low) AS loud, plus + 1 AS more, COALESCE(gone, 'none') AS g FROM cards",
        "SELECT size, MAX(low) AS top, SUM(plus) AS total FROM cards GROUP BY size",
        "SELECT size, low, COUNT(*) AS v FROM cards GROUP BY size, low ORDER BY low",
        "SELECT size, low FROM (SELECT size, low FROM cards) AS s",
        "WITH s AS (SELECT size, low, plus FROM cards) SELECT * FROM s",
        "SELECT cards.size, cards.low, cards.plus FROM cards JOIN names ON names.k1 = cards.n",
        "SELECT size, (SELECT MAX(low) FROM cards) AS low FROM cards",
        "UPDATE cards SET note = 'b' RETURNING *",
        "UPDATE cards SET note = 'b' RETURNING size, low, code, plus, gone, twice",
        "INSERT INTO cards (n) VALUES (1) ON CONFLICT (n) DO UPDATE SET note = 'c' RETURNING *",
    ] {
        let rows = ok(&runtime, WRITER, statement);
        assert!(
            rows.contains("size=2") && hidden(&rows),
            "{statement}: {rows}"
        );
    }
    let rows = ok(
        &runtime,
        WRITER,
        "SELECT low, code, plus, gone, twice FROM cards",
    );
    for shown in [
        "i***@example.com",
        "k\\\"*:*",
        "plus=0",
        "gone=null",
        "twice=null",
    ] {
        assert!(rows.contains(shown), "{shown}: {rows}");
    }

    // A condition only sees what the caller sees.
    for condition in [
        "low = 'id-alice@example.com'",
        "NOT (low <> 'id-alice@example.com')",
        "low LIKE 'id-alice%'",
        "plus > 7000",
        "gone IS NOT NULL",
        "LENGTH(twice) > 1",
        "EXISTS (SELECT 1 FROM names WHERE names.word = cards.low)",
        "low IN (SELECT word FROM names)",
    ] {
        let statement = format!("SELECT size FROM cards WHERE {condition}");
        let rows = ok(&runtime, ADMIN, &statement);
        assert!(rows.contains("size=2"), "{statement}: {rows}");
        let rows = ok(&runtime, WRITER, &statement);
        assert!(!rows.contains("size=2"), "{statement}: {rows}");
    }
    let having =
        "SELECT size, MAX(low) AS top FROM cards GROUP BY size HAVING MAX(low) LIKE 'id-a%'";
    assert!(ok(&runtime, ADMIN, having).contains("size=2"));
    assert!(!ok(&runtime, WRITER, having).contains("size=2"));
    let joined = "SELECT cards.size FROM cards JOIN names ON names.word = cards.low";
    assert!(ok(&runtime, ADMIN, joined).contains("size=2"));
    assert!(!ok(&runtime, WRITER, joined).contains("size=2"));

    // The rows of a materialized view were computed for its owner.
    for (name, columns) in [
        ("low", "n, low"),
        ("gone", "n, gone"),
        ("twice", "n, twice"),
        ("size", "size"),
    ] {
        for statement in [
            format!("CREATE MATERIALIZED VIEW m_{name} AS SELECT {columns} FROM cards"),
            format!("REFRESH MATERIALIZED VIEW m_{name}"),
        ] {
            ok(&runtime, ADMIN, &statement);
        }
        let statement = format!("SELECT * FROM m_{name}");
        if name == "size" {
            let rows = ok(&runtime, WRITER, &statement);
            assert!(rows.contains("size=2"), "{rows}");
        } else {
            refused(&runtime, WRITER, &statement, "needs UNMASK");
        }
    }

    // A write neither copies the value nor stores the mask in place of it.
    for statement in [
        "UPDATE cards SET note = low",
        "UPDATE cards SET note = 'x' WHERE low LIKE 'id-a%'",
        "UPDATE cards SET note = 'x' ORDER BY low LIMIT 1",
        "UPDATE cards SET note = 'x' WHERE n > 0 ORDER BY twice DESC LIMIT 1",
        "DELETE FROM cards WHERE plus = 7001",
        "DELETE FROM cards WHERE EXISTS (SELECT 1 FROM names WHERE names.word = cards.low)",
        "INSERT INTO copies (n, low) SELECT n, low FROM cards ON CONFLICT (n) DO UPDATE SET low = EXCLUDED.low",
        "INSERT INTO copies (n, low) SELECT n, gone FROM cards ON CONFLICT (n) DO UPDATE SET low = EXCLUDED.low",
        "INSERT INTO copies (n, low) SELECT n, twice FROM cards ON CONFLICT (n) DO UPDATE SET low = EXCLUDED.low",
    ] {
        refused(&runtime, WRITER, statement, "needs UNMASK");
    }
    assert!(ok(&runtime, ADMIN, "SELECT low FROM copies").contains("kept"));

    // A row policy tests the value, not the mask, also in a subquery.
    for statement in [
        "INSERT INTO copies (n, low) VALUES (2, 'no card')",
        "CREATE POLICY carded ON copies USING (n IN (SELECT n FROM cards WHERE EXISTS (SELECT 1 FROM names WHERE names.word = cards.low)))",
        "ALTER TABLE copies ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    let rows = ok(&runtime, WRITER, "SELECT low FROM copies");
    assert!(rows.contains("kept") && !rows.contains("no card"), "{rows}");
    for statement in [
        "CREATE POLICY no_alice ON cards USING (low <> 'id-alice@example.com')",
        "ALTER TABLE cards ENABLE ROW LEVEL SECURITY",
        "INSERT INTO cards (n, email) VALUES (2, 'bob@example.com')",
    ] {
        ok(&runtime, ADMIN, statement);
    }
    let rows = ok(&runtime, WRITER, "SELECT size, low FROM cards");
    assert!(
        rows.contains("size=3") && !rows.contains("size=2") && !rows.contains("id-bob"),
        "{rows}"
    );
    ok(
        &runtime,
        ADMIN,
        "GRANT UNMASK (low) ON TABLE cards TO writer",
    );
    let rows = ok(&runtime, WRITER, "SELECT size, low, plus FROM cards");
    assert!(
        rows.contains("id-bob@example.com") && rows.contains("plus=0"),
        "{rows}"
    );
}

/// A `VIRTUAL` column that was added later can fail for an old row.
#[test]
fn a_virtual_column_that_fails_is_null_where_the_caller_sees_masks() {
    for returning in ["*", "flag"] {
        let (runtime, _auth) = setup_auth_runtime();
        for statement in [
            "CREATE TABLE marks (n INT PRIMARY KEY, note TEXT MASKED WITH DEFAULT)",
            "INSERT INTO marks (n, note) VALUES (1, 'zebra'), (2, 'zebra'), (3, 'true')",
            "ALTER TABLE marks ADD COLUMN flag BOOLEAN GENERATED ALWAYS AS (CAST(note AS BOOLEAN)) VIRTUAL",
        ] {
            ok(&runtime, ADMIN, statement);
        }
        for statement in [
            "INSERT INTO marks (n) VALUES (1) ON CONFLICT (n) DO SELECT RETURNING",
            "DELETE FROM marks WHERE n = 2 RETURNING",
        ] {
            let statement = format!("{statement} {returning}");
            refused(&runtime, ADMIN, &statement, "cast Text -> Boolean failed");
            let rows = ok(&runtime, WRITER, &statement);
            assert!(!rows.contains("zebra"), "{statement}: {rows}");
        }
        let left = ok(&runtime, ADMIN, "SELECT n FROM marks");
        assert!(left.contains("n=1") && !left.contains("n=2"), "{left}");
        let statement = format!("DELETE FROM marks WHERE n = 3 RETURNING {returning}");
        let rows = ok(&runtime, ADMIN, &statement);
        assert!(rows.contains("flag=true"), "{rows}");
    }
}

/// An UPDATE computes the VIRTUAL columns and checks of the whole row. Its error
/// names the column, never the value.
#[test]
fn an_expression_that_fails_does_not_show_the_value() {
    let (runtime, _auth) = setup_auth_runtime();
    for (index, (kind, expression)) in [
        ("BOOLEAN", "CAST(note AS BOOLEAN)"),
        ("BOOLEAN", "LOWER(note)"),
        ("INT", "CAST(note AS INT)"),
        ("DATE", "CAST(note AS DATE)"),
        ("JSON", "JSON_PARSE(note)"),
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("marks{index}");
        for statement in [
            format!("CREATE TABLE {table} (n INT PRIMARY KEY, other INT, note TEXT MASKED WITH DEFAULT)"),
            format!("INSERT INTO {table} (n, other, note) VALUES (1, 1, 'zebra')"),
            format!("ALTER TABLE {table} ADD COLUMN flag {kind} GENERATED ALWAYS AS ({expression}) VIRTUAL"),
            format!("CREATE TABLE side{index} (k1 INT)"),
            format!("INSERT INTO side{index} (k1) VALUES (1)"),
        ] {
            ok(&runtime, ADMIN, &statement);
        }
        for statement in [
            format!("UPDATE {table} SET other = 2 WHERE n = 1"),
            format!("UPDATE {table} SET other = 2 WHERE n = 1 RETURNING *"),
            format!("UPDATE {table} SET other = 2 FROM side{index} s WHERE s.k1 = {table}.n"),
            format!("INSERT INTO {table} (n) VALUES (1) ON CONFLICT (n) DO UPDATE SET other = 2"),
        ] {
            for user in [WRITER, ADMIN] {
                let error = run(&runtime, user, &statement).expect_err(&statement);
                assert!(error.contains("flag"), "{} {statement}: {error}", user.0);
                assert!(
                    !error.contains("zebra") && !error.contains("'z"),
                    "{} {statement}: {error}",
                    user.0
                );
            }
        }
    }
}
