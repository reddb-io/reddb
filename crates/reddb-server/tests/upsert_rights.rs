//! `INSERT ... ON CONFLICT DO UPDATE` changes rows that exist, so it needs the
//! rights of that UPDATE, whether or not a row conflicts.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;

const NOTE: &str = "DO UPDATE SET note = EXCLUDED.note";
const SALARY: &str = "DO UPDATE SET note = EXCLUDED.note, salary = EXCLUDED.salary";

/// The table `pay` and the documents `docs` hold the key 1. The names of the
/// users say what they may do; `noter` may not update `salary`.
fn runtime() -> (RedDBRuntime, Arc<AuthStore>) {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(
        &runtime,
        &[
            "CREATE TABLE pay (id INT PRIMARY KEY, note TEXT, salary TEXT)",
            "INSERT INTO pay (id, note, salary) VALUES (1, 'old', '9000')",
            "CREATE DOCUMENT docs",
            "CREATE UNIQUE INDEX docs_id ON docs (id) USING HASH",
            r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"note":"old","salary":"9000"})"#,
            "CREATE TABLE src (s_id INT, s_note TEXT)",
            "INSERT INTO src (s_id, s_note) VALUES (1, 'new')",
        ],
    );
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, actions, denied) in [
        ("inserter", r#""insert""#, ""),
        ("editor", r#""insert","update""#, ""),
        (
            "noter",
            r#""insert","update""#,
            r#",{"effect":"deny","actions":["update"],
                "resources":["column:pay.salary","column:docs.salary"]}"#,
        ),
        ("reader", r#""select","insert","update""#, ""),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["select"],"resources":["table:src"]}},
                {{"effect":"allow","actions":[{actions}],
                  "resources":["database:*","collection:*","table:*"]}}{denied}]}}"#
        );
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    // A role, but no policy.
    store.create_user("role", "p", Role::Write).expect("user");
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(Arc::clone(&store));
    (runtime, store)
}

fn root(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

fn run(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<RuntimeQueryResult, String> {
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
        .map_err(|error| error.to_string())
}

fn upserts(id: u32, action: &str) -> [String; 2] {
    [
        format!(
            "INSERT INTO pay (id, note, salary) VALUES ({id}, 'new', '1') ON CONFLICT (id) {action}"
        ),
        format!(
            r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{id},"note":"new","salary":"1"}}) ON CONFLICT (id) {action}"#
        ),
    ]
}

/// Every stored row, as `id note salary`.
fn stored(runtime: &RedDBRuntime) -> Vec<String> {
    let mut rows = Vec::new();
    for collection in ["pay", "docs"] {
        let result = runtime
            .execute_query(&format!("SELECT id, note, salary FROM {collection}"))
            .expect("stored rows");
        rows.extend(result.result.records.iter().map(|row| {
            let values = ["id", "note", "salary"].map(|name| format!("{:?}", row.get(name)));
            format!("{collection} {}", values.join(" "))
        }));
    }
    rows.sort();
    rows
}

#[test]
fn an_upsert_needs_the_rights_of_the_update() {
    for (user, action, allowed) in [
        ("inserter", "DO NOTHING", true),
        ("inserter", NOTE, false),
        ("editor", NOTE, true),
        ("editor", SALARY, true),
        ("noter", NOTE, true),
        ("noter", SALARY, false),
        ("role", NOTE, false),
    ] {
        let (runtime, _store) = runtime();
        let before = stored(&runtime);
        // The second key is new: the answer must not tell the two apart.
        for (existing, new) in upserts(1, action).iter().zip(&upserts(9, action)) {
            let answers = [existing, new].map(|sql| run(&runtime, user, sql).map(drop));
            assert_eq!(answers[0], answers[1], "{user}: {existing}");
            match &answers[0] {
                Ok(()) => assert!(allowed, "{user} is not refused: {existing}"),
                Err(error) => assert!(
                    !allowed && error.contains("denied"),
                    "{user}: {existing}: {error}"
                ),
            }
        }
        let after = stored(&runtime);
        assert_eq!(after.len(), if allowed { 4 } else { 2 }, "{user} {action}");
        assert_eq!(after == before, !allowed, "{user} {action}: {after:?}");

        let Some((_, assignments)) = action.split_once(" SET ") else {
            continue;
        };
        let assignments = assignments.replace("EXCLUDED.", "");
        for collection in ["pay", "docs"] {
            let update = format!("UPDATE {collection} SET {assignments} WHERE id = 1");
            assert_eq!(
                run(&runtime, user, &update).is_ok(),
                allowed,
                "{user}: {update}"
            );
        }
    }
}

#[test]
fn an_upsert_from_a_select_needs_the_rights_of_the_update() {
    let (runtime, _store) = runtime();
    let before = stored(&runtime);
    let sql = format!(
        "INSERT INTO pay (id, note) SELECT s_id AS id, s_note AS note FROM src ON CONFLICT (id) {NOTE}"
    );
    let refusal = run(&runtime, "inserter", &sql).map(drop).expect_err(&sql);
    assert!(refusal.contains("denied"), "{refusal}");
    assert_eq!(stored(&runtime), before);
    run(&runtime, "editor", &sql).expect(&sql);
    assert_ne!(stored(&runtime), before);
}

/// The row that RETURNING shows can hold what others stored.
#[test]
fn an_upsert_that_returns_the_row_needs_the_right_to_read_it() {
    let (runtime, _store) = runtime();
    let before = stored(&runtime);
    for returning in ["RETURNING salary", "RETURNING *"] {
        for id in [1, 9] {
            for sql in upserts(id, &format!("{NOTE} {returning}")) {
                let refusal = run(&runtime, "editor", &sql).map(drop).expect_err(&sql);
                assert!(refusal.contains("denied"), "{sql}: {refusal}");
            }
        }
    }
    assert_eq!(stored(&runtime), before);
    for sql in upserts(1, &format!("{NOTE} RETURNING salary")) {
        let returned = run(&runtime, "reader", &sql).expect(&sql);
        let salary = format!("{:?}", returned.result.records[0].get("salary"));
        assert!(salary.contains("9000"), "{sql}: {salary}");
    }
}

/// With roles in force next to policies, an upsert gets the answer of UPDATE.
#[test]
fn an_upsert_follows_the_update_where_roles_decide() {
    let (runtime, store) = runtime();
    store.set_enforcement_mode(PolicyEnforcementMode::LegacyRbac);
    for (upsert, collection) in upserts(1, NOTE).iter().zip(["pay", "docs"]) {
        let update = format!("UPDATE {collection} SET note = 'new' WHERE id = 1");
        assert_eq!(
            run(&runtime, "role", upsert).is_ok(),
            run(&runtime, "role", &update).is_ok(),
            "{upsert}"
        );
    }
}

/// A document that was updated before has another physical version. Its upsert
/// goes through the same checks as an UPDATE.
#[test]
fn an_upsert_of_an_updated_document_obeys_row_policies_and_masks() {
    let (runtime, _store) = runtime();
    root(
        &runtime,
        &[
            "CREATE DOCUMENT mail",
            "ALTER TABLE mail ADD COLUMN email TEXT MASKED WITH EMAIL",
            "CREATE UNIQUE INDEX mail_id ON mail (id) USING HASH",
            r#"INSERT INTO mail DOCUMENT VALUES ({"id":1,"owner":"reader","note":"a","email":"alice@example.com"})"#,
            r#"INSERT INTO mail DOCUMENT VALUES ({"id":2,"owner":"editor","note":"a","email":"alice@example.com"})"#,
            "UPDATE mail SET note = 'b' WHERE note = 'a'",
            "UPDATE mail SET note = 'c' WHERE note = 'b'",
            "CREATE POLICY own ON mail USING (owner = CURRENT_USER())",
            "ALTER TABLE mail ENABLE ROW LEVEL SECURITY",
        ],
    );
    let upsert = |id: u32, value: &str| {
        format!(
            r#"INSERT INTO mail DOCUMENT VALUES ({{"id":{id},"owner":"reader","note":"d","email":"z"}}) ON CONFLICT (id) DO UPDATE SET note = {value} RETURNING id, note, email"#
        )
    };

    let own = run(&runtime, "reader", &upsert(1, "EXCLUDED.note")).expect("own document");
    assert_eq!(own.affected_rows, 1);
    let shown = format!("{:?}", own.result.records[0].get("email"));
    assert!(
        shown.contains("***") && !shown.contains("alice@example.com"),
        "{shown}"
    );
    let other = run(&runtime, "reader", &upsert(2, "EXCLUDED.note")).expect("other document");
    assert_eq!(other.affected_rows, 0);
    assert!(
        other.result.records.is_empty(),
        "{:?}",
        other.result.records
    );
    let copy = run(&runtime, "reader", &upsert(1, "mail.email")).map(drop);
    assert!(
        copy.as_ref().is_err_and(|error| error.contains("masked")),
        "{copy:?}"
    );

    root(&runtime, &["ALTER TABLE mail DISABLE ROW LEVEL SECURITY"]);
    for (id, note) in [(1, "d"), (2, "c")] {
        let found = runtime
            .execute_query(&format!(
                "SELECT id FROM mail WHERE id = {id} AND note = '{note}'"
            ))
            .expect("stored note");
        assert_eq!(found.result.records.len(), 1, "{id} {note}");
    }
}
