//! A field that a policy lets the caller not write stays as it is, also when a
//! statement writes it without its name: in a new `body`, or in the object that
//! holds it. And only the server sets the moderation mark of a row.
use reddb_server::application::entity::{
    CreateDocumentInput, CreateRowInput, PatchEntityInput, PatchEntityOperation,
    PatchEntityOperationType,
};
use reddb_server::application::ports::RuntimeEntityPort;
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::json::Value as JsonValue;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::storage::EntityId;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::{document_body_codec::decode_container_to_json, Value};
use std::sync::Arc;

const REFUSED: &str = "permission denied: a policy denies you to write ";
/// The same two denials, written in every way.
const USERS: [(&str, &str); 3] = [
    (
        "named",
        r#""column:docs.salary","column:docs.home.city","column:pay.salary","column:pay.home.city""#,
    ),
    ("pattern", r#""column:*.salary","column:*.city""#),
    // A field of a document has two names.
    (
        "inside",
        r#""column:docs.body.salary","column:docs.body.home.city","column:pay.salary","column:pay.home.city""#,
    ),
];

fn json(text: &str) -> JsonValue {
    reddb_server::json::from_str(text).expect("json")
}

/// One document and one row with the same fields, and the users.
fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let fields = r#"{"id":1,"note":"a","salary":10,"home":{"city":"Rio","zip":1}}"#;
    for sql in [
        "CREATE DOCUMENT docs",
        &format!("INSERT INTO docs DOCUMENT VALUES ({fields})"),
        "CREATE TABLE pay (id INT PRIMARY KEY, note TEXT, salary INT, home JSON)",
        r#"INSERT INTO pay (id, note, salary, home) VALUES (1, 'a', 10, {"city":"Rio","zip":1})"#,
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    let free = ("free", r#""column:other.salary""#);
    for (user, denied) in USERS.into_iter().chain([free]) {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["*"],"resources":["*"]}},
                {{"effect":"deny","actions":["insert","update"],"resources":[{denied}]}}]}}"#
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

fn as_user<T>(user: &str, ask: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity(user.to_string(), Role::Write);
    ask()
}

fn run(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<(), String> {
    as_user(user, || runtime.execute_query(sql))
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// Every row of `collection` with all its values, as the server sees it.
fn stored(runtime: &RedDBRuntime, collection: &str) -> Vec<String> {
    let answer = runtime
        .execute_query(&format!("SELECT * FROM {collection}"))
        .expect("read");
    let text = |value: &Value| match value {
        Value::Json(bytes) => match decode_container_to_json(bytes) {
            Some(json) => json.to_string_compact(),
            None => String::from_utf8_lossy(bytes).into_owned(),
        },
        other => format!("{other:?}"),
    };
    let records = answer.result.records.iter();
    let mut rows: Vec<_> = records
        .map(|record| {
            let fields = record.iter_fields();
            let mut fields: Vec<_> = fields
                .map(|(name, value)| format!("{name}={}", text(value)))
                .collect();
            fields.sort();
            fields.join(" ")
        })
        .collect();
    rows.sort();
    rows
}

fn id(runtime: &RedDBRuntime, collection: &str) -> EntityId {
    let store = runtime.db().store();
    let manager = store.get_collection(collection).expect("collection");
    let rows = manager.query_all(|row| row.xmax == 0);
    assert_eq!(rows.len(), 1, "{collection}");
    rows[0].logical_id()
}

/// With `path`, one operation sets it to `payload`.
fn patch(
    runtime: &RedDBRuntime,
    user: &str,
    collection: &str,
    payload: &str,
    path: &str,
) -> Result<(), String> {
    let id = id(runtime, collection);
    let mut input = PatchEntityInput {
        collection: collection.to_string(),
        id,
        payload: json("{}"),
        operations: Vec::new(),
    };
    if path.is_empty() {
        input.payload = json(payload);
    } else {
        input.operations.push(PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: path.split('/').map(str::to_string).collect(),
            value: Some(json(payload)),
        });
    }
    as_user(user, || runtime.patch_entity(input))
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[test]
fn sql_writes_no_denied_field_without_its_name() {
    let refused = [
        // The new body has the field, or leaves it out.
        r#"UPDATE docs SET body = {"id":1,"note":"a","salary":99} WHERE id = 1"#,
        r#"UPDATE docs SET body = '{"id":1,"note":"a","salary":99}' WHERE id = 1"#,
        r#"UPDATE docs SET body = {"id":1,"note":"b"} WHERE id = 1"#,
        r#"UPDATE docs SET home = {"city":"Lima"} WHERE id = 1"#,
        r#"UPDATE docs SET home = {"zip":2} WHERE id = 1"#,
        // The value is calculated.
        r#"UPDATE docs SET home = CAST('{"city":"Lima"}' AS JSON) WHERE id = 1"#,
        "UPDATE docs SET home = 5 WHERE id = 1",
        "UPDATE docs SET note = 'b', home = NULL WHERE id = 1",
        // The same for a row that does not exist.
        "UPDATE docs SET home = 5 WHERE id = 7",
        r#"UPDATE pay SET home = {"city":"Lima"} WHERE id = 1"#,
        r#"UPDATE pay SET home = {} WHERE id = 1"#,
        r#"INSERT INTO pay (id, note) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET home = {}"#,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"salary":7})"#,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"home":{"city":"Lima"}})"#,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"home":[{"city":"Lima"}]})"#,
        r#"INSERT INTO pay (id, home) VALUES (2, {"zip":1}), (3, {"city":"Lima"})"#,
    ];
    let named = [
        "UPDATE docs SET salary = 99 WHERE id = 1",
        "UPDATE docs SET home.city = 'Lima' WHERE id = 1",
        "UPDATE docs SET body.salary = 99 WHERE id = 1",
        "UPDATE docs SET body.home.city = 'Lima' WHERE id = 1",
        "UPDATE pay SET salary = 99 WHERE id = 1",
        "INSERT INTO pay (id, salary) VALUES (2, 7)",
    ];
    let runtime = runtime();
    let before = [stored(&runtime, "docs"), stored(&runtime, "pay")];
    for rows in &before {
        assert!(
            rows.concat().contains("Rio"),
            "the test sees no value: {rows:?}"
        );
    }
    let mut wrong = Vec::new();
    for (user, _) in USERS {
        for sql in refused {
            match run(&runtime, user, sql) {
                Err(error) if error.contains(REFUSED) => {}
                other => wrong.push(format!("{user}: {sql}\n    {other:?}")),
            }
        }
        // An older check can refuse these first, in its own words.
        for sql in named {
            match run(&runtime, user, sql) {
                Err(error) if error.contains("denied") => {}
                other => wrong.push(format!("{user}: {sql}\n    {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "not refused:\n{}", wrong.join("\n"));
    assert_eq!(
        [stored(&runtime, "docs"), stored(&runtime, "pay")],
        before,
        "a refused statement changes nothing"
    );
}

/// Only a pattern denies a field that no row has yet. A text with JSON in it
/// has fields as well: `extra.city` reads them.
#[test]
fn a_pattern_also_looks_into_calculated_values() {
    let runtime = runtime();
    for collection in ["docs", "pay"] {
        for value in [
            r#"'{"city":"Lima"}'"#,
            r#"CONCAT('{"city":"', note, '"}')"#,
            r#"CAST('{"city":"Lima"}' AS JSON)"#,
            r#"CAST(CONCAT('{"city":"', note, '"}') AS JSON)"#,
            r#"CASE WHEN id = 1 THEN CAST(CONCAT('[{"city":"', note, '"}]') AS JSON) END"#,
        ] {
            let before = stored(&runtime, collection);
            let sql = format!("UPDATE {collection} SET extra = {value} WHERE id = 1");
            let error = run(&runtime, "pattern", &sql).expect_err(&sql);
            assert!(error.contains(REFUSED), "{sql}: {error}");
            assert_eq!(before, stored(&runtime, collection), "{sql}");
            let free = sql.replace("city", "size");
            run(&runtime, "pattern", &free).unwrap_or_else(|error| panic!("{free}: {error}"));
        }
    }
    for sql in [
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"home":"{\"city\":\"Lima\"}"})"#,
        r#"INSERT INTO pay (id, note) VALUES (2, '{"city":"Lima"}')"#,
    ] {
        let error = run(&runtime, "pattern", sql).expect_err(sql);
        assert!(error.contains(REFUSED), "{sql}: {error}");
        run(&runtime, "pattern", &sql.replace("city", "size")).expect("another field");
    }
}

#[test]
fn the_other_fields_stay_free() {
    let allowed = [
        "UPDATE docs SET note = 'b' WHERE id = 1",
        "UPDATE docs SET home.zip = 2 WHERE id = 1",
        "UPDATE docs SET body.note = 'b', body.home.zip = 4 WHERE id = 1",
        r#"UPDATE docs SET extra = {"size":1} WHERE id = 1"#,
        "UPDATE docs SET note = UPPER(note) WHERE id = 1",
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"note":"b","home":{"zip":3}})"#,
        "UPDATE pay SET note = 'b' WHERE id = 1",
        r#"INSERT INTO pay (id, note, home) VALUES (2, 'b', {"zip":3})"#,
        "INSERT INTO pay (id, note) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET note = 'c'",
    ];
    for (user, _) in USERS {
        let runtime = runtime();
        for sql in allowed {
            run(&runtime, user, sql).unwrap_or_else(|error| panic!("{user}: {sql}: {error}"));
        }
        for collection in ["docs", "pay"] {
            let rows = stored(&runtime, collection).join("\n");
            assert!(rows.contains("Rio"), "{user}: {collection}: {rows}");
            assert!(!rows.contains("Lima"), "{user}: {collection}: {rows}");
        }
    }
    // A denial for another collection changes nothing here.
    let runtime = runtime();
    for sql in [
        r#"UPDATE docs SET home = {"city":"Lima"} WHERE id = 1"#,
        r#"UPDATE docs SET body = {"id":1,"salary":99} WHERE id = 1"#,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"salary":7})"#,
        r#"UPDATE pay SET home = {} WHERE id = 1"#,
    ] {
        run(&runtime, "free", sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn a_change_by_row_id_writes_no_denied_field_either() {
    let runtime = runtime();
    let before = [stored(&runtime, "docs"), stored(&runtime, "pay")];
    for (user, _) in USERS {
        for (collection, payload, path) in [
            ("docs", r#"{"fields":{"body":{"home":5}}}"#, ""),
            ("docs", r#"{"fields":{"body":{"home":{}}}}"#, ""),
            ("docs", r#"{"home":5}"#, ""),
            ("docs", r#"{"home":null}"#, ""),
            ("docs", "5", ""),
            ("docs", r#"{"id":1,"note":"b"}"#, "body"),
            ("docs", r#"{"zip":2}"#, "body/home"),
            ("docs", r#"{"zip":2}"#, "fields/home"),
            ("pay", r#"{"fields":{"home":{"zip":2}}}"#, ""),
            ("pay", r#"{"zip":2}"#, "fields/home"),
        ] {
            let what = format!("{user}: {collection} {payload} {path}");
            let error = patch(&runtime, user, collection, payload, path).expect_err(&what);
            assert!(error.contains(REFUSED), "{what}: {error}");
        }
    }
    assert_eq!([stored(&runtime, "docs"), stored(&runtime, "pay")], before);
    for (user, _) in USERS {
        for (collection, payload, path) in [
            ("docs", r#"{"note":"b"}"#, ""),
            // A merge patch goes into the object that is there.
            ("docs", r#"{"home":{"zip":2}}"#, ""),
            ("docs", r#"{"body":{"home":{"zip":3}}}"#, ""),
            (
                "docs",
                r#"{"fields":{"body":{"note":"c","home":{"zip":5}}}}"#,
                "",
            ),
            ("docs", r#""d""#, "fields/body/note"),
            ("docs", "4", "body/home/zip"),
            ("pay", r#"{"fields":{"note":"b"}}"#, ""),
        ] {
            let what = format!("{user}: {collection} {payload} {path}");
            patch(&runtime, user, collection, payload, path).expect(&what);
        }
    }
    let rows = stored(&runtime, "docs").join("\n");
    assert!(rows.contains("Rio"), "{rows}");
}

/// Rows and documents that do not come through SQL.
#[test]
fn new_rows_without_sql_hold_no_denied_field() {
    let runtime = runtime();
    let row = |home: &str| CreateRowInput {
        collection: "pay".to_string(),
        fields: vec![
            ("id".to_string(), Value::Integer(5)),
            ("home".to_string(), Value::Json(home.as_bytes().to_vec())),
        ],
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    };
    let document = |body: &str| CreateDocumentInput {
        collection: "docs".to_string(),
        body: json(body),
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    };
    for (user, _) in USERS {
        let errors = [
            as_user(user, || runtime.create_row(row(r#"{"city":"Lima"}"#))),
            as_user(user, || {
                runtime.create_document(document(r#"{"id":5,"salary":7}"#))
            }),
        ];
        for answer in errors {
            let error = answer.map(|made| made.id).expect_err(user).to_string();
            assert!(error.contains(REFUSED), "{user}: {error}");
        }
    }
    as_user("named", || runtime.create_row(row(r#"{"zip":1}"#))).expect("a free row");
    as_user("named", || {
        runtime.create_document(document(r#"{"id":5,"note":"b"}"#))
    })
    .expect("a free document");
}

#[test]
fn only_the_server_sets_the_moderation_mark() {
    let runtime = runtime();
    runtime
        .execute_query("CREATE TABLE posts (id INT PRIMARY KEY, words TEXT)")
        .expect("table");
    runtime
        .execute_query("INSERT INTO posts (id, words) VALUES (1, 'a')")
        .expect("row");
    let mark = "reserved system field";
    for sql in [
        "UPDATE posts SET __moderation_status = 'rejected' WHERE id = 1",
        "UPDATE posts SET __moderation_status = 'pending' WHERE id = 1",
        "INSERT INTO posts (id, words, __moderation_status) VALUES (2, 'b', 'pending')",
        "INSERT INTO posts (id, words, __moderation_status) VALUES (2, 'b', 'x'), (3, 'c', '')",
        "INSERT INTO posts (id, words) VALUES (1, 'b') \
         ON CONFLICT (id) DO UPDATE SET __moderation_status = 'rejected'",
    ] {
        for error in [
            run(&runtime, "free", sql).expect_err(sql),
            // Neither does an administrator, or a program that embeds the server.
            runtime.execute_query(sql).expect_err(sql).to_string(),
        ] {
            assert!(error.contains(mark), "{sql}: {error}");
        }
    }
    let payload = r#"{"fields":{"__moderation_status":"rejected"}}"#;
    let error = patch(&runtime, "free", "posts", payload, "").expect_err("by id");
    assert!(error.contains(mark), "{error}");
    let error = patch(
        &runtime,
        "free",
        "posts",
        r#""pending""#,
        "fields/__moderation_status",
    )
    .expect_err("by id");
    assert!(error.contains(mark), "{error}");
    let rows = runtime
        .execute_query("SELECT id FROM posts")
        .expect("read")
        .result
        .records;
    assert_eq!(rows.len(), 1, "the row is still there");
    // A copy of a row that passed its review.
    run(
        &runtime,
        "free",
        "INSERT INTO posts (id, words, __moderation_status) VALUES (4, 'd', '')",
    )
    .expect("an empty mark");
}
