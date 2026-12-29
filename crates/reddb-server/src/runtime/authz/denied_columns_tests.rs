use super::*;
use crate::application::ports::RuntimeEntityPort;
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::store::{AuthStore, PrincipalRef};
use crate::auth::{AuthConfig, Role, UserId};
use crate::entity_json;
use crate::runtime::masking::tests::as_user;

const RAW: &str = "alice@example.com";
/// The three ways to deny `email`, and a user without a denial.
const DENIED: [&str; 3] = ["named", "in_body", "anywhere"];
const COLLECTIONS: [&str; 2] = ["docs", "people"];

fn statement(effect: &str, resources: &[&str]) -> String {
    format!(
        r#"{{"effect":"{effect}","actions":["{}"],"resources":["{}"]}}"#,
        if effect == "allow" { "*" } else { "select" },
        resources.join(r#"",""#)
    )
}

fn attach(auth: &AuthStore, user: &str, statements: &[String]) {
    auth.create_user(user, "p", Role::Write).expect("user");
    let policy = format!(
        r#"{{"id":"{user}","version":1,"statements":[{}]}}"#,
        statements.join(",")
    );
    auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
        .expect("store policy");
    auth.attach_policy(PrincipalRef::User(UserId::platform(user)), user)
        .expect("attach policy");
}

fn runtime(binary: bool) -> (RedDBRuntime, Arc<AuthStore>) {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        &format!("SET CONFIG storage.binary_document_body = {binary}"),
        "CREATE DOCUMENT docs",
        // The first document has no email: one row does not speak for all.
        "INSERT INTO docs DOCUMENT VALUES ({\"n\":0,\"note\":\"first\"})",
        "INSERT INTO docs DOCUMENT VALUES ({\"n\":1,\"note\":\"words\",\"email\":\"alice@example.com\"})",
        "CREATE TABLE people (n INT PRIMARY KEY, email TEXT, note TEXT)",
        "INSERT INTO people (n, email, note) VALUES (1, 'alice@example.com', 'words')",
        "CREATE DOCUMENT notes",
        "INSERT INTO notes DOCUMENT VALUES ({\"n\":1,\"note\":\"plain\"})",
        "CREATE TABLE side (n INT PRIMARY KEY, note TEXT)",
        "INSERT INTO side (n, note) VALUES (1, 'plain')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let auth = Arc::new(AuthStore::new(AuthConfig::default()));
    let allow = || statement("allow", &["*"]);
    attach(&auth, "free", &[allow()]);
    for (user, resources) in [
        ("named", &["column:docs.email", "column:people.email"][..]),
        (
            "in_body",
            &["column:docs.body.email", "column:people.email"][..],
        ),
        ("anywhere", &["column:*.email"][..]),
    ] {
        attach(&auth, user, &[allow(), statement("deny", resources)]);
    }
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(Arc::clone(&auth));
    (runtime, auth)
}

fn as_writer<R>(user: &str, f: impl FnOnce() -> R) -> R {
    as_user(user, Role::Write, f)
}

/// The id of the row that holds the email.
fn row_id(runtime: &RedDBRuntime, collection: &str) -> EntityId {
    let page = runtime
        .scan_collection(collection, None, 10)
        .expect("server scan");
    let mut items = page.items.iter();
    items
        .find(|item| entity_json(item).to_string_compact().contains(RAW))
        .expect("row")
        .logical_id()
}

/// A denial by a pattern doesn't take the whole collection out of a search, so
/// every step has to look at the row. The scan of all rows didn't.
#[test]
fn context_search_leaves_out_rows_with_a_denied_column() {
    for (binary, reindex) in [(true, true), (true, false), (false, true), (false, false)] {
        let (runtime, _auth) = runtime(binary);
        let search = |query: &str, global_scan: bool| {
            let input = crate::application::SearchContextInput {
                query: query.to_string(),
                field: None,
                vector: None,
                collections: None,
                graph_depth: None,
                graph_max_edges: None,
                max_cross_refs: None,
                follow_cross_refs: None,
                expand_graph: None,
                global_scan: Some(global_scan),
                reindex: Some(reindex),
                limit: None,
                min_score: None,
            };
            let found = runtime.search_context(input).expect(query);
            let rows = found.tables.iter().chain(&found.documents);
            shown(rows.map(|found| &found.entity))
        };
        for user in DENIED {
            for query in ["words", RAW] {
                let text = as_writer(user, || search(query, true));
                assert!(!text.contains("alice"), "{binary} {user} {query}: {text}");
            }
        }
        // The pattern hides only the rows that have the field.
        let text = as_writer("anywhere", || search("first", true));
        assert!(text.contains("first"), "{binary}: {text}");
        let text = as_writer("free", || search("words", true));
        let rows: Vec<_> = text.lines().collect();
        assert_eq!(rows.len(), 2, "{binary}: {text}");
        assert!(rows.iter().all(|row| row.contains(RAW)), "{binary}: {text}");
        // The answer to `free` filled the index.
        for user in DENIED {
            let text = as_writer(user, || search("words", false));
            assert!(!text.contains("alice"), "{binary} {user}: {text}");
        }
    }
}

fn shown<'a>(entities: impl IntoIterator<Item = &'a UnifiedEntity>) -> String {
    let texts = entities
        .into_iter()
        .map(|e| entity_json(e).to_string_compact());
    texts.collect::<Vec<_>>().join("\n")
}

#[test]
fn a_whole_row_with_a_denied_column_is_refused() {
    for binary in [true, false] {
        let (runtime, _auth) = runtime(binary);
        for collection in COLLECTIONS {
            let id = row_id(&runtime, collection);
            let scan = || {
                let page = runtime.scan_collection(collection, None, 10)?;
                Ok::<_, RedDBError>(shown(&page.items))
            };
            let get = || {
                let entity = runtime.get_collection_entity(collection, id)?;
                Ok::<_, RedDBError>(shown(&entity))
            };
            for read in [&scan as &dyn Fn() -> RedDBResult<String>, &get] {
                let text = as_writer("free", read).expect("no denial");
                assert!(text.contains(RAW), "{binary} {collection}: {text}");
                for user in DENIED {
                    let error = as_writer(user, read).expect_err(user).to_string();
                    assert!(
                        error.contains(&format!("a column of `{collection}`"))
                            && error.contains("by name")
                            && !error.contains("email"),
                        "{binary} {user} {collection}: {error}"
                    );
                }
            }
            let logs = || {
                let query = std::collections::BTreeMap::new();
                let reply = crate::server::handle_log_query(&runtime, collection, &query);
                (
                    reply.status,
                    String::from_utf8_lossy(&reply.body).to_string(),
                )
            };
            let (status, text) = as_writer("free", logs);
            assert_eq!(status, 200, "{text}");
            let control = text.contains(RAW);
            assert!(control || collection == "docs", "{text}");
            for user in DENIED {
                let (status, text) = as_writer(user, logs);
                assert!(!text.contains(RAW), "{user} {collection}: {text}");
                assert!(!control || status == 403, "{user} {collection}: {text}");
            }
        }
        // Other collections stay as they were, for every form of the denial.
        for user in DENIED.into_iter().chain(["free"]) {
            for collection in ["notes", "side"] {
                let page = as_writer(user, || runtime.scan_collection(collection, None, 10));
                let text = shown(&page.expect("no such column").items);
                assert!(text.contains("plain"), "{user} {collection}: {text}");
            }
        }
    }
}

#[test]
fn search_leaves_out_what_a_policy_denies() {
    let (runtime, _auth) = runtime(true);
    let words = || Some(COLLECTIONS.map(str::to_string).to_vec());
    let query = || "words".to_string();
    let searches: [(&str, &dyn Fn() -> RedDBResult<String>); 3] = [
        ("multimodal", &|| {
            let found = runtime.search_multimodal(query(), words(), None, None, None)?;
            Ok(shown(found.matches.iter().map(|found| &found.entity)))
        }),
        ("text", &|| {
            let found = runtime.search_text(query(), words(), None, None, None, None, false)?;
            Ok(shown(found.matches.iter().map(|found| &found.entity)))
        }),
        ("hybrid", &|| {
            let found = runtime.search_hybrid(
                None,
                Some(query()),
                None,
                words(),
                None,
                None,
                None,
                Vec::new(),
                None,
                None,
                None,
            )?;
            Ok(shown(found.matches.iter().map(|found| &found.entity)))
        }),
    ];
    for (name, search) in searches {
        let text = as_writer("free", search).expect(name);
        assert!(text.contains(RAW), "{name}: {text}");
        for user in DENIED {
            let text = as_writer(user, search).unwrap_or_default();
            assert!(!text.contains(RAW), "{name} {user}: {text}");
        }
    }
}

#[test]
fn the_reply_to_a_write_does_not_show_a_denied_column() {
    let (runtime, _auth) = runtime(true);
    for collection in COLLECTIONS {
        let id = row_id(&runtime, collection);
        for user in DENIED.into_iter().chain(["free"]) {
            let reply = as_writer(user, || {
                runtime.patch_entity(crate::application::PatchEntityInput {
                    collection: collection.to_string(),
                    id,
                    payload: crate::json!({"fields": crate::json!({"note": user})}),
                    operations: Vec::new(),
                })
            })
            .expect("a write needs no right to read");
            assert_eq!(reply.id, id);
            let text = shown(&reply.entity);
            assert_eq!(text.contains(RAW), user == "free", "{user}: {text}");
            let page = runtime.scan_collection(collection, None, 10);
            let stored = shown(&page.expect("server scan").items);
            assert!(stored.contains(&format!("\"{user}\"")), "{user}: {stored}");
            assert!(stored.contains(RAW), "{user}: {stored}");
        }
    }
}

#[test]
fn a_patch_with_ttl_has_one_answer_for_every_document() {
    for binary in [true, false] {
        let (runtime, auth) = runtime(binary);
        let deny = statement("deny", &["column:docs.ttl"]);
        attach(&auth, "no_ttl", &[statement("allow", &["*"]), deny]);
        for sql in [
            "INSERT INTO docs DOCUMENT VALUES ({\"mark\":\"with\",\"ttl\":\"silver\"})",
            "INSERT INTO docs DOCUMENT VALUES ({\"mark\":\"without\"})",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let stored = || {
            let page = runtime.scan_collection("docs", None, 10);
            page.expect("server scan").items
        };
        let id = |mark: &str| {
            let mark = format!("\"{mark}\"");
            let items = stored();
            let mut items = items.iter();
            items
                .find(|item| entity_json(item).to_string_compact().contains(&mark))
                .expect("document")
                .logical_id()
        };
        let ids = [id("with"), id("without")];
        let patch = |user: &str, id: EntityId, payload: &str| {
            as_writer(user, || {
                runtime.patch_entity(crate::application::PatchEntityInput {
                    collection: "docs".to_string(),
                    id,
                    payload: crate::json::from_str(payload).expect("json"),
                    operations: Vec::new(),
                })
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
        };

        let before = shown(&stored());
        for payload in [r#"{"a":1,"ttl":"gold"}"#, r#"{"a":1,"ttl":"30m"}"#] {
            let answers = ids.map(|id| patch("no_ttl", id, payload));
            assert!(answers[0].is_err(), "{binary} {payload}: {answers:?}");
            assert_eq!(answers[0], answers[1], "{binary} {payload}");
        }
        assert_eq!(shown(&stored()), before, "{binary}");

        for id in ids {
            // Here the name is the lifetime for every document.
            for payload in [r#"{"ttl":"30m"}"#, r#"{"body":{"a":1},"ttl":"30m"}"#] {
                let answer = patch("no_ttl", id, payload);
                assert_eq!(answer, Ok(()), "{binary} {payload}");
            }
        }
        // Without the denial the document decides.
        assert_eq!(patch("free", ids[0], r#"{"a":2,"ttl":"gold"}"#), Ok(()));
        assert!(patch("free", ids[1], r#"{"a":2,"ttl":"gold"}"#).is_err());
        assert!(shown(&stored()).contains("gold"), "{binary}");
    }
}

#[test]
fn a_statement_reads_the_field_it_names() {
    let (runtime, auth) = runtime(true);
    for sql in [
        "INSERT INTO docs DOCUMENT VALUES ({\"n\":2,\"payment\":{\"card\":\"4111\",\"brand\":\"x\"}})",
        "CREATE TABLE own (n INT PRIMARY KEY, body TEXT, secret TEXT)",
        "CREATE GRAPH net",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let denied = [
        "column:docs.payment.card",
        "column:docs.salary",
        "column:own.secret",
        "column:net.properties.salary",
        "column:graph.age",
    ];
    let policy = [statement("allow", &["*"]), statement("deny", &denied)];
    attach(&auth, "clerk", &policy);

    let refused = |user: &str, collection: &str, names: &[&str]| {
        as_writer(user, || runtime.check_columns_read(collection, names))
            .err()
            .map(|error| error.to_string())
    };
    for user in DENIED {
        for name in [
            "email",
            "EMAIL",
            "body.email",
            "BODY.email",
            "email.domain",
            "body.email.domain",
            "body",
            "Body",
            "*",
        ] {
            let error = refused(user, "docs", &["n", name]);
            let error = error.unwrap_or_else(|| panic!("{user} may read {name}"));
            // The refusal names the column only if the read did.
            let expected = match name.to_lowercase().contains("email") {
                true => "column `email` of `docs`",
                false => "a column of `docs`",
            };
            assert!(error.to_lowercase().contains(expected), "{name}: {error}");
        }
        assert!(refused(user, "people", &["*"]).is_some(), "{user}");
        assert!(refused(user, "people", &["Email"]).is_some(), "{user}");
        // Neither another field, nor a longer name that starts the same way.
        for (collection, name) in [
            ("docs", "n"),
            ("docs", "body.note"),
            ("docs", "emails"),
            ("people", "note"),
            ("people", "body.note"),
            ("notes", "*"),
            ("side", "*"),
        ] {
            let error = refused(user, collection, &[name]);
            assert_eq!(error, None, "{user} {collection}.{name}");
        }
    }
    for (collection, name, expected) in [
        ("docs", "payment.card", true),
        ("docs", "body.payment.card", true),
        ("docs", "payment", true),
        ("docs", "body", true),
        ("docs", "*", true),
        ("docs", "payment.brand", false),
        // A document without `open` answers this with its `salary`. A path in
        // the body reads nothing else.
        ("docs", "open.salary", true),
        ("docs", "f.salary", true),
        ("docs", "f.open.SALARY", true),
        ("docs", "zz.body", true),
        ("docs", "zz.payment.card", true),
        ("docs", "[salary]", true),
        ("docs", "body.open.salary", false),
        ("docs", "salary_net.x", false),
        ("own", "zz.secret", true),
        ("own", "zz.note", false),
        ("net", "zz.age", true),
        ("docs", "salary.net", true),
        ("own", "body", false),
        ("own", "body.x", false),
        ("own", "body.secret", true),
        ("own", "*", true),
        ("net", "salary", true),
        ("net", "properties.salary", true),
        ("net", "properties", true),
        ("net", "age", true),
        ("net", "label", false),
        ("people", "*", false),
    ] {
        let error = refused("clerk", collection, &[name]);
        assert_eq!(error.is_some(), expected, "{collection}.{name}: {error:?}");
    }
    let error = refused("clerk", "docs", &["body.payment"]).expect("holds the card");
    assert!(
        error.contains("column `body.payment` of `docs`") && !error.contains("card"),
        "{error}"
    );
    // `*` can come with the columns it stands for.
    for user in DENIED {
        let error = refused(user, "people", &["*", "note", "email"]).expect(user);
        assert!(
            error.contains("a column of `people`") && !error.contains("email"),
            "{user}: {error}"
        );
    }
    // The server itself and embedded use carry no identity.
    assert!(runtime.check_columns_read("docs", ["*"]).is_ok());
    assert!(refused("free", "docs", &["*", "email"]).is_none());
}

/// `home.city` also reads the JSON in a text, so the text shows the field.
#[test]
fn a_text_with_json_in_it_shows_its_fields() {
    let (runtime, auth) = runtime(true);
    let deny = statement("deny", &["column:*.city"]);
    attach(&auth, "clerk", &[statement("allow", &["*"]), deny]);
    for sql in [
        r#"INSERT INTO notes DOCUMENT VALUES ({"n":2,"home":"{\"size\":1}","note":"{no json"})"#,
        r#"INSERT INTO notes DOCUMENT VALUES ({"n":3,"home":" {\"city\":\"Lima\"}"})"#,
    ] {
        for column in ["home", "note", "*"] {
            let read = read(&runtime, "clerk", &format!("SELECT {column} FROM notes"));
            read.expect("no row has the field yet");
        }
        runtime.execute_query(sql).expect(sql);
    }
    for (column, open) in [
        ("home", false),
        ("*", false),
        ("home.city", false),
        ("note", true),
    ] {
        let read = read(&runtime, "clerk", &format!("SELECT {column} FROM notes"));
        assert_eq!(read.is_ok(), open, "{column}: {read:?}");
    }
}

/// A generated column shows what it was computed from.
#[test]
fn a_generated_column_is_denied_with_its_source() {
    let (runtime, auth) = runtime(true);
    for sql in [
        "CREATE TABLE made (n INT PRIMARY KEY, email TEXT, note TEXT, low TEXT GENERATED ALWAYS AS (LOWER(email)) STORED, twice TEXT GENERATED ALWAYS AS (CONCAT(low, low)) STORED, virt TEXT GENERATED ALWAYS AS (UPPER(email)) VIRTUAL, size INT GENERATED ALWAYS AS (n + 1) STORED)",
        "INSERT INTO made (n, email, note) VALUES (1, 'alice@example.com', 'x')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    attach(
        &auth,
        "strict",
        &[
            statement("allow", &["*"]),
            statement("deny", &["column:made.email"]),
        ],
    );
    attach(
        &auth,
        "partly",
        &[
            statement("allow", &["*"]),
            statement("allow", &["column:made.low"]),
            statement("deny", &["column:made.email"]),
        ],
    );
    let run = |user: &str, sql: &str| {
        as_writer(user, || runtime.execute_query(sql)).map_err(|error| error.to_string())
    };
    for user in ["strict", "anywhere"] {
        for column in ["low", "twice", "virt", "LOW"] {
            for sql in [
                format!("SELECT {column} FROM made"),
                format!("SELECT n FROM made WHERE {column} = 'x'"),
                format!("SELECT n FROM made ORDER BY {column}"),
                format!("UPDATE made SET note = {column}"),
            ] {
                let error = run(user, &sql).expect_err(&sql);
                assert!(error.contains("permission denied"), "{user} {sql}: {error}");
            }
        }
        for sql in [
            "SELECT n, note, size FROM made WHERE size = 2",
            "UPDATE made SET note = 'y' WHERE size = 2",
            "INSERT INTO made (n, email) VALUES (2, 'b')",
            "DELETE FROM made WHERE n = 2",
        ] {
            run(user, sql).expect(sql);
        }
    }
    // A policy can allow a generated column by its own name, and with it the
    // column that is computed from this one.
    let row = run("partly", "SELECT low, twice FROM made").expect("allowed by name");
    assert_eq!(row.result.records[0].get("low"), Some(&Value::text(RAW)));
    for column in ["virt", "email"] {
        run("partly", &format!("SELECT {column} FROM made")).expect_err(column);
    }
}

#[test]
fn a_denial_counts_only_while_it_applies() {
    let (runtime, auth) = runtime(true);
    for (user, resource, condition) in [
        (
            "past",
            "column:docs.email",
            r#"{"expires_at":"2020-01-01T00:00:00Z"}"#,
        ),
        (
            "later",
            "column:*.email",
            r#"{"valid_from":"2100-01-01T00:00:00Z"}"#,
        ),
        (
            "others",
            "column:tenant/acme/docs.email",
            r#"{"valid_from":1}"#,
        ),
    ] {
        let mut deny = statement("deny", &[resource]);
        deny.pop();
        deny.push_str(&format!(r#","condition":{condition}}}"#));
        attach(&auth, user, &[statement("allow", &["*"]), deny]);
        let page = as_writer(user, || runtime.scan_collection("docs", None, 10));
        let text = shown(&page.unwrap_or_else(|error| panic!("{user}: {error}")).items);
        assert!(text.contains(RAW), "{user}: {text}");
    }
}

#[test]
fn ask_does_not_confirm_a_value_the_caller_may_not_read() {
    use crate::runtime::ask_pipeline::{filter_values, CandidateCollections, TokenSet};
    let (runtime, _auth) = runtime(true);
    for sql in [
        "CREATE TABLE masked (n INT PRIMARY KEY, email TEXT MASKED WITH EMAIL)",
        "INSERT INTO masked (n, email) VALUES (1, 'alice@example.com')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let matches = |collection: &str| {
        let candidates = CandidateCollections {
            collections: vec![collection.to_string()],
            columns_by_collection: HashMap::new(),
        };
        let tokens = TokenSet {
            keywords: Vec::new(),
            literals: vec![RAW.to_string()],
        };
        let scope = runtime.ask_retrieval_scope();
        filter_values(&runtime, &scope, &candidates, &tokens, 10).len()
    };
    for collection in COLLECTIONS {
        assert_eq!(as_writer("free", || matches(collection)), 1, "{collection}");
        for user in DENIED {
            let found = as_writer(user, || matches(collection));
            assert_eq!(found, 0, "{user} {collection}");
        }
    }
    assert_eq!(as_writer("free", || matches("masked")), 0);
    assert_eq!(as_user("free", Role::Admin, || matches("masked")), 1);
}

#[test]
fn a_plan_needs_the_rights_of_its_statement() {
    let (runtime, auth) = runtime(true);
    runtime.execute_query("ANALYZE people").expect("analyze");
    attach(&auth, "side_only", &[statement("allow", &["table:side"])]);
    let server = crate::server::RedDBServer::new(runtime.clone());
    let plans = |sql: &str| {
        let body = crate::json!({ "query": sql }).to_string_compact();
        [
            runtime.explain_query(sql).is_ok(),
            runtime.execute_query(&format!("EXPLAIN {sql}")).is_ok(),
            server.handle_query_explain(body.into_bytes()).status == 200,
        ]
    };
    let guess = "SELECT n FROM people WHERE email = 'alice@example.com'";
    for sql in [
        guess,
        "SELECT * FROM people",
        "SELECT COUNT(*) FROM people",
        "SELECT * FROM (SELECT n FROM people) q",
        "WITH q AS (SELECT n FROM people) SELECT * FROM q",
        "SELECT n FROM side WHERE n IN (SELECT n FROM people)",
        "SELECT n FROM side UNION SELECT n FROM people",
        "UPDATE people SET note = 'x'",
        "DELETE FROM people",
    ] {
        assert_eq!(plans(sql), [true; 3], "embedded use: {sql}");
        assert_eq!(as_writer("free", || plans(sql)), [true; 3], "{sql}");
        assert_eq!(as_writer("side_only", || plans(sql)), [false; 3], "{sql}");
        // The refusal says nothing that the statement didn't say itself.
        let refused = as_writer("side_only", || runtime.explain_query(sql).err());
        let refused = refused.expect(sql).to_string();
        assert!(refused.contains("permission denied"), "{sql}: {refused}");
        for detail in ["email", "note", "alice", "words", "rows"] {
            let told = refused.contains(detail) && !sql.contains(detail);
            assert!(!told, "{sql}: {refused}");
        }
    }
    let own = "SELECT n FROM side WHERE n = 1";
    assert_eq!(as_writer("side_only", || plans(own)), [true; 3]);
    for user in DENIED {
        assert_eq!(as_writer(user, || plans(guess)), [false; 3], "{user}");
        let other = "SELECT n FROM people WHERE note = 'words'";
        assert_eq!(as_writer(user, || plans(other)), [true; 3], "{user}");
    }
}

#[test]
fn the_search_for_a_denied_field_stops_with_its_statement() {
    let (runtime, _auth) = runtime(true);
    let read = || runtime.check_columns_read("docs", ["*"]);
    let request = crate::runtime::query_budget::RequestCancellation::new();
    let _request = request.install();
    let error = as_writer("anywhere", read).expect_err("denied");
    assert!(error.to_string().contains("a column of `docs`"), "{error}");
    request.cancel();
    let error = as_writer("anywhere", read).expect_err("stopped");
    assert!(error.to_string().contains("query_cancelled"), "{error}");
}

/// The value of `email` that a user may read in `has`.
const OWN: &str = "own@example.com";

/// `has` and `later` have an `email` of their own, not in every row; `lacks`
/// has none. The third row of `people` has no partner.
fn runtime_with_joins() -> (RedDBRuntime, Arc<AuthStore>) {
    let (runtime, auth) = runtime(true);
    for sql in [
        "INSERT INTO people (n, email, note) VALUES (2, 'alice@example.com', 'b'), (3, 'alice@example.com', 'c')",
        "CREATE TABLE has (n INT PRIMARY KEY, email TEXT)",
        "INSERT INTO has (n, email) VALUES (1, 'own@example.com')",
        "INSERT INTO has (n) VALUES (2)",
        "CREATE TABLE later (n INT PRIMARY KEY)",
        "INSERT INTO later (n) VALUES (2)",
        "ALTER TABLE later ADD COLUMN email TEXT",
        "INSERT INTO later (n, email) VALUES (1, 'own@example.com')",
        "CREATE TABLE lacks (n INT PRIMARY KEY)",
        "INSERT INTO lacks (n) VALUES (1), (2)",
        "CREATE TABLE copies (n INT, email TEXT)",
        "CREATE VIEW has_view AS SELECT n, email FROM has",
        "CREATE VIEW has_groups AS SELECT n, MAX(email) AS email FROM has GROUP BY n",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    (runtime, auth)
}

fn read(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<String, String> {
    as_writer(user, || runtime.execute_query(sql))
        .map(|result| crate::runtime::masking::tests::seen(&result))
        .map_err(|error| error.to_string())
}

/// The executor finds a column behind any name that it doesn't know.
#[test]
fn a_foreign_name_does_not_show_a_denied_column() {
    let (runtime, _auth) = runtime_with_joins();
    for sql in [
        "SELECT zz.email FROM people",
        "SELECT zz.email AS x FROM people p",
        "SELECT a.b.email FROM people",
        "SELECT zz.EMAIL FROM people",
        "SELECT \"zz\".\"email\" FROM people",
        "SELECT UPPER(zz.email) FROM people",
        "SELECT MAX(zz.email) FROM people",
        "SELECT COUNT(*) FROM people GROUP BY zz.email",
        "SELECT n FROM people WHERE zz.email LIKE 'alice%'",
        "SELECT n FROM people ORDER BY zz.email",
        "SELECT n, ROW_NUMBER() OVER (ORDER BY zz.email) AS r FROM people",
        "SELECT x FROM (SELECT zz.email AS x FROM people) s",
        "WITH c AS (SELECT zz.email AS x FROM people) SELECT x FROM c",
        "SELECT n FROM lacks WHERE n IN (SELECT n FROM people WHERE zz.email LIKE 'alice%')",
        "SELECT zz.email FROM docs",
        "SELECT zz.body FROM docs",
        "SELECT l.email FROM lacks l JOIN people p ON l.n = p.n",
        "SELECT lacks.email FROM lacks JOIN people p ON lacks.n = p.n",
        "SELECT p.n FROM lacks l JOIN people p ON l.n = p.n WHERE l.email LIKE 'alice%'",
        "SELECT d.email FROM notes d JOIN people p ON d.n = p.n",
        "SELECT l.n FROM lacks l WHERE EXISTS (SELECT 1 FROM people p WHERE p.n = l.n AND l.email = 'x')",
        "INSERT INTO copies (n, email) SELECT n, zz.email FROM people",
        "UPDATE people SET note = zz.email WHERE n = 1",
        "UPDATE people SET note = lacks.email WHERE n = 1",
        "UPDATE people SET note = 'x' WHERE zz.email LIKE 'alice%'",
        "DELETE FROM people WHERE LOWER(zz.email) = 'alice@example.com'",
        "INSERT INTO people (n, note) VALUES (1, 'x') ON CONFLICT (n) DO UPDATE SET note = zz.email",
        "UPDATE people SET note = s.email FROM lacks s WHERE people.n = s.n",
        "EXPLAIN SELECT zz.email FROM people",
    ] {
        let error = read(&runtime, "named", sql).expect_err(sql);
        assert!(
            error.contains("denies you") || error.contains("unknown column"),
            "{sql}: {error}"
        );
    }
    let stored = runtime
        .execute_query("SELECT note FROM people")
        .expect("stored");
    assert!(!crate::runtime::masking::tests::seen(&stored).contains("alice"));
    for sql in [
        "SELECT p.note FROM people p",
        "SELECT people.note FROM people",
        "SELECT zz.note FROM people",
        "SELECT 'x.email', n FROM people",
        "UPDATE people SET note = people.note WHERE people.n = 1",
    ] {
        let answer = |user: &str| {
            let shown = read(&runtime, user, sql).expect(sql);
            let mut words: Vec<_> = shown.split(' ').map(str::to_string).collect();
            words.sort();
            words
        };
        assert_eq!(answer("named"), answer("free"), "{sql}");
    }
}

/// A row of `has` without an `email` has none; it is not that of `people`.
#[test]
fn a_join_reads_the_column_of_the_relation_it_names() {
    let (runtime, _auth) = runtime_with_joins();
    for (from, own) in [
        ("has o JOIN people p ON o.n = p.n", true),
        ("people p JOIN has o ON o.n = p.n", true),
        ("people p LEFT JOIN has o ON o.n = p.n", true),
        ("has o RIGHT JOIN people p ON o.n = p.n", true),
        ("has o FULL JOIN people p ON o.n = p.n", true),
        ("people p CROSS JOIN has o", true),
        ("has o JOIN people p USING (n)", true),
        ("later o JOIN people p ON o.n = p.n", true),
        ("people p LEFT JOIN later o ON o.n = p.n", true),
        (
            "(SELECT n, email FROM has) o JOIN people p ON o.n = p.n",
            true,
        ),
        (
            "people p LEFT JOIN (SELECT n, email FROM has) o ON o.n = p.n",
            true,
        ),
        (
            "people p JOIN lacks l ON l.n = p.n JOIN has o ON o.n = p.n",
            true,
        ),
        (
            "lacks l JOIN people p ON l.n = p.n JOIN has o ON o.n = p.n",
            true,
        ),
        (
            "has o JOIN lacks l ON l.n = o.n JOIN people p ON o.n = p.n",
            true,
        ),
        (
            "lacks l JOIN has o ON l.n = o.n RIGHT JOIN people p ON o.n = p.n",
            true,
        ),
        ("people p LEFT JOIN has o ON o.n = p.n AND o.n > 5", false),
    ] {
        for (sql, shows) in [
            (format!("SELECT p.n, o.email FROM {from}"), own),
            (format!("SELECT o.email AS x FROM {from}"), own),
            (format!("SELECT LOWER(o.email) AS x FROM {from}"), own),
            (format!("SELECT MAX(o.email) AS x FROM {from}"), own),
            (
                format!("SELECT p.n FROM {from} WHERE o.email LIKE 'alice%'"),
                false,
            ),
            (
                format!("SELECT o.email, COUNT(*) AS c FROM {from} GROUP BY o.email"),
                own,
            ),
            (
                format!("SELECT p.n, o.email FROM {from} ORDER BY o.email"),
                own,
            ),
        ] {
            let shown = match read(&runtime, "named", &sql) {
                Ok(shown) => shown,
                // Not every form runs with every relation, for anyone.
                Err(error) => {
                    assert!(!error.contains("denies you"), "{sql}: {error}");
                    assert!(read(&runtime, "free", &sql).is_err(), "{sql}: {error}");
                    continue;
                }
            };
            assert!(!shown.contains("alice"), "{sql}: {shown}");
            if !sql.contains("WHERE") {
                assert_eq!(shown.contains(OWN), shows, "{sql}: {shown}");
            }
        }
        let sql = format!("SELECT p.n FROM {from} WHERE o.email LIKE 'alice%'");
        if let Ok(result) = as_writer("named", || runtime.execute_query(&sql)) {
            assert!(result.result.records.is_empty(), "{sql}");
        }
    }
    // A view keeps its own columns in a join. A form that can't be read is
    // refused; none of them shows the value of `people`.
    for (with, from) in [
        ("", "has_view o JOIN people p ON o.n = p.n"),
        ("", "people p JOIN has_view o ON o.n = p.n"),
        ("", "people p LEFT JOIN has_view o ON o.n = p.n"),
        ("", "has_view o RIGHT JOIN people p ON o.n = p.n"),
        ("", "has_groups o JOIN people p ON o.n = p.n"),
        ("", "people p LEFT JOIN has_groups o ON o.n = p.n"),
        (
            "WITH o AS (SELECT n, email FROM has) ",
            "people p JOIN o ON o.n = p.n",
        ),
    ] {
        for sql in [
            format!("{with}SELECT o.email FROM {from}"),
            format!("{with}SELECT p.n, o.email FROM {from}"),
            format!("{with}SELECT UPPER(o.email) AS x FROM {from}"),
            format!("{with}SELECT MAX(o.email) AS x FROM {from}"),
            format!("{with}SELECT p.n FROM {from} WHERE o.email LIKE 'alice%'"),
            format!("{with}SELECT o.email, COUNT(*) AS c FROM {from} GROUP BY o.email"),
            format!("{with}SELECT p.n, o.email FROM {from} ORDER BY o.email"),
        ] {
            let shown = as_writer("named", || runtime.execute_query(&sql))
                .map(|answer| {
                    assert!(
                        !sql.contains("WHERE") || answer.result.records.is_empty(),
                        "{sql}"
                    );
                    crate::runtime::masking::tests::seen(&answer)
                })
                .unwrap_or_else(|error| error.to_string());
            assert!(!shown.to_lowercase().contains("alice@"), "{sql}: {shown}");
        }
    }
    let sql = "SELECT o.email FROM has_view o JOIN people p ON o.n = p.n";
    let shown = read(&runtime, "named", sql).expect(sql);
    assert!(shown.contains(OWN), "{sql}: {shown}");
    let copy = "INSERT INTO copies (n, email) SELECT p.n, o.email FROM people p LEFT JOIN has o ON o.n = p.n";
    let _ = read(&runtime, "named", copy);
    let copies = runtime
        .execute_query("SELECT n, email FROM copies")
        .expect("copies");
    assert!(!crate::runtime::masking::tests::seen(&copies).contains("alice"));
}

/// Only a join that needs them gets the extra names.
#[test]
fn a_join_has_no_extra_columns() {
    let (runtime, _auth) = runtime_with_joins();
    let own = |user: &str, sql: &str| {
        let query = match reddb_rql::modes::parse_multi(sql).expect(sql) {
            QueryExpr::Join(join) => join,
            other => panic!("{sql}: {other:?}"),
        };
        as_writer(user, || {
            let _scope = crate::runtime::join_own_columns::enter(&runtime, &query);
            crate::runtime::join_own_columns::current().len()
        })
    };
    let named = "SELECT p.n, o.email FROM has o JOIN people p ON o.n = p.n";
    let plain = "SELECT p.n, p.note FROM has o JOIN people p ON o.n = p.n";
    assert_eq!(own("named", named), 1);
    assert_eq!(own("named", plain), 0);
    assert_eq!(own("free", named), 0);
    assert!(crate::runtime::join_own_columns::current().is_empty());
    let result = as_writer("named", || runtime.execute_query(named)).expect(named);
    for record in &result.result.records {
        let mut names: Vec<_> = record
            .column_names()
            .iter()
            .map(|n| n.to_string())
            .collect();
        names.sort();
        assert_eq!(names, ["o.email", "p.n"]);
    }
}

/// The parser marks a constant with `LIT:` and the type of a cast with `TYPE:`.
/// A quoted name can start like that too.
#[test]
fn a_name_that_looks_like_a_constant_is_checked() {
    let (runtime, _auth) = runtime_with_joins();
    let joins = [
        "lacks l JOIN people p ON l.n = p.n",
        "people p JOIN lacks l ON l.n = p.n",
    ];
    // A point can be a constant too.
    for sql in [
        "CREATE TABLE homes (n INT, home GEOPOINT, base GEOPOINT)",
        "INSERT INTO homes (n, home, base) VALUES (1, '10.5,20.5', '1,1')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    for point in ["x.home", "zz[home]"] {
        let from = "homes h JOIN lacks l ON h.n = l.n";
        let sql = format!("SELECT GEO_MIDPOINT('{point}', h.base) AS x FROM {from}");
        let shown = read(&runtime, "free", &sql).expect(&sql);
        assert!(!shown.contains("5.8"), "{sql}: {shown}");
    }
    for mark in ["LIT:", "TYPE:"] {
        for name in [
            format!("\"{mark}zz\".email"),
            format!("\"{mark}\".\"email\""),
            format!("\"{mark}people\".email"),
            format!("\"{mark}zz[email]\""),
            format!("p.\"{mark}zz\".email"),
            format!("p.\"{mark}zz[email]\""),
        ] {
            for item in [
                format!("{name} AS x"),
                format!("UPPER({name}) AS x"),
                format!("CONCAT({name}, 'q') AS x"),
                format!("COALESCE({name}, 'q') AS x"),
                format!("CAST({name} AS TEXT) AS x"),
                format!("MAX({name}) AS x"),
            ] {
                for from in joins {
                    let sql = format!("SELECT {item} FROM {from}");
                    if let Ok(shown) = read(&runtime, "named", &sql) {
                        assert!(!shown.to_lowercase().contains("alice"), "{sql}: {shown}");
                    }
                }
                let sql = format!("SELECT x FROM (SELECT {item} FROM people p) s");
                if let Ok(shown) = read(&runtime, "named", &sql) {
                    assert!(!shown.to_lowercase().contains("alice"), "{sql}: {shown}");
                }
            }
        }
    }
    for from in joins {
        let sql = format!("SELECT UPPER(\"LIT:zz\".email) AS x FROM {from}");
        let error = read(&runtime, "named", &sql).expect_err(&sql);
        assert!(error.contains("denies you"), "{sql}: {error}");
        // Constants and casts of the statement itself.
        let sql = format!(
            "SELECT 'x.email' AS a, CONCAT('b.email', p.note) AS b, CAST(p.n AS TEXT) AS c FROM {from} WHERE p.n = 1"
        );
        let shown = read(&runtime, "named", &sql).expect(&sql);
        assert!(
            shown.contains("x.email") && shown.contains("b.email"),
            "{shown}"
        );
        for constant in ["x.email", "p.email", "zz[email]"] {
            for sql in [
                format!("SELECT '{constant}' FROM {from}"),
                format!("SELECT p.n, '{constant}' AS x FROM {from}"),
                format!("SELECT DISTINCT '{constant}' AS x FROM {from}"),
            ] {
                for user in ["named", "free"] {
                    let shown = read(&runtime, user, &sql).expect(&sql);
                    assert!(
                        shown.contains(constant) && !shown.contains("alice"),
                        "{sql}: {shown}"
                    );
                }
            }
        }
    }
}

/// A value of the joined row has the name of its relation, so two relations
/// must not have the same.
#[test]
fn a_join_with_a_shared_name_is_refused_for_a_denied_column() {
    let (runtime, _auth) = runtime_with_joins();
    for sql in [
        "SELECT has.email FROM has o JOIN people o ON o.n = o.n",
        "SELECT has.email FROM has o LEFT JOIN people o ON o.n = o.n",
        "SELECT has.email FROM has o CROSS JOIN people o",
        "SELECT has.email FROM has o JOIN people o ON o.n = o.n JOIN lacks q ON q.n = o.n",
        "SELECT has.email FROM has people JOIN people ON people.n = people.n",
        "SELECT has.email FROM people o JOIN has o ON o.n = o.n",
        "SELECT has.email FROM has o JOIN people O ON o.n = O.n",
        "SELECT has.email FROM has people JOIN people o ON people.n = o.n",
        "SELECT has.email FROM has people JOIN people has ON people.n = has.n",
        "SELECT o.n FROM people o JOIN people o ON o.n = o.n",
        "SELECT people.n FROM people JOIN people ON people.n = people.n",
        "SELECT q.n FROM lacks o JOIN lacks q ON q.n = o.n JOIN has o ON o.n = q.n JOIN people p ON p.n = q.n",
        "SELECT has.email FROM (SELECT n, note FROM people) o JOIN has o ON o.n = o.n JOIN people p ON p.n = o.n",
        "SELECT x FROM (SELECT has.email AS x FROM has o JOIN people o ON o.n = o.n) s",
        "WITH c AS (SELECT has.email AS x FROM has o JOIN people o ON o.n = o.n) SELECT x FROM c",
        "SELECT n FROM lacks WHERE n IN (SELECT o.n FROM has o JOIN people o ON o.n = o.n WHERE has.email LIKE 'alice%')",
        "INSERT INTO copies (n, email) SELECT o.n, has.email FROM has o JOIN people o ON o.n = o.n",
        "DELETE FROM copies WHERE email IN (SELECT has.email FROM has o JOIN people o ON o.n = o.n)",
        "UPDATE copies SET n = 1 WHERE email NOT IN (SELECT has.email FROM has o JOIN people o ON o.n = o.n)",
    ] {
        let error = read(&runtime, "named", sql).expect_err(sql);
        assert!(error.contains("its own alias"), "{sql}: {error}");
    }
    // Without a denied or masked column nothing changes, and neither do joins
    // in which each table has its own name.
    for (user, sql) in [
        (
            "free",
            "SELECT has.email FROM has o JOIN people o ON o.n = o.n",
        ),
        (
            "named",
            "SELECT has.email FROM has o JOIN lacks o ON o.n = o.n",
        ),
        (
            "named",
            "SELECT a.n, b.note FROM people a JOIN people b ON a.n = b.n",
        ),
        (
            "named",
            "SELECT p.n FROM people JOIN people p ON p.n = people.n",
        ),
        (
            "named",
            "SELECT p.n FROM people people JOIN people p ON p.n = people.n",
        ),
    ] {
        read(&runtime, user, sql).expect(sql);
    }
}

/// Rows of one answer share their list of names. A mask, a denied column and
/// a hidden tenant answer as they do for one row.
#[test]
fn rows_that_share_their_names_hide_the_same_values() {
    let (runtime, auth) = runtime(true);
    let hidden = [
        statement("allow", &["*"]),
        statement("deny", &["column:*.secret", "column:*.tenant_id"]),
    ];
    attach(&auth, "limited", &hidden);
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    run("CREATE TABLE staff (id INT PRIMARY KEY, b INT, email TEXT MASKED WITH EMAIL, secret TEXT, tenant_id TEXT)");
    run("CREATE DOCUMENT files");
    for id in 0..20 {
        run(&format!(
            "INSERT INTO staff (id, b, email, secret, tenant_id) VALUES ({id}, {id}, 'alice@example.com', 'hush', 'acme')"
        ));
        // Every fourth document lacks a field and has a layout of its own.
        let b = if id % 4 == 3 { "" } else { r#""b":1,"# };
        run(&format!(
            r#"INSERT INTO files DOCUMENT VALUES ({{"id":{id},{b}"secret":"hush","tenant_id":"acme"}})"#
        ));
    }
    let rows = |user: &str, sql: &str| -> Vec<String> {
        let answer = as_writer(user, || runtime.execute_query(sql));
        let answer = answer.unwrap_or_else(|error| panic!("{user}: {sql}: {error}"));
        let shown = |record: &reddb_engine::query::unified::UnifiedRecord| {
            let fields = record.iter_fields();
            let mut fields: Vec<_> = fields
                .map(|(name, value)| format!("{name}={value:?}"))
                .collect();
            fields.sort();
            fields.join(" ")
        };
        answer.result.records.iter().map(shown).collect()
    };
    for (table, select) in [
        ("staff", "id"),
        ("staff", "id, b"),
        ("files", "id"),
        ("files", "id, b"),
    ] {
        let sql = format!("SELECT {select} FROM {table} WHERE id >= 0");
        let limited = rows("limited", &sql);
        assert_eq!(limited.len(), 20, "{sql}");
        for row in limited {
            for word in ["acme", "hush", "tenant"] {
                assert!(!row.contains(word), "{sql}: {word} in {row}");
            }
        }
        for row in rows("free", &sql) {
            assert!(row.contains("rtenant="), "{sql}: {row}");
            assert!(table == "files" || row.contains("acme"), "{sql}: {row}");
            assert!(!row.contains("hush"), "{sql}: {row}");
        }
    }
    for sql in [
        "SELECT id, secret FROM staff",
        "SELECT id, tenant_id FROM files",
    ] {
        assert!(
            as_writer("limited", || runtime.execute_query(sql)).is_err(),
            "{sql}"
        );
    }
    for sql in [
        "SELECT id, email FROM staff WHERE b >= 0",
        "SELECT id, b, email FROM staff",
    ] {
        for user in ["free", "limited"] {
            for row in rows(user, sql) {
                assert!(
                    row.contains("a***@example.com") && !row.contains(RAW),
                    "{user}: {row}"
                );
            }
        }
    }
}
