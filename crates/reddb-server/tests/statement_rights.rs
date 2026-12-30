//! Over gRPC the engine alone decides who may run a statement. So every kind
//! of statement needs a check: a user without any right sends each of them, as
//! a query, in a batch, prepared and to be explained (B-290).
use reddb_server::auth::enforcement_mode::PolicyEnforcementMode;
use reddb_server::auth::{policies::Policy, store::PrincipalRef};
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::grpc::proto::{
    red_db_client::RedDbClient, BatchQueryRequest, ExecutePreparedRequest, PrepareQueryRequest,
    QueryRequest,
};
use reddb_server::storage::StorageDeployPreset;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
use std::sync::Arc;
use tonic::{transport::Channel, Request};

mod statement_kinds;
use statement_kinds::{statements, For};

/// Nobody but the administrator may see a value or a name with this in it.
const HIDDEN: [&str; 2] = ["hidden-4711", "hidden_4711"];

const SETUP: &[&str] = &[
    "CREATE TABLE kept (id INT, note TEXT, spot GEOPOINT)",
    "INSERT INTO kept (id, note, spot) VALUES (1, 'hidden-4711', '1,1')",
    "CREATE INDEX kept_id ON kept (id)",
    "CREATE TABLE hidden_4711 (id INT)",
    "CREATE DOCUMENT papers",
    "CREATE POLICY own ON papers USING (id = 1)",
    "CREATE VECTOR marks DIM 2 METRIC cosine",
    "CREATE GRAPH web",
    "INSERT INTO web NODE (label, name) VALUES ('a', 'hidden-4711')",
    "CREATE GRAPH forest",
    "CREATE TREE org IN forest ROOT LABEL root MAX_CHILDREN 4",
    "CREATE QUEUE jobs",
    "QUEUE GROUP CREATE jobs workers",
    "QUEUE PUSH jobs 'hidden-4711'",
    "CREATE QUEUE failed",
    "CREATE STREAM events",
    "STREAM GROUP CREATE events workers",
    "STREAM APPEND events 'hidden-4711'",
    "CREATE KV cache",
    "KV PUT cache.key = 'hidden-4711' TAGS [shared]",
    "CREATE CONFIG app",
    "PUT CONFIG app pin = 'hidden-4711'",
    "CREATE VAULT safe",
    "VAULT PUT safe.key = 'hidden-4711'",
    "SET SECRET acme.hidden_4711 = 'hidden-4711'",
    "SET KV plain.key = 'hidden-4711'",
    "CREATE TIMESERIES points",
    "CREATE METRIC svc.latency TYPE gauge ROLE sli",
    "CREATE HLL visitors",
    "CREATE SKETCH freqs",
    "CREATE FILTER known",
    "CREATE VIEW seen AS SELECT * FROM kept",
    "CREATE MATERIALIZED VIEW stored AS SELECT * FROM kept",
    "CREATE FUNCTION hidden_4711() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'",
    "CREATE RANKING best ON kept (id DESC) TOP 10",
    "CREATE RANKING hidden_4711 ON kept (id DESC) TOP 10",
    "CREATE SEQUENCE numbers",
    "CREATE SCHEMA parts",
    "CREATE MIGRATION later AS CREATE TABLE hidden_4711_later (id INT)",
];

/// Statements that the server takes before its parser sees them.
const BEFORE_THE_PARSER: &[(&str, For)] = &[
    ("CREATE RANKING made ON kept (id DESC) TOP 10", For::User),
    ("SHOW RANKINGS", For::User),
    (
        "CREATE ANALYTICS SOURCE made ON kept TIME FIELD id EVENT FIELD note ACTOR FIELD note",
        For::User,
    ),
    ("READ METRIC svc.latency", For::User),
    ("MERGE ABORT", For::Server),
    ("SET LOCAL TENANT 'globex'", For::Server),
    ("WITHIN TENANT 'globex' SELECT 1", For::Server),
    ("EXPLAIN ANALYZE SELECT COUNT(*) FROM kept", For::User),
    ("EXPLAIN ANALYZE DELETE FROM kept", For::User),
];

/// Statements that a user without any right may send. They work on the caller's
/// own session or rights, always fail, or leave out what the caller may not see.
const HARMLESS: &[&str] = &[
    "SELECT 1",
    "SHOW TENANT",
    "BEGIN",
    "START TRANSACTION READ ONLY",
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT here",
    "RELEASE SAVEPOINT here",
    "ROLLBACK TO SAVEPOINT here",
    // Always fail.
    "EVENTS BACKFILL STATUS kept",
    "INCR CONFIG app pin",
    "READ METRIC svc.latency",
    // Lists without what is hidden.
    "SHOW TABLES",
    "SHOW STATS",
    "SHOW INDEXES",
    "SHOW POLICIES",
    "SHOW FUNCTIONS",
    "SHOW SECRETS",
    "SHOW RANKINGS",
    "LIST CONFIG app",
    "LIST VAULT safe",
    "SEARCH TEXT 'hidden'",
    "SEARCH TEXT 'hidden' COLLECTION kept",
    "SEARCH MULTIMODAL 'hidden' COLLECTION kept",
    "SEARCH INDEX note VALUE 'hidden' COLLECTION kept",
    "SEARCH CONTEXT 'hidden'",
];

/// Statements of version control. The role `write` decides, outside a tenant,
/// and a merge or a revert then checks the rights to each row that it changes.
/// There is nothing to change here.
const VERSION_CONTROL: &[&str] = &[
    "CHECKPOINT 'made'",
    "MERGE 'mine'",
    "MERGE ABORT",
    "CHERRY PICK 'abc123'",
    "REVERT 'abc123'",
    "RESOLVE CONFLICT 'kept/1' USING THEIRS",
];

/// The same lists, which do show it to the administrator.
const LISTS: &[&str] = &[
    "SHOW TABLES",
    "SHOW STATS",
    "SHOW FUNCTIONS",
    "SHOW SECRETS",
    "SHOW RANKINGS",
    "SEARCH TEXT 'hidden' COLLECTION kept",
];

/// What the server says when a right is missing.
const REFUSALS: &[&str] = &[
    "permission denied",
    "denied by IAM policy",
    "cannot issue",
    "cannot use",
    "only an administrator",
    "only a platform administrator",
    "this reaches beyond one tenant",
];

struct Server {
    client: RedDbClient<Channel>,
    runtime: RedDBRuntime,
    users: Arc<AuthStore>,
    _folder: tempfile::TempDir,
}

/// The answer as text, or why there is none.
type Answer = Result<String, String>;

impl Server {
    /// Without `policies` the role of a user decides alone.
    async fn start(policies: bool) -> Self {
        let folder = tempfile::tempdir().expect("folder");
        let options = RedDBOptions::persistent(folder.path().join("statements.rdb"))
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("storage profile");
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let pager = runtime.db().store().pager().cloned().expect("pager");
        let config = AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        };
        let certificate = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let users = AuthStore::with_vault_certificate(config, pager, certificate).expect("users");
        let users = Arc::new(users);
        users.ensure_vault_secret_key();
        for (tenant, name, role) in [
            (None, "root", Role::Admin),
            (None, "other", Role::Read),
            (None, "reader", Role::Read),
            (None, "writer", Role::Write),
            (Some("acme"), "boss", Role::Admin),
        ] {
            users
                .create_user_in_tenant(tenant, name, "p", role)
                .expect(name);
        }
        if policies {
            let everything = r#"{"id":"everything","version":1,"statements":[
                {"effect":"allow","actions":["*"],"resources":["*"]}]}"#;
            users
                .put_policy(Policy::from_json_str(everything).expect("policy"))
                .expect("store the policy");
            for user in [UserId::platform("root"), UserId::scoped("acme", "boss")] {
                users
                    .attach_policy(PrincipalRef::User(user), "everything")
                    .expect("attach the policy");
            }
            users.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        }
        runtime.set_auth_store(Arc::clone(&users));

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address").to_string();
        let options = GrpcServerOptions {
            bind_addr: address.clone(),
            tls: None,
        };
        let served = RedDBGrpcServer::with_options(runtime.clone(), options, Arc::clone(&users));
        tokio::spawn(async move {
            let _ = served.serve_on(listener).await;
        });
        let client = RedDbClient::connect(format!("http://{address}"))
            .await
            .expect("connect");
        Self {
            client,
            runtime,
            users,
            _folder: folder,
        }
    }

    fn login(&self, tenant: Option<&str>, name: &str) -> User {
        let session = self.users.authenticate_in_tenant(tenant, name, "p");
        User {
            client: self.client.clone(),
            token: session.expect(name).token,
        }
    }

    /// What a refused statement must leave as it was. Neither the collections
    /// nor the fields of a row come in a fixed order.
    async fn state(&self, root: &User) -> Vec<serde_json::Value> {
        let mut collections = self.runtime.db().collections();
        collections.sort();
        let mut state = vec![serde_json::json!(collections)];
        for sql in [
            "SELECT id, note FROM kept",
            "QUEUE LEN jobs",
            "QUEUE PENDING jobs GROUP workers",
            "QUEUE LEN failed",
            "STREAM LEN events",
            "KV GET cache.key",
            "KV GET plain.key",
            "GET CONFIG app pin",
            "HLL COUNT visitors",
            "SKETCH COUNT freqs 'a'",
            "FILTER COUNT known",
        ] {
            state.push(match root.query(sql).await {
                Ok(text) => serde_json::from_str(&text).expect(sql),
                Err(error) => error.into(),
            });
        }
        state
    }
}

struct User {
    client: RedDbClient<Channel>,
    token: String,
}

impl User {
    fn ask<T>(&self, message: T) -> (RedDbClient<Channel>, Request<T>) {
        let mut request = Request::new(message);
        let token = format!("Bearer {}", self.token).parse().expect("header");
        request.metadata_mut().insert("authorization", token);
        (self.client.clone(), request)
    }

    async fn query(&self, sql: &str) -> Answer {
        let (mut client, request) = self.ask(query_request(sql));
        let answer = client.query(request).await;
        answer
            .map(|reply| reply.into_inner().result_json)
            .map_err(|status| status.message().to_string())
    }

    async fn batch(&self, sql: &str) -> Answer {
        let queries = vec![sql.to_string()];
        let (mut client, request) = self.ask(BatchQueryRequest { queries });
        let answer = client.batch_query(request).await;
        answer
            .map(|reply| {
                let results = reply.into_inner().results.into_iter();
                results.map(|result| result.result_json).collect()
            })
            .map_err(|status| status.message().to_string())
    }

    async fn explain(&self, sql: &str) -> Answer {
        let (mut client, request) = self.ask(query_request(sql));
        let answer = client.explain_query(request).await;
        answer
            .map(|reply| reply.into_inner().payload)
            .map_err(|status| status.message().to_string())
    }

    /// `None` when the statement can't be prepared.
    async fn prepared(&self, sql: &str) -> Option<Answer> {
        let query = sql.to_string();
        let (mut client, request) = self.ask(PrepareQueryRequest { query });
        let statement = client.prepare_query(request).await.ok()?.into_inner();
        let (mut client, request) = self.ask(ExecutePreparedRequest {
            prepared_id: statement.prepared_id,
            bind_json: vec!["1".to_string(); statement.parameter_count as usize],
        });
        let answer = client.execute_prepared(request).await;
        Some(
            answer
                .map(|reply| reply.into_inner().result_json)
                .map_err(|status| status.message().to_string()),
        )
    }
}

fn query_request(sql: &str) -> QueryRequest {
    QueryRequest {
        query: sql.to_string(),
        entity_types: vec![],
        capabilities: vec![],
        params: vec![],
    }
}

/// Whether an answer has something of what is hidden, or the number of a row.
fn shows_hidden(text: &str) -> bool {
    HIDDEN.iter().any(|hidden| text.contains(hidden)) || text.contains("\"entity_id\":")
}

/// What is wrong with an answer. `any_error` takes every error for a refusal.
fn judge(sql: &str, answer: &Answer, harmless: bool, any_error: bool) -> Option<String> {
    let (Ok(text) | Err(text)) = answer;
    let short: String = text.chars().take(200).collect();
    // The statement can come back in the answer.
    let told = text.replace(sql, "");
    let named = HIDDEN.iter().any(|hidden| sql.contains(hidden));
    if !named && shows_hidden(&told) {
        return Some(format!("shows what is hidden: {short}"));
    }
    if harmless {
        return None;
    }
    match answer {
        Ok(_) => Some(format!("is not refused: {short}")),
        Err(_) if any_error || REFUSALS.iter().any(|refusal| text.contains(refusal)) => None,
        Err(_) => Some(format!("fails, but not because of a right: {short}")),
    }
}

/// Send `sql` in each of the four ways, and say what is wrong.
async fn problems(user: &User, name: &str, sql: &str, harmless: bool) -> Vec<String> {
    let mut answers = vec![
        ("Query", user.query(sql).await, false),
        ("BatchQuery", user.batch(sql).await, false),
        ("ExplainQuery", user.explain(sql).await, false),
    ];
    if let Some(answer) = user.prepared(sql).await {
        // A value of another type can fail before the check.
        answers.push(("ExecutePrepared", answer, true));
    }
    // The planner doesn't know what the server takes before its parser.
    let early = BEFORE_THE_PARSER.iter().any(|(early, _)| *early == sql);
    answers
        .iter()
        .filter_map(|(way, answer, any_error)| {
            let any_error = *any_error || early && *way == "ExplainQuery";
            let problem = judge(sql, answer, harmless, any_error)?;
            Some(format!("{name}: {way}: {sql}: {problem}"))
        })
        .collect()
}

fn every_statement() -> Vec<(&'static str, For)> {
    let mut all = statements();
    all.extend(BEFORE_THE_PARSER);
    all
}

#[tokio::test(flavor = "multi_thread")]
async fn each_statement_needs_a_right_over_grpc() {
    let server = Server::start(true).await;
    let root = server.login(None, "root");
    let mut wrong = Vec::new();
    for sql in SETUP {
        if let Err(error) = root.query(sql).await {
            wrong.push(format!("setup: {sql}: {error}"));
        }
    }
    for sql in LISTS {
        let answer = root.query(sql).await;
        if !answer.as_ref().is_ok_and(|text| shows_hidden(text)) {
            wrong.push(format!("root: {sql}: {answer:?}"));
        }
    }
    let before = server.state(&root).await;

    let known = every_statement();
    for sql in HARMLESS.iter().chain(VERSION_CONTROL) {
        if !known.iter().any(|(statement, _)| statement == sql) {
            wrong.push(format!("harmless, but in no list: {sql}"));
        }
    }
    for name in ["reader", "writer"] {
        let user = server.login(None, name);
        for (sql, _) in every_statement() {
            let harmless =
                HARMLESS.contains(&sql) || name == "writer" && VERSION_CONTROL.contains(&sql);
            wrong.extend(problems(&user, name, sql, harmless).await);
        }
    }
    // An administrator of a tenant who may do everything there.
    let boss = server.login(Some("acme"), "boss");
    for (sql, who) in every_statement() {
        if who == For::Server {
            wrong.extend(problems(&boss, "boss of a tenant", sql, false).await);
        }
    }
    let after = server.state(&root).await;
    if before != after {
        wrong.push(format!("changed:\n{before:?}\n{after:?}"));
    }
    assert!(
        wrong.is_empty(),
        "{} faults\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Without a policy the roles decide, and the role `read` changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_read_role_changes_nothing_without_policies() {
    let server = Server::start(false).await;
    let root = server.login(None, "root");
    let mut wrong = Vec::new();
    for sql in SETUP {
        if let Err(error) = root.query(sql).await {
            wrong.push(format!("setup: {sql}: {error}"));
        }
    }
    let reader = server.login(None, "reader");
    let mut before = server.state(&root).await;
    for (sql, _) in every_statement() {
        let answers = [reader.query(sql).await, reader.batch(sql).await];
        let prepared = reader.prepared(sql).await;
        let after = server.state(&root).await;
        if before != after {
            wrong.push(format!(
                "{sql}: {answers:?} {prepared:?} changed:\n{before:?}\n{after:?}"
            ));
            before = after;
        }
    }
    // The queue's commands, by what they need.
    for sql in [
        "QUEUE PEEK jobs",
        "QUEUE LEN jobs",
        "SELECT * FROM QUEUE jobs",
    ] {
        if let Err(error) = reader.query(sql).await {
            wrong.push(format!("reader: {sql}: {error}"));
        }
    }
    for sql in [
        "QUEUE PUSH jobs 'new'",
        "QUEUE POP jobs",
        "QUEUE PURGE jobs",
        "QUEUE GROUP CREATE jobs made",
        "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1",
        "QUEUE MOVE FROM jobs TO failed",
    ] {
        let answer = reader.query(sql).await;
        wrong.extend(judge(sql, &answer, false, false).map(|why| format!("reader: {sql}: {why}")));
    }
    let writer = server.login(None, "writer");
    for sql in ["QUEUE PUSH jobs 'new'", "QUEUE POP jobs"] {
        if let Err(error) = writer.query(sql).await {
            wrong.push(format!("writer: {sql}: {error}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} faults\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The number of a prepared statement works for the user who prepared it.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_statement_belongs_to_the_user_who_prepared_it() {
    let server = Server::start(false).await;
    let root = server.login(None, "root");
    root.query("CREATE TABLE plain (id INT)")
        .await
        .expect("table");
    let run = |user: &User, prepared_id: u64| {
        let (mut client, request) = user.ask(ExecutePreparedRequest {
            prepared_id,
            bind_json: vec![],
        });
        async move { client.execute_prepared(request).await }
    };
    let writer = server.login(None, "writer");
    let query = "SELECT id AS marked FROM plain".to_string();
    let (mut client, request) = writer.ask(PrepareQueryRequest { query });
    let id = client
        .prepare_query(request)
        .await
        .expect("prepare")
        .into_inner()
        .prepared_id;
    for name in ["reader", "root"] {
        let other = server.login(None, name);
        let refused = run(&other, id).await.expect_err(name);
        assert_eq!(refused.code(), tonic::Code::NotFound, "{name}: {refused}");
        assert!(!refused.message().contains("marked"), "{name}: {refused}");
    }
    // Also with a new login, and after the server planned it again.
    root.query("CREATE TABLE another (id INT)")
        .await
        .expect("table");
    for user in [&writer, &server.login(None, "writer")] {
        run(user, id).await.expect("the owner runs it");
    }
}

/// The collections of [`no_statement_tells_about_hidden_rows`], without rows.
const COLLECTIONS: &[&str] = &[
    "CREATE TABLE kept (id INT, note TEXT, spot GEOPOINT, org TEXT)",
    "CREATE INDEX kept_id ON kept (id)",
    "CREATE DOCUMENT papers",
    "CREATE VECTOR marks DIM 2 METRIC cosine",
    "CREATE GRAPH web",
    "CREATE QUEUE jobs",
    "QUEUE GROUP CREATE jobs workers",
    "CREATE STREAM events",
    "STREAM GROUP CREATE events workers",
    "CREATE RANKING best ON kept (id DESC) TOP 10",
];

const ROWS: &[&str] = &[
    "INSERT INTO kept (id, note, spot, org) VALUES (1, 'hidden-4711', '1,1', 'acme')",
    "INSERT INTO kept (id, note, spot, org) VALUES (2, 'hidden', '1.01,1.01', 'acme')",
    r#"INSERT INTO papers DOCUMENT VALUES ({"id":1,"note":"hidden","org":"acme","spot":{"lat":1.0,"lon":1.0}})"#,
    "INSERT INTO marks VECTOR (dense, content) VALUES ([1.0, 0.0], 'hidden')",
    "INSERT INTO web NODE (label, name) VALUES ('a', 'hidden')",
    "INSERT INTO web NODE (label, name) VALUES ('b', 'hidden')",
    "INSERT INTO web EDGE (label, from, to) VALUES ('knows', 'a', 'b')",
    "INSERT INTO web EDGE (label, from, to) VALUES ('knows', 'b', 'a')",
    "QUEUE PUSH jobs 'hidden'",
    "QUEUE PUSH jobs 'hidden too'",
    "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1",
    "STREAM APPEND events 'hidden'",
];

/// Policies that hide every row from everybody.
const HIDDEN_BY_POLICY: &[&str] = &[
    "CREATE POLICY own ON kept USING (note = 'nobody')",
    "CREATE POLICY own ON DOCUMENTS OF papers USING (note = 'nobody')",
    "CREATE POLICY own ON VECTORS OF marks USING (content = 'nobody')",
    "CREATE POLICY nodes ON NODES OF web USING (label = 'nobody')",
    "CREATE POLICY edges ON EDGES OF web USING (false)",
    "CREATE POLICY own ON MESSAGES OF jobs USING (payload = 'nobody')",
    "CREATE POLICY own ON events USING (payload = 'nobody')",
    "ALTER TABLE kept ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE papers ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE marks ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE web ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE events ENABLE ROW LEVEL SECURITY",
];

/// Every row belongs to the tenant `acme`.
const HIDDEN_BY_TENANT: &[&str] = &[
    "ALTER TABLE kept ENABLE TENANCY ON (org)",
    "ALTER TABLE papers ENABLE TENANCY ON (org)",
    "CREATE POLICY own ON VECTORS OF marks USING (CURRENT_TENANT() = 'acme')",
    "CREATE POLICY nodes ON NODES OF web USING (CURRENT_TENANT() = 'acme')",
    "CREATE POLICY edges ON EDGES OF web USING (CURRENT_TENANT() = 'acme')",
    "CREATE POLICY own ON MESSAGES OF jobs USING (CURRENT_TENANT() = 'acme')",
    "CREATE POLICY own ON events USING (CURRENT_TENANT() = 'acme')",
    "ALTER TABLE marks ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE web ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE events ENABLE ROW LEVEL SECURITY",
];

/// Statements that answer the same with and without rows. Any other one that
/// does so has nothing to hide here, and then this test proves nothing for it:
/// give it a row above.
const SAY_NOTHING_ABOUT_ROWS: &[&str] = &[
    "SELECT 1",
    "SHOW CONFIG",
    "SHOW SECRETS",
    "SHOW TENANT",
    "SHOW FUNCTIONS",
    "SHOW RANKINGS",
    // The nodes of `web` go round in a circle, for `GRAPH CYCLES`.
    "GRAPH TOPOLOGICAL_SORT",
    "PATH FROM host('a') TO host('b')",
    // Their collections are not there, and have no row policies.
    "KV GET cache.key",
    "VAULT GET safe.key",
    "HISTORY VAULT safe.key",
    "LIST KV cache",
    "LIST VAULT safe",
    "GET CONFIG app pin",
    "HISTORY CONFIG app pin",
    "LIST CONFIG app",
];

/// They tell the size of a collection in bytes, which every reader of the
/// collection may know.
const LISTS_WITH_SIZES: &[&str] = &["SHOW TABLES", "SHOW STATS", "SHOW INDEXES", "SHOW POLICIES"];

/// Without what differs from one run to the next.
fn steady(answer: &Answer) -> Answer {
    fn clean(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(fields) => {
                // `SHOW CONFIG` has two values of the running server.
                let changes = ["system.available_memory_bytes", "system.started_at"];
                let key = fields.get("key").and_then(|key| key.as_str());
                if key.is_some_and(|key| changes.contains(&key)) {
                    fields.remove("value");
                }
                fields.retain(|name, _| {
                    let changes = ["_ms", "_us", "_ns", "_at", "time", "duration", "lsn"];
                    !changes.iter().any(|part| name.contains(part))
                });
                // Array elements are sorted by their JSON text. Canonicalize
                // object keys first, even when serde_json preserves input order.
                fields.sort_keys();
                fields.values_mut().for_each(clean);
            }
            serde_json::Value::Array(items) => {
                items.iter_mut().for_each(clean);
                items.sort_by_key(|item| item.to_string());
            }
            _ => {}
        }
    }
    let text = answer.as_ref().map_err(Clone::clone)?;
    let mut value: serde_json::Value =
        serde_json::from_str(text).unwrap_or_else(|_| text.clone().into());
    clean(&mut value);
    Ok(value.to_string())
}

#[test]
fn steady_compares_json_content_independently_of_key_order() {
    let answer = |text: &str| steady(&Ok(text.to_owned())).expect("normalize answer");
    let expected = answer(r#"{"records":[{"id":2,"name":"a"},{"id":1,"name":"b"}]}"#);
    assert_eq!(
        expected,
        answer(r#"{"records":[{"name":"b","id":1},{"name":"a","id":2}]}"#)
    );
    assert_ne!(
        expected,
        answer(r#"{"records":[{"name":"a","id":1},{"name":"b","id":2}]}"#)
    );
}

/// A user who may read every collection gets the answers of empty collections
/// when no row is theirs.
#[tokio::test(flavor = "multi_thread")]
async fn no_statement_tells_about_hidden_rows() {
    let mut wrong = Vec::new();
    for (tenant, hide) in [(None, HIDDEN_BY_POLICY), (Some("globex"), HIDDEN_BY_TENANT)] {
        let mut answers = Vec::new();
        for filled in [false, true] {
            let server = Server::start(true).await;
            server
                .users
                .create_user_in_tenant(tenant, "looker", "p", Role::Read)
                .expect("looker");
            let reads = r#"{"id":"reads","version":1,"statements":[{"effect":"allow","resources":["*"],
                "actions":["select","graph:*","vector:*","queue:peek","config:read"]}]}"#;
            server
                .users
                .put_policy(Policy::from_json_str(reads).expect("policy"))
                .expect("store the policy");
            let user = match tenant {
                Some(tenant) => UserId::scoped(tenant, "looker"),
                None => UserId::platform("looker"),
            };
            server
                .users
                .attach_policy(PrincipalRef::User(user), "reads")
                .expect("attach the policy");
            let root = server.login(None, "root");
            let looker = server.login(tenant, "looker");
            let mut run = async |statements: &[&str]| {
                for sql in statements {
                    if let Err(error) = root.query(sql).await {
                        wrong.push(format!("setup: {sql}: {error}"));
                    }
                }
            };
            run(COLLECTIONS).await;
            let mut row = "1".to_string();
            if filled {
                run(ROWS).await;
                let found = server
                    .runtime
                    .execute_query("SELECT rid FROM kept WHERE id = 1");
                let found = found.expect("the row");
                row = found.result.records[0].get("rid").expect("rid").to_string();
                answers.push(ask_all(&looker, &row).await);
            }
            run(hide).await;
            answers.push(ask_all(&looker, &row).await);
        }
        let [empty, open, hidden] = &answers[..] else {
            unreachable!("three rounds");
        };
        for (index, (sql, answer)) in hidden.iter().enumerate() {
            let who = format!("{tenant:?}: {sql}");
            let refused = |text: &String| REFUSALS.iter().any(|refusal| text.contains(refusal));
            if answer.as_ref().is_err_and(refused) {
                continue;
            }
            if *answer != empty[index].1 {
                wrong.push(format!("{who}: {answer:?}\n  empty: {:?}", empty[index].1));
            } else if answer.is_ok()
                && open[index].1 == *answer
                && !SAY_NOTHING_ABOUT_ROWS.contains(sql)
            {
                wrong.push(format!("{who}: proves nothing: {answer:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} faults\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The answer to every statement of a user. `row` is the number of a row.
async fn ask_all(user: &User, row: &str) -> Vec<(&'static str, Answer)> {
    let mut answers = Vec::new();
    for (sql, who) in every_statement() {
        let of_the_session = matches!(
            sql.split(' ').next(),
            Some("ASK" | "BEGIN" | "START" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "RELEASE")
        );
        // A `WATCH` waits, `EXPLAIN ANALYZE` measures, and `EXPLAIN ALTER`
        // names columns in any order.
        if who == For::Server
            || of_the_session
            || sql.contains("WATCH")
            || sql.starts_with("EXPLAIN A")
            || LISTS_WITH_SIZES.contains(&sql)
        {
            continue;
        }
        let asked = sql.replace("RANK OF 1 ", &format!("RANK OF {row} "));
        answers.push((sql, steady(&user.query(&asked).await)));
    }
    answers
}
