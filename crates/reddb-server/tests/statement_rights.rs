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
    "CREATE TABLE kept (id INT, note TEXT)",
    "INSERT INTO kept (id, note) VALUES (1, 'hidden-4711')",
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
    "SEARCH SPATIAL RADIUS 1 1 5 COLLECTION kept COLUMN note",
    "SEARCH SPATIAL BBOX 1 1 2 2 COLLECTION kept COLUMN note",
    "SEARCH SPATIAL WITHIN POLYGON ((0 0), (0 1), (1 1)) COLLECTION kept COLUMN note",
    "SEARCH SPATIAL NEAREST 1 1 K 1 COLLECTION kept COLUMN note",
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
