//! Who may do administrator work on a server whose login is on but not
//! required. Without a login nobody may. The administrator of a tenant may not
//! do what reaches beyond that tenant, such as reading a file of the host. And
//! a collection with row policies or tenancy can be changed only by an
//! administrator without a tenant, or with an access policy.
use reddb_server::auth::policies::Policy;
use reddb_server::auth::store::PrincipalRef;
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

type User = Option<(Option<&'static str>, Role)>;
const NOBODY: User = None;
const READER: User = Some((None, Role::Read));
const WRITER: User = Some((None, Role::Write));
const ADMINISTRATOR: User = Some((None, Role::Admin));
const TENANT_WRITER: User = Some((Some("globex"), Role::Write));
const TENANT_ADMINISTRATOR: User = Some((Some("globex"), Role::Admin));

const SETUP: &[&str] = &[
    "CREATE TABLE plain (id INT, v TEXT)",
    "INSERT INTO plain (id, v) VALUES (1, 'shown')",
    "CREATE TABLE guarded (id INT, v TEXT)",
    "INSERT INTO guarded (id, v) VALUES (1, 'hidden')",
    "CREATE POLICY nobody ON guarded USING (id = 0)",
    "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
    "CREATE TABLE bills (id INT, org TEXT, v TEXT) TENANT BY (org)",
    "INSERT INTO bills (id, org, v) VALUES (1, 'acme', 'hidden')",
];

struct Server {
    runtime: RedDBRuntime,
    address: SocketAddr,
    users: Arc<AuthStore>,
}

/// Runs `SETUP` as the embedder, whom no rule limits.
fn server(login_on: bool) -> Server {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in SETUP {
        runtime.execute_query(sql).expect(sql);
    }
    let users = Arc::new(AuthStore::new(AuthConfig {
        enabled: login_on,
        require_auth: false,
        ..AuthConfig::default()
    }));
    let mut server = RedDBServer::new(runtime.clone());
    if login_on {
        runtime.set_auth_store(Arc::clone(&users));
        server = server.with_auth(Arc::clone(&users));
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    server.serve_in_background_on(listener);
    Server {
        runtime,
        address,
        users,
    }
}

impl Server {
    /// The `Authorization` line of a new session, or nothing.
    fn login(&self, user: User) -> String {
        let Some((tenant, role)) = user else {
            return String::new();
        };
        let name = format!("{role:?}").to_lowercase();
        // The user exists already when a test logs in twice.
        let _ = self
            .users
            .create_user_in_tenant(tenant, &name, "password", role);
        let session = self
            .users
            .authenticate_in_tenant(tenant, &name, "password")
            .expect("login");
        format!("Authorization: Bearer {}\r\n", session.token)
    }

    fn send(&self, login: &str, method: &str, path: &str, body: &str) -> (u16, String) {
        let mut stream = TcpStream::connect(self.address).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("timeout");
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{login}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .expect("send");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("answer");
        let status = answer
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap_or_else(|| panic!("{method} {path}: {answer}"));
        (status, answer)
    }

    fn query(&self, login: &str, sql: &str) -> (u16, String) {
        let body = serde_json::json!({ "query": sql }).to_string();
        self.send(login, "POST", "/query", &body)
    }

    fn accepts(&self, login: &str, sql: &str) {
        let (status, answer) = self.query(login, sql);
        assert_eq!(status, 200, "{sql}: {answer}");
    }

    /// `reason` tells a refusal by the rule from a mistake in the statement.
    fn refuses(&self, login: &str, sql: &str, reason: &str) {
        let (status, answer) = self.query(login, sql);
        assert!(
            status != 200 && answer.contains(reason),
            "{sql}: expected `{reason}`: {answer}"
        );
    }

    /// The rows stored in `collection`, whatever the policies are.
    fn stored(&self, collection: &str) -> Option<usize> {
        self.runtime
            .scan_collection(collection, None, 100)
            .ok()
            .map(|page| page.items.len())
    }
}

/// A file with one row, as a path that fits in a statement.
fn host_file(directory: &tempfile::TempDir) -> String {
    let file = directory.path().join("rows.csv");
    std::fs::write(&file, "id,v\n7,from-the-host\n").expect("file");
    file.display().to_string().replace('\\', "/")
}

/// Work that reaches beyond one tenant.
fn server_work(file: &str) -> Vec<String> {
    let folder = file.trim_end_matches("/rows.csv");
    [
        format!("COPY plain FROM '{file}' WITH (HEADER = true)"),
        format!("CREATE SERVER host FOREIGN DATA WRAPPER csv OPTIONS (base_path '{folder}')"),
        "CREATE SCHEMA extra".into(),
        "DROP SCHEMA extra".into(),
        "APPLY MIGRATION planned".into(),
        "VACUUM".into(),
        "FORK STORE AS copy1".into(),
        "RESET HARD TO 'main'".into(),
        "CHECKPOINT 'mine'".into(),
        "SET CONFIG backup.destination = 'elsewhere'".into(),
        "SET CONFIG redwire.advertise_addr = 'elsewhere:1'".into(),
        "SET CONFIG routing.http.advertise_addr = 'http://elsewhere:1'".into(),
        "SET CONFIG logging.dir = 'elsewhere'".into(),
        "SET CONFIG policy.enforcement_mode = 'legacy_rbac'".into(),
        "SET CONFIG durability.mode = 'async_window(1000)'".into(),
        "SET CONFIG storage.time_series.max_series_per_collection = 1000".into(),
    ]
    .into()
}

#[test]
fn nobody_does_administrator_work_without_a_login() {
    let directory = tempfile::tempdir().expect("directory");
    let server = server(true);
    let work = server_work(&host_file(&directory));
    for sql in work.iter().map(String::as_str).chain([
        "CREATE MIGRATION mine AS CREATE TABLE made (id INT)",
        "GRANT SELECT ON TABLE plain TO writer",
        "CREATE USER mallory WITH PASSWORD 'long-password' ROLE admin",
        r#"CREATE POLICY 'open' AS '{"id":"open","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}'"#,
        "SHOW SECRETS",
        "SET SECRET app.key = 'x'",
        "DELETE SECRET app.key",
    ]) {
        let (status, answer) = server.query("", sql);
        assert!(
            status != 200
                && ["login", "log in first", "authenticate first"]
                    .iter()
                    .any(|reason| answer.contains(reason)),
            "{sql}: {answer}"
        );
    }
    assert_eq!(server.stored("plain"), Some(1), "no file was loaded");
    assert!(!server.users.iam_authorization_enabled());
    // It keeps its own tables.
    server.accepts("", "CREATE TABLE made (id INT)");
    server.accepts("", "DROP TABLE made");
}

#[test]
fn a_tenant_administrator_stays_within_the_tenant() {
    let directory = tempfile::tempdir().expect("directory");
    let server = server(true);
    server
        .runtime
        .execute_query("CREATE MIGRATION planned AS CREATE TABLE migrated (id INT)")
        .expect("migration");
    let work = server_work(&host_file(&directory));
    let check = |policies: bool| {
        for user in [TENANT_WRITER, TENANT_ADMINISTRATOR] {
            let login = server.login(user);
            for sql in &work {
                let (status, answer) = server.query(&login, sql);
                assert!(
                    status != 200 && answer.contains("without a tenant"),
                    "{user:?}, access policies: {policies}: {sql}: {answer}"
                );
            }
        }
    };
    check(false);
    assert_eq!(server.stored("plain"), Some(1), "no file was loaded");
    let administrator = server.login(ADMINISTRATOR);
    for sql in &work {
        // A store in memory cannot do all of it, but nothing is forbidden.
        let (_, answer) = server.query(&administrator, sql);
        assert!(!answer.contains("permission denied"), "{sql}: {answer}");
    }
    assert_eq!(server.stored("plain"), Some(2), "the file was loaded");

    // An access policy for everything stays within the tenant too.
    allow(&server, TENANT_ADMINISTRATOR, "all", "*", "*");
    allow(&server, TENANT_WRITER, "all", "*", "*");
    check(true);
}

/// A migration can hold anything, for every tenant.
#[test]
fn only_an_administrator_without_a_tenant_sees_a_migration() {
    let server = server(true);
    server
        .runtime
        .execute_query("CREATE MIGRATION planned AS INSERT INTO plain (id, v) VALUES (9, 'marked')")
        .expect("migration");
    let statements = [
        "EXPLAIN MIGRATION planned",
        "EXPLAIN MIGRATION *",
        "EXPLAIN MIGRATION unknown",
    ];
    let check = |policies: bool| {
        for user in [NOBODY, READER, WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
            let login = server.login(user);
            for sql in statements {
                let (status, answer) = server.query(&login, sql);
                assert!(
                    status != 200
                        && (user == READER
                            || answer.contains("platform administrator")
                            || answer.contains("needs a login")),
                    "{user:?}, access policies: {policies}: {sql}: {answer}"
                );
                assert!(!answer.contains("marked"), "{user:?}: {sql}: {answer}");
            }
        }
        let administrator = server.login(ADMINISTRATOR);
        for sql in &statements[..2] {
            let (status, answer) = server.query(&administrator, sql);
            assert!(
                status == 200 && answer.contains("'marked'"),
                "{sql}: {answer}"
            );
        }
    };
    check(false);
    // An access policy for everything doesn't change that.
    for user in [READER, WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        allow(&server, user, "all", "*", "*");
    }
    allow(&server, ADMINISTRATOR, "all", "*", "*");
    check(true);
}

/// Give `user` an access policy for `action` on `resource`.
fn allow(server: &Server, user: User, id: &str, action: &str, resource: &str) {
    let (tenant, role) = user.expect("a user");
    server.login(user);
    let text = format!(
        r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["{resource}"]}}]}}"#
    );
    server
        .users
        .put_policy(Policy::from_json_str(&text).expect("policy"))
        .expect("put");
    let name = format!("{role:?}").to_lowercase();
    server
        .users
        .attach_policy(PrincipalRef::User(UserId::from_parts(tenant, &name)), id)
        .expect("attach");
}

const RULE: &str = "has row policies or tenancy";

#[test]
fn row_policies_and_tenancy_need_an_administrator_to_change() {
    let changes = [
        "ALTER TABLE guarded DISABLE ROW LEVEL SECURITY",
        "CREATE POLICY everyone ON guarded USING (true)",
        "DROP POLICY nobody ON guarded",
        "ALTER TABLE guarded DROP COLUMN v",
        "ALTER TABLE guarded RENAME COLUMN v TO w",
        "TRUNCATE TABLE guarded",
        "DROP TABLE guarded",
        "ALTER TABLE bills DISABLE TENANCY",
        "ALTER TABLE bills DROP COLUMN org",
        "TRUNCATE TABLE bills",
        "DROP TABLE bills",
    ];
    for user in [NOBODY, WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        let server = server(true);
        let login = server.login(user);
        for sql in changes {
            server.refuses(&login, sql, RULE);
        }
        let (status, answer) = server.send(&login, "DELETE", "/collections/guarded", "");
        assert!(status != 200 && answer.contains(RULE), "{user:?}: {answer}");
        for collection in ["guarded", "bills"] {
            assert_eq!(server.stored(collection), Some(1), "{user:?}: {collection}");
            let (_, rows) = server.query(&login, &format!("SELECT * FROM {collection}"));
            assert!(!rows.contains("hidden"), "{user:?}: {rows}");
        }
        // These neither show nor remove a row.
        server.accepts(&login, "ALTER TABLE guarded ADD COLUMN extra TEXT");
        server.accepts(&login, "CREATE INDEX by_v ON guarded (v)");
        // Other tables do not change.
        server.accepts(&login, "ALTER TABLE plain DROP COLUMN v");
        server.accepts(&login, "TRUNCATE TABLE plain");
        server.accepts(&login, "DROP TABLE plain");
        assert_eq!(server.stored("plain"), None, "{user:?}");
    }

    let server = server(true);
    let login = server.login(ADMINISTRATOR);
    server.accepts(&login, "DROP POLICY nobody ON guarded");
    server.accepts(&login, "ALTER TABLE bills DISABLE TENANCY");
    server.accepts(&login, "DROP TABLE guarded");
}

#[test]
fn an_access_policy_opens_one_change_of_a_guarded_table() {
    let server = server(true);
    allow(&server, WRITER, "drops", "drop", "collection:guarded");
    let writer = server.login(WRITER);
    server.refuses(&writer, "TRUNCATE TABLE guarded", RULE);
    server.refuses(&writer, "DROP TABLE bills", RULE);
    // The role still counts next to access policies here, but not for this.
    let chief = server.login(TENANT_ADMINISTRATOR);
    server.refuses(&chief, "DROP TABLE guarded", RULE);
    server.accepts(&writer, "DROP TABLE guarded");
    assert_eq!(server.stored("guarded"), None);
}

#[test]
fn routes_that_change_the_stored_files_need_a_user_without_a_tenant() {
    let server = server(true);
    let writer = server.login(WRITER);
    for path in [
        "/v1/ops/physical/checkpoint",
        "/v1/ops/physical/snapshots",
        "/v1/ops/physical/retention/apply",
        "/v1/ops/physical/maintenance",
        "/v1/ops/physical/native-header/repair",
        "/v1/ops/physical/native-state/repair",
        "/physical/native-vector-artifacts/plain/warmup",
        "/backup/trigger",
    ] {
        let (status, answer) = server.send("", "POST", path, "{}");
        assert_eq!(status, 401, "{path}: {answer}");
        for user in [TENANT_WRITER, TENANT_ADMINISTRATOR] {
            let login = server.login(user);
            let (status, answer) = server.send(&login, "POST", path, "{}");
            assert!(
                status == 403 && answer.contains("beyond one tenant"),
                "{user:?}: {path}: {status}: {answer}"
            );
        }
        let (status, answer) = server.send(&writer, "POST", path, "{}");
        assert!(![401, 403].contains(&status), "{path}: {status}: {answer}");
    }
    let (status, answer) = server.send("", "GET", "/stats", "");
    assert_ne!(status, 401, "reading them does not: {answer}");
}

#[test]
fn only_an_administrator_changes_the_models_on_the_server() {
    let server = server(true);
    let routes = [
        (
            "POST",
            "/ai/models/mini/pull",
            r#"{"fixture_dir":"elsewhere"}"#,
        ),
        ("DELETE", "/ai/models/mini/cache", ""),
    ];
    for user in [NOBODY, WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        let login = server.login(user);
        for (method, path, body) in routes {
            let (status, answer) = server.send(&login, method, path, body);
            assert!(
                status == 403 && answer.contains("without a tenant"),
                "{user:?}: {path}: {status}: {answer}"
            );
        }
    }
    let administrator = server.login(ADMINISTRATOR);
    for (method, path, body) in routes {
        let (status, answer) = server.send(&administrator, method, path, body);
        assert!(![401, 403].contains(&status), "{path}: {status}: {answer}");
    }
}

#[test]
fn users_of_a_tenant_cannot_change_branches() {
    let server = server(true);
    let tool = |name: &str| {
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": {"name": "mine", "target": "main", "message": "m", "branch": "main"},
            },
        })
        .to_string()
    };
    for user in [NOBODY, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        let login = server.login(user);
        for sql in [
            "CREATE BRANCH 'mine'",
            "DROP BRANCH 'mine'",
            "CREATE TAG 'mine'",
            "DROP TAG 'mine'",
        ] {
            server.refuses(&login, sql, "permission denied");
        }
        if user == NOBODY {
            continue;
        }
        for name in [
            "reddb_vcs_branch_create",
            "reddb_vcs_checkout",
            "reddb_vcs_checkpoint",
            "reddb_vcs_merge",
        ] {
            let (_, answer) = server.send(&login, "POST", "/mcp", &tool(name));
            assert!(
                answer.contains("without a tenant"),
                "{user:?}: {name}: {answer}"
            );
        }
    }
    for user in [WRITER, ADMINISTRATOR] {
        let login = server.login(user);
        let (status, answer) =
            server.send(&login, "POST", "/mcp", &tool("reddb_vcs_branch_create"));
        assert!(
            status == 200 && !answer.contains("permission denied"),
            "{user:?}: {answer}"
        );
    }
}

/// A function runs with the rights of whoever calls it.
#[test]
fn stored_functions_need_a_login_to_change() {
    let server = server(true);
    server
        .runtime
        .execute_query("CREATE FUNCTION theirs() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'")
        .expect("function");
    for sql in [
        "CREATE FUNCTION mine() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'",
        "ALTER FUNCTION theirs() RETURNS INTEGER EFFECT PURE AS 'SELECT 2'",
        "DROP FUNCTION theirs",
    ] {
        server.refuses("", sql, "needs a login");
    }
    server.accepts("", "CALL theirs()");
    for (user, name) in [
        (WRITER, "written"),
        (TENANT_ADMINISTRATOR, "chief"),
        (ADMINISTRATOR, "administered"),
    ] {
        let login = server.login(user);
        server.accepts(
            &login,
            &format!("CREATE FUNCTION {name}() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'"),
        );
        server.accepts(&login, &format!("DROP FUNCTION {name}"));
    }
}

/// A policy counts from the moment row security is turned on, also when it is
/// older than that.
#[test]
fn a_row_policy_needs_an_administrator_before_row_security_is_on() {
    const POLICY: &str = "decides who sees which rows";
    let server = server(true);
    server
        .runtime
        .execute_query("CREATE POLICY own ON plain USING (id = 0)")
        .expect("policy");
    for user in [NOBODY, WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        let login = server.login(user);
        server.refuses(
            &login,
            "CREATE POLICY everyone ON plain USING (true)",
            POLICY,
        );
        server.refuses(&login, "DROP POLICY own ON plain", POLICY);
    }
    let administrator = server.login(ADMINISTRATOR);
    server.accepts(&administrator, "CREATE POLICY none ON plain USING (id = 0)");
    server.accepts(&administrator, "DROP POLICY none ON plain");
    server.accepts(
        &administrator,
        "ALTER TABLE plain ENABLE ROW LEVEL SECURITY",
    );
    let writer = server.login(WRITER);
    let (_, rows) = server.query(&writer, "SELECT * FROM plain");
    assert!(!rows.contains("shown"), "{rows}");

    allow(&server, WRITER, "creates", "create", "collection:guarded");
    server.accepts(&writer, "CREATE POLICY everyone ON guarded USING (true)");
    server.refuses(
        &writer,
        "CREATE POLICY everyone ON plain USING (true)",
        RULE,
    );
}

#[test]
fn functions_keep_the_chunks_of_a_protected_time_series() {
    let server = server(true);
    for sql in [
        "CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "INSERT INTO readings (ts, v) VALUES (5000000000, 1)",
        "CREATE POLICY none ON readings USING (v = 0)",
        "ALTER TABLE readings ENABLE ROW LEVEL SECURITY",
    ] {
        server.runtime.execute_query(sql).expect(sql);
    }
    let changes = [
        "SELECT HYPERTABLE_SET_TTL('readings', '2h') AS v",
        "SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('readings', 9000000000000000) AS v",
        "SELECT HYPERTABLE_SWEEP_ALL_EXPIRED(9000000000000000) AS v",
    ];
    for user in [NOBODY, WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        let login = server.login(user);
        for sql in changes {
            server.refuses(&login, sql, RULE);
        }
    }
    let administrator = server.login(ADMINISTRATOR);
    for sql in changes {
        server.accepts(&administrator, sql);
    }
}

#[test]
fn a_server_without_login_has_no_administrator() {
    let directory = tempfile::tempdir().expect("directory");
    let server = server(false);
    let file = host_file(&directory);
    server.accepts(
        "",
        &format!("COPY plain FROM '{file}' WITH (HEADER = true)"),
    );
    assert_eq!(server.stored("plain"), Some(2));
    for sql in [
        "CREATE SCHEMA extra",
        "VACUUM",
        "CREATE POLICY everyone ON plain USING (true)",
        "CREATE FUNCTION one() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'",
        "ALTER TABLE guarded DISABLE ROW LEVEL SECURITY",
        "DROP TABLE bills",
    ] {
        server.accepts("", sql);
    }
    let (status, answer) = server.send("", "POST", "/v1/ops/physical/maintenance", "{}");
    assert_ne!(status, 401, "{answer}");
}
