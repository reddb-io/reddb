//! Who may do administrator work on a server whose login is on but not
//! required. Without a login nobody may. The administrator of a tenant may not
//! do what reaches beyond that tenant, such as reading a file of the host. And
//! a collection with row policies or tenancy can be changed only by an
//! administrator without a tenant, or with an access policy.
use reddb_server::auth::policies::Policy;
use reddb_server::auth::store::PrincipalRef;
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_types::Value;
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
    server_with(RedDBOptions::in_memory(), login_on)
}

fn server_with(options: RedDBOptions, login_on: bool) -> Server {
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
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
const NO_RECORD: &str = "no record that your tenant created it";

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
        // These neither show nor remove a row, but no tenant extends a table
        // of the server.
        for sql in [
            "ALTER TABLE guarded ADD COLUMN extra TEXT",
            "CREATE INDEX by_v ON guarded (v)",
            "DROP INDEX by_v ON guarded",
        ] {
            if matches!(user, Some((Some(_), _))) {
                server.refuses(&login, sql, RULE);
            } else {
                server.accepts(&login, sql);
            }
        }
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

/// A collection with rows of every tenant needs a policy that counts for all of
/// them.
#[test]
fn a_policy_within_a_tenant_opens_no_change_of_a_shared_table() {
    let server = server(true);
    let login = server.login(TENANT_ADMINISTRATOR);
    let administrator = server.login(ADMINISTRATOR);
    for sql in [
        "CREATE TABLE loose (id INT, org TEXT)",
        "CREATE INDEX by_org ON bills (org)",
    ] {
        server.accepts(&administrator, sql);
    }
    let changes = [
        "ALTER TABLE guarded DISABLE ROW LEVEL SECURITY",
        "ALTER TABLE bills DISABLE TENANCY",
        "ALTER TABLE bills ADD COLUMN extra TEXT",
        "CREATE UNIQUE INDEX one ON bills (org)",
        "DROP INDEX by_org ON bills",
        "TRUNCATE TABLE bills",
        "DROP TABLE bills",
        // Nothing protects this one yet. Who sees its rows is not for a tenant
        // to decide.
        "ALTER TABLE loose ENABLE TENANCY ON (org)",
        "ALTER TABLE loose ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY mine ON loose USING (org = 'globex')",
    ];
    let user = || PrincipalRef::User(UserId::from_parts(Some("globex"), "admin"));
    for (id, scope) in [
        ("within", r#""condition":{"tenant_match":true}"#),
        ("owned", r#""sid":"all""#),
    ] {
        let owner = if id == "owned" {
            r#""tenant":"globex","#
        } else {
            ""
        };
        let text = format!(
            r#"{{"id":"{id}",{owner}"version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"],{scope}}}]}}"#
        );
        let policy = Policy::from_json_str(&text).expect("policy");
        server.users.put_policy(policy).expect("put");
        server.users.attach_policy(user(), id).expect("attach");
        for sql in changes {
            server.refuses(&login, sql, "for every tenant");
        }
        assert_eq!(server.stored("bills"), Some(1), "{id}");
        // A table that the tenant made is its own.
        server.accepts(
            &login,
            "CREATE TABLE own (id INT, org TEXT) TENANT BY (org)",
        );
        for sql in [
            "ALTER TABLE own ADD COLUMN extra TEXT",
            "CREATE INDEX by_id ON own (id)",
            "DROP INDEX by_id ON own",
            "ALTER TABLE own DISABLE TENANCY",
            "ALTER TABLE own ENABLE ROW LEVEL SECURITY",
            "DROP TABLE own",
        ] {
            server.accepts(&login, sql);
        }
        server.users.detach_policy(user(), id).expect("detach");
    }
    // A policy for the whole server still counts, but not against a ban.
    allow(&server, TENANT_ADMINISTRATOR, "all", "*", "*");
    let ban = r#"{"id":"ban","version":1,"statements":[{"effect":"deny","actions":["drop"],"resources":["*"],"condition":{"tenant_match":true}}]}"#;
    let ban = Policy::from_json_str(ban).expect("policy");
    server.users.put_policy(ban).expect("put");
    server.users.attach_policy(user(), "ban").expect("attach");
    server.accepts(&login, "TRUNCATE TABLE bills");
    let (status, answer) = server.query(&login, "DROP TABLE bills");
    assert_ne!(status, 200, "{answer}");
    server.users.detach_policy(user(), "ban").expect("detach");
    server.accepts(&login, "DROP TABLE bills");
}

/// A tenant changes no table that another tenant created, and doesn't stay the
/// owner of a name whose table it dropped.
#[test]
fn a_collection_belongs_to_the_tenant_that_created_it_last() {
    const OTHER: User = Some((Some("acme"), Role::Admin));
    let server = server(true);
    let administrator = server.login(ADMINISTRATOR);
    let [chief, other] = [TENANT_ADMINISTRATOR, OTHER].map(|user| server.login(user));
    let refused = |login: &str, name: &str| {
        for sql in [
            format!("ALTER TABLE {name} ADD COLUMN extra TEXT"),
            format!("ALTER TABLE {name} DROP COLUMN v"),
            format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
            format!("CREATE POLICY p ON {name} USING (true)"),
            format!("CREATE UNIQUE INDEX one ON {name} (v)"),
            format!("TRUNCATE TABLE {name}"),
            format!("DROP TABLE {name}"),
        ] {
            server.refuses(login, &sql, NO_RECORD);
        }
    };
    for policies in [false, true] {
        if policies {
            for (tenant, id) in [("globex", "in_globex"), ("acme", "in_acme")] {
                let text = format!(
                    r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"],"condition":{{"tenant_match":true}}}}]}}"#
                );
                let policy = Policy::from_json_str(&text).expect("policy");
                server.users.put_policy(policy).expect("put");
                let user = PrincipalRef::User(UserId::from_parts(Some(tenant), "admin"));
                server.users.attach_policy(user, id).expect("attach");
            }
        }
        server.accepts(&chief, "CREATE TABLE reused (id INT, v TEXT)");
        refused(&other, "reused");
        server.accepts(&chief, "DROP TABLE reused");
        server.accepts(&other, "CREATE TABLE reused (id INT, v TEXT)");
        refused(&chief, "reused");
        server.accepts(&other, "DROP TABLE reused");
        // It belongs to the server now, not to the tenant that had the name.
        if policies {
            allow(&server, ADMINISTRATOR, "all", "*", "*");
        }
        server.accepts(&administrator, "CREATE TABLE reused (id INT, v TEXT)");
        server.refuses(
            &other,
            "ALTER TABLE reused ENABLE ROW LEVEL SECURITY",
            NO_RECORD,
        );
        server.accepts(&administrator, "DROP TABLE reused");

        // A record that belongs to another collection with this name doesn't
        // count, and doesn't make the table one without an owner either.
        server.accepts(&chief, "CREATE TABLE reused (id INT, v TEXT)");
        let store = server.runtime.db().store();
        let key = "collection_tenants.red.created.reused";
        let Some(Value::Text(record)) = store.get_config(key) else {
            panic!("no record of the owner");
        };
        for wrong in ["1 globex", "globex", ""] {
            store.set_config_tree(key, &reddb_server::json!(wrong));
            refused(&chief, "reused");
            refused(&other, "reused");
        }
        store.set_config_tree(key, &reddb_server::json!(record.as_ref()));
        server.accepts(&chief, "ALTER TABLE reused DROP COLUMN v");
        server.accepts(&chief, "DROP TABLE reused");
    }
}

/// The routes that change the definition of one collection, as listed in
/// `server/routes/mod.rs`. A user of a tenant can call none of them for a graph
/// of the server, whatever the policies within the tenant allow.
#[test]
fn no_route_changes_a_shared_collection_for_a_tenant() {
    // A tree needs a database file.
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("trees.rdb"));
    let server = server_with(options, true);
    for sql in [
        "CREATE GRAPH forest",
        "CREATE TREE org IN forest ROOT LABEL top PROPERTIES {org: 'acme'} MAX_CHILDREN 10",
        // Let the row check pass even for the administrator without a tenant.
        // Only the collection permission should keep a tenant from changing the tree.
        "CREATE POLICY forest_rows ON forest USING (true)",
        "ALTER TABLE forest ENABLE ROW LEVEL SECURITY",
    ] {
        server.runtime.execute_query(sql).expect(sql);
    }
    let nodes = server.stored("forest");
    assert_eq!(nodes, Some(1));
    let tree = r#"{"name":"extra","root":{"label":"mine","properties":{"org":"globex"}},"default_max_children":10}"#;
    let routes = [
        ("DELETE", "/collections/forest/trees/org", ""),
        ("POST", "/collections/forest/trees", tree),
        ("PUT", "/collections/forest/graph/contract", "null"),
        ("POST", "/collections/forest/indexes/rebuild", ""),
        ("POST", "/collections/forest/clear-integrity-flag", ""),
        ("PUT", "/collections/forest/rest-publication", "{}"),
        ("PUT", "/collections/forest/rest-publication/visitor", "{}"),
        ("DELETE", "/collections/forest/rest-publication/visitor", ""),
        (
            "POST",
            "/collections/forest/native-vector-artifacts/warmup",
            "",
        ),
        (
            "POST",
            "/physical/native-vector-artifacts/forest/warmup",
            "",
        ),
        ("DELETE", "/collections/forest", ""),
    ];
    for policies in [false, true] {
        for (user, tenant, name) in [
            (TENANT_WRITER, "globex", "write"),
            (TENANT_ADMINISTRATOR, "globex", "admin"),
        ] {
            let login = server.login(user);
            if policies {
                let text = r#"{"id":"within","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"],"condition":{"tenant_match":true}}]}"#;
                let policy = Policy::from_json_str(text).expect("policy");
                server.users.put_policy(policy).expect("put");
                let user = PrincipalRef::User(UserId::from_parts(Some(tenant), name));
                server.users.attach_policy(user, "within").expect("attach");
            }
            for (method, path, body) in routes {
                for start in ["", "/v1"] {
                    let path = format!("{start}{path}");
                    let (status, answer) = server.send(&login, method, &path, body);
                    assert!(
                        (400..500).contains(&status),
                        "{user:?}, access policies: {policies}: {method} {path}: {answer}"
                    );
                    assert_eq!(server.stored("forest"), nodes, "{method} {path}: {answer}");
                }
            }
        }
    }
    let administrator = server.login(ADMINISTRATOR);
    allow(&server, ADMINISTRATOR, "all", "*", "*");
    for (method, path, body) in &routes[..3] {
        let (status, answer) = server.send(&administrator, method, path, body);
        assert_eq!(status, 200, "{method} {path}: {answer}");
    }
}

/// A name is free again after its collection was dropped, also when another
/// tenant had it. A primary checks the owner before it creates one.
#[test]
fn the_name_of_a_dropped_collection_has_no_owner() {
    use reddb_server::replication::ReplicationConfig;
    use reddb_server::runtime::mvcc::{clear_current_tenant, set_current_tenant};
    let kinds = [
        ("CREATE TABLE reused (id INT)", "DROP TABLE reused"),
        (
            "CREATE TABLE reused (id INT, org TEXT) TENANT BY (org)",
            "DROP TABLE reused",
        ),
        ("CREATE KV reused", "DROP KV reused"),
        ("CREATE DOCUMENT reused", "DROP DOCUMENT reused"),
        ("CREATE GRAPH reused", "DROP GRAPH reused"),
        ("CREATE VECTOR reused DIM 3", "DROP VECTOR reused"),
        ("CREATE TIMESERIES reused", "DROP TIMESERIES reused"),
        ("CREATE QUEUE reused", "DROP QUEUE reused"),
    ];
    let single = RedDBOptions::in_memory();
    let primary = RedDBOptions::in_memory().with_replication(ReplicationConfig::primary());
    for options in [single, primary] {
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let run = |sql: &str| {
            runtime.execute_query(sql).expect(sql);
        };
        let stored = |key: &str| {
            let value = runtime.db().store().get_config(key);
            value.filter(|value| !matches!(value, Value::Null))
        };
        let owner = || stored("collection_tenants.reused");
        let record_of_owner = || stored("collection_tenants.red.created.reused");
        for (create, drop) in kinds {
            for tenant in [Some("acme"), Some("globex"), None, Some("acme")] {
                match tenant {
                    Some(tenant) => set_current_tenant(tenant.into()),
                    None => clear_current_tenant(),
                }
                run(create);
                // A queue has no stored owner yet.
                if !create.starts_with("CREATE QUEUE") {
                    assert_eq!(owner(), tenant.map(Value::text), "{create}");
                    // It names the contract, which replicas have too.
                    let contract = runtime.db().collection_contract("reused");
                    let time = contract.expect("contract").created_at_unix_ms;
                    let record = tenant.map(|tenant| Value::text(format!("{time} {tenant}")));
                    assert_eq!(record_of_owner(), record, "{create}");
                }
                run(drop);
                assert_eq!((owner(), record_of_owner()), (None, None), "{drop}");
            }
        }
        clear_current_tenant();
    }
}

#[test]
fn only_an_administrator_without_a_tenant_changes_who_is_in_a_group() {
    let server = server(true);
    server.login(TENANT_WRITER);
    let writer = UserId::from_parts(Some("globex"), "write");
    let groups = || server.users.user_attributes(&writer).groups;
    let chief = server.login(TENANT_ADMINISTRATOR);
    let administrator = server.login(ADMINISTRATOR);
    let (join, leave) = (
        "ALTER USER globex.write ADD GROUP team",
        "ALTER USER globex.write DROP GROUP team",
    );
    for policies in [false, true] {
        if policies {
            allow(&server, TENANT_ADMINISTRATOR, "all", "*", "*");
            allow(&server, ADMINISTRATOR, "all", "*", "*");
        }
        server.refuses(&chief, join, "groups belong to the whole server");
        assert!(groups().is_empty());
        server.accepts(&administrator, join);
        server.refuses(&chief, leave, "groups belong to the whole server");
        assert_eq!(groups(), ["team"]);
        server.accepts(&administrator, leave);
        // The rest of the account stays with the tenant.
        server.accepts(&chief, "ALTER USER globex.write CONNECTION LIMIT 5");
    }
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
fn projections_jobs_and_cleanup_of_the_server_need_a_user_without_a_tenant() {
    let server = server(true);
    let job = r#"{"kind":"graph.components"}"#;
    let work = [
        (
            "/graph/projections",
            r#"{"name":"p","source":"plain","edge_labels":["knows"]}"#,
        ),
        ("/graph/projections/p/stale", "{}"),
        ("/graph/jobs", job),
        ("/graph/jobs/stale", job),
        ("/serverless/reclaim", "{}"),
        ("/serverless/warmup", "{}"),
        ("/tick", "{}"),
    ];
    // An access policy for everything doesn't change that.
    for user in [WRITER, TENANT_WRITER, TENANT_ADMINISTRATOR] {
        allow(&server, user, "all", "*", "*");
    }
    for (path, body) in work {
        for user in [TENANT_WRITER, TENANT_ADMINISTRATOR] {
            let (status, answer) = server.send(&server.login(user), "POST", path, body);
            assert!(
                status == 403 && answer.contains("beyond one tenant"),
                "{user:?}: {path}: {status}: {answer}"
            );
        }
        let (status, answer) = server.send(&server.login(WRITER), "POST", path, body);
        assert!(![401, 403].contains(&status), "{path}: {status}: {answer}");
    }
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
        // A tenant's user is refused before that: the table isn't its own.
        let reason = match user {
            Some((Some(_), _)) => NO_RECORD,
            _ => POLICY,
        };
        server.refuses(
            &login,
            "CREATE POLICY everyone ON plain USING (true)",
            reason,
        );
        server.refuses(&login, "DROP POLICY own ON plain", reason);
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
