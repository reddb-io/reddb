//! Row policies on a server whose login is on but not required. A request
//! without a login has no role and no tenant, and the policies limit it like
//! any user, over every way to read and write. They don't limit a server
//! without login.
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

const COLLECTIONS: [&str; 5] = ["t", "d", "store", "q", "g"];
const CREATE: &[&str] = &[
    "CREATE TABLE t (id INT, v TEXT)",
    "CREATE DOCUMENT d",
    "CREATE KV store",
    "CREATE QUEUE q",
    "CREATE GRAPH g",
];
const FILL: &[&str] = &[
    "INSERT INTO t (id, v) VALUES (1, 'hidden')",
    "INSERT INTO d DOCUMENT VALUES ({v:'hidden'})",
    "KV PUT store.old = 'hidden'",
    "QUEUE PUSH q {v:'hidden'}",
    "INSERT INTO g NODE (label, node_type, v) VALUES ('n', 'Host', 'hidden')",
];
const READS: &[&str] = &[
    "KV GET store.old",
    "SELECT KV('store', 'old') AS v",
    "QUEUE PEEK q 10",
];
/// The collection that each statement changes. In this order, every statement
/// has something to change.
const WRITES: &[(&str, &str)] = &[
    ("t", "INSERT INTO t (id, v) VALUES (2, 'new')"),
    ("d", "INSERT INTO d DOCUMENT VALUES ({v:'new'})"),
    (
        "g",
        "INSERT INTO g NODE (label, node_type, v) VALUES ('n2', 'Host', 'new')",
    ),
    ("store", "KV PUT store.next = 'new'"),
    ("store", "KV PUT store.old = 'new'"),
    ("store", "KV DELETE store.old"),
    ("q", "QUEUE PUSH q {v:'new'}"),
    ("q", "QUEUE POP q"),
    ("q", "QUEUE PURGE q"),
];

struct Server {
    runtime: RedDBRuntime,
    address: SocketAddr,
    /// `Authorization` line of the request, or nothing.
    login: String,
}

/// Runs `setup` as the embedder, whom no policy limits. `role` is the role of
/// the user who sends the requests; `None` sends them without a login.
fn server(login_on: bool, role: Option<Role>, setup: &[&str]) -> Server {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in setup {
        runtime.execute_query(sql).expect(sql);
    }
    let mut login = String::new();
    let mut server = RedDBServer::new(runtime.clone());
    if login_on {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: false,
            ..AuthConfig::default()
        }));
        // Sessions are kept in the database that the store is attached to.
        runtime.set_auth_store(Arc::clone(&store));
        if let Some(role) = role {
            store.create_user("user", "password", role).expect("user");
            let session = store.authenticate("user", "password").expect("login");
            login = format!("Authorization: Bearer {}\r\n", session.token);
        }
        server = server.with_auth(store);
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let address = listener.local_addr().expect("address");
    server.serve_in_background_on(listener);
    Server {
        runtime,
        address,
        login,
    }
}

impl Server {
    fn send(&self, method: &str, path: &str, body: &str) -> String {
        let mut stream = TcpStream::connect(self.address).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("timeout");
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.login,
            body.len()
        )
        .expect("send");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("answer");
        assert!(
            self.login.is_empty() || !answer.starts_with("HTTP/1.1 401"),
            "the login is not accepted: {answer}"
        );
        answer
    }

    fn query(&self, sql: &str) -> String {
        let body = serde_json::json!({ "query": sql }).to_string();
        self.send("POST", "/query", &body)
    }

    fn scan(&self, collection: &str) -> String {
        self.send(
            "GET",
            &format!("/collections/{collection}/scan?limit=100"),
            "",
        )
    }

    /// Everything stored in `collection`, as the embedder sees it.
    fn stored(&self, collection: &str) -> Vec<String> {
        self.runtime
            .scan_collection(collection, None, 100)
            .expect(collection)
            .items
            .iter()
            .map(|entity| format!("{:?}", entity.data))
            .collect()
    }
}

/// One policy per collection, for administrators only.
fn check_admin_policies(login_on: bool, role: Option<Role>, limited: bool) {
    let who = format!("login on: {login_on}, role: {role:?}");
    let mut setup: Vec<String> = CREATE.iter().map(|sql| sql.to_string()).collect();
    for collection in COLLECTIONS {
        setup.push(format!(
            "CREATE POLICY admins ON {collection} TO admin USING (true)"
        ));
        setup.push(format!(
            "ALTER TABLE {collection} ENABLE ROW LEVEL SECURITY"
        ));
    }
    let setup: Vec<&str> = setup
        .iter()
        .map(String::as_str)
        .chain(FILL.iter().copied())
        .collect();
    let server = server(login_on, role, &setup);

    for collection in COLLECTIONS {
        let answer = server.scan(collection);
        assert_eq!(
            answer.contains("hidden"),
            !limited,
            "{who}: scan of {collection}: {answer}"
        );
    }
    for sql in READS {
        let answer = server.query(sql);
        assert_eq!(
            answer.contains("hidden"),
            !limited,
            "{who}: {sql}: {answer}"
        );
    }
    for (collection, sql) in WRITES {
        let before = server.stored(collection);
        let answer = server.query(sql);
        assert_eq!(
            server.stored(collection) == before,
            limited,
            "{who}: {sql}: {answer}"
        );
    }
}

#[test]
fn policies_limit_a_request_without_a_login() {
    check_admin_policies(true, None, true);
}

#[test]
fn policies_limit_and_admit_users_as_before() {
    check_admin_policies(true, Some(Role::Write), true);
    check_admin_policies(true, Some(Role::Admin), false);
}

#[test]
fn policies_do_not_limit_a_server_without_login() {
    check_admin_policies(false, None, false);
}

#[test]
fn a_policy_for_everyone_admits_a_request_without_a_login() {
    let server = server(
        true,
        None,
        &[
            "CREATE TABLE allowed (id INT)",
            "INSERT INTO allowed (id) VALUES (1), (2)",
            "CREATE TABLE t (id INT, v TEXT)",
            "INSERT INTO t (id, v) VALUES (1, 'shown'), (9, 'hidden')",
            "CREATE POLICY listed ON t USING (id IN (SELECT id FROM allowed))",
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        ],
    );
    let scan = server.scan("t");
    assert!(scan.contains("shown") && !scan.contains("hidden"), "{scan}");
    let admitted = server.query("INSERT INTO t (id, v) VALUES (2, 'new')");
    assert_eq!(server.stored("t").len(), 3, "{admitted}");
    let refused = server.query("INSERT INTO t (id, v) VALUES (8, 'new')");
    assert_eq!(server.stored("t").len(), 3, "{refused}");
}

/// `TO PUBLIC` is everyone, with and without a login.
#[test]
fn a_policy_to_public_is_a_policy_for_everyone() {
    let setup = |words: &str| {
        [
            "CREATE TABLE t (id INT, v TEXT)".to_string(),
            "INSERT INTO t (id, v) VALUES (1, 'shown'), (9, 'hidden')".to_string(),
            format!("CREATE POLICY low ON t {words} USING (id < 5)"),
            "ALTER TABLE t ENABLE ROW LEVEL SECURITY".to_string(),
        ]
    };
    for words in ["", "TO PUBLIC", "TO public"] {
        let setup = setup(words);
        let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
        for role in [None, Some(Role::Write), Some(Role::Admin)] {
            let server = server(true, role, &setup);
            let scan = server.scan("t");
            assert!(
                scan.contains("shown") && !scan.contains("hidden"),
                "{words}, {role:?}: {scan}"
            );
            let refused = server.query("INSERT INTO t (id, v) VALUES (8, 'new')");
            assert_eq!(server.stored("t").len(), 2, "{words}, {role:?}: {refused}");
            let admitted = server.query("INSERT INTO t (id, v) VALUES (2, 'new')");
            assert_eq!(server.stored("t").len(), 3, "{words}, {role:?}: {admitted}");
        }
    }
}

#[test]
fn a_request_without_a_login_cannot_choose_a_tenant() {
    let setup = [
        "CREATE TABLE bills (id INT, org TEXT, v TEXT) TENANT BY (org)",
        "INSERT INTO bills (id, org, v) VALUES (1, 'acme', 'hidden')",
    ];
    let limited = server(true, None, &setup);
    for sql in [
        "WITHIN TENANT 'acme' SELECT * FROM bills",
        "WITHIN TENANT NULL USER 'boss' SELECT CURRENT_USER()",
        "WITHIN TENANT NULL AS ROLE 'admin' SELECT CURRENT_ROLE()",
        "SET TENANT 'acme'",
        "WITHIN TENANT 'acme' INSERT INTO bills (id, v) VALUES (2, 'new')",
    ] {
        let answer = limited.query(sql);
        assert!(!answer.starts_with("HTTP/1.1 200"), "{sql}: {answer}");
    }
    let scan = limited.scan("bills");
    assert!(!scan.contains("hidden"), "{scan}");
    let refused = limited.query("INSERT INTO bills (id, org, v) VALUES (2, 'acme', 'new')");
    assert_eq!(limited.stored("bills").len(), 1, "{refused}");
    // It may still say that it has none.
    let none = limited.query("WITHIN TENANT NULL SELECT * FROM bills");
    assert!(
        none.starts_with("HTTP/1.1 200") && !none.contains("hidden"),
        "{none}"
    );

    let open = server(false, None, &setup);
    let answer = open.query("WITHIN TENANT 'acme' SELECT * FROM bills");
    assert!(answer.contains("hidden"), "{answer}");
}
