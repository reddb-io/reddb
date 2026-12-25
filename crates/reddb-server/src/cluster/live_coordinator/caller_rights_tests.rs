//! What a user may write or read counts for the rows of every node, not only
//! for those of the node that the user is connected to.

use super::*;
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::{AuthStore, PrincipalRef};
use crate::auth::{AuthConfig, Role, UserId};
use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
use crate::replication::FailoverProfile;
use crate::runtime::execution_context::{
    clear_current_auth_identity, clear_current_tenant, set_anonymous_request,
    set_current_auth_principal, set_current_tenant,
};
use crate::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::OwnedQueryResult;

/// The tables, all placed by their first column.
const TABLES: [(&str, &str); 7] = [
    (
        "people",
        "CREATE TABLE people (n INT PRIMARY KEY, email TEXT, home JSON, note TEXT)",
    ),
    (
        "orders",
        "CREATE TABLE orders (n INT PRIMARY KEY, org TEXT, note TEXT) TENANT BY (org)",
    ),
    ("ruled", "CREATE TABLE ruled (n INT PRIMARY KEY, note TEXT)"),
    // An `INSERT` on one server can leave out the first column of these.
    ("loose", "CREATE TABLE loose (n INT, note TEXT)"),
    (
        "preset",
        "CREATE TABLE preset (n INT DEFAULT = 7, note TEXT)",
    ),
    (
        "counted",
        "CREATE TABLE counted (n SERIAL PRIMARY KEY, note TEXT)",
    ),
    (
        "of_org",
        "CREATE TABLE of_org (org TEXT, note TEXT) TENANT BY (org)",
    ),
];
/// Enough rows for both nodes.
const ROWS: usize = 40;

fn users() -> Arc<AuthStore> {
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    for (tenant, user, denied) in [
        (None, "free", ""),
        (Some("acme"), "ann", ""),
        (None, "no_email", "column:people.email"),
        (None, "no_city", "column:people.home.city"),
        (None, "chief", "column:people.email"),
        (Some("acme"), "boss", ""),
        (Some("globex"), "bob", ""),
    ] {
        auth.create_user_in_tenant(tenant, user, "p", role(user))
            .unwrap();
        let mut statements = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#.to_string();
        if !denied.is_empty() {
            statements.push_str(&format!(
                r#",{{"effect":"deny","actions":["insert","update","select"],"resources":["{denied}"]}}"#
            ));
        }
        let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
        auth.put_policy(Policy::from_json_str(&policy).unwrap())
            .unwrap();
        auth.attach_policy(PrincipalRef::User(user_id(user)), user)
            .unwrap();
    }
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    auth
}

/// Servers without a login.
fn nobody() -> Arc<AuthStore> {
    Arc::new(AuthStore::new(AuthConfig::default()))
}

fn user_id(user: &str) -> UserId {
    match user {
        "ann" | "boss" => UserId::scoped("acme", user),
        "bob" => UserId::scoped("globex", user),
        _ => UserId::platform(user),
    }
}

fn role(user: &str) -> Role {
    match user {
        "chief" | "boss" => Role::Admin,
        _ => Role::Write,
    }
}

/// A server with the tables and these users.
fn one_server(auth: &Arc<AuthStore>) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().unwrap();
    for (_, create) in TABLES {
        runtime.execute_query(create).unwrap();
    }
    for sql in [
        "CREATE POLICY own ON ruled FOR INSERT USING (note = 'mine')",
        "ALTER TABLE ruled ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).unwrap();
    }
    runtime.set_auth_store(Arc::clone(auth));
    runtime
}

/// Two nodes. Each owns half of every table and copies the other half.
struct Nodes {
    runtimes: Vec<RedDBRuntime>,
    coords: Vec<Arc<LiveClusterCoordinator>>,
}

impl Nodes {
    fn run(secret: Option<&str>, check: impl FnOnce(&Nodes) + Send + 'static) {
        Self::run_for(users, secret, check);
    }

    fn run_for(
        users: fn() -> Arc<AuthStore>,
        secret: Option<&str>,
        check: impl FnOnce(&Nodes) + Send + 'static,
    ) {
        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let secret = secret.map(str::to_string);
        tokio_rt.block_on(async move {
            let listeners: Vec<_> = (0..2)
                .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
                .collect();
            let addrs: Vec<_> = listeners
                .iter()
                .map(|listener| listener.local_addr().unwrap().to_string())
                .collect();
            let urls: Vec<_> = addrs.iter().map(|addr| format!("http://{addr}")).collect();
            let ids = ["n1", "n2"];
            let peers: Vec<_> = (0..2)
                .map(|i| ClusterPeerInfo::data(ids[i], &urls[i], &urls[i], &addrs[i]))
                .collect();
            let mut nodes = Nodes {
                runtimes: Vec::new(),
                coords: Vec::new(),
            };
            let (mut supervisors, mut servers) = (Vec::new(), Vec::new());
            for (i, listener) in listeners.into_iter().enumerate() {
                let auth = users();
                let runtime = one_server(&auth);
                let mut config = SupervisorConfig::from_failover_profile(
                    ids[i],
                    &urls[i],
                    (0..2)
                        .map(|i| SupervisorPeer::data(ids[i], &urls[i]))
                        .collect(),
                    FailoverProfile::AGGRESSIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster);
                if let Some(secret) = &secret {
                    config = config.with_shared_secret(secret);
                }
                config.self_fence_on_quorum_loss = false;
                let supervisor = SupervisorNode::new_data(runtime.clone(), config);
                let coord = LiveClusterCoordinator::new(
                    ClusterConfig::new(
                        "caller-rights",
                        ids[i],
                        &urls[i],
                        &urls[i],
                        &addrs[i],
                        peers.clone(),
                    ),
                    Arc::clone(&supervisor),
                );
                coord
                    .attach_runtime(runtime.clone(), tokio::runtime::Handle::current())
                    .unwrap();
                supervisor.attach_cluster_coordinator(&coord);
                runtime.attach_cluster_coordinator(Arc::clone(&coord));
                let options = GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                };
                let server = RedDBGrpcServer::with_options(runtime.clone(), options, auth)
                    .with_supervisor(Arc::clone(&supervisor));
                servers.push(tokio::spawn(async move {
                    let _ = server.serve_on(listener).await;
                }));
                nodes.runtimes.push(runtime);
                nodes.coords.push(coord);
                supervisors.push(supervisor);
            }
            let half = (PRODUCTION_HASH_SLOT_COUNT / 2).to_be_bytes().to_vec();
            for (table, create) in TABLES {
                let column = if table == "of_org" { "org" } else { "n" };
                let range = |i: usize, low: RangeBound, high: RangeBound| {
                    WireRangeOwnership::from_range(&RangeOwnership::establish(
                        CollectionId::new(table).unwrap(),
                        RangeId::new(i as u64 + 1),
                        ShardKeyMode::Hash,
                        RangeBounds::new(low, high).unwrap(),
                        node_identity_for_id(ids[i]),
                        [node_identity_for_id(ids[1 - i])],
                        PlacementMetadata::with_replication_factor(2),
                    ))
                };
                let event = ClusterCatalogEvent::EstablishCollection {
                    collection: table.into(),
                    shard_column: column.into(),
                    shard_key_mode: "hash".into(),
                    ranges: vec![
                        range(0, RangeBound::Min, RangeBound::Key(half.clone())),
                        range(1, RangeBound::Key(half.clone()), RangeBound::Max),
                    ],
                    time_bucket_ns: None,
                };
                for coord in &nodes.coords {
                    coord.apply_catalog_event(event.clone());
                    coord
                        .known_ddl_sqls
                        .write()
                        .insert(table.into(), (create.into(), column.into()));
                }
            }
            let nodes = tokio::task::spawn_blocking(move || {
                check(&nodes);
                nodes
            })
            .await
            .unwrap();
            for coord in &nodes.coords {
                coord.clear_mirror_shippers();
            }
            for supervisor in &supervisors {
                supervisor.stop();
            }
            for server in servers {
                server.abort();
                let _ = server.await;
            }
            for runtime in &nodes.runtimes {
                runtime.detach_cluster_coordinator();
                runtime.graceful_shutdown(true).unwrap();
            }
        });
        tokio_rt.shutdown_timeout(Duration::from_secs(2));
    }

    /// Run `f` as `user`, who is connected to the first node.
    fn as_user<R>(&self, user: &str, f: impl FnOnce() -> R) -> R {
        set_current_auth_principal(user_id(user), role(user));
        set_anonymous_request(false);
        match user_id(user).tenant {
            Some(tenant) => set_current_tenant(tenant),
            None => clear_current_tenant(),
        }
        let result = f();
        clear_current_auth_identity();
        clear_current_tenant();
        result
    }

    fn sql(&self, user: &str, sql: &str) -> RedDBResult<OwnedQueryResult> {
        self.as_user(user, || {
            QueryRequestExecutor::new(&self.runtimes[0], &PreparedRegistry::new())
                .execute(QueryRequest::sql(sql, vec![]))
        })
    }

    /// One `INSERT` of rows for both nodes, all with the same `value`.
    fn insert(&self, user: &str, table: &str, column: &str, value: &str) -> RedDBResult<u64> {
        let rows: Vec<_> = (0..ROWS).map(|n| format!("({n}, {value})")).collect();
        let sql = format!(
            "INSERT INTO {table} (n, {column}) VALUES {}",
            rows.join(", ")
        );
        self.sql(user, &sql).map(|result| result.affected_rows)
    }

    /// The same rows as a prepared statement, with their numbers as parameters.
    fn prepared(&self, user: &str, table: &str, column: &str, value: &str) -> RedDBResult<u64> {
        let rows: Vec<_> = (1..=ROWS).map(|n| format!("(${n}, {value})")).collect();
        let sql = format!(
            "INSERT INTO {table} (n, {column}) VALUES {}",
            rows.join(", ")
        );
        let params = (0..ROWS as i64).map(ParamValue::Int64).collect();
        self.as_user(user, || {
            let registry = PreparedRegistry::new();
            let query = registry.prepare(&self.runtimes[0], &sql)?;
            QueryRequestExecutor::new(&self.runtimes[0], &registry)
                .execute(QueryRequest::prepared(query.id, params))
                .map(|result| result.affected_rows)
        })
    }

    /// The numbers of the rows that `user` finds.
    fn found(&self, user: &str, table: &str, condition: &str) -> usize {
        let sql = format!("SELECT n FROM {table} WHERE {condition}");
        self.sql(user, &sql).unwrap().result.records.len()
    }

    /// The same rows in the binary protocol.
    fn bulk(&self, user: &str, column: &str, value: &str) -> RedDBResult<u64> {
        let rows = (0..ROWS as i64)
            .map(|n| vec![WireValue::I64(n), WireValue::Text(value.into())])
            .collect();
        self.as_user(user, || {
            self.coords[0].execute_cluster_bulk_insert(
                "people".into(),
                vec!["n".into(), column.into()],
                rows,
                false,
                None,
                0,
            )
        })
    }

    /// The most rows of `table` that a node has.
    fn stored(&self, table: &str) -> usize {
        let count = |runtime: &RedDBRuntime| {
            let mut rows = 0;
            let collection = runtime.db().store().get_collection(table).unwrap();
            collection.scan_for_each(None, |_| {
                rows += 1;
                true
            });
            rows
        };
        self.runtimes.iter().map(count).max().unwrap()
    }

    fn assert_refused(&self, table: &str, what: &str, answer: RedDBResult<u64>) {
        let error = answer.expect_err(what).to_string();
        assert!(
            error.contains("denie") || error.contains("must match active tenant"),
            "{what}: {error}"
        );
        assert_eq!(self.stored(table), 0, "{what}: a part of the rows stayed");
    }
}

#[test]
fn an_insert_for_several_nodes_keeps_the_rights_of_its_user() {
    Nodes::run(Some("caller-rights-secret-0123456789"), |nodes| {
        let refused = [
            ("ann", "orders", "org, note", "'globex', 'x'"),
            ("free", "ruled", "note", "'other'"),
            ("no_email", "people", "email", "'a@example.com'"),
            ("no_city", "people", "home", r#"{"city":"Rome"}"#),
            // Administrators have the same limits.
            ("chief", "people", "email", "'a@example.com'"),
            ("boss", "orders", "org, note", "'globex', 'x'"),
        ];
        for (user, table, columns, values) in refused {
            let answer = nodes.insert(user, table, columns, values);
            nodes.assert_refused(table, &format!("{user} {table}"), answer);
            let answer = nodes.prepared(user, table, columns, values);
            nodes.assert_refused(table, &format!("{user} {table} prepared"), answer);
            // One row, for either node.
            for n in 0..6 {
                let sql = format!("INSERT INTO {table} (n, {columns}) VALUES ({n}, {values})");
                let answer = nodes.sql(user, &sql).map(|result| result.affected_rows);
                nodes.assert_refused(table, &format!("{user} {sql}"), answer);
            }
        }
        for (user, table, columns, values) in [
            // The tenant comes from the session.
            ("ann", "orders", "note", "'x'"),
            ("free", "ruled", "note", "'mine'"),
            ("no_email", "people", "note", "'words'"),
        ] {
            let inserted = nodes.insert(user, table, columns, values).unwrap();
            assert_eq!(inserted, ROWS as u64, "{user} {table}");
            assert_eq!(nodes.stored(table), ROWS, "{user} {table}");
        }
        let seen = nodes.sql("ann", "SELECT n, org FROM orders").unwrap();
        let orgs: Vec<_> = seen
            .result
            .records
            .iter()
            .map(|row| row.get("org"))
            .collect();
        assert_eq!(orgs, vec![Some(&Value::text("acme")); ROWS]);
    });
}

#[test]
fn a_bulk_insert_for_several_nodes_keeps_the_rights_of_its_user() {
    Nodes::run(Some("caller-rights-secret-0123456789"), |nodes| {
        let city = r#"{"city":"Rome"}"#;
        for (user, column, value) in [("no_email", "email", "x"), ("no_city", "home", city)] {
            let answer = nodes.bulk(user, column, value);
            nodes.assert_refused("people", &format!("{user} {column}"), answer);
        }
        assert_eq!(
            nodes.bulk("no_email", "note", "words").unwrap(),
            ROWS as u64
        );
        assert_eq!(nodes.stored("people"), ROWS);
    });
}

/// The other node then doesn't learn who asks, so it can't refuse anything.
#[test]
fn denied_columns_need_a_shared_secret_for_rows_of_another_node() {
    Nodes::run(None, |nodes| {
        let inserted = nodes.insert("free", "people", "note", "'words'").unwrap();
        assert_eq!(inserted, ROWS as u64);
        let one_row = |n| format!("SELECT * FROM people WHERE n = {n}");
        for sql in (0..ROWS).map(one_row).chain([
            "SELECT * FROM people".into(),
            "INSERT INTO people (n, email) VALUES (100, 'x'), (101, 'x'), (102, 'x')".into(),
            "UPDATE people SET note = 'new' WHERE note = 'words'".into(),
        ]) {
            let error = nodes.sql("no_email", &sql).unwrap_err().to_string();
            assert!(
                error.contains("must target locally owned ranges") || error.contains("denie"),
                "{sql}: {error}"
            );
        }
        assert_eq!(nodes.stored("people"), ROWS);
        let seen = nodes.sql("free", "SELECT n FROM people").unwrap();
        assert_eq!(seen.result.records.len(), ROWS);
    });
}

/// The parts of one `INSERT` go to their nodes at the same time, so a refused
/// part doesn't take back the others. No refused row may stay.
#[test]
fn a_refused_part_of_an_insert_stores_none_of_its_rows() {
    Nodes::run(Some("caller-rights-secret-0123456789"), |nodes| {
        for bad in 0..4 {
            let rows: Vec<_> = (0..ROWS)
                .map(|n| {
                    let note = if n == bad { "other" } else { "mine" };
                    format!("({}, '{note}')", bad * ROWS + n)
                })
                .collect();
            let sql = format!("INSERT INTO ruled (n, note) VALUES {}", rows.join(", "));
            let error = nodes.sql("free", &sql).unwrap_err().to_string();
            assert!(error.contains("denie"), "{error}");
        }
        for runtime in &nodes.runtimes {
            let _local = LocalExecGuard::enter();
            let stored = runtime.execute_query("SELECT n, note FROM ruled").unwrap();
            let stored = format!("{:?}", stored.result.records);
            assert!(!stored.contains("other"), "{stored}");
        }
    });
}

#[test]
fn changes_on_several_nodes_keep_the_rights_of_their_user() {
    Nodes::run(Some("caller-rights-secret-0123456789"), |nodes| {
        for (user, table) in [("free", "people"), ("ann", "orders")] {
            nodes.insert(user, table, "note", "'words'").unwrap();
        }
        for user in ["no_email", "chief"] {
            for sql in [
                "UPDATE people SET email = 'x' WHERE note = 'words'",
                "UPDATE people SET note = 'x' WHERE email IS NULL",
                "DELETE FROM people WHERE email IS NULL",
            ] {
                let error = nodes.sql(user, sql).unwrap_err().to_string();
                assert!(error.contains("denie"), "{user}: {sql}: {error}");
            }
        }
        let unchanged = "note = 'words' AND email IS NULL";
        assert_eq!(nodes.found("free", "people", unchanged), ROWS);
        // Another tenant finds nothing to change.
        for sql in [
            "UPDATE orders SET note = 'x' WHERE note = 'words'",
            "DELETE FROM orders WHERE note = 'words'",
        ] {
            assert_eq!(nodes.sql("bob", sql).unwrap().affected_rows, 0, "{sql}");
        }
        assert_eq!(nodes.found("ann", "orders", "note = 'words'"), ROWS);
        for sql in [
            "UPDATE orders SET note = 'new' WHERE note = 'words'",
            "DELETE FROM orders WHERE note = 'new'",
        ] {
            let changed = nodes.sql("ann", sql).unwrap().affected_rows;
            assert_eq!(changed, ROWS as u64, "{sql}");
        }
        assert_eq!(nodes.found("ann", "orders", "n >= 0"), 0);
    });
}

/// What `runtime` answers, as text that is the same on every server.
fn answer(runtime: &RedDBRuntime, sql: &str) -> Result<String, String> {
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(runtime, &registry);
    let result = if sql.contains("$1") {
        registry.prepare(runtime, sql).and_then(|query| {
            executor.execute(QueryRequest::prepared(
                query.id,
                vec![ParamValue::Int64(70)],
            ))
        })
    } else {
        executor.execute(QueryRequest::sql(sql, vec![]))
    };
    match result {
        Ok(result) => {
            let mut rows = Vec::new();
            for row in &result.result.records {
                rows.push(format!(
                    "{:?}",
                    ["n", "org", "note", "v"].map(|name| row.get(name))
                ));
            }
            rows.sort();
            Ok(format!("{} changed, {rows:?}", result.affected_rows))
        }
        // The way to a refusal differs, and with it the words before it.
        Err(error) => {
            let mut text = error.to_string();
            for words in ["query error: ", "permission denied: "] {
                text = text.replace(words, "");
            }
            Err(text)
        }
    }
}

#[test]
fn a_statement_within_a_tenant_answers_as_on_one_server() {
    Nodes::run(Some("caller-rights-secret-0123456789"), |nodes| {
        let one = one_server(&users());
        let insert = |within: &str, table: &str, columns: &str, from: usize, values: &str| {
            let rows: Vec<_> = (from..from + ROWS)
                .map(|n| format!("({n}, {values})"))
                .collect();
            format!(
                "WITHIN TENANT '{within}' INSERT INTO {table} (n, {columns}) VALUES {}",
                rows.join(", ")
            )
        };
        let within = |tenant: &str, statement: &str| format!("WITHIN TENANT {tenant} {statement}");
        let all = "SELECT n, org, note FROM orders";
        let one_acme = "INSERT INTO orders (n, note) VALUES ($1, 'p')";
        let renamed = "UPDATE orders SET note = 'new' WHERE note = 'x'";
        let good = [
            ("chief", insert("acme", "orders", "note", 0, "'x'")),
            (
                "chief",
                insert("globex", "orders", "org, note", 100, "'globex', 'x'"),
            ),
            ("ann", insert("acme", "orders", "note", 200, "'z'")),
            ("chief", within("'acme'", one_acme)),
            ("chief", within("'acme'", all)),
            ("chief", within("'acme'", &format!("{all} WHERE n = 5"))),
            ("chief", within("'acme'", &format!("{all} WHERE n = 101"))),
            (
                "chief",
                "within tenant 'globex' SELECT COUNT(*) AS v FROM orders".into(),
            ),
            ("chief", within("'acme'", "SELECT CURRENT_TENANT() AS v")),
            ("chief", within("NULL", all)),
            ("ann", within("'acme'", all)),
            ("chief", within("'acme'", renamed)),
            ("chief", within("'globex'", all)),
            (
                "chief",
                within("'globex'", "DELETE FROM orders WHERE n < 120"),
            ),
            (
                "chief",
                within("'acme'", "DELETE FROM orders WHERE n = 121"),
            ),
            ("chief", within("'acme'", "DELETE FROM orders WHERE n = 5")),
        ];
        let refused = [
            (
                "chief",
                insert("acme", "orders", "org, note", 300, "'globex', 'x'"),
            ),
            ("chief", insert("acme", "people", "email", 0, "'x'")),
            (
                "chief",
                within("'acme'", "INSERT INTO people (n, email) VALUES (1, 'x')"),
            ),
            ("chief", within("'acme'", "SELECT email FROM people")),
            ("chief", within("'acme'", "SELECT * FROM people")),
            (
                "chief",
                within("'acme'", "UPDATE people SET email = 'x' WHERE n >= 0"),
            ),
            ("ann", insert("globex", "orders", "note", 400, "'x'")),
            ("ann", within("'globex'", all)),
            ("ann", within("NULL", all)),
            ("chief", within("'acme'", "")),
            ("chief", within("", all)),
        ];
        let cases = good.iter().map(|case| (case, true));
        for ((user, sql), works) in cases.chain(refused.iter().map(|case| (case, false))) {
            let wanted = nodes.as_user(user, || answer(&one, sql));
            assert_eq!(
                wanted.is_ok(),
                works,
                "one server, {user}: {sql}: {wanted:?}"
            );
            let got = nodes.as_user(user, || answer(&nodes.runtimes[0], sql));
            assert_eq!(got, wanted, "{user}: {sql}");
        }
        for tenant in ["'acme'", "'globex'"] {
            let sql = within(tenant, all);
            let wanted = nodes.as_user("chief", || answer(&one, &sql));
            for runtime in &nodes.runtimes {
                let got = nodes.as_user("chief", || answer(runtime, &sql));
                assert_eq!(got, wanted, "{sql}");
            }
        }
        assert_eq!(nodes.stored("people"), 0);
        // The next statement belongs to the tenant of the session again.
        assert_eq!(nodes.found("chief", "orders", "n >= 0"), 0);
        let named = within("'acme' USER 'ann'", all);
        let error = nodes.sql("chief", &named).unwrap_err().to_string();
        assert!(error.contains("no USER and no ROLE"), "{error}");
    });
}

/// The same holds without a login.
#[test]
fn a_statement_within_a_tenant_reaches_every_node_without_a_login() {
    Nodes::run_for(nobody, Some("caller-rights-secret-0123456789"), |nodes| {
        let one = one_server(&nobody());
        let rows = |from: usize| {
            let rows: Vec<_> = (from..from + ROWS).map(|n| format!("({n}, 'x')")).collect();
            rows.join(", ")
        };
        let mut statements = Vec::new();
        for table in ["people", "orders"] {
            statements.push(format!("INSERT INTO {table} (n, note) VALUES {}", rows(0)));
            for n in 100..110 {
                statements.push(format!("INSERT INTO {table} (n, note) VALUES ({n}, 'x')"));
            }
            statements.extend([
                format!("SELECT n, note FROM {table} WHERE n = 3"),
                format!("SELECT COUNT(*) AS v FROM {table}"),
                format!("UPDATE {table} SET note = 'new' WHERE n < 105"),
                format!("DELETE FROM {table} WHERE n > 107"),
            ]);
        }
        for statement in statements {
            let sql = format!("WITHIN TENANT 'acme' {statement}");
            let wanted = answer(&one, &sql);
            assert!(wanted.is_ok(), "one server: {sql}: {wanted:?}");
            assert_eq!(answer(&nodes.runtimes[0], &sql), wanted, "{sql}");
        }
        for sql in [
            "SELECT n, note FROM people",
            "WITHIN TENANT 'acme' SELECT n, note FROM people",
            "WITHIN TENANT 'acme' SELECT n, org, note FROM orders",
            "WITHIN TENANT 'globex' SELECT n, org, note FROM orders",
        ] {
            let wanted = answer(&one, sql);
            assert!(wanted.is_ok(), "one server: {sql}: {wanted:?}");
            for runtime in &nodes.runtimes {
                assert_eq!(answer(runtime, sql), wanted, "{sql}");
            }
        }
    });
}

/// The value of this column decides which server keeps the row.
#[test]
fn an_insert_must_name_the_column_that_places_its_rows() {
    Nodes::run_for(nobody, Some("caller-rights-secret-0123456789"), |nodes| {
        let text = |value: &str| ParamValue::Text(value.into());
        for table in ["loose", "preset", "counted"] {
            let one = format!("INSERT INTO {table} (note) VALUES ('x')");
            let two = format!("INSERT INTO {table} (note) VALUES ('x'), ('y')");
            let with = format!("INSERT INTO {table} (note) VALUES ($1)");
            let mut answers = Vec::new();
            for node in &nodes.runtimes {
                let registry = PreparedRegistry::new();
                let executor = QueryRequestExecutor::new(node, &registry);
                let prepared = registry.prepare(node, &with).unwrap();
                for request in [
                    QueryRequest::sql(&one, vec![]),
                    QueryRequest::sql(&two, vec![]),
                    QueryRequest::sql(&with, vec![text("x")]),
                    QueryRequest::prepared(prepared.id, vec![text("x")]),
                ] {
                    answers.push(executor.execute(request).map(|result| result.affected_rows));
                }
            }
            for coord in &nodes.coords {
                let rows = vec![vec![WireValue::Text("x".into())]; 2];
                let columns = vec!["note".into()];
                answers.push(coord.execute_cluster_bulk_insert(
                    table.into(),
                    columns,
                    rows,
                    false,
                    None,
                    0,
                ));
            }
            for (number, answer) in answers.into_iter().enumerate() {
                let error = answer.expect_err(table).to_string();
                assert!(
                    error.contains("must name the column `n`"),
                    "{table} {number}: {error}"
                );
            }
            assert_eq!(nodes.stored(table), 0, "{table}");
            let mut rows: Vec<_> = (0..ROWS).map(|n| format!("({n}, 'x')")).collect();
            if table == "loose" {
                rows[0] = "(NULL, 'x')".into();
            }
            let sql = format!("INSERT INTO {table} (n, note) VALUES {}", rows.join(", "));
            let registry = PreparedRegistry::new();
            let run = |node, sql: &str| {
                QueryRequestExecutor::new(node, &registry)
                    .execute(QueryRequest::sql(sql, vec![]))
                    .unwrap()
            };
            run(&nodes.runtimes[0], &sql);
            for node in &nodes.runtimes {
                let read = format!("SELECT n FROM {table} WHERE note = 'x'");
                assert_eq!(run(node, &read).result.records.len(), ROWS, "{table}");
            }
        }
    });
}

/// One server fills in the tenant, also in the column that places the rows.
#[test]
fn an_insert_can_leave_out_the_tenant_that_places_its_rows() {
    let statements = [
        "INSERT INTO of_org (note) VALUES ('one')",
        "INSERT INTO of_org (note) VALUES ('two'), ('three')",
        "SELECT org, note FROM of_org",
        "SELECT COUNT(*) AS v FROM of_org",
    ];
    Nodes::run_for(
        nobody,
        Some("caller-rights-secret-0123456789"),
        move |nodes| {
            let one = one_server(&nobody());
            for tenant in ["acme", "globex"] {
                for runtime in &nodes.runtimes {
                    for statement in statements {
                        let sql = format!("WITHIN TENANT '{tenant}' {statement}");
                        let wanted = answer(&one, &sql);
                        assert!(wanted.is_ok(), "one server: {sql}: {wanted:?}");
                        assert_eq!(answer(runtime, &sql), wanted, "{sql}");
                    }
                }
            }
            for runtime in &nodes.runtimes {
                assert!(answer(runtime, statements[0]).is_err());
            }
        },
    );
    Nodes::run(Some("caller-rights-secret-0123456789"), move |nodes| {
        for user in ["ann", "bob"] {
            for statement in &statements[..2] {
                nodes.sql(user, statement).unwrap();
            }
            assert_eq!(nodes.found(user, "of_org", "note <> ''"), 3, "{user}");
        }
        assert_eq!(nodes.stored("of_org"), 6);
    });
}
