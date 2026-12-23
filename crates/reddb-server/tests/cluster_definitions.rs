//! B-609: a cluster member that did not get a `CREATE` made the table from the
//! first row that reached it: without `DEFAULT`, `UNIQUE` and `PRIMARY KEY`.
//! That happened after a refused `CREATE`, and also after an accepted one if a
//! server was away or came back with an empty disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_file::control_store::{load_definition_installs, persist_definition_installs};
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::{ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_types::Value;

const CREATE: &str =
    "CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT UNIQUE, n INTEGER DEFAULT 5)";

struct Node {
    stop: tokio::sync::oneshot::Sender<()>,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    task: tokio::task::JoinHandle<()>,
}

struct Cluster {
    dir: tempfile::TempDir,
    peers: Vec<ClusterPeerInfo>,
    ports: Vec<u16>,
    nodes: Vec<Option<Node>>,
}

impl Cluster {
    async fn new() -> Self {
        let mut listeners = Vec::new();
        let (mut peers, mut ports) = (Vec::new(), Vec::new());
        for number in 1..=3 {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
            let port = listener.local_addr().expect("address").port();
            peers.push(ClusterPeerInfo::data(
                format!("node-{number}"),
                format!("http://127.0.0.1:{port}"),
                "",
                "",
            ));
            ports.push(port);
            listeners.push(listener);
        }
        let mut cluster = Self {
            dir: tempfile::tempdir().expect("folder"),
            peers,
            ports,
            nodes: vec![None, None, None],
        };
        for (index, listener) in listeners.into_iter().enumerate() {
            cluster.start_on(index, listener).await;
        }
        // The first statement also waits for the first leader.
        cluster
            .sql(0, "CREATE TABLE warmup (id INTEGER)")
            .await
            .expect("a cluster that works");
        cluster
    }

    fn data(&self, index: usize) -> PathBuf {
        self.dir
            .path()
            .join(format!("node-{}", index + 1))
            .join("data.rdb")
    }

    async fn start(&mut self, index: usize) {
        let address = ("127.0.0.1", self.ports[index]);
        let deadline = Instant::now() + Duration::from_secs(10);
        let listener = loop {
            match std::net::TcpListener::bind(address) {
                Ok(listener) => break listener,
                Err(error) if Instant::now() > deadline => panic!("same port again: {error}"),
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        self.start_on(index, listener).await;
    }

    async fn start_on(&mut self, index: usize, listener: std::net::TcpListener) {
        let data = self.data(index);
        std::fs::create_dir_all(data.parent().expect("parent")).expect("node folder");
        let runtime = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(RedDBOptions::persistent(&data))
        })
        .await
        .expect("join")
        .expect("open");
        let name = format!("node-{}", index + 1);
        let address = format!("http://127.0.0.1:{}", self.ports[index]);
        let supervisor = SupervisorNode::new_data(
            runtime.clone(),
            SupervisorConfig::from_failover_profile(
                &name,
                address.clone(),
                self.peers
                    .iter()
                    .map(ClusterPeerInfo::to_supervisor_peer)
                    .collect(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_timings(40, 320, 60, 1800, 1300),
        );
        let coordinator = LiveClusterCoordinator::new(
            ClusterConfig::new(
                "definitions",
                &name,
                address,
                String::new(),
                String::new(),
                self.peers.clone(),
            )
            .with_replication_factor(3)
            .with_ranges_per_collection(6)
            .with_default_commit_policy(CommitPolicy::Quorum)
            .with_failover_unreachable_ms(450),
            Arc::clone(&supervisor),
        );
        coordinator
            .attach_runtime(runtime.clone(), tokio::runtime::Handle::current())
            .expect("attach");
        let server = RedDBGrpcServer::with_options(
            runtime.clone(),
            GrpcServerOptions {
                bind_addr: format!("127.0.0.1:{}", self.ports[index]),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                require_auth: false,
                ..AuthConfig::default()
            })),
        )
        .with_supervisor(Arc::clone(&supervisor));
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::task::spawn_blocking(move || {
            let threads = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("threads");
            threads.block_on(async move {
                tokio::select! {
                    served = server.serve_on(listener) => served.expect("serve"),
                    _ = stopped => {}
                }
            });
        });
        self.nodes[index] = Some(Node {
            stop,
            runtime,
            supervisor,
            coordinator,
            task,
        });
    }

    async fn stop(&mut self, index: usize) {
        let node = self.nodes[index].take().expect("a running node");
        node.supervisor.stop();
        let _ = node.stop.send(());
        node.task.await.expect("server");
        drop((node.coordinator, node.supervisor, node.runtime));
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    async fn restart_all(&mut self) {
        for index in 0..3 {
            if self.nodes[index].is_some() {
                self.stop(index).await;
            }
        }
        for index in 0..3 {
            self.start(index).await;
        }
    }

    fn runtime(&self, index: usize) -> &RedDBRuntime {
        &self.nodes[index].as_ref().expect("a running node").runtime
    }

    async fn once(&self, index: usize, sql: &str) -> Result<Vec<Vec<Value>>, String> {
        let (runtime, sql) = (self.runtime(index).clone(), sql.to_string());
        tokio::task::spawn_blocking(move || {
            let prepared = PreparedRegistry::new();
            let answer = QueryRequestExecutor::new(&runtime, &prepared)
                .execute(QueryRequest::sql(&sql, Vec::new()))
                .map_err(|error| error.to_string())?;
            let columns = answer.result.columns.clone();
            Ok(answer
                .result
                .records
                .iter()
                .map(|row| {
                    columns
                        .iter()
                        .map(|name| row.get(name).cloned().unwrap_or(Value::Null))
                        .collect()
                })
                .collect())
        })
        .await
        .expect("join")
    }

    /// Repeat what an election or a missing server refuses for a moment.
    async fn sql(&self, index: usize, sql: &str) -> Result<Vec<Vec<Value>>, String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match self.once(index, sql).await {
                Err(error)
                    if Instant::now() < deadline
                        && !["violate", "duplicate", "not found", "exist", "propagation"]
                            .iter()
                            .any(|word| error.to_lowercase().contains(word)) =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                answer => return answer,
            }
        }
    }

    /// The statement that would make this table, as this one server knows it.
    fn definition(&self, index: usize, table: &str) -> Option<String> {
        let runtime = self.runtime(index);
        runtime.db().store().get_collection(table)?;
        let contract = runtime.db().collection_contract(table)?;
        Some(format!(
            "{:?} {:?} {:?} {:?}",
            contract.declared_model,
            contract.origin,
            contract.declared_columns,
            contract.table_def.map(|def| def.constraints)
        ))
    }

    fn assert_same_definition(&self, table: &str, step: &str) {
        let first = self.definition(0, table);
        assert!(first.is_some(), "{step}: no {table} on server 1");
        for index in 1..3 {
            assert_eq!(
                self.definition(index, table),
                first,
                "{step}: {table} on server {}",
                index + 1
            );
        }
    }

    /// Defaults are filled in and a second row with the same email is refused,
    /// whichever server owns the row.
    async fn assert_rules_hold(&self, index: usize, ids: std::ops::Range<i64>, step: &str) {
        for id in ids.clone() {
            self.sql(
                index,
                &format!("INSERT INTO t (id, email) VALUES ({id}, 'e{id}')"),
            )
            .await
            .unwrap_or_else(|error| panic!("{step}: row {id}: {error}"));
        }
        for id in ids {
            assert_eq!(
                self.sql(index, &format!("SELECT n FROM t WHERE id = {id}"))
                    .await
                    .expect("read"),
                [[Value::Integer(5)]],
                "{step}: default of row {id}"
            );
            let second = format!("INSERT INTO t (id, email) VALUES ({}, 'e{id}')", id + 5000);
            assert!(
                self.sql(index, &second).await.is_err(),
                "{step}: second row with the email of row {id}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_server_that_was_away_makes_the_table_with_its_rules() {
    for restart_all in [false, true] {
        let step = format!("restart_all={restart_all}");
        let mut cluster = Cluster::new().await;
        cluster.stop(2).await;
        cluster
            .sql(0, CREATE)
            .await
            .expect("one server may be away");
        cluster.sql(0, "CREATE QUEUE q").await.expect("queue");
        if restart_all {
            cluster.restart_all().await;
        } else {
            cluster.start(2).await;
        }
        cluster.assert_rules_hold(2, 1..31, &step).await;
        cluster.assert_same_definition("t", &step);
        cluster.sql(2, "QUEUE PUSH q 'm'").await.expect("push");
        cluster.assert_same_definition("q", &step);

        // Now the server that was away also gets rows of its own.
        cluster.stop(0).await;
        cluster
            .assert_rules_hold(2, 101..131, &format!("{step}, after a takeover"))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_server_with_an_empty_disk_gets_the_table_as_it_is_now() {
    let mut cluster = Cluster::new().await;
    cluster.sql(0, CREATE).await.expect("create");
    for change in [
        "ALTER TABLE t ADD COLUMN later TEXT DEFAULT 'x'",
        "CREATE UNIQUE INDEX one ON t (later, id)",
    ] {
        cluster.sql(0, change).await.expect(change);
    }
    cluster.stop(2).await;
    std::fs::remove_dir_all(cluster.data(2).parent().expect("folder")).expect("empty disk");
    cluster.start(2).await;
    cluster.assert_rules_hold(2, 1..31, "empty disk").await;
    cluster.assert_same_definition("t", "empty disk");
    let indexes = |index: usize| {
        let mut names: Vec<_> = cluster
            .runtime(index)
            .index_store_ref()
            .list_indices("t")
            .into_iter()
            .map(|found| found.name)
            .collect();
        names.sort();
        names
    };
    assert!(indexes(0).contains(&"one".to_string()), "{:?}", indexes(0));
    assert_eq!(indexes(2), indexes(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_dropped_table_stays_away_and_the_last_create_counts() {
    let mut cluster = Cluster::new().await;
    for table in ["t", "gone"] {
        cluster
            .sql(0, &CREATE.replacen(" t ", &format!(" {table} "), 1))
            .await
            .expect("create");
        cluster
            .sql(0, &format!("DROP TABLE {table}"))
            .await
            .expect("drop");
    }
    cluster.stop(2).await;
    let other = "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT DEFAULT 'none')";
    cluster.sql(0, other).await.expect("create again");
    cluster.restart_all().await;
    cluster
        .sql(2, "INSERT INTO t (id) VALUES (1), (2), (3), (4), (5), (6)")
        .await
        .expect("insert");
    for index in 0..3 {
        assert_eq!(
            cluster
                .sql(index, "SELECT name FROM t ORDER BY id")
                .await
                .expect("read"),
            vec![vec![Value::text("none")]; 6]
        );
        assert_eq!(
            cluster.definition(index, "gone"),
            None,
            "server {}",
            index + 1
        );
    }
    cluster.assert_same_definition("t", "created again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_refused_create_leaves_nothing_and_can_be_repeated() {
    let mut cluster = Cluster::new().await;
    cluster.stop(1).await;
    cluster.stop(2).await;
    // The first server may lose its role before it gets the statement.
    let refused = cluster.once(0, CREATE).await;
    assert!(refused.is_err(), "no majority");
    assert_eq!(cluster.definition(0, "t"), None, "{refused:?}");
    cluster.start(1).await;
    cluster.start(2).await;
    // If the refused entry was committed after all, the table is there.
    if let Err(error) = cluster.sql(0, CREATE).await {
        assert!(error.contains("exists"), "{error}");
    }
    cluster.assert_rules_hold(1, 1..31, "repeated").await;
    cluster.assert_same_definition("t", "repeated");
}

/// A table that its first rows made has no definition in the log, and a later
/// `CREATE TABLE IF NOT EXISTS` on a server without it must not add one: the
/// other servers would refuse their tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_table_that_rows_made_stays_usable() {
    let mut cluster = Cluster::new().await;
    for id in 0..12 {
        cluster
            .sql(0, &format!("INSERT INTO rows (id, n) VALUES ({id}, {id})"))
            .await
            .expect("insert without a CREATE");
    }
    cluster.stop(2).await;
    std::fs::remove_dir_all(cluster.data(2).parent().expect("folder")).expect("empty disk");
    cluster.start(2).await;
    for index in [2, 0, 1] {
        cluster
            .sql(
                index,
                "CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, n INTEGER DEFAULT 5)",
            )
            .await
            .expect("create if not exists");
    }
    for step in ["running", "restarted"] {
        for index in 0..3 {
            // Row 0 made the table and may be on the first server only.
            let read = cluster
                .sql(index, "SELECT id FROM rows WHERE id > 0 ORDER BY id")
                .await
                .unwrap_or_else(|error| panic!("{step}, server {}: {error}", index + 1));
            assert_eq!(read.len(), 11, "{step}, server {}", index + 1);
        }
        cluster
            .sql(2, "UPDATE rows SET n = 7 WHERE id = 3")
            .await
            .expect(step);
        if step == "running" {
            cluster.restart_all().await;
        }
    }
}

/// Rows made the table on this server before its `CREATE` got there. Nothing is
/// read or written there until the server starts with an empty disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_table_without_its_rules_is_refused() {
    let mut cluster = Cluster::new().await;
    cluster.stop(2).await;
    cluster.sql(0, CREATE).await.expect("create");
    let data = cluster.data(2);
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data)).expect("open");
    runtime
        .execute_query("INSERT INTO t (id, email) VALUES (1, 'e1')")
        .expect("a table from its first row");
    runtime.checkpoint().expect("save");
    drop(runtime);
    cluster.start(2).await;
    cluster
        .sql(2, "INSERT INTO warmup (id) VALUES (1)")
        .await
        .expect("other tables work");
    for sql in [
        "SELECT * FROM t",
        "SELECT * FROM t WHERE id = 1",
        "SELECT COUNT(*) FROM t",
        "SELECT id FROM warmup WHERE id IN (SELECT id FROM t)",
        "INSERT INTO t (id, email) VALUES (2, 'e2')",
        "DELETE FROM t WHERE id = 1",
    ] {
        let answer = cluster.once(2, sql).await;
        let error = answer.expect_err(sql);
        assert!(
            error.contains("LOCAL_INSTALL_PENDING") && error.contains("empty data folder"),
            "{sql}: {error}"
        );
    }
    cluster.stop(2).await;
    std::fs::remove_dir_all(data.parent().expect("folder")).expect("empty disk");
    cluster.start(2).await;
    cluster.assert_rules_hold(2, 1..31, "copied again").await;
    cluster.assert_same_definition("t", "copied again");
}

/// The state that a kill leaves between the `CREATE` and a later change.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_table_that_a_kill_left_unfinished_is_made_again() {
    let mut cluster = Cluster::new().await;
    cluster.sql(0, CREATE).await.expect("create");
    cluster
        .sql(0, "ALTER TABLE t ADD COLUMN later TEXT DEFAULT 'x'")
        .await
        .expect("alter");
    cluster.stop(2).await;
    let data = cluster.data(2);
    std::fs::remove_dir_all(data.parent().expect("folder")).expect("empty disk");
    std::fs::create_dir_all(data.parent().expect("folder")).expect("folder");
    make_half(&data);
    cluster.start(2).await;
    cluster.assert_rules_hold(2, 1..31, "after a kill").await;
    cluster.assert_same_definition("t", "after a kill");
    assert!(load_definition_installs(&data).expect("notes").is_empty());
}

fn make_half(data: &Path) {
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(data)).expect("open");
    runtime.execute_query(CREATE).expect("create only");
    runtime.checkpoint().expect("save");
    persist_definition_installs(data, &["t".to_string()].into()).expect("note");
}
