#![cfg(all(feature = "embedded", feature = "grpc", feature = "redwire"))]

use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::time::{Duration, Instant};

use reddb_client::grpc::GrpcClient;
use reddb_client::redwire::{ConnectOptions, RedWireClient};
use reddb_client::{CausalReadOptions, ErrorCode, QueryOptions, Reddb};
use reddb_grpc_proto::RedDBClient;
use reddb_server::{
    RedDBGrpcServer, RedDBOptions, RedDBRuntime, ReplicationConfig, StorageDeployPreset,
};
use reddb_wire::replication::CausalBookmark;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

const DEADLINE: Duration = Duration::from_secs(5);
const READ: &str = "SELECT label FROM causal_items WHERE id = 1";
const DELAYED_READ: &str =
    "WITH picked AS (SELECT label FROM causal_items WHERE id = 2) SELECT label FROM picked";

fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").expect("listen on loopback")
}

fn serve_grpc(runtime: RedDBRuntime, listener: TcpListener) -> SocketAddr {
    let address = listener.local_addr().expect("bound gRPC listener");
    tokio::spawn(async move {
        RedDBGrpcServer::new(runtime)
            .serve_on(listener)
            .await
            .expect("serve test gRPC");
    });
    address
}

// Pause only responses from the primary to the replica. Both client-facing
// listeners remain live, and the primary can commit while replay is held.
async fn gate_wal(primary: SocketAddr) -> (SocketAddr, watch::Sender<bool>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind WAL proxy");
    let address = listener.local_addr().expect("bound WAL proxy");
    let (release, released) = watch::channel(true);
    tokio::spawn(async move {
        loop {
            let (replica, _) = listener
                .accept()
                .await
                .expect("accept replica WAL connection");
            let mut released = released.clone();
            tokio::spawn(async move {
                let Ok(primary) = tokio::net::TcpStream::connect(primary).await else {
                    return;
                };
                primary
                    .set_nodelay(true)
                    .expect("disable Nagle on primary WAL socket");
                replica
                    .set_nodelay(true)
                    .expect("disable Nagle on replica WAL socket");
                let (mut from_replica, mut to_replica) = replica.into_split();
                let (mut from_primary, mut to_primary) = primary.into_split();
                let uplink = tokio::io::copy(&mut from_replica, &mut to_primary);
                let downlink = async {
                    let mut buffer = [0; 32 * 1024];
                    loop {
                        let count = from_primary.read(&mut buffer).await?;
                        if count == 0 {
                            return std::io::Result::Ok(());
                        }
                        released
                            .wait_for(|open| *open)
                            .await
                            .map_err(std::io::Error::other)?;
                        to_replica.write_all(&buffer[..count]).await?;
                    }
                };
                tokio::select! { _ = uplink => {}, _ = downlink => {} }
            });
        }
    });
    (address, release)
}

fn insert(runtime: &RedDBRuntime, id: u64) -> CausalBookmark {
    let token = runtime
        .execute_query(&format!(
            "INSERT INTO causal_items (id, label) VALUES ({id}, 'written')"
        ))
        .expect("commit on primary")
        .bookmark
        .expect("committed write has a bookmark");
    CausalBookmark::decode(&token).expect("decode commit bookmark")
}

const RELAY_CRASH_CHILD: &str = "REDDB_SDK_RELAY_CRASH_CHILD";

#[test]
fn sdk_relay_crash_child() {
    let Some(path) = std::env::var_os(RELAY_CRASH_CHILD) else {
        return;
    };
    let endpoint = std::env::var("REDDB_SDK_RELAY_CRASH_ENDPOINT").expect("primary endpoint");
    let mut config = ReplicationConfig::replica(endpoint).with_term(7);
    config.max_batch_size = 1;
    config.poll_interval_ms = 10;
    let _replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(std::path::PathBuf::from(path)).with_replication(config),
    )
    .expect("start replica child");
    std::thread::sleep(Duration::from_secs(35));
    panic!("replica did not reach the post-ACK crash point");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_recovers_acknowledged_relay_before_segment_write_and_promotes() {
    let directory = tempfile::tempdir().expect("replica crash fixture");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary().with_term(7)),
    )
    .expect("open primary");
    primary
        .execute_query("CREATE TABLE causal_items (id INT PRIMARY KEY, label TEXT)")
        .expect("create table");
    insert(&primary, 1);
    let acknowledged = insert(&primary, 2);
    let primary_address = serve_grpc(primary.clone(), listen());
    let replica_path = directory.path().join("replica.rdb");
    // Only a single server can open a file that it keeps on disk by itself.
    let options = RedDBOptions::persistent(&replica_path).with_bounded_disk_residency(false);
    RedDBRuntime::with_options(options.clone())
        .expect("initialize replica file")
        .flush()
        .expect("persist empty replica file");

    let child_path = replica_path.clone();
    let lsn = acknowledged.commit_lsn();
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().expect("SDK test executable"))
            .args(["sdk_relay_crash_child", "--exact", "--nocapture"])
            .env(RELAY_CRASH_CHILD, child_path)
            .env(
                "REDDB_SDK_RELAY_CRASH_ENDPOINT",
                primary_address.to_string(),
            )
            .env("REDDB_REPLICA_LOOP_CRASH_AT", "after_ack_before_relay")
            .env("REDDB_REPLICA_LOOP_CRASH_LSN", lsn.to_string())
            .env_remove("REDDB_REPLICATION_USERNAME")
            .env_remove("REDDB_REPLICATION_API_KEY")
            .env_remove("REDDB_REPLICATION_USERNAME_FILE")
            .env_remove("REDDB_REPLICATION_API_KEY_FILE")
            .status()
            .expect("run native replica child")
    })
    .await
    .expect("join replica child");
    assert_eq!(status.code(), Some(177));
    let slot = primary
        .primary_replica_snapshots()
        .into_iter()
        .find(|slot| slot.last_durable_lsn == lsn)
        .expect("primary durably received the ACK");
    let mut plan = primary.primary_replica_file_plan().expect("file plan");
    plan.root = reddb_server::replication::primary::PrimaryReplication::primary_replica_root_for(
        &replica_path,
    );
    let segment = plan
        .relay_dir(&slot.id)
        .join(format!("relay-{lsn:020}-{lsn:020}.redwal"));
    assert!(!segment.exists(), "ACK preceded relay file creation");

    RedDBRuntime::with_options(options.clone())
        .expect("open store for checkpoint with its WAL-backed relay")
        .flush()
        .expect("checkpoint while relay file is absent");
    assert!(!segment.exists());
    let replica = RedDBRuntime::with_options(
        options
            .clone()
            .with_replication(ReplicationConfig::replica(primary_address.to_string()).with_term(7))
            .with_replica_loop_enabled(false),
    )
    .expect("restart replica and reconstruct relay file");
    assert!(segment.is_file());
    let listener = listen();
    let address = listener.local_addr().expect("replica address");
    let server = RedDBGrpcServer::new(replica.clone());
    let (close, closed) = tokio::sync::oneshot::channel();
    let server = tokio::task::spawn_blocking(move || {
        // Dropping this executor also closes accepted gRPC connections.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("start recovered replica server executor");
        runtime.block_on(async {
            tokio::select! {
                result = server.serve_on(listener) => result.expect("serve recovered replica"),
                _ = closed => {}
            }
        });
    });
    let client = Reddb::connect(&format!("grpc://{address}"))
        .await
        .expect("connect SDK to recovered replica");
    let result = client
        .query_with_options(
            DELAYED_READ,
            QueryOptions::causal(acknowledged, CausalReadOptions::with_deadline(DEADLINE)),
        )
        .await
        .expect("read acknowledged row after restart");
    assert_eq!(result.rows.len(), 1);
    drop(client);
    close.send(()).expect("close recovered replica server");
    server.await.expect("join recovered replica server");
    replica
        .record_failover_timeline_promotion(&slot.id, lsn)
        .expect("promote recovered replica");
    replica.flush().expect("persist promotion");
    drop(replica);

    let promoted = RedDBRuntime::with_options(
        options.with_replication(ReplicationConfig::primary().with_term(8)),
    )
    .expect("open promoted primary");
    let current = insert(&promoted, 3);
    let address = serve_grpc(promoted, listen());
    let client = Reddb::connect(&format!("grpc://{address}"))
        .await
        .expect("connect SDK after failover");
    let error = client
        .query_with_options(
            DELAYED_READ,
            QueryOptions::causal(acknowledged, CausalReadOptions::with_deadline(DEADLINE)),
        )
        .await
        .expect_err("promoted primary fences the old term");
    assert!(error.to_string().contains("term mismatch"), "{error}");
    let result = client
        .query_with_options(
            "SELECT label FROM causal_items WHERE id >= 2",
            QueryOptions::causal(current, CausalReadOptions::with_deadline(DEADLINE)),
        )
        .await
        .expect("current term sees retained and new rows");
    assert_eq!(result.rows.len(), 2);
}

struct ReplicaFixture {
    _directory: tempfile::TempDir,
    primary: RedDBRuntime,
    replica: RedDBRuntime,
    primary_address: SocketAddr,
    replica_address: SocketAddr,
    redwire_port: u16,
    replay: watch::Sender<bool>,
    seed_bookmark: CausalBookmark,
}

impl ReplicaFixture {
    async fn start(max_batch_size: usize) -> Self {
        let directory = tempfile::tempdir().expect("replication fixture directory");
        let primary_listener = listen();
        let (proxy, replay) = gate_wal(primary_listener.local_addr().expect("bound primary")).await;
        let primary_path = directory.path().join("primary.rdb");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, replica, seed_bookmark) = tokio::task::spawn_blocking(move || {
            let primary = RedDBRuntime::with_options(
                RedDBOptions::persistent(primary_path)
                    .with_replication(ReplicationConfig::primary().with_term(7)),
            )
            .expect("primary runtime");
            primary
                .execute_query("CREATE TABLE causal_items (id INT PRIMARY KEY, label TEXT)")
                .expect("create initial schema");
            let seed_bookmark = insert(&primary, 1);
            // Only a single server can open a file that it keeps on disk by itself.
            let options = RedDBOptions::persistent(replica_path).with_bounded_disk_residency(false);
            // Boot a local store so the replica can start from WAL with no
            // initial basebackup request to the gated listener.
            RedDBRuntime::with_options(options.clone())
                .expect("empty store")
                .flush()
                .expect("persist empty store");
            let mut config = ReplicationConfig::replica(proxy.to_string()).with_term(7);
            config.poll_interval_ms = 10;
            config.max_batch_size = max_batch_size;
            let replica = RedDBRuntime::with_options(options.with_replication(config))
                .expect("replica runtime");
            (primary, replica, seed_bookmark)
        })
        .await
        .expect("boot replication fixture");

        let primary_address = serve_grpc(primary.clone(), primary_listener);
        let replica_address = serve_grpc(replica.clone(), listen());
        let redwire_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind native RedWire listener");
        let redwire_port = redwire_listener
            .local_addr()
            .expect("bound RedWire listener")
            .port();
        let redwire_runtime = std::sync::Arc::new(replica.clone());
        tokio::spawn(async move {
            reddb_server::wire::start_redwire_listener_on(redwire_listener, redwire_runtime)
                .await
                .expect("serve native RedWire");
        });

        let mut raw = RedDBClient::connect(&replica_address.to_string(), None)
            .await
            .expect("connect to replica");
        raw.query_causal_reply(READ, Vec::new(), seed_bookmark, DEADLINE)
            .await
            .expect("initial WAL replay");
        Self {
            _directory: directory,
            primary,
            replica,
            primary_address,
            replica_address,
            redwire_port,
            replay,
            seed_bookmark,
        }
    }

    async fn commit(&self, id: u64) -> CausalBookmark {
        let primary = self.primary.clone();
        tokio::task::spawn_blocking(move || insert(&primary, id))
            .await
            .expect("commit task")
    }

    async fn redwire(&self) -> RedWireClient {
        RedWireClient::connect(ConnectOptions::new("127.0.0.1", self.redwire_port))
            .await
            .expect("connect RedWire SDK to the same replica")
    }

    async fn sdk(&self) -> GrpcClient {
        let primary_url = format!("http://{}", self.primary_address);
        let replica_url = format!("http://{}", self.replica_address);
        let client =
            GrpcClient::connect_cluster(primary_url.clone(), vec![replica_url.clone()], false)
                .await
                .expect("connect gRPC SDK to cluster");
        client.update_membership(
            reddb_client::topology::ClusterMembership::from_uri_addresses(
                primary_url,
                vec![replica_url],
            ),
        );
        client
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_causal_cte_waits_for_wal_while_redwire_reads_the_current_replica() {
    let cluster = ReplicaFixture::start(1).await;
    let client = cluster.sdk().await;
    let mut redwire = cluster.redwire().await;
    cluster.replay.send(false).expect("pause WAL replay");
    cluster.commit(2).await;
    let bookmark = cluster.commit(3).await;
    let read =
        "WITH picked AS (SELECT label FROM causal_items WHERE id > 1) SELECT label FROM picked";

    let mut query = tokio::spawn(async move {
        client
            .query_causal(read, bookmark, CausalReadOptions::with_deadline(DEADLINE))
            .await
    });
    let ordinary = redwire.query(read).await.expect("ordinary RedWire query");
    assert!(
        ordinary.rows.is_empty(),
        "the replica has not received this commit"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut query)
            .await
            .is_err(),
        "SDK causal query must wait on the selected replica"
    );

    cluster.replay.send(true).expect("release WAL");
    let causal = query.await.expect("join SDK query").expect("causal CTE");
    assert_eq!(causal.rows.len(), 2);
    let ordinary = redwire
        .query(read)
        .await
        .expect("RedWire query after replay");
    assert_eq!(ordinary.rows, causal.rows);
    redwire.close().await.expect("close RedWire session");
}

fn promote(directory: &Path) -> (RedDBRuntime, CausalBookmark, CausalBookmark) {
    let options = |name: &str| {
        RedDBOptions::persistent(directory.join(name))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("native replication profile")
    };
    let original = RedDBRuntime::with_options(
        options("old.rdb").with_replication(ReplicationConfig::primary().with_term(7)),
    )
    .expect("original primary");
    original
        .execute_query("CREATE TABLE causal_items (id INT PRIMARY KEY, label TEXT)")
        .expect("create table");
    insert(&original, 1);
    let manifest = original
        .create_primary_replica_basebackup(64 * 1024)
        .expect("create failover checkpoint")
        .expect("native manifest");
    let plan = original
        .primary_replica_file_plan()
        .expect("native file plan");
    let fork = original
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            directory.join("promoted.rdb"),
        )
        .expect("restore the common checkpoint");
    let divergent = insert(&original, 2);
    let candidate =
        RedDBRuntime::with_options(options("promoted.rdb")).expect("promotion candidate");
    candidate
        .record_failover_timeline_promotion("candidate", fork)
        .expect("record new timeline");
    candidate.flush().expect("persist promotion");
    drop(candidate);
    let promoted = RedDBRuntime::with_options(
        options("promoted.rdb").with_replication(ReplicationConfig::primary().with_term(8)),
    )
    .expect("open promoted primary");
    let current = insert(&promoted, 3);
    assert!(current.commit_lsn() >= divergent.commit_lsn());
    (promoted, divergent, current)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_reports_divergent_bookmark_after_real_promotion() {
    let directory = tempfile::tempdir().expect("promotion fixture directory");
    let path = directory.path().to_path_buf();
    let (promoted, divergent, current) = tokio::task::spawn_blocking(move || promote(&path))
        .await
        .expect("promote node");
    let address = serve_grpc(promoted, listen());
    let db = Reddb::connect(&format!("grpc://{address}"))
        .await
        .expect("connect SDK after failover");
    let error = db
        .query_with_options(
            DELAYED_READ,
            QueryOptions::causal(divergent, CausalReadOptions::with_deadline(DEADLINE)),
        )
        .await
        .expect_err("new term must reject the old branch bookmark");
    assert_eq!(error.code, ErrorCode::QueryError);
    assert!(error.to_string().contains("term mismatch"), "{error}");
    let result = db
        .query_with_options(
            "SELECT label FROM causal_items WHERE id = 3",
            QueryOptions::causal(current, CausalReadOptions::with_deadline(DEADLINE)),
        )
        .await
        .expect("accept current term");
    assert_eq!(result.rows.len(), 1);
    let mut raw = RedDBClient::connect(&address.to_string(), None)
        .await
        .expect("connect to promoted node");
    let status = raw
        .query_causal_reply(
            "SELECT label FROM causal_items AS\nOF SNAPSHOT 1",
            Vec::new(),
            current,
            DEADLINE,
        )
        .await
        .expect_err("causal RPC cannot execute against a historical snapshot");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(status.message().contains("fresh snapshot"));
}

fn report(label: &str, mut micros: Vec<u64>) {
    micros.sort_unstable();
    let at = |pct: usize| micros[(micros.len() * pct).div_ceil(100) - 1];
    println!(
        "{label} n={} p50_us={} p95_us={}",
        micros.len(),
        at(50),
        at(95)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release timing probe for gRPC causal wait and RedWire queries"]
async fn causal_and_redwire_release_latency() {
    let cluster = ReplicaFixture::start(16).await;
    let mut grpc = RedDBClient::connect(&cluster.replica_address.to_string(), None)
        .await
        .expect("gRPC probe");
    let mut redwire = cluster.redwire().await;
    let mut plain = Vec::new();
    let mut native = Vec::new();
    let mut causal = Vec::new();
    let mut waited = Vec::new();
    let mut execution = Vec::new();
    for sample in 0..1100 {
        let started = Instant::now();
        let row = grpc.query_reply(READ).await.expect("ordinary gRPC query");
        let grpc_us = started.elapsed().as_micros() as u64;
        assert_eq!(row.record_count, 1);
        let started = Instant::now();
        let row = redwire.query(READ).await.expect("ordinary RedWire query");
        let redwire_us = started.elapsed().as_micros() as u64;
        assert_eq!(row.rows.len(), 1);
        let started = Instant::now();
        let reply = grpc
            .query_causal_reply(READ, Vec::new(), cluster.seed_bookmark, DEADLINE)
            .await
            .expect("caught-up causal query");
        let causal_us = started.elapsed().as_micros() as u64;
        assert_eq!(reply.query.expect("query result").record_count, 1);
        if sample >= 100 {
            plain.push(grpc_us);
            native.push(redwire_us);
            causal.push(causal_us);
            waited.push(reply.bookmark_wait_us);
            execution.push(reply.execution_us);
        }
    }
    report("ready_grpc_round_trip", plain);
    report("ready_redwire_round_trip", native);
    report("ready_causal_round_trip", causal);
    report("ready_bookmark_wait", waited);
    report("ready_causal_server_execution", execution);

    let mut waited = Vec::new();
    let mut execution = Vec::new();
    let mut causal = Vec::new();
    for id in 2..22 {
        cluster.replay.send(false).expect("pause replica replay");
        let token = cluster.commit(id).await;
        let sql = format!("SELECT label FROM causal_items WHERE id = {id}");
        let release = cluster.replay.clone();
        let resume = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            release.send(true).expect("release replica replay");
        });
        let started = Instant::now();
        let reply = grpc
            .query_causal_reply(&sql, Vec::new(), token, Duration::from_secs(30))
            .await;
        let elapsed = started.elapsed();
        resume.await.expect("replay resumed");
        let reply = reply.unwrap_or_else(|error| {
            let store = cluster.replica.db().store();
            panic!(
                "causal query with delayed replay: {error}; replica state {:?}: {:?}",
                store.get_config("replication.state"),
                store.get_config("replication.last_error")
            )
        });
        causal.push(elapsed.as_micros() as u64);
        assert_eq!(reply.query.expect("query result").record_count, 1);
        waited.push(reply.bookmark_wait_us);
        execution.push(reply.execution_us);
    }
    report("delayed_causal_round_trip", causal);
    report("delayed_bookmark_wait", waited);
    report("delayed_causal_server_execution", execution);
    redwire.close().await.expect("close RedWire probe");
}
