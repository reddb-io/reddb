//! End-to-end live TCP gRPC tests & timing measurements for Milestone B.2.

use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_grpc_proto::red_db_client::RedDbClient;
use reddb_grpc_proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb_grpc_proto::supervisor::{
    SupervisorControlPlaneProposal, SupervisorSignalFrame, SupervisorStatusRequest,
    SupervisorSwitchoverRequest,
};
use reddb_grpc_proto::Empty;
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::{authorize_with_owner_proof, AuthBootstrapInput, BootstrapDisposition};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer, WitnessGrpcServer};
use reddb_server::replication::signal_plane::{
    LivenessObservation, LivenessStatus, SignalPlaneMessage,
};
use reddb_server::replication::supervisor::{
    encode_signal_message, SupervisorConfig, SupervisorNode, SupervisorPeer,
};
use reddb_server::replication::{
    FailoverProfile, QuorumConfig, ReplicationConfig, ReplicationRole, RuntimeProfile,
};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::storage::DeployProfile;
use reddb_types::Value;
use tonic::Request;

fn bind_free_tcp() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral tcp port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, format!("http://127.0.0.1:{port}"))
}

fn fast_supervisor_config(
    node_id: &str,
    advertise_addr: &str,
    peers: Vec<SupervisorPeer>,
) -> SupervisorConfig {
    SupervisorConfig::from_failover_profile(
        node_id,
        advertise_addr,
        peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_timings(40, 240, 60, 1600, 1200)
}

fn auth_req<T>(secret: Option<&str>, msg: T) -> Request<T> {
    let mut req = Request::new(msg);
    if let Some(tok) = secret {
        req.metadata_mut()
            .insert("authorization", format!("Bearer {tok}").parse().unwrap());
    }
    req
}

struct LiveDataNode {
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    server_task: tokio::task::JoinHandle<()>,
}

impl LiveDataNode {
    fn kill(self) {
        self.supervisor.stop();
        self.server_task.abort();
        drop(self.runtime);
    }
}

struct LiveWitnessNode {
    supervisor: Arc<SupervisorNode>,
    server_task: tokio::task::JoinHandle<()>,
    addr: String,
}

impl LiveWitnessNode {
    fn stop(self) {
        self.supervisor.stop();
        self.server_task.abort();
    }
}

async fn spawn_witness(
    state_dir: &Path,
    cfg: SupervisorConfig,
    listener: TcpListener,
) -> LiveWitnessNode {
    let addr = cfg.advertise_addr.clone();
    let supervisor = SupervisorNode::new_witness(state_dir, cfg).expect("witness supervisor");
    assert_eq!(supervisor.profile(), RuntimeProfile::Witness);
    assert!(!supervisor.boots_data_plane());
    let server = WitnessGrpcServer::new(
        Arc::clone(&supervisor),
        GrpcServerOptions {
            bind_addr: listener.local_addr().unwrap().to_string(),
            tls: None,
        },
    );
    let server_task = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    wait_for_supervisor_ready(&addr, supervisor.config().shared_secret.as_deref()).await;
    LiveWitnessNode {
        supervisor,
        server_task,
        addr,
    }
}

async fn spawn_data_node(
    options: RedDBOptions,
    sup_cfg: SupervisorConfig,
    listener: TcpListener,
) -> LiveDataNode {
    let addr = sup_cfg.advertise_addr.clone();
    let bind_str = listener.local_addr().unwrap().to_string();
    let runtime = tokio::task::spawn_blocking(move || RedDBRuntime::with_options(options))
        .await
        .expect("join runtime open")
        .expect("open data runtime");
    let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: bind_str,
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    )
    .with_supervisor(Arc::clone(&supervisor));
    let server_task = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    wait_for_supervisor_ready(&addr, supervisor.config().shared_secret.as_deref()).await;
    LiveDataNode {
        runtime,
        supervisor,
        server_task,
    }
}

async fn wait_for_supervisor_ready(addr: &str, secret: Option<&str>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(mut client) = RedDbSupervisorClient::connect(addr.to_string()).await {
            if client
                .supervisor_status(auth_req(secret, SupervisorStatusRequest {}))
                .await
                .is_ok()
            {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    panic!("supervisor at {addr} did not become ready within timeout");
}

async fn wait_for_row_count(runtime: &RedDBRuntime, table: &str, expected: i64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let query = format!("SELECT COUNT(*) AS cnt FROM {table}");
    while Instant::now() < deadline {
        if let Ok(res) = runtime.execute_query(&query) {
            if matches!(res.result.records.first().and_then(|r| r.get("cnt")), Some(Value::Integer(n)) if *n >= expected)
            {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let store = runtime.db().store();
    panic!(
        "table `{table}` did not reach {expected} rows within {timeout:?} \
         (role={:?}, term={}, state={:?}, err={:?}, applied_lsn={}, last={:?})",
        runtime.replication_role(),
        runtime.current_replication_term(),
        store.get_config("replication.state"),
        store.get_config("replication.last_error"),
        runtime.current_durable_logical_lsn(),
        runtime.execute_query(&query),
    );
}

async fn wait_until(
    timeout: Duration,
    poll_ms: u64,
    msg: impl Fn() -> String,
    mut pred: impl FnMut() -> bool,
) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(Instant::now() < deadline, "{}", msg());
        tokio::time::sleep(Duration::from_millis(poll_ms)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_data_plus_witness_auto_failover_zero_ack_n_loss_and_benchmark() {
    let dir = tempfile::tempdir().unwrap();
    let witness_dir = dir.path().join("witness_state");
    let ((p_tcp, p_addr), (r_tcp, r_addr), (w_tcp, w_addr)) =
        (bind_free_tcp(), bind_free_tcp(), bind_free_tcp());
    let peers = vec![
        SupervisorPeer::data("node-primary", &p_addr),
        SupervisorPeer::data("node-replica", &r_addr),
        SupervisorPeer::witness("node-witness", &w_addr),
    ];
    let witness = spawn_witness(
        &witness_dir,
        fast_supervisor_config("node-witness", &w_addr, peers.clone()),
        w_tcp,
    )
    .await;
    let primary = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary().with_quorum(QuorumConfig::sync(1))),
        fast_supervisor_config("node-primary", &p_addr, peers.clone()),
        p_tcp,
    )
    .await;
    let replica = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("replica.rdb"))
            .with_replication(ReplicationConfig::replica(&p_addr)),
        fast_supervisor_config("node-replica", &r_addr, peers.clone()),
        r_tcp,
    )
    .await;

    primary
        .runtime
        .execute_query("CREATE TABLE ha_orders (id INT, payload TEXT)")
        .unwrap();
    let pre_failover_rows = 50i64;
    for i in 1..=pre_failover_rows {
        primary
            .runtime
            .execute_query(&format!(
                "INSERT INTO ha_orders (id, payload) VALUES ({i}, 'committed-{i}')"
            ))
            .unwrap();
    }
    wait_for_row_count(
        &replica.runtime,
        "ha_orders",
        pre_failover_rows,
        Duration::from_secs(5),
    )
    .await;

    let wm_deadline = Instant::now() + Duration::from_secs(3);
    while witness.supervisor.current_watermark() == 0 && Instant::now() < wm_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let witness_wm_before = witness.supervisor.current_watermark();
    assert!(witness_wm_before > 0);

    let t_kill = Instant::now();
    primary.kill();
    wait_until(
        Duration::from_secs(5),
        10,
        || {
            format!(
                "replica did not promote (status={:?})",
                replica.supervisor.handle_status()
            )
        },
        || matches!(replica.runtime.replication_role(), ReplicationRole::Primary),
    )
    .await;
    let election_ms = t_kill.elapsed().as_millis();
    replica
        .runtime
        .execute_query("INSERT INTO ha_orders (id, payload) VALUES (51, 'post-failover-1')")
        .expect("promoted primary must accept writes");
    let first_write_ms = t_kill.elapsed().as_millis();
    println!(
        "[BENCHMARK][2-Data+1-Witness] automatic_failover_election_ms={election_ms} first_post_failover_write_ms={first_write_ms} new_term={} witness_watermark_before={witness_wm_before}",
        replica.runtime.current_replication_term()
    );

    assert!(replica.runtime.current_replication_term() >= 2);
    let count_res = replica
        .runtime
        .execute_query("SELECT COUNT(*) AS cnt FROM ha_orders")
        .unwrap();
    assert_eq!(
        count_res.result.records[0].get("cnt"),
        Some(&Value::Integer(pre_failover_rows + 1))
    );

    let proof = replica
        .supervisor
        .system_range_owner_proof()
        .expect("ADR 0058 owner proof");
    assert!(proof.is_authoritative());
    assert_eq!(
        authorize_with_owner_proof(
            DeployProfile::Cluster,
            false,
            AuthBootstrapInput::Env,
            false,
            Some(&proof)
        )
        .unwrap(),
        BootstrapDisposition::ProceedLocal
    );

    let mut data_client = RedDbClient::connect(witness.addr.clone()).await.unwrap();
    let data_err = data_client
        .health(Request::new(Empty {}))
        .await
        .unwrap_err();
    assert_eq!(data_err.code(), tonic::Code::Unimplemented);
    let has_rdb = std::fs::read_dir(&witness_dir)
        .unwrap()
        .filter_map(Result::ok)
        .any(|e| e.path().extension().and_then(|ext| ext.to_str()) == Some("rdb"));
    assert!(!has_rdb, "witness must never create a .rdb file");

    replica.kill();
    witness.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_data_nodes_failover_repoints_surviving_replica_and_fences_revived_ex_primary() {
    let dir = tempfile::tempdir().unwrap();
    let n1_path = dir.path().join("node1.rdb");
    let ((n1_tcp, n1_addr), (n2_tcp, n2_addr), (n3_tcp, n3_addr)) =
        (bind_free_tcp(), bind_free_tcp(), bind_free_tcp());
    let peers = vec![
        SupervisorPeer::data("node-1", &n1_addr),
        SupervisorPeer::data("node-2", &n2_addr),
        SupervisorPeer::data("node-3", &n3_addr),
    ];
    let n1 = spawn_data_node(
        RedDBOptions::persistent(&n1_path).with_replication(ReplicationConfig::primary()),
        fast_supervisor_config("node-1", &n1_addr, peers.clone()),
        n1_tcp,
    )
    .await;
    let n2 = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("node2.rdb"))
            .with_replication(ReplicationConfig::replica(&n1_addr)),
        fast_supervisor_config("node-2", &n2_addr, peers.clone()),
        n2_tcp,
    )
    .await;
    let n3 = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("node3.rdb"))
            .with_replication(ReplicationConfig::replica(&n1_addr)),
        fast_supervisor_config("node-3", &n3_addr, peers.clone()),
        n3_tcp,
    )
    .await;

    n1.runtime
        .execute_query("CREATE TABLE cluster_items (id INT, note TEXT)")
        .unwrap();
    for i in 1..=10 {
        n1.runtime
            .execute_query(&format!(
                "INSERT INTO cluster_items (id, note) VALUES ({i}, 'before-{i}')"
            ))
            .unwrap();
    }
    wait_for_row_count(&n2.runtime, "cluster_items", 10, Duration::from_secs(5)).await;
    wait_for_row_count(&n3.runtime, "cluster_items", 10, Duration::from_secs(5)).await;

    let t_kill = Instant::now();
    n1.kill();
    let deadline = Instant::now() + Duration::from_secs(6);
    let winner_is_n2 = loop {
        if matches!(n2.runtime.replication_role(), ReplicationRole::Primary) {
            break true;
        }
        if matches!(n3.runtime.replication_role(), ReplicationRole::Primary) {
            break false;
        }
        assert!(
            Instant::now() < deadline,
            "neither surviving replica promoted"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };
    let failover_ms = t_kill.elapsed().as_millis();
    let (new_primary, surviving_replica) = if winner_is_n2 { (&n2, &n3) } else { (&n3, &n2) };
    let new_term = new_primary.runtime.current_replication_term();
    assert!(new_term >= 2);
    println!(
        "[BENCHMARK][3-Data] automatic_failover_ms={failover_ms} winner={} new_term={new_term}",
        new_primary.supervisor.node_id()
    );
    for i in 11..=20 {
        new_primary
            .runtime
            .execute_query(&format!(
                "INSERT INTO cluster_items (id, note) VALUES ({i}, 'after-{i}')"
            ))
            .unwrap();
    }
    wait_for_row_count(
        &surviving_replica.runtime,
        "cluster_items",
        20,
        Duration::from_secs(6),
    )
    .await;

    let (revived_tcp, revived_addr) = bind_free_tcp();
    let revived_peers = vec![
        SupervisorPeer::data("node-1", &revived_addr),
        SupervisorPeer::data("node-2", &n2_addr),
        SupervisorPeer::data("node-3", &n3_addr),
    ];
    let revived_n1 = spawn_data_node(
        RedDBOptions::persistent(&n1_path).with_replication(ReplicationConfig::primary()),
        fast_supervisor_config("node-1", &revived_addr, revived_peers),
        revived_tcp,
    )
    .await;
    wait_until(
        Duration::from_secs(5),
        20,
        || {
            format!(
                "revived ex-primary failed to demote (status={:?})",
                revived_n1.supervisor.handle_status()
            )
        },
        || revived_n1.runtime.is_replica(),
    )
    .await;
    assert!(revived_n1.runtime.current_replication_term() >= new_term);
    assert!(revived_n1
        .runtime
        .execute_query("INSERT INTO cluster_items (id, note) VALUES (999, 'split-brain')")
        .is_err());
    wait_for_row_count(
        &revived_n1.runtime,
        "cluster_items",
        20,
        Duration::from_secs(6),
    )
    .await;

    revived_n1.kill();
    n2.kill();
    n3.kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_primary_self_fences_writes_after_lease_safety_margin() {
    let dir = tempfile::tempdir().unwrap();
    let (primary_tcp, primary_addr) = bind_free_tcp();
    let peers = vec![
        SupervisorPeer::data("node-primary", &primary_addr),
        SupervisorPeer::data("dead-peer-1", "http://127.0.0.1:1"),
        SupervisorPeer::witness("dead-witness", "http://127.0.0.1:2"),
    ];
    let cfg = SupervisorConfig::from_failover_profile(
        "node-primary",
        &primary_addr,
        peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_timings(30, 150, 50, 400, 220);
    let primary = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("isolated_primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
        cfg,
        primary_tcp,
    )
    .await;
    primary
        .runtime
        .execute_query("CREATE TABLE fence_test (id INT)")
        .unwrap();

    wait_until(
        Duration::from_secs(3),
        25,
        || "partitioned primary failed to self-fence writes".to_string(),
        || {
            primary
                .runtime
                .execute_query("INSERT INTO fence_test (id) VALUES (1)")
                .is_err()
        },
    )
    .await;
    assert!(!primary.supervisor.handle_status().lease_valid);
    primary.kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinated_switchover_control_plane_log_signals_and_shared_secret_auth() {
    let dir = tempfile::tempdir().unwrap();
    let ((p_tcp, p_addr), (r_tcp, r_addr), (w_tcp, w_addr)) =
        (bind_free_tcp(), bind_free_tcp(), bind_free_tcp());
    let secret = "cluster-supervisor-secret-test-token";
    let peers = vec![
        SupervisorPeer::data("node-a", &p_addr),
        SupervisorPeer::data("node-b", &r_addr),
        SupervisorPeer::witness("node-w", &w_addr),
    ];
    let witness = spawn_witness(
        &dir.path().join("w"),
        fast_supervisor_config("node-w", &w_addr, peers.clone()).with_shared_secret(secret),
        w_tcp,
    )
    .await;
    let node_a = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("p.rdb"))
            .with_replication(ReplicationConfig::primary()),
        fast_supervisor_config("node-a", &p_addr, peers.clone()).with_shared_secret(secret),
        p_tcp,
    )
    .await;
    let node_b = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("r.rdb"))
            .with_replication(ReplicationConfig::replica(&p_addr)),
        fast_supervisor_config("node-b", &r_addr, peers.clone()).with_shared_secret(secret),
        r_tcp,
    )
    .await;

    let mut unauth = RedDbSupervisorClient::connect(w_addr.clone())
        .await
        .unwrap();
    assert_eq!(
        unauth
            .supervisor_status(Request::new(SupervisorStatusRequest {}))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );

    let mut leader_client = RedDbSupervisorClient::connect(p_addr.clone())
        .await
        .unwrap();
    let cp_reply = leader_client
        .propose_control_plane_entry(auth_req(
            Some(secret),
            SupervisorControlPlaneProposal {
                kind: 2,
                payload: b"range=0;owner=node-a;epoch=2".to_vec(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(cp_reply.committed && cp_reply.index >= 1);
    assert!(witness.supervisor.control_plane_commit_index() >= cp_reply.index);

    let mut follower_client = RedDbSupervisorClient::connect(r_addr.clone())
        .await
        .unwrap();
    let refusal = follower_client
        .propose_control_plane_entry(auth_req(
            Some(secret),
            SupervisorControlPlaneProposal {
                kind: 1,
                payload: b"admit=node-x".to_vec(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!refusal.committed && refusal.leader_id == "node-a");

    let sig_reply = follower_client
        .exchange_signals(auth_req(
            Some(secret),
            SupervisorSignalFrame {
                from_member: "node-a".into(),
                to_member: "node-b".into(),
                messages: vec![encode_signal_message(
                    &SignalPlaneMessage::LivenessObservation(LivenessObservation {
                        observer: "node-a".into(),
                        observed: "node-w".into(),
                        incarnation: 3,
                        status: LivenessStatus::Alive,
                    }),
                )],
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(sig_reply.accepted && sig_reply.received_count == 1);
    assert_eq!(node_b.supervisor.drain_received_signals().len(), 1);

    node_a
        .runtime
        .execute_query("CREATE TABLE sw_items (id INT)")
        .unwrap();
    for i in 1..=5 {
        node_a
            .runtime
            .execute_query(&format!("INSERT INTO sw_items (id) VALUES ({i})"))
            .unwrap();
    }
    wait_for_row_count(&node_b.runtime, "sw_items", 5, Duration::from_secs(5)).await;

    let sw = leader_client
        .coordinated_switchover(auth_req(
            Some(secret),
            SupervisorSwitchoverRequest {
                target_node_id: "node-b".into(),
                target_addr: r_addr.clone(),
                timeout_ms: 5_000,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(sw.ok && sw.new_leader_id == "node-b" && sw.new_term >= 2);
    assert!(node_a.runtime.is_replica());
    assert!(matches!(
        node_b.runtime.replication_role(),
        ReplicationRole::Primary
    ));

    node_b
        .runtime
        .execute_query("INSERT INTO sw_items (id) VALUES (6)")
        .unwrap();
    wait_for_row_count(&node_a.runtime, "sw_items", 6, Duration::from_secs(5)).await;

    node_a.kill();
    node_b.kill();
    witness.stop();
}
