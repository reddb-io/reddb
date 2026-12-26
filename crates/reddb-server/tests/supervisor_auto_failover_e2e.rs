//! End-to-end live TCP gRPC tests & timing measurements for Milestone B.2:
//! - Automatic failover (`2 Data + 1 Witness`, zero `RedDBRuntime` on Witness,
//!   zero committed write loss under `ack_n=1`, exact failover ms measured)
//! - 3-Data-Node failover with automatic surviving-replica re-pointing &
//!   revived ex-primary split-brain fencing + auto-demotion + convergence
//! - Partitioned primary lease self-fencing (`WriteGate` fail-closed)
//! - Planned `CoordinatedSwitchover`, quorum-replicated `ProposeControlPlaneEntry`,
//!   ADR 0073 `ExchangeSignals`, ADR 0058 `SystemRangeOwnerProof`, and Witness
//!   auth & zero-data-plane structural guarantees.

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
use reddb_server::api::{RedDBError, RedDBOptions};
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
use reddb_server::storage::{DeployProfile, RedDB, UnifiedStore};
use reddb_types::Value;
use tonic::Request;

#[path = "support/handoff.rs"]
mod handoff;

fn bind_free_tcp() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral tcp port");
    let addr = listener.local_addr().expect("local addr");
    (listener, format!("http://127.0.0.1:{}", addr.port()))
}

fn supervisor_config(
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
}

// Use the shipped profile so disk setup does not consume a synthetic sub-second lease.
const FAILOVER_DEADLINE: Duration =
    Duration::from_millis(2 * FailoverProfile::AGGRESSIVE.lease_window_ms);

struct LiveDataNode {
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    server_task: tokio::task::JoinHandle<()>,
}

impl LiveDataNode {
    async fn wait_for_quorum(&self) {
        let deadline = Instant::now() + FAILOVER_DEADLINE;
        // All three-node fixtures have three voters, including the primary.
        while self.supervisor.broadcast_heartbeat_once().await < 2 {
            assert!(Instant::now() < deadline, "no quorum at startup");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(self.supervisor.handle_status().lease_valid);
    }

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
    let auth_store = Arc::new(AuthStore::new(AuthConfig::default()));
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: bind_str,
            tls: None,
        },
        auth_store,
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
            let mut req = Request::new(SupervisorStatusRequest {});
            if let Some(tok) = secret {
                req.metadata_mut()
                    .insert("authorization", format!("Bearer {tok}").parse().unwrap());
            }
            if client.supervisor_status(req).await.is_ok() {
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
            if let Some(Value::Integer(n)) = res.result.records.first().and_then(|r| r.get("cnt")) {
                if *n >= expected {
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let last = runtime.execute_query(&query);
    let store = runtime.db().store();
    panic!(
        "table `{table}` did not reach {expected} rows within {timeout:?} \
         (role={:?}, term={}, state={:?}, err={:?}, applied_lsn={}, last={last:?})",
        runtime.replication_role(),
        runtime.current_replication_term(),
        store.get_config("replication.state"),
        store.get_config("replication.last_error"),
        runtime.current_durable_logical_lsn(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_data_plus_witness_auto_failover_zero_ack_n_loss_and_benchmark() {
    let dir = tempfile::tempdir().expect("cluster tempdir");
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");
    let witness_dir = dir.path().join("witness_state");

    let (primary_tcp, primary_addr) = bind_free_tcp();
    let (replica_tcp, replica_addr) = bind_free_tcp();
    let (witness_tcp, witness_addr) = bind_free_tcp();

    let peers = vec![
        SupervisorPeer::data("node-primary", &primary_addr),
        SupervisorPeer::data("node-replica", &replica_addr),
        SupervisorPeer::witness("node-witness", &witness_addr),
    ];

    // 1. Boot Witness (ZERO RedDBRuntime, ZERO .rdb file)
    let witness = spawn_witness(
        &witness_dir,
        supervisor_config("node-witness", &witness_addr, peers.clone()),
        witness_tcp,
    )
    .await;

    // 2. Boot Primary with sync ack_n=1 quorum
    let primary = spawn_data_node(
        RedDBOptions::persistent(&primary_path)
            .with_replication(ReplicationConfig::primary().with_quorum(QuorumConfig::sync(1))),
        supervisor_config("node-primary", &primary_addr, peers.clone()),
        primary_tcp,
    )
    .await;

    // 3. Boot Replica pointing at Primary
    let replica = spawn_data_node(
        RedDBOptions::persistent(&replica_path)
            .with_replication(ReplicationConfig::replica(&primary_addr)),
        supervisor_config("node-replica", &replica_addr, peers.clone()),
        replica_tcp,
    )
    .await;

    primary.wait_for_quorum().await;

    // 4. Write schema + 50 committed rows (ack_n=1 sync quorum!)
    primary
        .runtime
        .execute_query("CREATE TABLE ha_orders (id INT, payload TEXT)")
        .expect("create table");

    let pre_failover_rows = 50i64;
    for i in 1..=pre_failover_rows {
        primary
            .runtime
            .execute_query(&format!(
                "INSERT INTO ha_orders (id, payload) VALUES ({i}, 'committed-{i}')"
            ))
            .expect("sync committed insert");
    }
    wait_for_row_count(
        &replica.runtime,
        "ha_orders",
        pre_failover_rows,
        Duration::from_secs(5),
    )
    .await;

    // Wait briefly so at least one primary heartbeat propagates the committed
    // watermark to the Witness durably.
    let wm_deadline = Instant::now() + Duration::from_secs(3);
    while witness.supervisor.current_watermark() == 0 && Instant::now() < wm_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let witness_wm_before = witness.supervisor.current_watermark();
    assert!(
        witness_wm_before > 0,
        "witness must receive and persist monotonic commit watermark"
    );

    // 5. HARD KILL PRIMARY (simulating SIGKILL / power loss) and measure exact
    //    automatic failover latency until Replica wins election and accepts
    //    its first post-failover write!
    let t_kill = Instant::now();
    primary.kill();

    let elect_deadline = Instant::now() + FAILOVER_DEADLINE;
    while !matches!(replica.runtime.replication_role(), ReplicationRole::Primary) {
        assert!(
            Instant::now() < elect_deadline,
            "replica did not automatically promote to primary with witness quorum (status={:?})",
            replica.supervisor.handle_status()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let election_ms = t_kill.elapsed().as_millis();

    // Execute first post-failover write immediately on the newly promoted Primary.
    replica
        .runtime
        .execute_query("INSERT INTO ha_orders (id, payload) VALUES (51, 'post-failover-1')")
        .expect("promoted primary must immediately accept writes");
    let first_write_ms = t_kill.elapsed().as_millis();

    println!(
        "[BENCHMARK][2-Data+1-Witness] automatic_failover_election_ms={election_ms} first_post_failover_write_ms={first_write_ms} new_term={} witness_watermark_before={witness_wm_before}",
        replica.runtime.current_replication_term()
    );

    // 6. Verify ZERO committed write loss + higher term + ADR 0058 owner proof + zero .rdb on Witness!
    assert!(
        replica.runtime.current_replication_term() >= 2,
        "elected primary must advance term >= 2"
    );
    let count_res = replica
        .runtime
        .execute_query("SELECT COUNT(*) AS cnt FROM ha_orders")
        .expect("count after failover");
    assert_eq!(
        count_res.result.records[0].get("cnt"),
        Some(&Value::Integer(pre_failover_rows + 1)),
        "ZERO committed rows may be lost during automatic failover"
    );

    // ADR 0058: newly promoted primary holds an authoritative `system.global/0` owner proof!
    let proof = replica
        .supervisor
        .system_range_owner_proof()
        .expect("promoted primary must produce ADR 0058 owner proof");
    assert!(
        proof.is_authoritative(),
        "owner proof must be authoritative"
    );
    assert_eq!(
        authorize_with_owner_proof(
            DeployProfile::Cluster,
            false,
            AuthBootstrapInput::Env,
            false,
            Some(&proof),
        )
        .expect("ADR 0058 must unlock with valid leased proof"),
        BootstrapDisposition::ProceedLocal
    );

    // Witness must never expose RedDb data-plane RPCs and must never create a `.rdb` file!
    let mut data_client = RedDbClient::connect(witness.addr.clone())
        .await
        .expect("connect witness tcp");
    let data_err = data_client
        .health(Request::new(Empty {}))
        .await
        .expect_err("witness must reject data-plane RedDb RPCs");
    assert_eq!(
        data_err.code(),
        tonic::Code::Unimplemented,
        "witness must return UNIMPLEMENTED for data-plane service"
    );
    let has_rdb = std::fs::read_dir(&witness_dir)
        .unwrap()
        .filter_map(Result::ok)
        .any(|e| e.path().extension().and_then(|ext| ext.to_str()) == Some("rdb"));
    assert!(!has_rdb, "witness must never create a .rdb file");

    replica.kill();
    witness.stop();
}

/// The newest change of a primary is in the log of its current timeline, and
/// in no other timeline's log.
async fn assert_logged_in_current_timeline(node: &RedDBRuntime, timeline: u64) {
    let plan = node.primary_replica_file_plan().expect("file plan");
    assert_eq!(plan.timeline, reddb_file::TimelineId(timeline));
    let head = node.primary_logical_head_lsn();
    let logged = |timeline| {
        let plan = reddb_file::PrimaryReplicaFilePlan::new(
            plan.root.clone(),
            reddb_file::TimelineId(timeline),
        );
        reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(head))
            .is_ok_and(|segment| segment.records.iter().any(|record| record.lsn == head))
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while !logged(timeline) {
        assert!(Instant::now() < deadline, "{head} is not in the log");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for other in (1..=timeline + 1).filter(|other| *other != timeline) {
        assert!(!logged(other), "{head} is in the log of timeline {other}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_data_nodes_failover_repoints_surviving_replica_and_fences_revived_ex_primary() {
    let dir = tempfile::tempdir().expect("3-node tempdir");
    let n1_path = dir.path().join("node1.rdb");
    let n2_path = dir.path().join("node2.rdb");
    let n3_path = dir.path().join("node3.rdb");

    let (n1_tcp, n1_addr) = bind_free_tcp();
    let (n2_tcp, n2_addr) = bind_free_tcp();
    let (n3_tcp, n3_addr) = bind_free_tcp();

    let peers = vec![
        SupervisorPeer::data("node-1", &n1_addr),
        SupervisorPeer::data("node-2", &n2_addr),
        SupervisorPeer::data("node-3", &n3_addr),
    ];

    let n1 = spawn_data_node(
        RedDBOptions::persistent(&n1_path).with_replication(ReplicationConfig::primary()),
        supervisor_config("node-1", &n1_addr, peers.clone()),
        n1_tcp,
    )
    .await;
    let n2 = spawn_data_node(
        RedDBOptions::persistent(&n2_path).with_replication(ReplicationConfig::replica(&n1_addr)),
        supervisor_config("node-2", &n2_addr, peers.clone()),
        n2_tcp,
    )
    .await;
    let n3 = spawn_data_node(
        RedDBOptions::persistent(&n3_path).with_replication(ReplicationConfig::replica(&n1_addr)),
        supervisor_config("node-3", &n3_addr, peers.clone()),
        n3_tcp,
    )
    .await;

    n1.wait_for_quorum().await;

    // Replicate 10 initial rows to both replicas.
    n1.runtime
        .execute_query("CREATE TABLE cluster_items (id INT, note TEXT)")
        .expect("create table");
    for i in 1..=10 {
        n1.runtime
            .execute_query(&format!(
                "INSERT INTO cluster_items (id, note) VALUES ({i}, 'before-{i}')"
            ))
            .expect("insert initial row");
    }
    wait_for_row_count(&n2.runtime, "cluster_items", 10, Duration::from_secs(5)).await;
    wait_for_row_count(&n3.runtime, "cluster_items", 10, Duration::from_secs(5)).await;

    // Kill node-1 (original primary).
    let t_kill = Instant::now();
    n1.kill();

    // Wait for either node-2 or node-3 to win election automatically.
    let deadline = Instant::now() + FAILOVER_DEADLINE;
    let winner_is_n2 = loop {
        if matches!(n2.runtime.replication_role(), ReplicationRole::Primary) {
            break true;
        }
        if matches!(n3.runtime.replication_role(), ReplicationRole::Primary) {
            break false;
        }
        assert!(
            Instant::now() < deadline,
            "neither surviving replica promoted in 3-node failover"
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

    // Write 10 post-failover rows on the new Primary.
    for i in 11..=20 {
        new_primary
            .runtime
            .execute_query(&format!(
                "INSERT INTO cluster_items (id, note) VALUES ({i}, 'after-{i}')"
            ))
            .expect("post-failover write on winner");
    }
    assert_logged_in_current_timeline(&new_primary.runtime, 2).await;

    // Surviving replica MUST automatically re-point to the new primary WITHOUT
    // restarting and converge on all 20 rows!
    wait_for_row_count(
        &surviving_replica.runtime,
        "cluster_items",
        20,
        Duration::from_secs(6),
    )
    .await;

    // Now revive ex-primary node-1 STILL configured with boot role Primary (term=1)!
    // Its supervisor heartbeats MUST collide with term >= 2, fence it immediately,
    // auto-demote it to Replica pointing at `new_primary.addr`, and converge all 20 rows!
    let (revived_tcp, revived_addr) = bind_free_tcp();
    let revived_peers = vec![
        SupervisorPeer::data("node-1", &revived_addr),
        SupervisorPeer::data("node-2", &n2_addr),
        SupervisorPeer::data("node-3", &n3_addr),
    ];
    let revived_n1 = spawn_data_node(
        RedDBOptions::persistent(&n1_path).with_replication(ReplicationConfig::primary()),
        supervisor_config("node-1", &revived_addr, revived_peers),
        revived_tcp,
    )
    .await;

    let demote_deadline = Instant::now() + Duration::from_secs(5);
    while !revived_n1.runtime.is_replica() {
        assert!(
            Instant::now() < demote_deadline,
            "revived ex-primary failed to auto-fence and demote to replica (status={:?})",
            revived_n1.supervisor.handle_status()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        revived_n1.runtime.current_replication_term() >= new_term,
        "revived ex-primary must adopt new term"
    );
    assert!(
        revived_n1
            .runtime
            .execute_query("INSERT INTO cluster_items (id, note) VALUES (999, 'split-brain')")
            .is_err(),
        "fenced ex-primary MUST reject split-brain writes"
    );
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
    let dir = tempfile::tempdir().expect("partition tempdir");
    let primary_path = dir.path().join("isolated_primary.rdb");
    let (primary_tcp, primary_addr) = bind_free_tcp();

    // Two unreachable peers simulate a complete network partition of the primary.
    let peers = vec![
        SupervisorPeer::data("node-primary", &primary_addr),
        SupervisorPeer::data("dead-peer-1", "http://127.0.0.1:1"),
        SupervisorPeer::witness("dead-witness", "http://127.0.0.1:2"),
    ];
    let cfg = supervisor_config("node-primary", &primary_addr, peers);

    let primary = spawn_data_node(
        RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
        cfg,
        primary_tcp,
    )
    .await;

    primary
        .runtime
        .execute_query("CREATE TABLE fence_test (id INT)")
        .expect("initial write succeeds within initial lease window");

    // Observe the lease transition before testing the write gate.
    let fence_deadline = Instant::now() + FAILOVER_DEADLINE;
    while primary.supervisor.handle_status().lease_valid {
        assert!(
            Instant::now() < fence_deadline,
            "partitioned primary retained its lease without quorum"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let err = primary
        .runtime
        .execute_query("INSERT INTO fence_test (id) VALUES (1)")
        .expect_err("partitioned primary must self-fence writes");
    assert!(
        matches!(err, reddb_server::RedDBError::ReadOnly(_)),
        "{err}"
    );
    primary.kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinated_switchover_control_plane_log_signals_and_shared_secret_auth() {
    let dir = tempfile::tempdir().expect("switchover tempdir");
    let p_path = dir.path().join("p.rdb");
    let r_path = dir.path().join("r.rdb");
    let w_dir = dir.path().join("w");

    let (p_tcp, p_addr) = bind_free_tcp();
    let (r_tcp, r_addr) = bind_free_tcp();
    let (w_tcp, w_addr) = bind_free_tcp();

    let secret = "cluster-supervisor-secret-test-token";
    let peers = vec![
        SupervisorPeer::data("node-a", &p_addr),
        SupervisorPeer::data("node-b", &r_addr),
        SupervisorPeer::witness("node-w", &w_addr),
    ];

    let witness = spawn_witness(
        &w_dir,
        supervisor_config("node-w", &w_addr, peers.clone()).with_shared_secret(secret),
        w_tcp,
    )
    .await;
    let node_a = spawn_data_node(
        RedDBOptions::persistent(&p_path).with_replication(ReplicationConfig::primary()),
        supervisor_config("node-a", &p_addr, peers.clone()).with_shared_secret(secret),
        p_tcp,
    )
    .await;
    let node_b = spawn_data_node(
        RedDBOptions::persistent(&r_path).with_replication(ReplicationConfig::replica(&p_addr)),
        supervisor_config("node-b", &r_addr, peers.clone()).with_shared_secret(secret),
        r_tcp,
    )
    .await;

    node_a.wait_for_quorum().await;

    // 1. Unauthenticated supervisor RPC MUST fail closed with PERMISSION_DENIED!
    let mut unauth_client = RedDbSupervisorClient::connect(w_addr.clone())
        .await
        .expect("connect witness");
    let unauth_err = unauth_client
        .supervisor_status(Request::new(SupervisorStatusRequest {}))
        .await
        .expect_err("unauthenticated supervisor RPC must be rejected");
    assert_eq!(unauth_err.code(), tonic::Code::PermissionDenied);

    fn auth_req<T>(secret: &str, msg: T) -> Request<T> {
        let mut req = Request::new(msg);
        req.metadata_mut()
            .insert("authorization", format!("Bearer {secret}").parse().unwrap());
        req
    }

    // 2. Propose a durable control-plane OwnershipTransition on the leader and verify
    //    quorum commit propagates to both Replica and Witness.
    let mut leader_client = RedDbSupervisorClient::connect(p_addr.clone())
        .await
        .expect("connect leader supervisor");
    let cp_reply = leader_client
        .propose_control_plane_entry(auth_req(
            secret,
            SupervisorControlPlaneProposal {
                kind: 2, // OwnershipTransition
                payload: b"range=0;owner=node-a;epoch=2".to_vec(),
            },
        ))
        .await
        .expect("propose control plane entry")
        .into_inner();
    assert!(
        cp_reply.committed,
        "entry must commit on quorum: {cp_reply:?}"
    );
    assert!(cp_reply.index >= 1);
    assert!(
        witness.supervisor.control_plane_commit_index() >= cp_reply.index,
        "witness must replicate committed control-plane index"
    );

    // Follower must refuse control-plane proposals with leader hint.
    let mut follower_client = RedDbSupervisorClient::connect(r_addr.clone())
        .await
        .expect("connect follower supervisor");
    let follower_refusal = follower_client
        .propose_control_plane_entry(auth_req(
            secret,
            SupervisorControlPlaneProposal {
                kind: 1,
                payload: b"admit=node-x".to_vec(),
            },
        ))
        .await
        .expect("follower proposal reply")
        .into_inner();
    assert!(!follower_refusal.committed);
    assert_eq!(follower_refusal.leader_id, "node-a");

    // 3. Exchange ADR 0073 SignalPlane gossip messages over live gRPC.
    let sig_reply = follower_client
        .exchange_signals(auth_req(
            secret,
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
        .expect("exchange signals")
        .into_inner();
    assert!(sig_reply.accepted);
    assert_eq!(sig_reply.received_count, 1);
    assert_eq!(node_b.supervisor.drain_received_signals().len(), 1);

    // 4. Write rows on node-a, execute planned CoordinatedSwitchover -> node-b!
    node_a
        .runtime
        .execute_query("CREATE TABLE sw_items (id INT)")
        .expect("create sw_items");
    for i in 1..=5 {
        node_a
            .runtime
            .execute_query(&format!("INSERT INTO sw_items (id) VALUES ({i})"))
            .expect("insert before switchover");
    }
    wait_for_row_count(&node_b.runtime, "sw_items", 5, Duration::from_secs(5)).await;

    let wrong_target = leader_client
        .coordinated_switchover(auth_req(
            secret,
            SupervisorSwitchoverRequest {
                target_node_id: "node-c".into(),
                target_addr: r_addr.clone(),
                timeout_ms: 200,
            },
        ))
        .await
        .expect("mismatched target")
        .into_inner();
    assert!(!wrong_target.ok);
    assert!(matches!(
        node_a.runtime.replication_role(),
        ReplicationRole::Primary
    ));

    let sw = leader_client
        .coordinated_switchover(auth_req(
            secret,
            SupervisorSwitchoverRequest {
                target_node_id: "node-b".into(),
                target_addr: r_addr.clone(),
                timeout_ms: 5_000,
            },
        ))
        .await
        .expect("coordinated switchover rpc")
        .into_inner();
    assert!(sw.ok, "coordinated switchover must succeed: {sw:?}");
    assert_eq!(sw.new_leader_id, "node-b");
    assert!(sw.new_term >= 2);
    assert!(
        node_a.runtime.is_replica(),
        "old primary must demote in-process"
    );
    assert!(
        matches!(node_b.runtime.replication_role(), ReplicationRole::Primary),
        "target replica must promote in-process"
    );

    // Write on new Primary (node-b) and verify old Primary (node-a) replicates it cleanly!
    node_b
        .runtime
        .execute_query("INSERT INTO sw_items (id) VALUES (6)")
        .expect("write on switched-over primary");
    wait_for_row_count(&node_a.runtime, "sw_items", 6, Duration::from_secs(5)).await;

    node_a.kill();
    node_b.kill();
    witness.stop();
}

fn report_handoff_progress(source: &RedDBRuntime, target: &RedDBRuntime, name: &str, phase: &str) {
    let store = target.db().store();
    let id = target.replication_replica_id();
    let relay = (!id.is_empty()).then(|| {
        target
            .replica_relay_manifest(&id)
            .map(|manifest| manifest.map(|m| (m.timeline.0, m.received_lsn, m.applied_lsn)))
    });
    let durable_ack = source
        .primary_replica_snapshots()
        .into_iter()
        .find(|peer| peer.id == id)
        .map(|peer| peer.last_durable_lsn);
    println!(
        "RESULT {phase} {name} role={:?} term={} timeline={:?} \
         relay(timeline,received,applied)={relay:?} durable_ack={durable_ack:?} \
         applied={} state={:?} error={:?}",
        target.replication_role(),
        target.current_replication_term(),
        target
            .primary_replica_file_plan_result()
            .map(|plan| plan.map(|p| p.timeline.0)),
        target.current_durable_logical_lsn(),
        store.get_config("replication.state"),
        store.get_config("replication.last_error"),
    );
}

#[test]
fn writes_beside_planned_changes_of_the_primary_bounded() {
    let dir = tempfile::tempdir().expect("folder");
    let executor = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(6)
        .enable_all()
        .build()
        .expect("live cluster executor");
    let verify_disks = executor.block_on(planned_handoffs(&dir));
    // Stopping the listeners alone leaves accepted connections, WAL senders
    // and inline ACK readers with runtime clones. Drain their executor before
    // opening either file. The directory outlives both phases.
    drop(executor);
    verify_disks();
}

async fn planned_handoffs(dir: &tempfile::TempDir) -> impl FnOnce() + 'static {
    const CLIENTS: i64 = 8;
    const BULK: i64 = 200;
    const CHANGES: usize = 20;
    let (a_tcp, a_addr) = bind_free_tcp();
    let (b_tcp, b_addr) = bind_free_tcp();
    let (w_tcp, w_addr) = bind_free_tcp();
    let peers = vec![
        SupervisorPeer::data("node-a", &a_addr),
        SupervisorPeer::data("node-b", &b_addr),
        SupervisorPeer::witness("node-w", &w_addr),
    ];
    let witness = spawn_witness(
        &dir.path().join("w"),
        supervisor_config("node-w", &w_addr, peers.clone()),
        w_tcp,
    )
    .await;
    let node_a = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("a.rdb"))
            .with_replication(ReplicationConfig::primary()),
        supervisor_config("node-a", &a_addr, peers.clone()),
        a_tcp,
    )
    .await;
    let node_b = spawn_data_node(
        RedDBOptions::persistent(dir.path().join("b.rdb"))
            .with_replication(ReplicationConfig::replica(&a_addr)),
        supervisor_config("node-b", &b_addr, peers.clone()),
        b_tcp,
    )
    .await;
    node_a.wait_for_quorum().await;
    node_a
        .runtime
        .execute_query("CREATE TABLE moved (id INT PRIMARY KEY, n INT)")
        .expect("table");
    for id in 0..CLIENTS {
        node_a
            .runtime
            .execute_query(&format!("INSERT INTO moved (id, n) VALUES ({id}, 0)"))
            .expect("first rows");
    }
    wait_for_row_count(&node_b.runtime, "moved", CLIENTS, Duration::from_secs(10)).await;

    // One warm pair per change, one pair as the RPC starts and at most
    // ten more paced pairs while it is pending. Never retry an input ID.
    const MAX_CHANGES: usize = CHANGES + 9;
    const DELAYS_MS: [u64; 10] = [2, 8, 32, 128, 512, 2048, 4096, 8192, 16384, 32768];
    const MAX_PAIRS: usize = MAX_CHANGES * (2 + DELAYS_MS.len());
    const MAX_ROWS: usize =
        CLIENTS as usize * (1 + MAX_PAIRS) + (MAX_CHANGES + 1) * (BULK as usize - 1);
    let mut commands = Vec::new();
    let deleted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = (0..CLIENTS)
        .map(|client| {
            let nodes = [node_a.runtime.clone(), node_b.runtime.clone()];
            let (send, receive) = std::sync::mpsc::channel::<(usize, Option<usize>)>();
            commands.push(send);
            let deleted = Arc::clone(&deleted);
            std::thread::spawn(move || {
                let (mut rows, mut updates) = (Vec::new(), 0_i64);
                let mut replies = handoff::Replies::default();
                let mut attempts = Vec::new();
                for (n, (source, change)) in receive.into_iter().enumerate() {
                    if n >= MAX_PAIRS {
                        replies.exhausted = true;
                        break;
                    }
                    let primary = &nodes[source];
                    let first = 1_000 + (n as i64 * CLIENTS + client) * BULK;
                    let bulk = client == 0 && (n == 0 || change.is_some());
                    let ids = first..first + if bulk { BULK } else { 1 };
                    let values: Vec<_> = ids.clone().map(|id| format!("({id}, 1)")).collect();
                    let sql = format!("INSERT INTO moved (id, n) VALUES {}", values.join(", "));
                    let insert = handoff::Insert::submit(&mut replies, primary, &sql, values.len());
                    if insert.acknowledged {
                        rows.extend(ids);
                    }
                    if let Some(change) = change {
                        attempts.push((change, insert));
                    }
                    if replies.incomplete() {
                        break;
                    }
                    if client == 0 && n == 0 && !rows.is_empty() {
                        if replies.send(
                            primary,
                            &format!("DELETE FROM moved WHERE id = {first}"),
                            1,
                        ) {
                            rows.retain(|id| *id != first);
                            deleted.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                    } else {
                        let update = format!("UPDATE moved SET n = n + 1 WHERE id = {client}");
                        if replies.send(primary, &update, 1) {
                            updates += 1;
                        }
                    }
                    if replies.incomplete() {
                        break;
                    }
                }
                (client, rows, updates, replies, attempts)
            })
        })
        .collect();

    let mut windows = Vec::new();
    let mut warmups: usize = 0;
    let mut refused_changes = 0;
    let mut done = 0;
    let mut faults = Vec::new();
    'switches: while done < CHANGES {
        warmups += 1;
        let warm_source = usize::from(node_a.runtime.is_replica());
        for send in &commands {
            let _ = send.send((warm_source, None));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let source_index = usize::from(node_a.runtime.is_replica());
        let (from, to, name, source, target, former) = if source_index == 1 {
            (
                &b_addr,
                &a_addr,
                "node-a",
                &node_b.runtime,
                &node_a.runtime,
                "node-b",
            )
        } else {
            (
                &a_addr,
                &b_addr,
                "node-b",
                &node_a.runtime,
                &node_b.runtime,
                "node-a",
            )
        };
        report_handoff_progress(source, target, name, "before");
        let started = Instant::now();
        let mut client = match RedDbSupervisorClient::connect(from.clone()).await {
            Ok(client) => client,
            Err(error) => {
                faults.push(format!("cannot contact primary: {error}"));
                break;
            }
        };
        // Keep sending to the selected source, including while it refuses
        // writes. Start the burst only once the RPC has first polled Pending.
        let request = client.coordinated_switchover(Request::new(SupervisorSwitchoverRequest {
            target_node_id: name.into(),
            target_addr: to.clone(),
            timeout_ms: 10_000,
        }));
        tokio::pin!(request);
        let before = Instant::now();
        let mut pulses: usize = 0;
        let reply = loop {
            tokio::select! {
                biased;
                answer = &mut request => break answer,
                () = async {
                    if pulses != 0 {
                        tokio::time::sleep(Duration::from_millis(DELAYS_MS[pulses - 1])).await;
                    }
                } => {
                    for send in &commands {
                        let _ = send.send((source_index, (pulses == 0).then_some(windows.len())));
                    }
                    pulses += 1;
                    if (5..=8).contains(&pulses) {
                        // Local view of the same fields checked by the RPC.
                        // This cannot prove the remote status call succeeded.
                        let peer = if source_index == 0 { &node_b } else { &node_a };
                        let status = peer.supervisor.handle_status();
                        println!(
                            "RESULT pending change={} elapsed_ms={} source_head={} target={} id={} profile={} role={} applied={}",
                            windows.len(), before.elapsed().as_millis(), source.primary_logical_head_lsn(),
                            name, status.node_id, status.profile, status.role, status.last_applied_lsn,
                        );
                        report_handoff_progress(source, target, name, "pending");
                    }
                    if pulses > DELAYS_MS.len() {
                        faults.push("inconclusive: paced writer budget exhausted".into());
                        break request.await;
                    }
                }
            }
        };
        windows.push((before, Instant::now(), pulses));
        let answer = match reply {
            Ok(answer) => answer.into_inner(),
            Err(error) => {
                report_handoff_progress(source, target, name, "unanswered");
                faults.push(format!("no switchover reply: {error}"));
                break;
            }
        };
        println!(
            "RESULT change to {name}: {} in {} ms {}",
            answer.ok,
            started.elapsed().as_millis(),
            answer.error
        );
        if answer.ok {
            done += 1;
            report_handoff_progress(target, source, former, "following");
        } else {
            refused_changes += 1;
            report_handoff_progress(source, target, name, "refused");
            if refused_changes == 10 {
                break;
            }
            let end = Instant::now() + FAILOVER_DEADLINE;
            let mut polls = 0;
            while node_a.runtime.is_replica() && node_b.runtime.is_replica() {
                if polls >= 1_500 || Instant::now() >= end {
                    faults.push("no primary after a refused handoff".into());
                    break 'switches;
                }
                polls += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    drop(commands);
    println!("RESULT handoffs: {done}/{CHANGES} completed, {refused_changes} refused");
    let sent: Vec<_> = writers
        .into_iter()
        .map(|writer| writer.join().expect("client"))
        .collect();

    let mut expected = Vec::new();
    let attempted: usize = sent
        .iter()
        .map(|(_, _, _, replies, _)| replies.attempted_rows)
        .sum();
    println!("RESULT planned attempted_rows={attempted} excluding seed");
    let pairs = warmups + windows.iter().map(|(_, _, pulses)| *pulses).sum::<usize>();
    let batches = 1 + windows.iter().filter(|(_, _, pulses)| *pulses != 0).count();
    if attempted != pairs * 2 * CLIENTS as usize + batches * (BULK as usize - 1) {
        faults.push("inconclusive: missing scheduled attempts".into());
    }
    if attempted > 2 * MAX_PAIRS * CLIENTS as usize + (MAX_CHANGES + 1) * (BULK as usize - 1) {
        faults.push("writer budget exceeded".into());
    }
    if !deleted.load(std::sync::atomic::Ordering::SeqCst) {
        faults.push("no acknowledged delete in the planned case".into());
    }
    for (change, &(start, end, pulses)) in windows.iter().enumerate() {
        let mut overlapping = 0;
        let mut accepted = 0;
        for (client, _, _, _, attempts) in &sent {
            let width = if *client == 0 { BULK as usize } else { 1 };
            if let Some((_, insert)) = attempts.iter().find(|(index, insert)| {
                *index == change && insert.rows == width && insert.overlaps(start, end)
            }) {
                overlapping += 1;
                accepted += usize::from(insert.acknowledged);
                if *client == 0 {
                    println!(
                        "RESULT planned bulk {change}: start_us={} end_us={} rpc_us={} ok={}",
                        insert.started.saturating_duration_since(start).as_micros(),
                        insert.ended.saturating_duration_since(start).as_micros(),
                        end.duration_since(start).as_micros(),
                        insert.acknowledged
                    );
                }
            }
        }
        println!(
            "RESULT planned overlap {change}: {overlapping}/8 client0_width={BULK} pulses={pulses} acknowledged={accepted}"
        );
        if overlapping != CLIENTS {
            faults.push(format!(
                "inconclusive: missing writer overlap at change {change}"
            ));
        }
    }
    for (client, stored, updates, replies, _) in &sent {
        println!(
            "RESULT planned client {client}: {replies:?}, {} retained inserts, {updates} updates",
            stored.len()
        );
        if stored.is_empty() || replies.incomplete() {
            faults.push(format!(
                "inconclusive: client {client} incomplete: {replies:?}"
            ));
        }
        expected.push((Some(*client), Some(*updates)));
        expected.extend(stored.iter().map(|&id| (Some(id), Some(1))));
    }
    expected.sort_unstable();
    let table = |node: &RedDBRuntime| {
        // Even an extra row beyond every attempted insert must fail equality.
        let answer = node.execute_query(&format!("SELECT id, n FROM moved LIMIT {}", MAX_ROWS + 1));
        let mut rows: Vec<_> = answer
            .expect("rows")
            .result
            .records
            .iter()
            .map(|row| {
                let cell = |name| row.get(name).and_then(handoff::integer);
                (cell("id"), cell("n"))
            })
            .collect();
        rows.sort_unstable();
        rows
    };
    let end = Instant::now() + Duration::from_secs(20);
    let read = |node: &RedDBRuntime, name: &str, faults: &mut Vec<String>| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| table(node)))
            .map_err(|_| faults.push(format!("inconclusive: {name} read failed")))
            .ok()
    };
    let mut of_a = read(&node_a.runtime, "node-a", &mut faults);
    let mut of_b = read(&node_b.runtime, "node-b", &mut faults);
    if of_a != of_b {
        // Preserve the first observation separately from the final verdict.
        let mut pending = Vec::new();
        for (name, rows) in [("node-a", &of_a), ("node-b", &of_b)] {
            if let Some(rows) = rows {
                handoff::compare(
                    &format!("{name} before convergence"),
                    &expected,
                    rows,
                    &mut pending,
                );
            }
        }
        println!("RESULT before convergence: {pending:?}");
        tokio::time::sleep(end.saturating_duration_since(Instant::now())).await;
        of_a = read(&node_a.runtime, "node-a", &mut faults);
        of_b = read(&node_b.runtime, "node-b", &mut faults);
        if of_a != of_b {
            faults.push("servers did not converge within 20 seconds".into());
        }
    }
    for (name, rows) in [("node-a live", &of_a), ("node-b live", &of_b)] {
        if let Some(rows) = rows {
            handoff::compare(name, &expected, rows, &mut faults);
        }
    }
    let disks = [
        (
            "node-a reopened",
            handoff::Original::capture(&node_a.runtime),
        ),
        (
            "node-b reopened",
            handoff::Original::capture(&node_b.runtime),
        ),
    ];
    // End elections and heartbeats on all nodes before closing any listener.
    node_a.supervisor.stop();
    node_b.supervisor.stop();
    witness.supervisor.stop();
    let servers = [
        ("node-a", node_a.server_task),
        ("node-b", node_b.server_task),
        ("witness", witness.server_task),
    ];
    for (_, task) in &servers {
        task.abort();
    }
    for (name, task) in servers {
        match task.await {
            Err(error) if error.is_cancelled() => {}
            other => faults.push(format!("{name} listener ended unexpectedly: {other:?}")),
        }
    }
    drop((node_a.supervisor, node_b.supervisor, witness.supervisor));
    // Move the original foreground owners into shutdown. This stops and
    // joins the replica and maintenance threads before the final flush.
    for (name, runtime) in [("node-a", node_a.runtime), ("node-b", node_b.runtime)] {
        let outcome = tokio::task::spawn_blocking(move || runtime.graceful_shutdown(false)).await;
        match outcome {
            Ok(Ok(report)) if report.flushed_wal && report.final_checkpoint => {
                println!("RESULT shutdown {name} flushed_wal=true final_checkpoint=true");
            }
            other => faults.push(format!("{name} incomplete shutdown: {other:?}")),
        }
    }

    for (name, disk) in &disks {
        disk.report_owners(name);
    }
    move || {
        for (name, disk) in disks {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                disk.reopen(name).map(|node| table(&node))
            })) {
                Ok(Ok(rows)) => handoff::compare(name, &expected, &rows, &mut faults),
                Ok(Err(error)) => faults.push(error),
                Err(_) => faults.push(format!("inconclusive: {name} read failed")),
            }
        }
        println!(
            "RESULT planned ledger: {} expected rows, faults={faults:?}",
            expected.len()
        );
        assert!(faults.is_empty(), "{faults:?}");
        assert!(of_a == of_b, "the two servers differ");
        assert!(
            refused_changes < 10,
            "ten handoffs refused after {done} successes"
        );
        assert_eq!(done, CHANGES);
    }
}
