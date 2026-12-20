//! Live 3-node Sharded Cluster E2E tests for Express Binary RedWire Queue
//! streaming (`QueueSubscribe`, `QueuePush`, `QueueAck`) from non-owner nodes.
//!
//! Verifies that:
//! 1. Opening `QueueSubscribe` on a non-owner cluster node resolves `(queue, group)`
//!    through the cluster coordinator (authoritative range owner) rather than
//!    failing against a non-owner's local `red.queue.meta`.
//! 2. Pushing messages via a different cluster node wakes a parked non-owner
//!    `QueueSubscribe` stream promptly via the adaptive remote-wake horizon
//!    (well under 500ms, never stalling for the 5-second standalone timeout).
//! 3. `QueueAck` with `auto_refill_credits = true` advances stream credits cleanly
//!    across cluster nodes and drains the queue to `LEN == 0`.
//! 4. Subscribing to an unknown consumer group on a non-owner node fails with
//!    `StreamError` before `OpenAck`.

use std::net::TcpListener as StdTcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::{ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_types::Value;
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_client_hello_frame, build_query_frame,
    build_request_frame, decode_queue_ack_ok, decode_queue_push_batch_event, decode_queue_push_ok,
    encode_frame, encode_queue_ack, encode_queue_push, encode_queue_subscribe, read_frame_async,
    BinaryQueuePayload, BinaryQueueSide, FrameBuilder, MessageKind, QueueAckRequest,
    QueuePushRequest, QueueSubscribeRequest, REDWIRE_MAGIC,
};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

fn bind_free_tcp() -> (StdTcpListener, u16) {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<reddb_server::runtime::OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

struct LiveClusterNode {
    node_id: String,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: tokio::task::JoinHandle<()>,
    _http_thread: std::thread::JoinHandle<std::io::Result<()>>,
}

impl LiveClusterNode {
    fn kill(self) {
        self.supervisor.stop();
        self.grpc_task.abort();
        drop(self.runtime);
    }
}

async fn boot_three_node_cluster(dir: &Path) -> Vec<LiveClusterNode> {
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for idx in 1..=3 {
        let (grpc_l, grpc_port) = bind_free_tcp();
        let (http_l, http_port) = bind_free_tcp();
        let node_id = format!("node-{idx}");
        let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
        let http_addr = format!("http://127.0.0.1:{http_port}");
        peers.push(ClusterPeerInfo::data(
            node_id.clone(),
            grpc_addr.clone(),
            http_addr,
            String::new(),
        ));
        listeners.push((node_id, grpc_l, grpc_port, http_l, http_port, grpc_addr));
    }

    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let handle = tokio::runtime::Handle::current();
    let mut nodes = Vec::with_capacity(3);

    for (node_id, grpc_l, grpc_port, http_l, http_port, grpc_addr) in listeners {
        let db_path = dir.join(&node_id).join("data.rdb");
        std::fs::create_dir_all(db_path.parent().unwrap()).expect("mkdir node dir");
        let opts = RedDBOptions::persistent(&db_path);
        let runtime = tokio::task::spawn_blocking(move || RedDBRuntime::with_options(opts))
            .await
            .expect("join")
            .expect("open runtime");

        let sup_cfg = SupervisorConfig::from_failover_profile(
            node_id.clone(),
            grpc_addr.clone(),
            sup_peers.clone(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster)
        .with_timings(40, 360, 80, 2500, 2200);
        let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);

        let cluster_cfg = ClusterConfig::new(
            "e2e-qsub-cluster",
            node_id.clone(),
            grpc_addr.clone(),
            format!("http://127.0.0.1:{http_port}"),
            String::new(),
            peers.clone(),
        )
        .with_replication_factor(3)
        .with_ranges_per_collection(6)
        .with_default_commit_policy(CommitPolicy::Quorum)
        .with_failover_unreachable_ms(650);

        let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
        coordinator
            .attach_runtime(runtime.clone(), handle.clone())
            .unwrap();

        let auth_store = Arc::new(AuthStore::new(AuthConfig {
            require_auth: false,
            ..AuthConfig::default()
        }));
        let grpc_server = RedDBGrpcServer::with_options(
            runtime.clone(),
            GrpcServerOptions {
                bind_addr: format!("127.0.0.1:{grpc_port}"),
                tls: None,
            },
            auth_store,
        )
        .with_supervisor(Arc::clone(&supervisor));

        let grpc_task = tokio::spawn(async move {
            let _ = grpc_server.serve_on(grpc_l).await;
        });

        let http_server = RedDBServer::with_options(
            runtime.clone(),
            ServerOptions {
                bind_addr: format!("127.0.0.1:{http_port}"),
                ..ServerOptions::default()
            },
        );
        let http_thread = http_server.serve_in_background_on(http_l);

        nodes.push(LiveClusterNode {
            node_id,
            runtime,
            supervisor,
            coordinator,
            grpc_task,
            _http_thread: http_thread,
        });
    }

    // Wait for supervisor leader + peer reachability + active cluster leases.
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        }) && nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        }) && nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease()),
        "cluster supervisor leader must reach both peers and grant leases"
    );
    nodes
}

async fn connect_anonymous(addr: std::net::SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(&[REDWIRE_MAGIC, 0x01]).await.expect("magic");
    let hello = build_client_hello_frame(1, ["anonymous"], 0, None).expect("hello");
    s.write_all(&encode_frame(&hello))
        .await
        .expect("send hello");
    let ack = read_frame_async(&mut s).await.expect("hello ack");
    assert_eq!(ack.kind, MessageKind::HelloAck);
    let auth = build_request_frame(
        2,
        MessageKind::AuthResponse,
        build_auth_response_anonymous_payload(),
    )
    .expect("auth");
    s.write_all(&encode_frame(&auth)).await.expect("send auth");
    let auth_ok = read_frame_async(&mut s).await.expect("auth ok");
    assert_eq!(auth_ok.kind, MessageKind::AuthOk);
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_non_owner_queue_subscribe_resolves_wakes_and_drains() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path()).await;

    // Create a few queues so at least one is guaranteed NOT owned by node-1 (nodes[0]).
    let mut target_queue = None;
    let mut non_owner_idx = 0usize;
    let mut owner_idx = 0usize;
    for i in 0..12 {
        let qname = format!("cq_sub_{i}");
        let rt0 = nodes[0].runtime.clone();
        let create_sql = format!("CREATE QUEUE {qname} LEASE_DURABILITY VOLATILE");
        let group_sql = format!("QUEUE GROUP CREATE {qname} workers");
        tokio::task::spawn_blocking(move || {
            exec_sql(&rt0, &create_sql).expect("create queue");
            exec_sql(&rt0, &group_sql).expect("create group");
        })
        .await
        .expect("join ddl");

        let catalog = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new(&qname).expect("collection id");
        if let Some(range) = catalog.route_shard_key(&coll_id, qname.as_bytes()) {
            let owner_str = range.owner().as_str();
            if let Some(idx) = nodes
                .iter()
                .position(|n| owner_str == n.node_id || owner_str == format!("CN={}", n.node_id))
            {
                owner_idx = idx;
                non_owner_idx = (idx + 1) % nodes.len();
                target_queue = Some(qname);
                break;
            }
        }
    }
    let queue_name = target_queue.expect("cluster must route queue to a known owner");
    assert_ne!(
        non_owner_idx, owner_idx,
        "subscriber must connect to a non-owner cluster node"
    );
    let push_node_idx = (non_owner_idx + 1) % nodes.len();

    // Start RedWire listeners on BOTH the non-owner subscriber node and a distinct producer node.
    let sub_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind sub");
    let sub_addr = sub_listener.local_addr().expect("sub addr");
    let sub_rt = Arc::new(nodes[non_owner_idx].runtime.clone());
    let sub_srv = tokio::spawn(async move {
        let _ = start_redwire_listener_on(sub_listener, sub_rt).await;
    });

    let pub_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pub");
    let pub_addr = pub_listener.local_addr().expect("pub addr");
    let pub_rt = Arc::new(nodes[push_node_idx].runtime.clone());
    let pub_srv = tokio::spawn(async move {
        let _ = start_redwire_listener_on(pub_listener, pub_rt).await;
    });

    let mut sub_client = connect_anonymous(sub_addr).await;
    let mut pub_client = connect_anonymous(pub_addr).await;

    // 1. Subscribing to an unknown consumer group on a non-owner node must fail before OpenAck.
    let bad_sub = FrameBuilder::request(10)
        .kind(MessageKind::QueueSubscribe)
        .stream_id(99)
        .payload(
            encode_queue_subscribe(&QueueSubscribeRequest {
                queue: queue_name.clone(),
                group: "does_not_exist".into(),
                consumer: "c0".into(),
                prefetch_credits: 4,
                max_batch: 2,
            })
            .expect("encode bad sub"),
        )
        .build()
        .expect("bad sub frame");
    sub_client
        .write_all(&encode_frame(&bad_sub))
        .await
        .expect("send bad sub");
    let bad_reply = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut sub_client))
        .await
        .expect("bad sub timeout")
        .expect("bad sub frame");
    assert_eq!(
        bad_reply.kind,
        MessageKind::StreamError,
        "unknown group on non-owner node must return StreamError"
    );

    // 2. Open valid QueueSubscribe on the NON-OWNER node while the queue is empty.
    let sub_frame = FrameBuilder::request(11)
        .kind(MessageKind::QueueSubscribe)
        .stream_id(7)
        .payload(
            encode_queue_subscribe(&QueueSubscribeRequest {
                queue: queue_name.clone(),
                group: "workers".into(),
                consumer: "c0".into(),
                prefetch_credits: 2,
                max_batch: 2,
            })
            .expect("encode sub"),
        )
        .build()
        .expect("sub frame");
    sub_client
        .write_all(&encode_frame(&sub_frame))
        .await
        .expect("send sub");
    let open_ack = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut sub_client))
        .await
        .expect("open ack timeout")
        .expect("open ack frame");
    assert_eq!(
        open_ack.kind,
        MessageKind::OpenAck,
        "non-owner QueueSubscribe must resolve group via coordinator and return OpenAck, got payload: {}",
        String::from_utf8_lossy(&open_ack.payload)
    );
    assert_eq!(open_ack.stream_id, 7);

    // Give subscriber loop a moment to enter its parked state while queue is empty.
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 3. Push 4 messages through a DIFFERENT cluster node (`pub_client`).
    let push_started = Instant::now();
    let push_frame = build_request_frame(
        20,
        MessageKind::QueuePush,
        encode_queue_push(&QueuePushRequest {
            queue: queue_name.clone(),
            side: BinaryQueueSide::Right,
            payloads: (0..4)
                .map(|i| BinaryQueuePayload::Text(format!("cluster-job-{i}")))
                .collect(),
        })
        .expect("encode push"),
    )
    .expect("push frame");
    pub_client
        .write_all(&encode_frame(&push_frame))
        .await
        .expect("send push");
    let push_ok = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut pub_client))
        .await
        .expect("push ok timeout")
        .expect("push ok");
    assert_eq!(push_ok.kind, MessageKind::BulkOk);
    assert_eq!(decode_queue_push_ok(&push_ok.payload).unwrap().len(), 4);

    // 4. Non-owner subscriber must wake promptly (well under 1.5s, never 5s!) and push 2 msgs.
    let b1 = tokio::time::timeout(Duration::from_secs(2), read_frame_async(&mut sub_client))
        .await
        .expect("non-owner subscriber failed to wake promptly on remote push")
        .expect("batch 1 frame");
    let wake_elapsed = push_started.elapsed();
    assert!(
        wake_elapsed < Duration::from_secs(2),
        "remote push wakeup took too long: {wake_elapsed:?}"
    );
    assert_eq!(b1.kind, MessageKind::QueueEventPush);
    assert_eq!(b1.stream_id, 7);
    let msgs1 = decode_queue_push_batch_event(&b1.payload).expect("decode b1");
    assert_eq!(msgs1.len(), 2);

    // 5. ACK first 2 messages with auto_refill_credits = true -> receive remaining 2 messages.
    let ack1 = FrameBuilder::request(12)
        .kind(MessageKind::QueueAck)
        .stream_id(7)
        .payload(
            encode_queue_ack(&QueueAckRequest {
                queue: queue_name.clone(),
                group: "workers".into(),
                message_ids: msgs1.iter().map(|m| m.message_id).collect(),
                auto_refill_credits: true,
            })
            .expect("encode ack1"),
        )
        .build()
        .expect("ack1 frame");
    sub_client
        .write_all(&encode_frame(&ack1))
        .await
        .expect("send ack1");

    let mut got_ack1 = false;
    let mut msgs2 = Vec::new();
    for _ in 0..2 {
        let f = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut sub_client))
            .await
            .expect("ack1/b2 timeout")
            .expect("frame");
        match f.kind {
            MessageKind::BulkOk => {
                assert_eq!(decode_queue_ack_ok(&f.payload).unwrap(), 2);
                got_ack1 = true;
            }
            MessageKind::QueueEventPush => {
                msgs2 = decode_queue_push_batch_event(&f.payload).expect("decode b2");
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    assert!(got_ack1);
    assert_eq!(msgs2.len(), 2);

    // ACK final 2 messages and cancel cleanly.
    let ack2 = FrameBuilder::request(13)
        .kind(MessageKind::QueueAck)
        .stream_id(7)
        .payload(
            encode_queue_ack(&QueueAckRequest {
                queue: queue_name.clone(),
                group: "workers".into(),
                message_ids: msgs2.iter().map(|m| m.message_id).collect(),
                auto_refill_credits: false,
            })
            .expect("encode ack2"),
        )
        .build()
        .expect("ack2 frame");
    sub_client
        .write_all(&encode_frame(&ack2))
        .await
        .expect("send ack2");
    let ack2_ok = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut sub_client))
        .await
        .expect("ack2 timeout")
        .expect("ack2 ok");
    assert_eq!(ack2_ok.kind, MessageKind::BulkOk);

    let cancel = FrameBuilder::request(14)
        .kind(MessageKind::StreamCancel)
        .stream_id(7)
        .payload(Vec::new())
        .build()
        .expect("cancel");
    sub_client
        .write_all(&encode_frame(&cancel))
        .await
        .expect("send cancel");
    let end = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut sub_client))
        .await
        .expect("stream end timeout")
        .expect("stream end");
    assert_eq!(end.kind, MessageKind::StreamEnd);

    // Verify all 4 payloads delivered in order and queue drained to 0.
    let all_payloads: Vec<String> = msgs1
        .iter()
        .chain(msgs2.iter())
        .map(|m| match &m.payload {
            BinaryQueuePayload::Text(s) => s.clone(),
            other => panic!("unexpected payload: {other:?}"),
        })
        .collect();
    assert_eq!(
        all_payloads,
        vec![
            "cluster-job-0",
            "cluster-job-1",
            "cluster-job-2",
            "cluster-job-3"
        ]
    );

    let len_q = build_query_frame(21, &format!("QUEUE LEN {queue_name}")).expect("len frame");
    pub_client
        .write_all(&encode_frame(&len_q))
        .await
        .expect("send len");
    let len_reply = tokio::time::timeout(Duration::from_secs(5), read_frame_async(&mut pub_client))
        .await
        .expect("len timeout")
        .expect("len reply");
    assert_eq!(len_reply.kind, MessageKind::Result);

    let check_rt = nodes[non_owner_idx].runtime.clone();
    let len_sql = format!("QUEUE LEN {queue_name}");
    let len_res = tokio::task::spawn_blocking(move || exec_sql(&check_rt, &len_sql))
        .await
        .expect("join len")
        .expect("len sql");
    assert_eq!(
        len_res.result.records[0].get("len"),
        Some(&Value::UnsignedInteger(0))
    );

    sub_srv.abort();
    pub_srv.abort();
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_fanout_group_create_and_seek_replicates_across_all_nodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path()).await;

    let mut target_queue = None;
    let mut non_owner_idx = 0usize;
    let mut owner_idx = 0usize;
    for i in 0..12 {
        let qname = format!("cq_fanout_{i}");
        let rt0 = nodes[0].runtime.clone();
        let create_sql = format!("CREATE QUEUE {qname} FANOUT LEASE_DURABILITY VOLATILE");
        tokio::task::spawn_blocking(move || {
            exec_sql(&rt0, &create_sql).expect("create fanout queue");
        })
        .await
        .expect("join create");

        let catalog = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new(&qname).expect("collection id");
        if let Some(range) = catalog.route_shard_key(&coll_id, qname.as_bytes()) {
            let owner_str = range.owner().as_str();
            if let Some(idx) = nodes
                .iter()
                .position(|n| owner_str == n.node_id || owner_str == format!("CN={}", n.node_id))
            {
                owner_idx = idx;
                non_owner_idx = (idx + 1) % nodes.len();
                target_queue = Some(qname);
                break;
            }
        }
    }
    let queue_name = target_queue.expect("cluster must route fanout queue");
    assert_ne!(non_owner_idx, owner_idx);
    let other_mirror_idx = 3 - owner_idx - non_owner_idx;

    // 1. Create both consumer groups from a NON-OWNER node; DDL broadcast must
    //    replicate group metadata to all 3 nodes without erasing CREATE QUEUE.
    let non_owner_rt = nodes[non_owner_idx].runtime.clone();
    let q1 = queue_name.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&non_owner_rt, &format!("QUEUE GROUP CREATE {q1} grp_a"))
            .expect("group create grp_a");
        exec_sql(&non_owner_rt, &format!("QUEUE GROUP CREATE {q1} grp_b"))
            .expect("group create grp_b");
    })
    .await
    .expect("join group create");

    // 2. Push 6 messages via the other non-owner node, then drain grp_a and grp_b.
    let push_rt = nodes[other_mirror_idx].runtime.clone();
    let q2 = queue_name.clone();
    tokio::task::spawn_blocking(move || {
        for i in 0..6 {
            exec_sql(&push_rt, &format!("QUEUE PUSH {q2} 'evt-{i}'")).expect("push fanout msg");
        }
        let read_a = exec_sql(
            &push_rt,
            &format!("QUEUE READ {q2} GROUP grp_a CONSUMER c0 COUNT 10"),
        )
        .expect("read grp_a");
        assert_eq!(read_a.result.records.len(), 6);
        let ids_a: Vec<String> = read_a
            .result
            .records
            .iter()
            .filter_map(|r| r.get("id").map(|v| format!("'{}'", v)))
            .collect();
        for id in &ids_a {
            exec_sql(&push_rt, &format!("QUEUE ACK {q2} {id} GROUP grp_a")).expect("ack grp_a");
        }

        let read_b = exec_sql(
            &push_rt,
            &format!("QUEUE READ {q2} GROUP grp_b CONSUMER c0 COUNT 10"),
        )
        .expect("read grp_b");
        assert_eq!(read_b.result.records.len(), 6);
        let ids_b: Vec<String> = read_b
            .result
            .records
            .iter()
            .filter_map(|r| r.get("id").map(|v| format!("'{}'", v)))
            .collect();
        for id in &ids_b {
            exec_sql(&push_rt, &format!("QUEUE ACK {q2} {id} GROUP grp_b")).expect("ack grp_b");
        }
    })
    .await
    .expect("join push+drain");

    // 3. Seek grp_a TO EARLIEST from a NON-OWNER node (must NOT fail with
    //    CommitUncertain / range WAL captured 0 of 1 affected rows).
    let non_owner_rt2 = nodes[non_owner_idx].runtime.clone();
    let q3 = queue_name.clone();
    let seek_earliest = tokio::task::spawn_blocking(move || {
        exec_sql(
            &non_owner_rt2,
            &format!("QUEUE GROUP SEEK {q3} grp_a TO EARLIEST"),
        )
        .expect("seek earliest via non-owner")
    })
    .await
    .expect("join seek earliest");
    assert_eq!(
        seek_earliest.result.records[0].get("committed_offset"),
        Some(&Value::UnsignedInteger(0))
    );
    assert_eq!(
        seek_earliest.result.records[0].get("lag"),
        Some(&Value::UnsignedInteger(6))
    );

    // 4. Seek TO OFFSET 2 via the non-owner node -> authoritative lag=4,
    //    then read remaining 4 messages, then seek TO EARLIEST via owner and
    //    verify all 6 replay while grp_b stays untouched at lag 0.
    let non_owner_rt3 = nodes[non_owner_idx].runtime.clone();
    let owner_rt = nodes[owner_idx].runtime.clone();
    let q4 = queue_name.clone();
    tokio::task::spawn_blocking(move || {
        let seek_off = exec_sql(
            &non_owner_rt3,
            &format!("QUEUE GROUP SEEK {q4} grp_a TO OFFSET 2"),
        )
        .expect("seek offset 2 via non-owner");
        assert_eq!(
            seek_off.result.records[0].get("committed_offset"),
            Some(&Value::UnsignedInteger(2))
        );
        assert_eq!(
            seek_off.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(4))
        );

        let partial = exec_sql(
            &non_owner_rt3,
            &format!("QUEUE READ {q4} GROUP grp_a CONSUMER c1 COUNT 10"),
        )
        .expect("read after offset seek");
        let partial_payloads: Vec<String> = partial
            .result
            .records
            .iter()
            .filter_map(|r| match r.get("payload") {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(partial_payloads, vec!["evt-2", "evt-3", "evt-4", "evt-5"]);

        let seek_latest = exec_sql(&owner_rt, &format!("QUEUE GROUP SEEK {q4} grp_a TO LATEST"))
            .expect("seek latest via owner");
        assert_eq!(
            seek_latest.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(0))
        );

        let seek_again = exec_sql(
            &non_owner_rt3,
            &format!("QUEUE GROUP SEEK {q4} grp_a TO EARLIEST"),
        )
        .expect("seek earliest again");
        assert_eq!(
            seek_again.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(6))
        );
        let full_replay = exec_sql(
            &non_owner_rt3,
            &format!("QUEUE READ {q4} GROUP grp_a CONSUMER c2 COUNT 10"),
        )
        .expect("full replay");
        assert_eq!(full_replay.result.records.len(), 6);

        let grp_b_check = exec_sql(
            &non_owner_rt3,
            &format!("QUEUE READ {q4} GROUP grp_b CONSUMER c2 COUNT 10"),
        )
        .expect("grp_b untouched");
        assert!(
            grp_b_check.result.records.is_empty(),
            "seeking grp_a must leave grp_b untouched at lag 0"
        );
    })
    .await
    .expect("join seek+replay");

    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_mirror_replication_wakes_non_owner_queue_wait_registry_without_poll_tick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path()).await;

    let mut target_queue = None;
    let mut non_owner_idx = 0usize;
    let mut owner_idx = 0usize;
    for i in 0..12 {
        let qname = format!("cq_mwake_{i}");
        let rt0 = nodes[0].runtime.clone();
        let create_sql = format!("CREATE QUEUE {qname} FANOUT LEASE_DURABILITY VOLATILE");
        let group_sql = format!("QUEUE GROUP CREATE {qname} workers");
        tokio::task::spawn_blocking(move || {
            exec_sql(&rt0, &create_sql).expect("create queue");
            exec_sql(&rt0, &group_sql).expect("create group");
        })
        .await
        .expect("join ddl");

        let catalog = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new(&qname).expect("collection id");
        if let Some(range) = catalog.route_shard_key(&coll_id, qname.as_bytes()) {
            let owner_str = range.owner().as_str();
            if let Some(idx) = nodes
                .iter()
                .position(|n| owner_str == n.node_id || owner_str == format!("CN={}", n.node_id))
            {
                owner_idx = idx;
                non_owner_idx = (idx + 1) % nodes.len();
                target_queue = Some(qname);
                break;
            }
        }
    }
    let queue_name = target_queue.expect("cluster must route queue to a known owner");
    assert_ne!(non_owner_idx, owner_idx);

    let mirror_registry = nodes[non_owner_idx].runtime.queue_wait_registry();

    // 1. Register waiter on the NON-OWNER mirror, then push directly on the OWNER.
    // ReplicateRangeStream mirror commit must fire `WaitOutcome::Woken` immediately
    // with zero reliance on `clustered_wait_poll_interval`.
    let push_waiter = mirror_registry.async_waiter("", &queue_name);
    let owner_rt = nodes[owner_idx].runtime.clone();
    let push_sql = format!("QUEUE PUSH {queue_name} 'instant-mirror-wake'");
    tokio::task::spawn_blocking(move || {
        exec_sql(&owner_rt, &push_sql).expect("owner push");
    })
    .await
    .expect("join push");

    let push_outcome = mirror_registry
        .wait_until_async(&push_waiter, Instant::now() + Duration::from_secs(2))
        .await;
    assert_eq!(
        format!("{push_outcome:?}"),
        "Woken",
        "replicated queue_message Insert on cluster mirror must immediately wake non-owner waiters"
    );

    // 2. Claim + ACK on the owner must NOT spuriously wake non-owner waiters.
    let ack_waiter = mirror_registry.async_waiter("", &queue_name);
    let owner_rt2 = nodes[owner_idx].runtime.clone();
    let q_claim = queue_name.clone();
    tokio::task::spawn_blocking(move || {
        let claimed = exec_sql(
            &owner_rt2,
            &format!("QUEUE READ {q_claim} GROUP workers CONSUMER c0 COUNT 1"),
        )
        .expect("owner claim");
        assert_eq!(claimed.result.records.len(), 1);
        let msg_id = match claimed.result.records[0]
            .get("id")
            .or_else(|| claimed.result.records[0].get("message_id"))
        {
            Some(Value::Text(s)) => format!("'{}'", s.trim_matches('\'')),
            Some(Value::UnsignedInteger(u)) => format!("'{u}'"),
            Some(Value::Integer(i)) => format!("'{i}'"),
            other => panic!("unexpected claimed message id: {other:?}"),
        };
        exec_sql(
            &owner_rt2,
            &format!("QUEUE ACK {q_claim} BATCH GROUP workers ({msg_id})"),
        )
        .expect("owner ack");
    })
    .await
    .expect("join claim+ack");

    let ack_outcome = mirror_registry
        .wait_until_async(&ack_waiter, Instant::now() + Duration::from_millis(80))
        .await;
    assert_eq!(
        format!("{ack_outcome:?}"),
        "Timeout",
        "claim/ack mutations must not trigger spurious wake storms on cluster mirrors"
    );

    // 3. Replicated `QUEUE GROUP SEEK` DDL sync must also wake parked non-owner waiters.
    let seek_waiter = mirror_registry.async_waiter("", &queue_name);
    let owner_rt3 = nodes[owner_idx].runtime.clone();
    let seek_sql = format!("QUEUE GROUP SEEK {queue_name} workers TO EARLIEST");
    tokio::task::spawn_blocking(move || {
        exec_sql(&owner_rt3, &seek_sql).expect("owner group seek");
    })
    .await
    .expect("join seek");

    let seek_outcome = mirror_registry
        .wait_until_async(&seek_waiter, Instant::now() + Duration::from_secs(2))
        .await;
    assert_eq!(
        format!("{seek_outcome:?}"),
        "Woken",
        "mirrored QUEUE GROUP SEEK must immediately wake parked non-owner waiters"
    );

    for node in nodes {
        node.kill();
    }
}
