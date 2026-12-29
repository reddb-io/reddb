//! End-to-end tests over real gRPC TCP sockets for zero-restart hot failover
//! (`Replica -> Primary` / `Primary -> Replica`) and zero-restart online
//! `SwapDb` rebootstrap.

use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
use reddb_server::{
    GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime, StorageDeployPreset,
};
use reddb_types::Value;

async fn wait_for_port(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    panic!("gRPC server did not come up on port {port}");
}

fn spawn_grpc(runtime: RedDBRuntime) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: false,
        ..AuthConfig::default()
    }));
    let server = RedDBGrpcServer::with_options(
        runtime,
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{port}"),
            tls: None,
        },
        auth,
    );
    let task = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    (port, task)
}

async fn wait_until_count(runtime: &RedDBRuntime, sql: &str, expected: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(res) = runtime.execute_query(sql) {
            if res.result.records.len() == expected {
                return;
            }
        }
        if Instant::now() >= deadline {
            let actual = runtime
                .execute_query(sql)
                .map(|r| r.result.records.len())
                .unwrap_or(0);
            panic!("timed out waiting for {expected} rows on `{sql}`, got {actual}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_replica_restores_health_without_waiting_for_a_new_write() {
    let primary = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    let (port, task) = spawn_grpc(primary);
    wait_for_port(port).await;

    // Drop live sockets after startup, keeping the same idle primary and slot.
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", proxy.local_addr().unwrap());
    let cut = Arc::new(tokio::sync::Notify::new());
    let trigger = Arc::clone(&cut);
    let relay = tokio::spawn(async move {
        let mut sockets = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = cut.notified() => sockets.abort_all(),
                accepted = proxy.accept() => {
                    let (mut down, _) = accepted.unwrap();
                    sockets.spawn(async move {
                        let mut up = tokio::net::TcpStream::connect(("127.0.0.1", port))
                            .await
                            .unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut down, &mut up).await;
                    });
                }
            }
        }
    });
    let replica = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_replication(ReplicationConfig::replica(endpoint)),
        )
        .expect("replica")
    })
    .await
    .unwrap();
    let wait_healthy = async |expected: u64| {
        tokio::time::timeout(Duration::from_secs(8), async {
            while replica.replication_reconnects_count() != expected
                || replica.replica_apply_health().as_deref() != Some("healthy")
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("idle replica must confirm the link before the 30s WAL wait");
    };
    wait_healthy(0).await;
    // A cut between two requests goes unnoticed: the next one just opens a new
    // connection. Cut again until one hits the request that waits for data.
    let cut_until_noticed = async {
        loop {
            if replica.replication_reconnects_count() == 0
                && replica.replica_apply_health().as_deref() == Some("healthy")
            {
                trigger.notify_one();
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    };
    tokio::select! {
        () = wait_healthy(1) => {}
        () = cut_until_noticed => {}
    }
    relay.abort();
    task.abort();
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

/// `SERIAL` on a server that was a replica goes on where the old primary was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_former_replica_goes_on_with_the_numbers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = |name: &str, replication| {
        RedDBOptions::persistent(dir.path().join(name))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile")
            .with_replication(replication)
    };
    let primary = RedDBRuntime::with_options(options("a.rdb", ReplicationConfig::primary()))
        .expect("primary");
    let (port, task) = spawn_grpc(primary.clone());
    wait_for_port(port).await;
    let mut follow = ReplicationConfig::replica(format!("http://127.0.0.1:{port}"));
    follow.poll_interval_ms = 20;
    let follower = options("b.rdb", follow);
    let replica = tokio::task::spawn_blocking(|| RedDBRuntime::with_options(follower))
        .await
        .expect("join")
        .expect("replica");
    for sql in [
        "CREATE TABLE numbers (id SERIAL PRIMARY KEY, x TEXT)",
        "CREATE TABLE indexed (id SERIAL PRIMARY KEY, x TEXT)",
        "CREATE INDEX indexed_id ON indexed (id) USING BTREE",
    ] {
        primary.execute_query(sql).expect("definition");
    }
    let tables = ["numbers", "indexed"];
    for table in tables {
        for _ in 0..5 {
            primary
                .execute_query(&format!("INSERT INTO {table} (x) VALUES ('before')"))
                .expect("insert");
        }
        let sql = format!("SELECT id FROM {table}");
        wait_until_count(&replica, &sql, 5, Duration::from_secs(10)).await;
    }
    let applied = replica.db().store();
    let applied = match applied.get_config("replication.last_applied_lsn") {
        Some(Value::UnsignedInteger(lsn)) => lsn,
        Some(Value::Integer(lsn)) => lsn as u64,
        other => panic!("{other:?}"),
    };
    task.abort();
    replica
        .promote_to_primary_in_process("node-b", 2, applied)
        .expect("promotion");
    let expected: Vec<_> = (1..=7).map(Value::Integer).collect();
    for table in tables {
        for _ in 0..2 {
            replica
                .execute_query(&format!("INSERT INTO {table} (x) VALUES ('after')"))
                .expect("the number is new");
        }
        let rows = replica
            .execute_query(&format!("SELECT id FROM {table} ORDER BY id"))
            .expect("rows");
        let ids = rows.result.records.iter().map(|row| row.get("id"));
        let ids: Vec<_> = ids.collect();
        assert_eq!(ids, expected.iter().map(Some).collect::<Vec<_>>());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_grpc_hot_promotion_switches_roles_and_replicates_without_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path_a = dir.path().join("node_a.rdb");
    let path_b = dir.path().join("node_b.rdb");

    let node_a = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path_a)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile a")
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("boot primary A");
    let (port_a, task_a) = spawn_grpc(node_a.clone());
    wait_for_port(port_a).await;

    let mut rep_b_cfg = ReplicationConfig::replica(format!("http://127.0.0.1:{port_a}"));
    rep_b_cfg.poll_interval_ms = 20;
    let node_b_path = path_b.clone();
    let node_b = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&node_b_path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("profile b")
                .with_replication(rep_b_cfg),
        )
        .expect("boot replica B")
    })
    .await
    .expect("join replica B boot");
    // Mount gRPC on Node B BEFORE promotion — proving the exact same live gRPC
    // listener serves StreamWalRecords/AckReplicaLsn immediately after hot-promote!
    let (port_b, task_b) = spawn_grpc(node_b.clone());
    wait_for_port(port_b).await;

    node_a
        .execute_query("CREATE TABLE failover_items (id INT PRIMARY KEY, phase TEXT)")
        .expect("create table on A");
    for i in 1..=10 {
        node_a
            .execute_query(&format!(
                "INSERT INTO failover_items (id, phase) VALUES ({i}, 'before')"
            ))
            .expect("insert before failover");
    }
    assert_logged_in_current_timeline(&node_a, 1).await;

    // Wait for B to catch up to A via live gRPC WAL stream.
    wait_until_count(
        &node_b,
        "SELECT id FROM failover_items",
        10,
        Duration::from_secs(10),
    )
    .await;
    let b_applied = match node_b
        .db()
        .store()
        .get_config("replication.last_applied_lsn")
    {
        Some(Value::UnsignedInteger(v)) => v,
        Some(Value::Integer(v)) => v as u64,
        other => panic!("unexpected applied lsn: {other:?}"),
    };
    assert!(b_applied >= 10);

    assert!(
        node_b.execute_query("CHECKPOINT 'on the replica'").is_err(),
        "a replica must not write its own checkpoints"
    );

    // 1) Hot-promote Replica B to Primary at term=2 WITHOUT restarting B or its gRPC server!
    let promoted = node_b
        .promote_to_primary_in_process("node-b", 2, b_applied)
        .expect("hot promote B");
    assert_eq!(promoted.term, 2);
    assert_eq!(promoted.timeline, reddb_file::TimelineId(2));
    assert!(!node_b.is_replica());

    // 2) Hot-demote old Primary A to Replica following B at term=2 WITHOUT restarting A!
    let demoted = node_a
        .demote_to_replica_in_process(format!("http://127.0.0.1:{port_b}"), 2)
        .expect("hot demote A");
    assert_eq!(demoted.term, 2);
    assert!(node_a.is_replica());
    assert!(
        node_a
            .execute_query("INSERT INTO failover_items (id, phase) VALUES (999, 'fenced')")
            .is_err(),
        "demoted ex-primary must reject writes immediately"
    );

    node_b
        .execute_query("CHECKPOINT 'after the takeover'")
        .expect("checkpoint on promoted primary B");
    assert!(
        node_a
            .execute_query("CHECKPOINT 'on the old primary'")
            .is_err(),
        "a demoted ex-primary must not write its own checkpoints"
    );

    // 3) Write 10 new rows on promoted Primary B (term=2, timeline=2).
    for i in 11..=20 {
        node_b
            .execute_query(&format!(
                "INSERT INTO failover_items (id, phase) VALUES ({i}, 'after')"
            ))
            .expect("insert on promoted primary B");
    }
    assert_logged_in_current_timeline(&node_b, 2).await;

    // 4) Old Primary A (now Replica following B) automatically receives all 10 new rows!
    wait_until_count(
        &node_a,
        "SELECT id FROM failover_items",
        20,
        Duration::from_secs(10),
    )
    .await;
    let after_rows = node_a
        .execute_query("SELECT id FROM failover_items WHERE phase = 'after'")
        .expect("query phase=after on demoted A");
    assert_eq!(after_rows.result.records.len(), 10);
    assert_eq!(node_a.current_replication_term(), 2);

    // 5) The old primary takes over again: a new timeline, also in the log.
    let applied = node_a.current_durable_logical_lsn();
    let again = node_a
        .promote_to_primary_in_process("node-a", 3, applied)
        .expect("promote A again");
    node_a
        .execute_query("INSERT INTO failover_items (id, phase) VALUES (21, 'again')")
        .expect("insert on A after its second promotion");
    assert_logged_in_current_timeline(&node_a, again.timeline.0).await;
    task_a.abort();
    task_b.abort();
    drop((node_a, node_b));

    // 6) After a restart it stays on that timeline.
    let node_a = tokio::task::spawn_blocking(move || {
        // Background work of the dropped runtime may hold the file a little longer.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let opened = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path_a)
                    .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                    .expect("profile a")
                    .with_replication(ReplicationConfig::primary()),
            );
            match opened {
                Err(error)
                    if error.to_string().contains("Database is locked")
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(20));
                }
                opened => break opened.expect("restart A as primary"),
            }
        }
    })
    .await
    .expect("join restart of A");
    node_a
        .execute_query("INSERT INTO failover_items (id, phase) VALUES (22, 'restart')")
        .expect("insert after the restart");
    assert_logged_in_current_timeline(&node_a, again.timeline.0).await;
}

fn run(runtime: &RedDBRuntime, sql: &str) -> reddb_server::RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn texts(result: &reddb_server::RuntimeQueryResult, column: &str) -> Vec<String> {
    let mut texts: Vec<_> = result
        .result
        .records
        .iter()
        .filter_map(|record| record.get(column))
        .filter_map(|value| value.as_text().map(str::to_string))
        .collect();
    texts.sort();
    texts
}

fn take(runtime: &RedDBRuntime, queue: &str, count: usize) -> Vec<String> {
    let sql = format!("QUEUE READ {queue} GROUP g CONSUMER c COUNT {count}");
    texts(&run(runtime, &sql), "message_id")
}

fn in_transaction(runtime: &RedDBRuntime, end: &str, statements: impl FnOnce()) {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    set_current_connection_id(9500);
    run(runtime, "BEGIN");
    statements();
    run(runtime, end);
    clear_current_connection_id();
}

type QueueStep = fn(&RedDBRuntime, &str);

/// Each starts with six messages in the queue and an empty queue `<queue>_to`.
const QUEUE_STEPS: &[(&str, QueueStep)] = &[
    ("read", |rt, queue| {
        take(rt, queue, 2);
    }),
    ("ack", |rt, queue| {
        for id in &take(rt, queue, 3)[..2] {
            run(rt, &format!("QUEUE ACK {queue} GROUP g '{id}'"));
        }
    }),
    // One wrong id: nothing changes, so nothing may be sent either.
    ("refused_ack", |rt, queue| {
        let ids = take(rt, queue, 2);
        let sql = format!(
            "QUEUE ACK {queue} BATCH GROUP g ('{}', '999999999')",
            ids[0]
        );
        assert!(rt.execute_query(&sql).is_err(), "{sql}");
    }),
    ("claim", |rt, queue| {
        take(rt, queue, 2);
        std::thread::sleep(Duration::from_millis(5));
        run(
            rt,
            &format!("QUEUE CLAIM {queue} GROUP g CONSUMER other MIN_IDLE 1"),
        );
    }),
    ("pop", |rt, queue| {
        run(rt, &format!("QUEUE POP {queue} COUNT 2"));
    }),
    ("purge", |rt, queue| {
        run(rt, &format!("QUEUE PURGE {queue}"));
    }),
    ("truncate", |rt, queue| {
        run(rt, &format!("TRUNCATE QUEUE {queue}"));
    }),
    ("move", |rt, queue| {
        run(
            rt,
            &format!("QUEUE MOVE FROM {queue} TO {queue}_to LIMIT 2"),
        );
    }),
    ("move_in_transaction", |rt, queue| {
        in_transaction(rt, "COMMIT", || {
            run(
                rt,
                &format!("QUEUE MOVE FROM {queue} TO {queue}_to LIMIT 2"),
            );
        });
    }),
    // The messages stay in work on both sides, not only on the replica.
    ("ack_rolled_back", |rt, queue| {
        let ids = take(rt, queue, 3);
        if queue.ends_with("fanout") {
            return; // Refused in a transaction.
        }
        in_transaction(rt, "ROLLBACK", || {
            for id in &ids[..2] {
                run(rt, &format!("QUEUE ACK {queue} GROUP g '{id}'"));
            }
        });
    }),
    ("move_rolled_back", |rt, queue| {
        in_transaction(rt, "ROLLBACK", || {
            run(
                rt,
                &format!("QUEUE MOVE FROM {queue} TO {queue}_to LIMIT 2"),
            );
        });
    }),
    ("push_once", |rt, queue| {
        run(rt, &format!("QUEUE PUSH {queue} 'msg-6' DEDUP 'key'"));
    }),
    ("push_once_in_transaction", |rt, queue| {
        in_transaction(rt, "COMMIT", || {
            run(rt, &format!("QUEUE PUSH {queue} 'msg-6' DEDUP 'key'"));
        });
    }),
];

/// Every queue command that stores or removes something must reach the replica.
/// After a takeover no message may be missing, and none may come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_every_queue_command_and_delivers_the_same_after_a_takeover() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = |name: &str, replication: ReplicationConfig| {
        RedDBOptions::persistent(dir.path().join(name))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile")
            .with_replication(replication)
    };
    let primary = RedDBRuntime::with_options(options("primary.rdb", ReplicationConfig::primary()))
        .expect("primary");
    let (port, task) = spawn_grpc(primary.clone());
    wait_for_port(port).await;
    let mut follow = ReplicationConfig::replica(format!("http://127.0.0.1:{port}"));
    follow.poll_interval_ms = 20;
    let replica_options = options("replica.rdb", follow);
    let replica = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(replica_options).expect("replica")
    })
    .await
    .expect("join replica boot");

    let mut queues = Vec::new();
    for (kind, fanout, versioned) in [
        ("work", "", false),
        ("versioned_work", "", true),
        ("fanout", "FANOUT", false),
        ("versioned_fanout", "FANOUT", true),
    ] {
        for (step, apply) in QUEUE_STEPS {
            let queue = format!("{step}_{kind}");
            for name in [&queue, &format!("{queue}_to")] {
                run(
                    &primary,
                    &format!("CREATE QUEUE {name} {fanout} LOCK_DEADLINE_MS 900000"),
                );
                if versioned {
                    run(
                        &primary,
                        &format!("ALTER TABLE {name} SET VERSIONED = true"),
                    );
                }
                run(&primary, &format!("QUEUE GROUP CREATE {name} g"));
            }
            for number in 0..6 {
                run(&primary, &format!("QUEUE PUSH {queue} 'msg-{number}'"));
            }
            apply(&primary, &queue);
            queues.push(queue);
        }
    }

    let head = primary.primary_logical_head_lsn();
    let deadline = Instant::now() + Duration::from_secs(60);
    let applied = loop {
        let applied = match replica
            .db()
            .store()
            .get_config("replication.last_applied_lsn")
        {
            Some(Value::UnsignedInteger(lsn)) => lsn,
            Some(Value::Integer(lsn)) => lsn as u64,
            _ => 0,
        };
        if applied >= head {
            break applied;
        }
        assert!(
            Instant::now() < deadline,
            "the replica is at {applied} of {head}: {:?}",
            replica.replica_apply_health()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    let mut different = Vec::new();
    let mut compare = |what: String, on_primary: Vec<String>, on_replica: Vec<String>| {
        if on_primary != on_replica {
            different.push(format!(
                "{what}: primary {on_primary:?}, replica {on_replica:?}"
            ));
        }
    };
    for queue in &queues {
        for name in [queue, &format!("{queue}_to")] {
            let held = |rt| texts(&run(rt, &format!("QUEUE PEEK {name} 50")), "payload");
            if queue.starts_with("move") {
                let count = match (queue.starts_with("move_rolled_back"), name == queue) {
                    (true, source) => 6 * usize::from(source),
                    (false, true) => 4,
                    (false, false) => 2,
                };
                assert_eq!(held(&primary).len(), count, "{name} on the primary");
            }
            compare(format!("{name} holds"), held(&primary), held(&replica));
            let taken = |rt| {
                let sql = format!("QUEUE PENDING {name} GROUP g");
                texts(&run(rt, &sql), "message_id")
            };
            compare(format!("{name} in work"), taken(&primary), taken(&replica));
        }
    }

    replica
        .promote_to_primary_in_process("replica", 2, applied)
        .expect("takeover");
    for queue in &queues {
        for name in [queue, &format!("{queue}_to")] {
            let next = |rt| {
                if queue.starts_with("push_once") && name == queue {
                    run(rt, &format!("QUEUE PUSH {name} 'again' DEDUP 'key'"));
                }
                let sql = format!("QUEUE READ {name} GROUP g CONSUMER new COUNT 50");
                texts(&run(rt, &sql), "payload")
            };
            compare(format!("{name} delivers"), next(&primary), next(&replica));
        }
    }
    assert!(
        different.is_empty(),
        "{} differences:\n{}",
        different.len(),
        different.join("\n")
    );
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_grpc_online_swapdb_rebootstrap_recovers_lagging_replica_without_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");

    let mut primary_cfg = ReplicationConfig::primary();
    primary_cfg.slot_retention_max_lag_lsn = 5;
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&primary_path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("primary profile")
            .with_replication(primary_cfg),
    )
    .expect("boot primary");
    let (primary_port, primary_task) = spawn_grpc(primary.clone());
    wait_for_port(primary_port).await;

    let mut replica_cfg = ReplicationConfig::replica(format!("http://127.0.0.1:{primary_port}"));
    replica_cfg.poll_interval_ms = 20;
    let replica_boot_path = replica_path.clone();
    let replica = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_boot_path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("replica profile")
                .with_replication(replica_cfg),
        )
        .expect("boot replica")
    })
    .await
    .expect("join replica boot");

    primary
        .execute_query("CREATE TABLE swap_items (id INT PRIMARY KEY, batch TEXT)")
        .expect("create table");
    primary
        .execute_query("INSERT INTO swap_items (id, batch) VALUES (1, 'initial')")
        .expect("insert 1");
    wait_until_count(
        &replica,
        "SELECT id FROM swap_items",
        1,
        Duration::from_secs(10),
    )
    .await;

    // Pause replica briefly by demoting/re-pointing to an unreachable port so
    // it falls behind the primary's 5-LSN retention horizon, then advance primary.
    replica
        .demote_to_replica_in_process("http://127.0.0.1:1".into(), 1)
        .expect("park replica briefly");

    for i in 2..=20 {
        primary
            .execute_query(&format!(
                "INSERT INTO swap_items (id, batch) VALUES ({i}, 'missed-gap')"
            ))
            .expect("insert gap row");
    }
    // Force retention enforcement & WAL prune past the replica's old LSN.
    let repl = primary.primary_replication().expect("primary repl");
    let head = repl.current_logical_lsn();
    repl.prune_retained_wal_through(head)
        .expect("prune primary wal past lagging slot");

    // Re-point the EXACT SAME live replica runtime back to primary (ZERO restart!).
    replica
        .demote_to_replica_in_process(format!("http://127.0.0.1:{primary_port}"), 1)
        .expect("reconnect replica to primary");

    // Replica must automatically detect slot invalidation / WAL gap, download
    // chunked basebackup, execute online SwapDb cutover, and converge to all 20 rows!
    wait_until_count(
        &replica,
        "SELECT id FROM swap_items",
        20,
        Duration::from_secs(20),
    )
    .await;

    // Now write 5 MORE rows after the online swap to prove WAL streaming resumed seamlessly!
    for i in 21..=25 {
        primary
            .execute_query(&format!(
                "INSERT INTO swap_items (id, batch) VALUES ({i}, 'post-swap')"
            ))
            .expect("insert post-swap row");
    }
    wait_until_count(
        &replica,
        "SELECT id FROM swap_items",
        25,
        Duration::from_secs(10),
    )
    .await;
    assert!(!replica.is_rebootstrapping());
    let post = replica
        .execute_query("SELECT id FROM swap_items WHERE batch = 'post-swap'")
        .expect("post-swap rows visible");
    assert_eq!(post.result.records.len(), 5);

    primary_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primary_replica_replicates_all_five_aux_models_at_identical_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let primary_path = dir.path().join("primary_aux.rdb");
    let replica_path = dir.path().join("replica_aux.rdb");

    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary boots");
    let (primary_port, primary_task) = spawn_grpc(primary.clone());
    wait_for_port(primary_port).await;

    let mut replica_cfg = ReplicationConfig::replica(format!("http://127.0.0.1:{primary_port}"));
    replica_cfg.poll_interval_ms = 20;
    let replica = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path).with_replication(replica_cfg),
        )
        .expect("replica boots")
    })
    .await
    .expect("join replica boot");

    // Mutate all 5 auxiliary models on Primary: Config, Queue, HLL, Sketch, Filter.
    for q in [
        "PUT CONFIG preferencias moeda = 'BRL'",
        "PUT CONFIG preferencias idioma = 'pt-BR'",
        "ROTATE CONFIG preferencias moeda = 'USD'",
        "CREATE QUEUE expedicao",
        "QUEUE PUSH expedicao '{\"order\":1}'",
        "QUEUE PUSH expedicao '{\"order\":2}'",
        "QUEUE PUSH expedicao '{\"order\":3}'",
        "CREATE HLL clientes_unicos",
        "HLL ADD clientes_unicos 'c1' 'c2' 'c3' 'c4' 'c5'",
        "CREATE SKETCH popularidade",
        "SKETCH ADD popularidade 'racao' 7",
        "SKETCH ADD popularidade 'petisco' 3",
        "CREATE FILTER processados CAPACITY 1000",
        "FILTER ADD processados 'pedido-42'",
        "FILTER ADD processados 'pedido-99'",
    ] {
        primary
            .execute_query(q)
            .unwrap_or_else(|err| panic!("primary query `{q}` failed: {err}"));
    }
    // Also exercise Queue POP (delete) and Filter DELETE so removals replicate too.
    primary
        .execute_query("QUEUE POP expedicao")
        .expect("primary queue pop");
    primary
        .execute_query("FILTER DELETE processados 'pedido-99'")
        .expect("primary filter delete");

    let target_lsn = primary.primary_logical_head_lsn();
    assert!(
        target_lsn > 0,
        "aux model writes must advance primary logical LSN"
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if replica.current_durable_logical_lsn() >= target_lsn {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for replica LSN {} to reach primary LSN {}",
            replica.current_durable_logical_lsn(),
            target_lsn
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let cfg = replica
        .execute_query("GET CONFIG preferencias moeda")
        .expect("replica config get");
    assert_eq!(
        cfg.result.records[0]
            .get("value")
            .expect("config value")
            .display_string()
            .trim_matches('\''),
        "USD"
    );
    let cfg_lang = replica
        .execute_query("GET CONFIG preferencias idioma")
        .expect("replica config idioma");
    assert_eq!(
        cfg_lang.result.records[0]
            .get("value")
            .expect("idioma value")
            .display_string()
            .trim_matches('\''),
        "pt-BR"
    );

    let qlen = replica
        .execute_query("QUEUE LEN expedicao")
        .expect("replica queue len");
    assert_eq!(
        qlen.result.records[0]
            .get("len")
            .expect("queue len")
            .display_string(),
        "2"
    );

    let hll = replica
        .execute_query("HLL COUNT clientes_unicos")
        .expect("replica hll count");
    assert_eq!(
        hll.result.records[0]
            .get("count")
            .expect("hll count")
            .display_string(),
        "5"
    );

    let sketch = replica
        .execute_query("SKETCH COUNT popularidade 'racao'")
        .expect("replica sketch count");
    assert_eq!(
        sketch.result.records[0]
            .get("estimate")
            .expect("sketch estimate")
            .display_string(),
        "7"
    );

    let filter_present = replica
        .execute_query("FILTER CHECK processados 'pedido-42'")
        .expect("replica filter check present");
    assert_eq!(
        filter_present.result.records[0]
            .get("exists")
            .expect("filter exists")
            .display_string(),
        "true"
    );
    let filter_deleted = replica
        .execute_query("FILTER CHECK processados 'pedido-99'")
        .expect("replica filter check deleted");
    assert_eq!(
        filter_deleted.result.records[0]
            .get("exists")
            .expect("filter deleted exists")
            .display_string(),
        "false"
    );

    primary_task.abort();
}
