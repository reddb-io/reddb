//! Interrupt one real mirror stream. The other shipper and the SQL client
//! run normally. Only the child issues an INSERT, once per fresh directory.

use crate::api::DurabilityMode;
use crate::auth::{AuthConfig, AuthStore};
use crate::cluster::live_coordinator::*;
use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
use crate::replication::FailoverProfile;
use std::path::Path;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const CHILD: &str = "REDDB_TEST_FRAGMENT_RESTART_DIR";
const CUT: &str = "REDDB_TEST_FRAGMENT_RESTART_CUT";
const TARGET: usize = 1; // Keep the leader and the owner on the normal write path.
const POLICY: CommitPolicy = CommitPolicy::AckN(2);
const ROWS: i64 = 5000;
const TABLE: &str = "kept";
const NODES: [&str; 3] = ["n1", "n2", "n3"];

// The parent owns the directory across process exit. No background elections,
// repair loop, proxy links or fixture writes on reopen.
struct Cluster {
    runtimes: Vec<RedDBRuntime>,
    coords: Vec<Arc<LiveClusterCoordinator>>,
    sups: Vec<Arc<SupervisorNode>>,
    servers: Vec<tokio::task::JoinHandle<()>>,
}

impl Cluster {
    fn open(root: &Path) -> Self {
        let listeners = NODES.map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let urls = listeners
            .each_ref()
            .map(|l| format!("http://{}", l.local_addr().unwrap()));
        let mut cluster = Self {
            runtimes: Vec::new(),
            coords: Vec::new(),
            sups: Vec::new(),
            servers: Vec::new(),
        };
        for (i, listener) in listeners.into_iter().enumerate() {
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(root.join(format!("{}.rdb", NODES[i])))
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .unwrap(),
            )
            .unwrap();
            let peers: Vec<_> = NODES
                .iter()
                .zip(&urls)
                .map(|(&id, url)| ClusterPeerInfo::data(id, url, "", ""))
                .collect();
            let sup_cfg = SupervisorConfig::from_failover_profile(
                NODES[i],
                &urls[i],
                peers
                    .iter()
                    .map(ClusterPeerInfo::to_supervisor_peer)
                    .collect(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_timings(3_600_000, 3_600_000, 60, 15_000, 2_500);
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let cfg = ClusterConfig::new("fragment-restart", NODES[i], &urls[i], "", "", peers)
                .with_default_commit_policy(POLICY);
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .unwrap();
            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: listener.local_addr().unwrap().to_string(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            cluster.servers.push(tokio::spawn(async move {
                server.serve_on(listener).await.unwrap();
            }));
            cluster.runtimes.push(rt);
            cluster.coords.push(coord);
            cluster.sups.push(sup);
        }
        cluster
    }

    fn placement() -> ClusterCatalogEvent {
        ClusterCatalogEvent::EstablishCollection {
            collection: TABLE.into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership {
                collection: TABLE.into(),
                range_id: 1,
                slot_start: 0,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                owner_id: NODES[2].into(),
                hot_mirror_replicas: vec![NODES[0].into(), NODES[1].into()],
                replication_factor: 3,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            }],
            time_bucket_ns: None,
        }
    }

    async fn elect(&self) {
        let _ = self.sups[0].run_election_round().await;
        assert!(self.sups[0].is_control_leader());
        for _ in 0..3 {
            self.sups[0].broadcast_heartbeat_once().await;
        }
        assert!(self.sups[2].has_valid_cluster_lease());
    }

    fn check_placement(&self) {
        for coord in &self.coords {
            coord.sync_from_supervisor_log();
            let catalog = coord.catalog_snapshot();
            let range = catalog
                .range(&CollectionId::new(TABLE).unwrap(), RangeId::new(1))
                .unwrap();
            assert_eq!(node_id_from_identity(range.owner()), NODES[2]);
            assert_eq!(range.epoch().value(), 1);
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for sup in &self.sups {
            sup.stop();
        }
        for server in &self.servers {
            server.abort();
        }
        for rt in &self.runtimes {
            rt.detach_cluster_coordinator();
        }
    }
}

fn value(id: i64) -> i64 {
    id * 17 + 3
}

// Read each physical copy, including paged rows. Keep duplicates visible.
fn check_rows(cluster: &Cluster, cut: bool, phase: &str) {
    let expected: Vec<_> = (1..=ROWS).map(|id| (id, value(id))).collect();
    let mut differences = Vec::new();
    for (i, rt) in cluster.runtimes.iter().enumerate() {
        let table = rt.db().store().get_collection(TABLE).expect("stored table");
        let want = if cut && i == TARGET {
            &[][..]
        } else {
            &expected[..]
        };
        // The ordinary scan's limit is bytes. Stop the visitor on the first
        // extra row, including row one when the interrupted holder must be empty.
        let limit = want.len() + 1;
        let mut rows = Vec::with_capacity(limit);
        table
            .try_scan_for_each_with_metadata(None, |entity, _| {
                let row = entity.data.as_row().expect("stored row");
                let field = |name| match row.get_field(name) {
                    Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                    Some(Value::UnsignedInteger(n)) => i64::try_from(*n).unwrap(),
                    other => panic!("{} {phase}: invalid {name} {other:?}", NODES[i]),
                };
                rows.push((field("id"), field("v")));
                rows.len() < limit
            })
            .unwrap();
        rows.sort_unstable();
        let at = rows.iter().zip(want).take_while(|(a, b)| a == b).count();
        eprintln!(
            "{} {phase}: {}{} rows, {} expected",
            NODES[i],
            if rows.len() == limit { "at least " } else { "" },
            rows.len(),
            want.len()
        );
        if rows.len() != want.len() || at != want.len() {
            differences.push((NODES[i], at, rows.get(at).copied(), want.get(at).copied()));
        }
    }
    assert!(
        differences.is_empty(),
        "{phase}: (holder, index, actual, expected) {differences:?}"
    );
}

async fn write_once(root: &Path, cut: bool) {
    std::fs::File::create_new(root.join("attempt")).expect("never replay an uncertain INSERT");
    let cluster = Cluster::open(root);
    for rt in &cluster.runtimes {
        let _local = LocalExecGuard::enter();
        rt.execute_query(&format!("CREATE TABLE {TABLE} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
    }
    cluster.elect().await;
    // Persist placement so attach_runtime exercises real restart fencing.
    let leader = &cluster.sups[0];
    let proposal = leader
        .propose_to_leader(
            DurableControlPlaneKind::OwnershipTransition,
            serde_json::to_vec(&Cluster::placement()).unwrap(),
        )
        .await
        .unwrap();
    assert!(proposal.committed, "{}", proposal.error);
    for _ in 0..3 {
        leader.broadcast_heartbeat_once().await;
    }
    cluster.check_placement();
    let owner = Arc::clone(&cluster.coords[2]);
    let addr = owner.peer_info(NODES[TARGET]).unwrap().grpc_addr;
    let (tx, mut queue) = mpsc::unbounded_channel();
    assert!(owner
        .mirror_shippers
        .write()
        .insert(addr.clone(), tx)
        .is_none());
    let mut client = tokio::task::spawn_blocking(move || {
        let values = (1..=ROWS)
            .map(|id| format!("({id},{})", value(id)))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("INSERT INTO {TABLE} (id,v) VALUES {values}");
        owner.intercept_query(&sql, &[], Some(POLICY), 0, false)
    });

    // Use the owner's actual changes, epoch and sequence of range LSNs.
    // End the request stream at a message boundary, independent of TCP timing.
    let item = tokio::select! {
        item = queue.recv() => item.expect("owner queued the insert"),
        reply = &mut client => panic!("client returned before replication: {:?}", reply.unwrap().err()),
    };
    assert_eq!(item.record_count, ROWS as u32);
    let frame = ClusterRangeStreamFrame {
        seq: 1,
        collection: item.collection,
        range_id: item.range_id,
        term: item.term,
        ownership_epoch: item.ownership_epoch,
        owner_id: NODES[2].into(),
        epoch_first_lsn: item.epoch_start.first_lsn,
        previous_epoch: item.epoch_start.previous,
        change_records_binary: frame_change_record_fragments(
            item.record_count,
            &[item.encoded_fragments.as_slice()],
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        ),
    };
    let seq = frame.seq;
    let parts = super::split(frame, item.record_count, range_frames::MESSAGE_LIMIT).await;
    assert_eq!(parts.len(), 2);
    let (out, input) = mpsc::channel(2);
    for part in parts.into_iter().take(if cut { 1 } else { 2 }) {
        out.send(part).await.unwrap();
    }
    drop(out);
    let mut replies = cluster.sups[2]
        .open_replicate_range_stream(&addr, ReceiverStream::new(input), MIRROR_DELIVERY_TIMEOUT)
        .await
        .unwrap();
    let outcome = if cut {
        let error = replies
            .message()
            .await
            .expect_err("incomplete batch was acknowledged");
        assert_eq!(error.code(), tonic::Code::Aborted);
        assert_eq!(error.message(), "incomplete range batch");
        assert_eq!(cluster.coords[TARGET].local_range_applied_lsn(TABLE, 1), 0);
        MirrorShipOutcome::Failed(error.to_string())
    } else {
        let ack = replies.message().await.unwrap().unwrap();
        assert!(ack.accepted && ack.seq == seq, "{ack:?}");
        MirrorShipOutcome::Accepted
    };
    let delivered = item.ack_tx.unwrap().send(outcome).is_ok();
    let (reply, uncertain) = match client.await.unwrap() {
        Ok(Some(result)) => {
            assert_eq!(result.affected_rows, ROWS as u64);
            (format!("confirmed rows={}", result.affected_rows), false)
        }
        Err(RedDBError::CommitUncertain { lsn, detail }) => {
            (format!("CommitUncertain lsn={lsn} {detail}"), true)
        }
        Ok(None) => panic!("INSERT bypassed cluster routing"),
        Err(error) => panic!("unexpected client error: {error}"),
    };
    eprintln!("cut={cut} client={reply}");
    std::fs::write(root.join("reply"), &reply).unwrap();
    assert!(
        delivered,
        "client stopped waiting before the stream ended: {reply}"
    );
    assert_eq!(uncertain, cut, "{reply}");
    assert!(queue.try_recv().is_err(), "unexpected replay");
    check_rows(&cluster, cut, &reply);
    // No graceful shutdown, checkpoint or database destructors.
    std::process::exit(86);
}

// Bound for one invocation, including both children and the control. Failed
// attempts consume the full allowance. There is no SQL or child retry.
//  * 6 empty DDLs, 2 inserts and 6 reopened copies (charge each as full).
//  * 16 full and 2 empty comparisons, each with one overflow witness.
//  * 2 initial deliveries per case plus a possible unary fallback on n1.
//  * 4 backfills, each charged for position, WAL and snapshot even if an
//    earlier path succeeds. Charge source, transfer and apply separately.
//  * Per backfill also allow 2 position checks, 3 mirror digest scans,
//    2 suffix checks, owner metadata, reset scan and removal.
// Thus 6 + (2 + 6 + 16 + 3*(6 + 4*3) + 4*10)*5000 + 18 = 590024
// logical attempts. Empty opens and control messages carry no table rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_statement_restart_between_fragments() {
    if let Some(root) = std::env::var_os(CHILD) {
        tokio::time::timeout(
            Duration::from_secs(45),
            write_once(Path::new(&root), std::env::var_os(CUT).is_some()),
        )
        .await
        .expect("child timed out");
        unreachable!();
    }

    for cut in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "cluster::live_coordinator::range_frames::tests::interrupted_insert::large_statement_restart_between_fragments",
                "--nocapture",
            ])
            .env(CHILD, dir.path())
            .env_remove(CUT);
        if cut {
            child.env(CUT, "1");
        }
        let mut child = child.spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert_eq!(status.code(), Some(86), "cut={cut}");
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("insert child timed out, cut={cut}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let reply = std::fs::read_to_string(dir.path().join("reply")).unwrap();
        let cluster = Cluster::open(dir.path());
        cluster.check_placement();
        // No repair yet. A failed delivery cannot publish even a prefix.
        check_rows(&cluster, cut, &format!("reopened {reply}"));
        // Both returning mirrors must be verified. Only the owner can
        // supply the missing batch. Never resubmit an uncertain INSERT.
        cluster.elect().await;
        let owner = &cluster.coords[2];
        for (i, &id) in NODES[..2].iter().enumerate() {
            // One owner backfill per returning mirror. No periodic health
            // passes, which can revisit another mirror after a failed RPC.
            let addr = owner.peer_info(id).unwrap().grpc_addr;
            let (sent, _) = tokio::time::timeout(
                Duration::from_secs(20),
                owner.stream_range_snapshot_to_peer(TABLE, 1, id, &addr),
            )
            .await
            .expect("backfill timed out")
            .expect("backfill failed");
            assert!(sent <= ROWS as u64, "{id}: {sent} rows sent after {reply}");
            assert!(
                !cluster.coords[i].range_install_incomplete(TABLE, 1),
                "{id} still fenced after {reply}"
            );
        }
        check_rows(&cluster, false, &format!("after recovery {reply}"));
    }
}
