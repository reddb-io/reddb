//! A write that the client saw confirmed, and a change of the range's owner
//! at the same moment. Three nodes over real connections: `n1` leads the
//! cluster and holds a mirror, `n2` holds the other mirror, `n3` is the owner.

use super::*;
use crate::api::DurabilityMode;
use crate::auth::{AuthConfig, AuthStore};
use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
use crate::replication::FailoverProfile;
use std::sync::atomic::AtomicI64;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

const NODES: [&str; 3] = ["n1", "n2", "n3"];
const TABLE: &str = "kept";

/// The network from one node to another. A held link keeps the bytes and
/// delivers them later, as a slow network or a busy node does.
struct Link {
    url: String,
    open: watch::Sender<bool>,
}

impl Link {
    async fn to(target: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (open, gate) = watch::channel(true);
        tokio::spawn(async move {
            while let Ok((near, _)) = listener.accept().await {
                let Ok(far) = tokio::net::TcpStream::connect(&target).await else {
                    continue;
                };
                let _ = near.set_nodelay(true);
                let _ = far.set_nodelay(true);
                let (near_read, near_write) = near.into_split();
                let (far_read, far_write) = far.into_split();
                tokio::spawn(pass(near_read, far_write, gate.clone()));
                tokio::spawn(pass(far_read, near_write, gate.clone()));
            }
        });
        Self { url, open }
    }

    fn hold(&self) {
        self.open.send_replace(false);
    }

    fn release(&self) {
        self.open.send_replace(true);
    }
}

async fn pass(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut gate: watch::Receiver<bool>,
) {
    let mut buffer = vec![0; 64 * 1024];
    while let Ok(n) = from.read(&mut buffer).await {
        if n == 0 || gate.wait_for(|open| *open).await.is_err() {
            break;
        }
        if to.write_all(&buffer[..n]).await.is_err() {
            break;
        }
    }
}

struct Cluster {
    runtimes: Vec<RedDBRuntime>,
    coords: Vec<Arc<LiveClusterCoordinator>>,
    sups: Vec<Arc<SupervisorNode>>,
    servers: Vec<tokio::task::JoinHandle<()>>,
    /// Heartbeats of the leader to the owner.
    heartbeats: Link,
    /// Writes of the owner to the leader's mirror.
    writes: Link,
    _dir: tempfile::TempDir,
}

impl Cluster {
    async fn start() -> Self {
        Self::start_with(None).await
    }

    /// A cluster whose leader sends a heartbeat only when a test asks for it.
    async fn start_quiet() -> Self {
        Self::start_with(Some(3_600_000)).await
    }

    async fn start_with(silence_ms: Option<u64>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listeners: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<_> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let urls: Vec<_> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let heartbeats = Link::to(addrs[2].clone()).await;
        let writes = Link::to(addrs[0].clone()).await;

        let mut cluster = Self {
            runtimes: Vec::new(),
            coords: Vec::new(),
            sups: Vec::new(),
            servers: Vec::new(),
            heartbeats,
            writes,
            _dir: dir,
        };
        for (i, listener) in listeners.into_iter().enumerate() {
            let path = cluster._dir.path().join(format!("{}.rdb", NODES[i]));
            let rt = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(path)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .unwrap(),
            )
            .unwrap();
            let mut voters = urls.clone();
            let mut members = urls.clone();
            if i == 0 {
                voters[2] = cluster.heartbeats.url.clone();
            }
            if i == 2 {
                members[0] = cluster.writes.url.clone();
            }
            let times = Times::from_env();
            let mut sup_cfg = SupervisorConfig::from_failover_profile(
                NODES[i],
                &urls[i],
                (0..3)
                    .map(|n| SupervisorPeer::data(NODES[n], &voters[n]))
                    .collect(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            sup_cfg.lease_window_ms = times.lease_ms;
            sup_cfg.lease_safety_margin_ms = times.margin_ms;
            if let Some(silence_ms) = silence_ms {
                sup_cfg.heartbeat_interval_ms = silence_ms;
                sup_cfg.election_timeout_base_ms = silence_ms;
            }
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let mut cfg = ClusterConfig::new(
                "confirmed-writes",
                NODES[i],
                &urls[i],
                "",
                "",
                (0..3)
                    .map(|n| ClusterPeerInfo::data(NODES[n], &members[n], "", ""))
                    .collect(),
            );
            cfg.default_commit_policy = CommitPolicy::Quorum;
            cfg.failover_unreachable_ms = times.failover_ms;
            cfg.repair_after_ms = Some(times.failover_ms.min(600));
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .unwrap();
            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            cluster.servers.push(tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            }));
            cluster.runtimes.push(rt);
            cluster.coords.push(coord);
            cluster.sups.push(sup);
        }

        let event = ClusterCatalogEvent::EstablishCollection {
            collection: TABLE.into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership {
                collection: TABLE.into(),
                range_id: 1,
                slot_start: 0,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                owner_id: "n3".into(),
                hot_mirror_replicas: vec!["n1".into(), "n2".into()],
                replication_factor: 3,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            }],
            time_bucket_ns: None,
        };
        for (coord, rt) in cluster.coords.iter().zip(&cluster.runtimes) {
            coord.apply_catalog_event(event.clone());
            let _local = LocalExecGuard::enter();
            rt.execute_query(&format!(
                "CREATE TABLE {TABLE} (id INT PRIMARY KEY, note TEXT)"
            ))
            .unwrap();
        }

        let _ = cluster.sups[0].run_election_round().await;
        assert!(cluster.sups[0].is_control_leader());
        for _ in 0..3 {
            cluster.sups[0].broadcast_heartbeat_once().await;
        }
        assert!(cluster.sups[2].has_valid_cluster_lease());
        cluster
    }

    /// One INSERT at the first owner, on the way of every client query.
    async fn insert(&self, id: i64) -> RedDBResult<()> {
        let coord = Arc::clone(&self.coords[2]);
        tokio::task::spawn_blocking(move || insert(&coord, id))
            .await
            .unwrap()
    }

    fn ids(&self, node: usize) -> BTreeSet<i64> {
        let _local = LocalExecGuard::enter();
        self.runtimes[node]
            .execute_query(&format!("SELECT id FROM {TABLE}"))
            .unwrap()
            .result
            .records
            .iter()
            .map(|record| match record.get("id") {
                Some(Value::Integer(id)) => *id,
                other => panic!("unexpected id: {other:?}"),
            })
            .collect()
    }

    fn owner(&self) -> (String, u64) {
        self.owner_known_to(0)
    }

    fn owner_known_to(&self, node: usize) -> (String, u64) {
        let catalog = self.coords[node].catalog.read();
        let range = catalog
            .range(&CollectionId::new(TABLE).unwrap(), RangeId::new(1))
            .unwrap();
        (node_id_from_identity(range.owner()), range.epoch().value())
    }

    /// Wait until the three nodes hold the same rows and stay that way.
    async fn settle(&self) -> bool {
        self.settle_nodes(&[0, 1, 2]).await
    }

    async fn settle_nodes(&self, nodes: &[usize]) -> bool {
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut quiet = 0;
        while Instant::now() < deadline {
            let first = self.ids(nodes[0]);
            if nodes[1..].iter().all(|node| self.ids(*node) == first) {
                quiet += 1;
                if quiet == 5 {
                    return true;
                }
            } else {
                quiet = 0;
            }
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        false
    }

    /// The confirmed rows that a node does not have, for each node.
    fn missing(&self, confirmed: &BTreeSet<i64>) -> [Vec<i64>; 3] {
        std::array::from_fn(|node| {
            let held = self.ids(node);
            confirmed.difference(&held).copied().collect()
        })
    }

    fn start_loops(&self) {
        for sup in &self.sups {
            sup.start_background_loop(&tokio::runtime::Handle::current());
        }
    }

    async fn stop(self) {
        self.heartbeats.release();
        self.writes.release();
        for sup in &self.sups {
            sup.stop();
        }
        for server in &self.servers {
            server.abort();
        }
        for rt in &self.runtimes {
            rt.detach_cluster_coordinator();
            let _ = rt.graceful_shutdown(false);
        }
    }
}

fn insert(coord: &Arc<LiveClusterCoordinator>, id: i64) -> RedDBResult<()> {
    let sql = format!("INSERT INTO {TABLE} (id) VALUES ({id})");
    coord
        .intercept_query(&sql, &[], Some(CommitPolicy::Quorum), 0, false)
        .map(|result| assert!(result.is_some(), "the cluster did not take the INSERT"))
}

/// The times of a cluster without `REDDB_CLUSTER_VOTERS`, chosen with
/// `CONFIRMED_WRITE_TIMES`.
#[derive(Clone, Copy)]
struct Times {
    lease_ms: u64,
    margin_ms: u64,
    failover_ms: u64,
}

impl Times {
    fn from_env() -> Self {
        let times = std::env::var("CONFIRMED_WRITE_TIMES").unwrap_or_default();
        let (lease_ms, margin_ms, failover_ms) = match times.as_str() {
            // The aggressive profile up to v1.62.30.
            "old" => (15_000, 10_000, 600),
            // The same with a `REDDB_CLUSTER_FAILOVER_MS` above the lease.
            "long" => (15_000, 10_000, 25_000),
            // The default profile after v1.62.30.
            "balanced" => (10_000, 5_000, 15_000),
            // The aggressive profile after v1.62.30.
            _ => (5_000, 2_500, 7_500),
        };
        Self {
            lease_ms,
            margin_ms,
            failover_ms,
        }
    }
}

fn rounds() -> usize {
    std::env::var("CONFIRMED_WRITE_ROUNDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1)
}

/// The leader hears the position of `n2`, then `n3` confirms five more rows
/// with `n2` alone, then the leader replaces `n3`. With `heard_again` the
/// leader hears the position once more before that.
async fn owner_replaced_after_a_write(heard_again: bool) -> usize {
    let mut lost = 0;
    for round in 1..=rounds() {
        let cluster = Cluster::start().await;
        let mut confirmed = BTreeSet::new();
        for id in 1..=20 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the first rows did not arrive");
        for _ in 0..2 {
            cluster.sups[0].broadcast_heartbeat_once().await;
        }

        cluster.heartbeats.hold();
        cluster.writes.hold();
        tokio::time::sleep(Duration::from_millis(Times::from_env().failover_ms + 1_000)).await;
        cluster.sups[0].broadcast_heartbeat_once().await;
        for id in 21..=25 {
            // An owner without a lease refuses them.
            if cluster.insert(id).await.is_ok() {
                confirmed.insert(id);
            }
        }
        if heard_again {
            cluster.sups[0].broadcast_heartbeat_once().await;
        }
        let changed = cluster.coords[0].failover_unreachable_member("n3").await;
        let (owner, epoch) = cluster.owner();
        let at_once = cluster.missing(&confirmed);

        cluster.heartbeats.release();
        cluster.writes.release();
        cluster.start_loops();
        let settled = cluster.settle().await;
        let missing = cluster.missing(&confirmed);
        println!(
            "ROUND {round} heard_again={heard_again} changed={changed} owner={owner} \
             epoch={epoch} confirmed={} missing_at_once={at_once:?} settled={settled} \
             missing={missing:?}",
            confirmed.len(),
        );
        // The leader's own loop can be faster than this test.
        assert_eq!(epoch, 2);
        lost += usize::from(missing.iter().any(|ids| !ids.is_empty()));
        cluster.stop().await;
    }
    println!("SUM heard_again={heard_again}: {lost} rounds lost confirmed rows");
    lost
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_owner_has_every_confirmed_write() {
    assert_eq!(owner_replaced_after_a_write(false).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_owner_heard_again_has_every_confirmed_write() {
    assert_eq!(owner_replaced_after_a_write(true).await, 0);
}

/// The network holds the last heartbeats back until the leader has replaced
/// the owner. When they arrive, the former owner must not write again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heartbeats_that_were_held_back_give_no_lease() {
    let cluster = Cluster::start_quiet().await;
    cluster.heartbeats.hold();
    tokio::time::sleep(Duration::from_millis(Times::from_env().failover_ms + 1_000)).await;
    cluster.sups[0].broadcast_heartbeat_once().await;
    let changed = cluster.coords[0].failover_unreachable_member("n3").await;
    assert_eq!(changed, 1);
    let before = cluster.owner_known_to(2);
    cluster.heartbeats.release();
    let deadline = Instant::now() + Duration::from_secs(2);
    while cluster.owner_known_to(2) == before && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(cluster.owner_known_to(2), cluster.owner(), "none arrived");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!cluster.sups[2].has_valid_cluster_lease());

    for _ in 0..2 {
        cluster.sups[0].broadcast_heartbeat_once().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(cluster.sups[2].has_valid_cluster_lease());
    cluster.stop().await;
}

/// Eight clients that write to one node all the time.
struct Load {
    stop: Arc<AtomicBool>,
    clients: Vec<tokio::task::JoinHandle<(Vec<i64>, Vec<String>)>>,
}

impl Load {
    fn start(coord: &Arc<LiveClusterCoordinator>) -> Self {
        let next = Arc::new(AtomicI64::new(1));
        let stop = Arc::new(AtomicBool::new(false));
        let client = |_| {
            let (coord, next, stop) = (Arc::clone(coord), Arc::clone(&next), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || {
                let (mut confirmed, mut refused) = (Vec::new(), Vec::new());
                while !stop.load(Ordering::Acquire) {
                    let id = next.fetch_add(1, Ordering::Relaxed);
                    match insert(&coord, id) {
                        Ok(()) => confirmed.push(id),
                        Err(error) => refused.push(error.to_string()),
                    }
                }
                (confirmed, refused)
            })
        };
        let clients = (0..8).map(client).collect();
        Self { stop, clients }
    }

    /// The ids that were confirmed, and the errors of the others.
    async fn stop(self) -> (BTreeSet<i64>, Vec<String>) {
        self.stop.store(true, Ordering::Release);
        let mut confirmed = BTreeSet::new();
        let mut refused = Vec::new();
        for client in self.clients {
            let (ok, not_ok) = client.await.unwrap();
            confirmed.extend(ok);
            refused.extend(not_ok);
        }
        (confirmed, refused)
    }
}

/// Nothing is forced here except one late heartbeat to a healthy owner that
/// goes on writing to both mirrors for eight clients.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_heartbeat_under_load_loses_no_confirmed_write() {
    let mut lost = 0;
    for round in 1..=rounds() {
        let cluster = Cluster::start().await;
        cluster.start_loops();
        let load = Load::start(&cluster.coords[2]);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        cluster.heartbeats.hold();
        let held = Instant::now();
        let longest = Duration::from_millis(Times::from_env().failover_ms + 10_000);
        while cluster.owner().1 == 1 && held.elapsed() < longest {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let held_ms = held.elapsed().as_millis();
        cluster.heartbeats.release();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (confirmed, refused) = load.stop().await;
        let (owner, epoch) = cluster.owner();
        let settled = cluster.settle().await;
        let missing = cluster.missing(&confirmed);
        println!(
            "ROUND {round} load held_ms={held_ms} owner={owner} epoch={epoch} confirmed={} \
             refused={} first_refused={:?} settled={settled} at_the_end={:?}              missing={missing:?}",
            confirmed.len(),
            refused.len(),
            refused.first(),
            cluster.owner(),
        );
        lost += usize::from(!settled || missing.iter().any(|ids| !ids.is_empty()));
        cluster.stop().await;
    }
    println!("SUM load: {lost} rounds lost rows or ended with different copies");
    assert_eq!(lost, 0);
}

/// The owner dies under load, and its last writes reached only `n2`. The two
/// others must go on with every confirmed row and end with equal copies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_owner_leaves_every_confirmed_write_and_equal_copies() {
    let mut bad = 0;
    for round in 1..=rounds() {
        let cluster = Cluster::start().await;
        cluster.start_loops();
        let load = Load::start(&cluster.coords[2]);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        cluster.writes.hold();
        tokio::time::sleep(Duration::from_millis(50)).await;
        cluster.heartbeats.hold();
        cluster.sups[2].stop();
        let died = Instant::now();
        let (mut confirmed, _) = load.stop().await;
        cluster.servers[2].abort();

        // Clients go on at another node until it takes a write again.
        let limit = Duration::from_millis(Times::from_env().failover_ms + 60_000);
        let mut closed_ms = None;
        let mut id = 1_000_000;
        while closed_ms.is_none() && died.elapsed() < limit {
            let coord = Arc::clone(&cluster.coords[0]);
            let answer = tokio::task::spawn_blocking(move || insert(&coord, id)).await;
            if answer.unwrap().is_ok() {
                confirmed.insert(id);
                closed_ms = Some(died.elapsed().as_millis());
            }
            id += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (owner, epoch) = cluster.owner();
        let equal = cluster.settle_nodes(&[0, 1]).await;
        let [n1, n2, _] = cluster.missing(&confirmed);
        println!(
            "ROUND {round} dead closed_ms={closed_ms:?} owner={owner} epoch={epoch} \
             confirmed={} equal={equal} rows={:?} missing={:?}",
            confirmed.len(),
            [cluster.ids(0).len(), cluster.ids(1).len()],
            [&n1, &n2],
        );
        bad += usize::from(closed_ms.is_none() || !equal || !n1.is_empty() || !n2.is_empty());
        cluster.stop().await;
    }
    println!("SUM dead: {bad} rounds lost rows or ended with different copies");
    assert_eq!(bad, 0);
}

/// `CONFIRMED_WRITE_MINUTES` of writes on a machine with more work than cores.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_healthy_owner_on_a_busy_machine_keeps_its_ranges() {
    let minutes = std::env::var("CONFIRMED_WRITE_MINUTES")
        .ok()
        .and_then(|n| n.parse::<f64>().ok())
        .unwrap_or(0.1);
    let cluster = Cluster::start().await;
    cluster.start_loops();
    let busy = Arc::new(AtomicBool::new(true));
    let cores = std::thread::available_parallelism().map_or(4, usize::from);
    let workers: Vec<_> = (0..cores * 2)
        .map(|_| {
            let busy = Arc::clone(&busy);
            std::thread::spawn(move || {
                while busy.load(Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
            })
        })
        .collect();
    let load = Load::start(&cluster.coords[2]);
    tokio::time::sleep(Duration::from_secs_f64(minutes * 60.0)).await;
    let (confirmed, refused) = load.stop().await;
    busy.store(false, Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }
    let (owner, epoch) = cluster.owner();
    println!(
        "ROUND 1 healthy minutes={minutes} owner={owner} epoch={epoch} confirmed={} \
         refused={} first_refused={:?}",
        confirmed.len(),
        refused.len(),
        refused.first(),
    );
    cluster.stop().await;
    assert_eq!(epoch, 1);
    // Copies can answer too late on such a machine. The lease has to hold.
    let without_lease = refused
        .iter()
        .filter(|e| e.contains("lease expired"))
        .count();
    assert_eq!(without_lease, 0);
}

/// A client of `n1` closes its connection while its statement runs at the
/// owner `n3`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_read_of_a_closed_client_stops_and_a_write_goes_on() {
    use crate::runtime::query_budget::held_reads::{release, until, State};
    use crate::runtime::query_budget::RequestCancellation;

    let cluster = Cluster::start().await;
    cluster.start_loops();
    for id in 1..=3 {
        cluster.insert(id).await.unwrap();
    }
    let send = |sql: String| {
        let (coord, client) = (Arc::clone(&cluster.coords[0]), RequestCancellation::new());
        let gone = client.clone();
        let task = tokio::task::spawn_blocking(move || {
            let _client = client.install();
            coord.intercept_query(&sql, &[], None, 0, false)
        });
        (gone, task)
    };
    for (name, rest) in [
        ("held_read_forwarded_all", ""),
        ("held_read_forwarded_one", " WHERE id = 2"),
    ] {
        let (gone, task) = send(format!("SELECT id AS {name} FROM {TABLE}{rest}"));
        until(name, State::Running).await;
        gone.cancel();
        until(name, State::Stopped).await;
        assert!(task.await.unwrap().is_err(), "{name}");
    }

    let name = "held_write_forwarded";
    let (gone, task) = send(format!("UPDATE {TABLE} SET note = '{name}' WHERE id = 2"));
    until(name, State::Running).await;
    gone.cancel();
    tokio::time::sleep(Duration::from_millis(700)).await;
    until(name, State::Running).await;
    assert!(!task.is_finished(), "nobody waits for the write");
    release(name);
    println!("the write ended with {:?}", task.await.unwrap().map(|_| ()));
    let written = {
        let _local = LocalExecGuard::enter();
        cluster.runtimes[2]
            .execute_query(&format!("SELECT id FROM {TABLE} WHERE note = '{name}'"))
            .unwrap()
    };
    assert_eq!(written.result.records.len(), 1);
    cluster.stop().await;
}

/// The same when `n1` itself is gone, or no longer waits for the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_connection_to_the_owner_stops_a_read_and_no_write() {
    use crate::runtime::query_budget::held_reads::{release, until, State};

    let cluster = Cluster::start().await;
    cluster.start_loops();
    cluster.insert(1).await.unwrap();
    let send = |sql: String| {
        let sup = Arc::clone(&cluster.sups[0]);
        let address = cluster.heartbeats.url.clone();
        tokio::spawn(async move {
            let request = ClusterForwardRequest {
                sql,
                collection: TABLE.into(),
                expected_range_id: 1,
                expected_epoch: 1,
                local_only: true,
                hop: 1,
                ..Default::default()
            };
            sup.send_forward_query_rpc(&address, request, Duration::from_secs(60))
                .await
        })
    };
    let read = "held_read_lost";
    let call = send(format!("SELECT id AS {read} FROM {TABLE}"));
    until(read, State::Running).await;
    call.abort();
    until(read, State::Stopped).await;

    let write = "held_write_lost";
    let call = send(format!("UPDATE {TABLE} SET note = '{write}' WHERE id = 1"));
    until(write, State::Running).await;
    call.abort();
    tokio::time::sleep(Duration::from_millis(700)).await;
    until(write, State::Running).await;
    release(write);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let written = {
            let _local = LocalExecGuard::enter();
            cluster.runtimes[2]
                .execute_query(&format!("SELECT id FROM {TABLE} WHERE note = '{write}'"))
                .unwrap()
        };
        if written.result.records.len() == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "the write is lost");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    cluster.stop().await;
}
