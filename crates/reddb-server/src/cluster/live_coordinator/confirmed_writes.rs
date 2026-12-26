//! A write that the client saw confirmed, and a change of the range's owner
//! at the same moment. Three nodes over real connections: `n1` leads the
//! cluster and holds a mirror, `n2` holds the other mirror, `n3` is the owner.
//! Some tests have five nodes and cut the network between them.

use super::*;
use crate::api::DurabilityMode;
use crate::auth::{AuthConfig, AuthStore};
use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
use crate::replication::FailoverProfile;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicI64;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

const NODES: [&str; 5] = ["n1", "n2", "n3", "n4", "n5"];
const TABLE: &str = "kept";

// Only the named, single-range restart cases opt in. The two n3 kept
// promotion cases expect three rows and fetch four. The other 16 expect
// at most two and fetch three. An unexpected row remains visible.
const OPEN_TRIES: usize = 12;
const READ_TRIES: usize = 30;
const COPY_POLLS: usize = 10;
const REJOIN_POLLS: usize = 14;
const PROMOTE_POLLS: usize = 60;
const WARM_LOG_LIMIT: usize = 4;
const MIRROR_LOG_LIMIT: usize = 8;
const WARM_DECISION_POLLS: usize = 8;

// Charge the longer (old disk) path even for failed attempts. Reserve 320
// fixed controls, including setup, edits, disk changes and cleanup. Include
// both the success and diagnostic reads even though they are exclusive.
const _: () = {
    let open = OPEN_TRIES * 2; // one database open or rebind, plus polls
    let routed_three = READ_TRIES * (2 + 3); // poll, SELECT, three row slots
    let routed_four = READ_TRIES * (2 + 4); // one more returned row slot
    let copies_three = COPY_POLLS * (1 + 3 * (1 + 3));
    let copies_four = COPY_POLLS * (1 + 3 * (1 + 4));
    let convergence_three = REJOIN_POLLS * (1 + 7 + 3 * (1 + 3));
    let convergence_four = REJOIN_POLLS * (1 + 7 + 3 * (1 + 4));
    let extra_three = 7 * (1 + 3) + 8;
    let extra_four = 7 * (1 + 4) + 8;
    // Selector and cardinality guard, including both outcomes.
    let limit_control = 8;
    let common_three = 320
        + 5 * open
        + 4 * routed_three
        + 5
        + copies_three
        + convergence_three
        + extra_three
        + limit_control;
    let common_four = 320
        + 5 * open
        + 4 * routed_four
        + 5
        + copies_four
        + convergence_four
        + extra_four
        + limit_control;
    // One original-owner read, two snapshots on three nodes, start IDs and proof.
    let owner_proof = 5 + 6 * (6 + WARM_LOG_LIMIT) + 36 + WARM_DECISION_POLLS * 8;
    let mirror_proof = 5 + 6 * (6 + MIRROR_LOG_LIMIT) + 36 + WARM_DECISION_POLLS * 8;
    let owner_old = common_three + 2 * open + routed_three + 2 * copies_three + owner_proof;
    let mirror_old = common_three + 2 * open + routed_three + 2 * copies_three + mirror_proof;
    let kept_promoting = common_four + PROMOTE_POLLS * 3 + routed_four + 55;
    assert!(owner_old + common_three <= 3_640);
    assert!(owner_old <= 2_122 && mirror_old <= 2_146 && common_three <= 1_499);
    assert!(kept_promoting <= 2_113);
};

fn bounded_restart_limit(name: &str) -> Option<usize> {
    let Some(selected) = std::env::var_os("REDDB_TEST_BOUNDED_RESTART") else {
        return None;
    };
    assert_eq!(selected.as_os_str(), std::ffi::OsStr::new(name));
    assert!(matches!(
        name,
        "restart_n3_old_dynamic"
            | "restart_n3_empty_dynamic"
            | "restart_n3_kept_promotes_n2_dynamic"
            | "restart_n3_kept_promotes_n2_fixed"
            | "restart_n1_kept_dynamic"
            | "restart_n1_kept_fixed"
            | "restart_n2_kept_dynamic"
            | "restart_n2_kept_fixed"
            | "restart_n3_old_fixed"
            | "restart_n3_empty_fixed"
            | "restart_n1_old_dynamic"
            | "restart_n1_old_fixed"
            | "restart_n2_old_dynamic"
            | "restart_n2_old_fixed"
            | "restart_n1_empty_dynamic"
            | "restart_n1_empty_fixed"
            | "restart_n2_empty_dynamic"
            | "restart_n2_empty_fixed"
    ));
    Some(
        if matches!(
            name,
            "restart_n3_kept_promotes_n2_dynamic" | "restart_n3_kept_promotes_n2_fixed"
        ) {
            4
        } else {
            3
        },
    )
}

/// The network from one node to another. A held link keeps the bytes and
/// delivers them later, as a slow network or a busy node does.
struct Link {
    url: String,
    open: watch::Sender<bool>,
    resets: watch::Sender<()>,
}

impl Link {
    async fn to(target: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (open, gate) = watch::channel(true);
        let (resets, reset) = watch::channel(());
        tokio::spawn(async move {
            while let Ok((near, _)) = listener.accept().await {
                let Ok(far) = tokio::net::TcpStream::connect(&target).await else {
                    continue;
                };
                let _ = near.set_nodelay(true);
                let _ = far.set_nodelay(true);
                let (near_read, near_write) = near.into_split();
                let (far_read, far_write) = far.into_split();
                for (from, to) in [(near_read, far_write), (far_read, near_write)] {
                    let (gate, mut reset) = (gate.clone(), reset.clone());
                    reset.mark_unchanged();
                    tokio::spawn(async move {
                        tokio::select! {
                            () = pass(from, to, gate) => {}
                            _ = reset.changed() => {}
                        }
                    });
                }
            }
        });
        Self { url, open, resets }
    }

    fn hold(&self) {
        self.open.send_replace(false);
    }

    fn release(&self) {
        self.open.send_replace(true);
    }

    /// The process at the other end is gone, with its connections and with the
    /// bytes that a held link still has for it.
    fn reset(&self) {
        self.resets.send_replace(());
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
    /// Writes of the owner to the mirror on `n2`.
    other_writes: Link,
    /// Every way from one node to another, if the test cuts the network.
    links: BTreeMap<(usize, usize), Link>,
    addrs: Vec<String>,
    silence_ms: Option<u64>,
    fixed_voters: bool,
    bounded_restart: bool,
    bounded_recovery_limit: Option<usize>,
    /// The table with its owner and copies at the start.
    table: ClusterCatalogEvent,
    first_owner: usize,
    dir: tempfile::TempDir,
}

impl Cluster {
    async fn start() -> Self {
        Self::start_with(None, &["n1", "n2"], None).await
    }

    /// A cluster whose leader sends a heartbeat only when a test asks for it.
    async fn start_quiet() -> Self {
        Self::start_with(Some(3_600_000), &["n1", "n2"], None).await
    }

    /// With `cut_nodes`, that many nodes, and a link for every way between two.
    async fn start_with(
        silence_ms: Option<u64>,
        mirrors: &[&str],
        cut_nodes: Option<usize>,
    ) -> Self {
        Self::start_with_voters(silence_ms, mirrors, cut_nodes, false, None).await
    }

    async fn start_with_voters(
        silence_ms: Option<u64>,
        mirrors: &[&str],
        cut_nodes: Option<usize>,
        fixed_voters: bool,
        bounded_recovery_limit: Option<usize>,
    ) -> Self {
        let bounded_restart = bounded_recovery_limit.is_some();
        let nodes = cut_nodes.unwrap_or(3);
        let dir = tempfile::tempdir().unwrap();
        let listeners: Vec<_> = (0..nodes)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<_> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let first_owner = nodes.min(3) - 1;
        let heartbeats = Link::to(addrs[first_owner].clone()).await;
        let writes = Link::to(addrs[0].clone()).await;
        let other_writes = Link::to(addrs[1 % nodes].clone()).await;
        let mut links = BTreeMap::new();
        for from in 0..cut_nodes.unwrap_or(0) {
            for to in (0..nodes).filter(|to| *to != from) {
                links.insert((from, to), Link::to(addrs[to].clone()).await);
            }
        }

        let table = ClusterCatalogEvent::EstablishCollection {
            collection: TABLE.into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: vec![WireRangeOwnership {
                collection: TABLE.into(),
                range_id: 1,
                slot_start: 0,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                owner_id: NODES[first_owner].into(),
                hot_mirror_replicas: mirrors.iter().map(|name| (*name).into()).collect(),
                replication_factor: mirrors.len() as u16 + 1,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            }],
            time_bucket_ns: None,
        };
        let mut cluster = Self {
            runtimes: Vec::new(),
            coords: Vec::new(),
            sups: Vec::new(),
            servers: Vec::new(),
            heartbeats,
            writes,
            other_writes,
            links,
            addrs,
            silence_ms,
            fixed_voters,
            bounded_restart,
            bounded_recovery_limit,
            table,
            first_owner,
            dir,
        };
        for (i, listener) in listeners.into_iter().enumerate() {
            cluster.start_node(i, listener).await;
        }
        for (coord, rt) in cluster.coords.iter().zip(&cluster.runtimes) {
            coord.apply_catalog_event(cluster.table.clone());
            let _local = LocalExecGuard::enter();
            rt.execute_query(&format!(
                "CREATE TABLE {TABLE} (id INT PRIMARY KEY, value INT)"
            ))
            .unwrap();
        }

        let _ = cluster.sups[0].run_election_round().await;
        assert!(cluster.sups[0].is_control_leader());
        for _ in 0..3 {
            cluster.sups[0].broadcast_heartbeat_once().await;
        }
        assert!(cluster.sups[first_owner].has_valid_cluster_lease());
        cluster
    }

    /// Open the files of a node, new or not, and serve them at its address.
    /// True if it could write at once, before it heard from anybody.
    async fn start_node(&mut self, i: usize, listener: std::net::TcpListener) -> bool {
        let path = self.dir.path().join(format!("{}.rdb", NODES[i]));
        let options = crate::RedDBOptions::persistent(path)
            .with_durability_mode(DurabilityMode::WalDurableGrouped)
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap();
        // The last user of a stopped node may still hold its files.
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut attempts = 0;
        let rt = loop {
            attempts += 1;
            match RedDBRuntime::with_options(options.clone()) {
                Ok(rt) => break rt,
                Err(error) if self.bounded_restart && attempts == OPEN_TRIES => {
                    panic!("{} exhausted database opens: {error}", NODES[i])
                }
                Err(error) if Instant::now() > deadline => panic!("{}: {error}", NODES[i]),
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        let nodes = self.addrs.len();
        let urls: Vec<_> = self.addrs.iter().map(|a| format!("http://{a}")).collect();
        let mut voters = urls.clone();
        let mut members = urls.clone();
        for ((from, to), link) in &self.links {
            if *from == i {
                voters[*to] = link.url.clone();
                members[*to] = link.url.clone();
            }
        }
        if nodes == 3 && self.links.is_empty() {
            if i == 0 {
                voters[2] = self.heartbeats.url.clone();
            }
            if i == 2 {
                members[0] = self.writes.url.clone();
                members[1] = self.other_writes.url.clone();
            }
        }
        let times = Times::from_env();
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            NODES[i],
            &urls[i],
            (0..nodes)
                .map(|n| SupervisorPeer::data(NODES[n], &voters[n]))
                .collect(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        sup_cfg.lease_window_ms = times.lease_ms;
        sup_cfg.lease_safety_margin_ms = times.margin_ms;
        if let Some(silence_ms) = self.silence_ms {
            sup_cfg.heartbeat_interval_ms = silence_ms;
            sup_cfg.election_timeout_base_ms = silence_ms;
        }
        let sup = if self.fixed_voters {
            // All three peers vote. Keep their identity independent of proxy addresses.
            let inventory = NODES[..nodes].join("-");
            SupervisorNode::new_data_with_inventory(rt.clone(), sup_cfg, Some(inventory))
        } else {
            SupervisorNode::new_data(rt.clone(), sup_cfg)
        };
        let has_lease = sup.has_valid_cluster_lease();
        let mut cfg = ClusterConfig::new(
            "confirmed-writes",
            NODES[i],
            &urls[i],
            "",
            "",
            (0..nodes)
                .map(|n| ClusterPeerInfo::data(NODES[n], &members[n], "", ""))
                .collect(),
        );
        cfg.default_commit_policy = CommitPolicy::Quorum;
        if let ClusterCatalogEvent::EstablishCollection { ranges, .. } = &self.table {
            cfg.replication_factor = ranges[0].replication_factor.into();
        }
        cfg.failover_unreachable_ms = times.failover_ms;
        cfg.repair_after_ms = Some(times.failover_ms.min(600));
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        // A restarted member might itself lead the comparison. Arm it before
        // attaching the runtime, without waiting before its first query.
        if let Some(probe) = self
            .coords
            .first()
            .and_then(|c| c.owner_start.open_probe.get())
        {
            assert!(coord.owner_start.open_probe.set(Arc::clone(probe)).is_ok());
        }
        coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .unwrap();
        let server = RedDBGrpcServer::with_options(
            rt.clone(),
            GrpcServerOptions {
                bind_addr: self.addrs[i].clone(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                require_auth: false,
                ..AuthConfig::default()
            })),
        )
        .with_supervisor(Arc::clone(&sup));
        self.servers.insert(
            i,
            tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            }),
        );
        self.runtimes.insert(i, rt);
        self.coords.insert(i, coord);
        self.sups.insert(i, sup);
        has_lease
    }

    /// Put the table into the log of decisions, where a restarted node finds it.
    async fn log_the_table(&self) {
        self.decide(&self.table).await;
    }

    /// The first node leads and writes this decision into the log.
    async fn decide(&self, event: &ClusterCatalogEvent) {
        let proposal = SupervisorControlPlaneProposal {
            kind: u32::from(DurableControlPlaneKind::OwnershipTransition.as_u8()),
            payload: serde_json::to_vec(event).unwrap(),
            ..Default::default()
        };
        let reply = self.sups[0]
            .handle_propose_control_plane_entry(proposal)
            .await;
        assert!(reply.committed, "{}", reply.error);
        for _ in 0..2 {
            self.sups[0].broadcast_heartbeat_once().await;
        }
    }

    /// Stop these nodes, all of them, and only then start them again.
    /// True if one of them could write before it heard from anybody.
    async fn restart(&mut self, nodes: &[usize]) -> bool {
        self.stop_nodes(nodes).await;
        self.start_stopped(nodes).await
    }

    async fn stop_nodes(&mut self, nodes: &[usize]) {
        for coord in &self.coords {
            coord.clear_mirror_shippers();
        }
        for &i in nodes.iter().rev() {
            let (rt, coord) = (self.runtimes.remove(i), self.coords.remove(i));
            let (sup, server) = (self.sups.remove(i), self.servers.remove(i));
            sup.stop();
            server.abort();
            let _ = server.await;
            coord.clear_mirror_shippers();
            rt.detach_cluster_coordinator();
            let _ = rt.graceful_shutdown(false);
        }
        for sup in &self.sups {
            for addr in &self.addrs {
                sup.evict_peer_channel(&format!("http://{addr}"));
            }
            for link in [&self.heartbeats, &self.writes, &self.other_writes] {
                sup.evict_peer_channel(&link.url);
            }
        }
        let first_owner = self.first_owner;
        let to_first_nodes = [
            (0, &self.writes),
            (1 % self.addrs.len(), &self.other_writes),
            (first_owner, &self.heartbeats),
        ];
        let between = self.links.iter().map(|((_, to), link)| (*to, link));
        for (to, link) in to_first_nodes.into_iter().chain(between) {
            if nodes.contains(&to) {
                link.reset();
            }
        }
    }

    async fn start_stopped(&mut self, nodes: &[usize]) -> bool {
        let mut has_lease = false;
        for &i in nodes {
            let deadline = Instant::now() + Duration::from_secs(20);
            let mut attempts = 0;
            let listener = loop {
                attempts += 1;
                match std::net::TcpListener::bind(&self.addrs[i]) {
                    Ok(listener) => break listener,
                    Err(error) if self.bounded_restart && attempts == OPEN_TRIES => {
                        panic!("{} exhausted listener binds: {error}", NODES[i])
                    }
                    Err(error) if Instant::now() > deadline => panic!("{}: {error}", NODES[i]),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            };
            has_lease |= self.start_node(i, listener).await;
        }
        has_lease
    }

    /// The files of a stopped node.
    fn files_of(&self, node: usize) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(self.dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                name.starts_with(NODES[node])
            })
            .collect()
    }

    /// Keep the disk of a stopped node as it is now.
    fn save_disk(&self, node: usize) -> tempfile::TempDir {
        let saved = tempfile::tempdir().unwrap();
        for path in self.files_of(node) {
            copy_all(&path, &saved.path().join(path.file_name().unwrap()));
        }
        saved
    }

    /// The stopped node gets the saved disk, or an empty one.
    fn change_disk(&self, node: usize, saved: Option<&tempfile::TempDir>) {
        for path in self.files_of(node) {
            if path.is_dir() {
                std::fs::remove_dir_all(&path).unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
        }
        let Some(saved) = saved else {
            return;
        };
        for entry in std::fs::read_dir(saved.path()).unwrap() {
            let path = entry.unwrap().path();
            copy_all(&path, &self.dir.path().join(path.file_name().unwrap()));
        }
    }

    fn recovery_select(&self, columns: &str) -> String {
        let limit = match self.bounded_recovery_limit {
            None => "",
            Some(3) => " LIMIT 3",
            Some(4) => " LIMIT 4",
            Some(other) => panic!("unexpected recovery limit {other}"),
        };
        format!("SELECT {columns} FROM {TABLE}{limit}")
    }

    /// What a client at this node reads.
    async fn read_at(&self, node: usize) -> RedDBResult<BTreeSet<i64>> {
        self.client_read(node, "id")
            .await
            .map(|result| ids_of(&result))
    }

    async fn client_read(
        &self,
        node: usize,
        columns: &'static str,
    ) -> RedDBResult<crate::runtime::OwnedQueryResult> {
        self.start_client_read(node, columns, None).await.unwrap()
    }

    fn start_client_read(
        &self,
        node: usize,
        columns: &'static str,
        started: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> tokio::task::JoinHandle<RedDBResult<crate::runtime::OwnedQueryResult>> {
        use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
        let runtime = self.runtimes[node].clone();
        let sql = self.recovery_select(columns);
        tokio::task::spawn_blocking(move || {
            // Ok(None) from the router runs the query locally. Replacing that
            // result with an error would hide a successful but empty read.
            let prepared = PreparedRegistry::new();
            let executor = QueryRequestExecutor::new(&runtime, &prepared);
            let request = QueryRequest::sql(sql, Vec::new());
            if let Some(started) = started {
                let _ = started.send(());
            }
            executor.execute(request)
        })
    }

    /// A client at this node repeats its write until one is confirmed. The
    /// milliseconds until then, `None` if that never happened.
    async fn write_until_confirmed(
        &self,
        node: usize,
        first_id: i64,
        confirmed: &mut BTreeSet<i64>,
    ) -> Option<u128> {
        let started = Instant::now();
        let limit = Duration::from_millis(Times::from_env().failover_ms + 60_000);
        let mut last = None;
        for id in first_id.. {
            let coord = Arc::clone(&self.coords[node]);
            let answer = tokio::task::spawn_blocking(move || insert(&coord, id)).await;
            match answer.unwrap() {
                Ok(()) => {
                    confirmed.insert(id);
                    return Some(started.elapsed().as_millis());
                }
                Err(error) => last = Some(error),
            }
            if started.elapsed() > limit {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        println!("the last answer: {last:?}");
        None
    }

    /// One INSERT at the first owner, on the way of every client query.
    async fn insert(&self, id: i64) -> RedDBResult<()> {
        let coord = Arc::clone(&self.coords[self.first_owner]);
        tokio::task::spawn_blocking(move || insert(&coord, id))
            .await
            .unwrap()
    }

    fn ids(&self, node: usize) -> BTreeSet<i64> {
        let _local = LocalExecGuard::enter();
        ids_of(
            &self.runtimes[node]
                .execute_query(&format!("SELECT id FROM {TABLE}"))
                .unwrap(),
        )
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

    /// The owner is gone, and the leader has not heard of it for long enough.
    async fn lose_owner(&self) {
        self.sups[2].stop();
        self.servers[2].abort();
        let silence = Duration::from_millis(Times::from_env().failover_ms);
        while self.sups[0].recently_seen_peers(silence).contains("n3") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The leader asks the copies and decides, as in its own loop.
    async fn ask_and_decide(&self) -> usize {
        for _ in 0..2 {
            self.sups[0].broadcast_heartbeat_once().await;
        }
        self.coords[0].failover_unreachable_member("n3").await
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

    /// Nothing passes any more between `side` and the other nodes.
    fn cut(&self, side: &[usize]) {
        for ((from, to), link) in &self.links {
            if side.contains(from) != side.contains(to) {
                link.hold();
            }
        }
    }

    fn heal(&self) {
        self.links.values().for_each(Link::release);
    }

    /// The nodes that hold the rows, the owner first, as `node` knows them.
    fn holders_known_to(&self, node: usize) -> Vec<usize> {
        let catalog = self.coords[node].catalog.read();
        let range = catalog
            .range(&CollectionId::new(TABLE).unwrap(), RangeId::new(1))
            .unwrap();
        std::iter::once(range.owner())
            .chain(range.hot_mirror_replicas())
            .map(node_id_from_identity)
            .map(|id| NODES.iter().position(|name| *name == id).unwrap())
            .collect()
    }

    /// Like [`Self::settle`], for copies that may still move to other nodes.
    async fn settle_holders(&self) -> Option<Vec<usize>> {
        let deadline = Instant::now() + Duration::from_secs(90);
        let (mut quiet, mut last) = (0, Vec::new());
        while Instant::now() < deadline {
            let holders = self.holders_known_to(1);
            let first = self.ids(holders[0]);
            let equal =
                holders.len() == 3 && holders[1..].iter().all(|node| self.ids(*node) == first);
            quiet = if equal && holders == last {
                quiet + 1
            } else {
                0
            };
            if quiet == 5 {
                return Some(holders);
            }
            last = holders;
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        None
    }

    /// The confirmed rows that a node does not have, for the first three.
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
        self.other_writes.release();
        self.heal();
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

fn ids_of(result: &RuntimeQueryResult) -> BTreeSet<i64> {
    let id = |record: &UnifiedRecord| match record.get("id") {
        Some(Value::Integer(id)) => *id,
        other => panic!("unexpected id: {other:?}"),
    };
    result.result.records.iter().map(id).collect()
}

fn copy_all(from: &std::path::Path, to: &std::path::Path) {
    if from.is_dir() {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let path = entry.unwrap().path();
            copy_all(&path, &to.join(path.file_name().unwrap()));
        }
    } else {
        std::fs::copy(from, to).unwrap();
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

fn report_takeover(cluster: &Cluster, stage: &str, observed: &(String, u64)) {
    let coord = &cluster.coords[0];
    let sup = &cluster.sups[0];
    let active = coord.failover_in_progress.lock().contains("n3");
    let live = sup.recently_seen_peers(Duration::from_millis(coord.config.failover_unreachable_ms));
    let catalog = coord.catalog_snapshot();
    let range = catalog
        .range(&CollectionId::new(TABLE).unwrap(), RangeId::new(1))
        .unwrap();
    let candidates: Vec<_> = range
        .hot_mirror_replicas()
        .iter()
        .map(node_id_from_identity)
        .filter(|id| id != "n3" && (*id == coord.config.node_id || live.contains(id)))
        .map(|id| {
            let position = coord.promotion_watermark(range, &id);
            (id, position)
        })
        .collect();
    let log = sup.control_log_entries().map(|(committed, entries)| {
        let proposal = entries.iter().rev().find(|entry| {
            entry.kind == DurableControlPlaneKind::OwnershipTransition
                && matches!(
                    serde_json::from_slice::<ClusterCatalogEvent>(&entry.payload),
                    Ok(ClusterCatalogEvent::FailoverRanges { .. })
                )
        });
        (proposal.map(|entry| entry.index), committed)
    });
    println!(
        "takeover {stage} owner_epoch={observed:?} leader={:?} local_leader={} term={} active={active} \
         live={live:?} candidates={candidates:?} proposal_and_commit={log:?} applied={}",
        sup.leader_id(),
        sup.is_control_leader(),
        sup.current_term(),
        coord.applied_cp_index.load(Ordering::Acquire),
    );
}

async fn wait_for_takeover(cluster: &Cluster) -> (String, u64) {
    let coord = &cluster.coords[0];
    let initial = ("n3".to_owned(), 1);
    let mut calls = 0;
    let mut changed = 0;
    let mut saw_competitor = false;
    let mut observed = cluster.owner();
    report_takeover(cluster, "first", &observed);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while observed == initial {
        observed = cluster.owner();
        if observed != initial || tokio::time::Instant::now() >= deadline {
            break;
        }
        saw_competitor |= coord.failover_in_progress.lock().contains("n3");
        calls += 1;
        let result =
            tokio::time::timeout_at(deadline, coord.failover_unreachable_member("n3")).await;
        observed = cluster.owner();
        let Ok(count) = result else { break };
        changed += count;
        if observed == initial {
            let next = tokio::time::Instant::now() + Duration::from_millis(50);
            tokio::time::sleep_until(next.min(deadline)).await;
        }
    }
    report_takeover(cluster, "final", &observed);
    println!("calls={calls} changed={changed} saw_competitor={saw_competitor}");
    assert_eq!(observed.1, 2, "unexpected owner and epoch: {observed:?}");
    assert!(matches!(observed.0.as_str(), "n1" | "n2"), "{observed:?}");
    observed
}

// Reject duplicate IDs before comparing the first successful response.
type RecoveryRows = BTreeMap<i64, i64>;

fn recovery_rows(result: &RuntimeQueryResult) -> RecoveryRows {
    let mut rows = RecoveryRows::new();
    for record in &result.result.records {
        let (Some(Value::Integer(id)), Some(Value::Integer(value))) =
            (record.get("id"), record.get("value"))
        else {
            panic!("invalid recovery row: {record:?}");
        };
        assert!(rows.insert(*id, *value).is_none(), "duplicate key {id}");
    }
    rows
}

// Only an explicit refusal can leave the expected state unchanged. Never
// retry or infer the outcome of a write that may already be durable.
async fn recovery_write(cluster: &Cluster, sql: String) -> bool {
    let coord = Arc::clone(&cluster.coords[cluster.first_owner]);
    let statement = sql.clone();
    let task = tokio::task::spawn_blocking(move || {
        coord.intercept_query(&statement, &[], Some(CommitPolicy::Quorum), 0, false)
    });
    let answer = match tokio::time::timeout(Duration::from_secs(35), task).await {
        Ok(Ok(answer)) => answer,
        Ok(Err(error)) => panic!("unanswered {sql}: {error}"),
        Err(_) => panic!("unanswered {sql}: timed out"),
    };
    match answer {
        Ok(Some(result)) => {
            assert_eq!(result.affected_rows, 1, "unexpected reply for {sql}");
            println!("acknowledged {sql}");
            true
        }
        Ok(None) => panic!("unanswered {sql}: no cluster reply"),
        Err(RedDBError::CommitUncertain { lsn, detail }) => {
            panic!("uncertain {sql} at {lsn}: {detail}")
        }
        Err(RedDBError::Query(message)) if message == FORWARD_UNCERTAIN => {
            panic!("uncertain {sql}: {message}")
        }
        Err(RedDBError::ReadOnly(message))
            if message == CLUSTER_NOT_READY
                || message.starts_with("cluster owner lease expired for ") =>
        {
            println!("refused {sql}: {message}");
            false
        }
        Err(RedDBError::Query(message))
            if matches!(
                message.as_str(),
                CLUSTER_NOT_READY | OWNER_UNAVAILABLE | MIRROR_QUORUM_UNAVAILABLE
            ) || message.starts_with(owner_start::RANGE_NOT_COMPARED)
                || message.starts_with(LOCAL_INSTALL_PENDING) =>
        {
            println!("refused {sql}: {message}");
            false
        }
        Err(error) => panic!("unclassified reply for {sql}: {error:?}"),
    }
}

async fn seed_recovery_rows(cluster: &Cluster, count: i64) -> RecoveryRows {
    let mut expected = RecoveryRows::new();
    for id in (1..=count).chain([101]) {
        let value = id * 10;
        let sql = format!("INSERT INTO {TABLE} (id, value) VALUES ({id}, {value})");
        assert!(recovery_write(cluster, sql).await);
        expected.insert(id, value);
    }
    let update = format!("UPDATE {TABLE} SET value = 71 WHERE id = 1");
    assert!(recovery_write(cluster, update).await);
    expected.insert(1, 71);
    let delete = format!("DELETE FROM {TABLE} WHERE id = 101");
    assert!(recovery_write(cluster, delete).await);
    expected.remove(&101);
    expected
}

async fn check_recovery_read(cluster: &Cluster, node: usize, expected: &RecoveryRows) -> bool {
    recovery_reply(cluster.client_read(node, "id, value").await, node, expected)
}

fn recovery_reply(
    reply: RedDBResult<crate::runtime::OwnedQueryResult>,
    node: usize,
    expected: &RecoveryRows,
) -> bool {
    match reply {
        Ok(result) => {
            let rows = recovery_rows(&result);
            assert_eq!(&rows, expected, "stale successful read at {}", NODES[node]);
            true
        }
        Err(RedDBError::ReadOnly(message)) if message == CLUSTER_NOT_READY => {
            println!("{} read pending: {message}", NODES[node]);
            false
        }
        Err(RedDBError::Query(message))
            if matches!(
                message.as_str(),
                CLUSTER_NOT_READY | SCATTER_UNAVAILABLE | OWNER_UNAVAILABLE
            ) || message.starts_with(owner_start::RANGE_NOT_COMPARED)
                || message.starts_with(LOCAL_INSTALL_PENDING) =>
        {
            println!("{} read pending: {message}", NODES[node]);
            false
        }
        Err(error) => panic!("unexpected read error at {}: {error:?}", NODES[node]),
    }
}

async fn first_recovery_read(cluster: &Cluster, node: usize, expected: &RecoveryRows) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let attempts = if cluster.bounded_restart {
        READ_TRIES
    } else {
        1_200
    };
    for attempt in 1..=attempts {
        assert!(
            tokio::time::Instant::now() < deadline,
            "read stayed pending"
        );
        let read = check_recovery_read(cluster, node, expected);
        if tokio::time::timeout_at(deadline, read)
            .await
            .expect("read timed out")
        {
            println!(
                "{} successful read on attempt {attempt}: {expected:?}",
                NODES[node]
            );
            return;
        }
        // Only an explicit recovery refusal reaches this backoff. The first
        // read always starts immediately, even on the returning member.
        if cluster.bounded_restart && attempt == attempts {
            break;
        }
        let delay = if cluster.bounded_restart && attempt >= 8 {
            400
        } else {
            25
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    panic!("{} did not serve a successful read", NODES[node]);
}

fn local_recovery_rows(cluster: &Cluster, node: usize) -> RecoveryRows {
    let _local = LocalExecGuard::enter();
    let sql = cluster.recovery_select("id, value");
    recovery_rows(&cluster.runtimes[node].execute_query(&sql).unwrap())
}

// Check local storage independently of routing. Only use all three copies
// before isolation or after reconnection, never during the partition.
async fn check_recovery_copies(cluster: &Cluster, expected: &RecoveryRows) {
    let mut quiet = 0;
    let polls = if cluster.bounded_restart {
        COPY_POLLS
    } else {
        225
    };
    for attempt in 1..=polls {
        let rows: [_; 3] = std::array::from_fn(|node| local_recovery_rows(cluster, node));
        if rows.iter().all(|copy| copy == expected) {
            quiet += 1;
            if quiet == 5 {
                if cluster.bounded_restart {
                    println!("five stable copy checks at poll {attempt}: {expected:?}");
                }
                return;
            }
        } else {
            quiet = 0;
        }
        assert!(
            attempt < polls,
            "copies failed to settle: {rows:?}, expected {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
}

async fn check_owner_replacement(cluster: &Cluster, round: usize, heard_again: bool) {
    let mut expected = seed_recovery_rows(cluster, 20).await;
    check_recovery_copies(cluster, &expected).await;
    for _ in 0..2 {
        cluster.sups[0].broadcast_heartbeat_once().await;
    }

    cluster.heartbeats.hold();
    cluster.writes.hold();
    tokio::time::sleep(Duration::from_millis(Times::from_env().failover_ms + 1_000)).await;
    let mut acks = cluster.sups[0].broadcast_heartbeat_once().await;
    for id in 21..=25 {
        let value = id * 10;
        let sql = format!("INSERT INTO {TABLE} (id, value) VALUES ({id}, {value})");
        if recovery_write(cluster, sql).await {
            expected.insert(id, value);
        }
    }
    if heard_again {
        acks = cluster.sups[0].broadcast_heartbeat_once().await;
    }
    println!(
        "ROUND {round} heard_again={heard_again} heartbeat_acks={acks} late_confirmed={} expected={expected:?}",
        expected.len() - 20
    );
    let takeover = wait_for_takeover(cluster).await;
    let node = NODES
        .iter()
        .position(|name| *name == takeover.0.as_str())
        .unwrap();
    let before = cluster.owner_known_to(node);
    let served = tokio::time::timeout(
        Duration::from_secs(10),
        check_recovery_read(cluster, node, &expected),
    )
    .await
    .expect("owner read timed out before reconnection");
    println!("owner={takeover:?} served_before_reconnection={served}");
    if served {
        assert_eq!(
            before, takeover,
            "read started before the owner applied takeover"
        );
        assert_eq!(cluster.owner_known_to(node), takeover);
    }

    cluster.heartbeats.release();
    cluster.writes.release();
    cluster.start_loops();
    first_recovery_read(cluster, node, &expected).await;
    assert_eq!(cluster.owner_known_to(node), takeover);
    check_recovery_copies(cluster, &expected).await;
    assert_eq!(cluster.owner_known_to(node), takeover);
    first_recovery_read(cluster, node, &expected).await;
    assert_eq!(cluster.owner_known_to(node), takeover);
}

async fn owner_replaced_after_a_write(heard_again: bool) {
    for round in 1..=rounds() {
        let cluster = Cluster::start().await;
        let result = AssertUnwindSafe(check_owner_replacement(&cluster, round, heard_again))
            .catch_unwind()
            .await;
        cluster.stop().await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_owner_has_every_confirmed_write() {
    owner_replaced_after_a_write(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_owner_heard_again_has_every_confirmed_write() {
    owner_replaced_after_a_write(true).await;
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

/// The owner confirms its last writes with `n2` and dies. The leader has not
/// heard of `n2` since then, but recently enough to count it. The new owner
/// must still have every confirmed write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_reports_late_keeps_its_confirmed_writes() {
    let silence = Duration::from_millis(Times::from_env().failover_ms);
    let mut lost = 0;
    for round in 1..=rounds() {
        let cluster = Cluster::start_quiet().await;
        let mut confirmed = BTreeSet::new();
        for id in 1..=20 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the first rows did not arrive");
        for _ in 0..2 {
            cluster.sups[0].broadcast_heartbeat_once().await;
        }
        // The last report of `n2` is a little younger than that of the owner.
        cluster.heartbeats.hold();
        tokio::time::sleep(Duration::from_millis(800)).await;
        cluster.sups[0].broadcast_heartbeat_once().await;

        cluster.writes.hold();
        for id in 21..=25 {
            if cluster.insert(id).await.is_ok() {
                confirmed.insert(id);
            }
        }
        assert!(confirmed.len() > 20, "the owner had no lease any more");
        cluster.lose_owner().await;
        assert!(cluster.sups[0].recently_seen_peers(silence).contains("n2"));
        // What the leader knows is from before the owner's last writes.
        let mut changed = cluster.coords[0].failover_unreachable_member("n3").await;
        if changed == 0 {
            changed = cluster.ask_and_decide().await;
        }
        let (owner, epoch) = cluster.owner();
        let node = NODES.iter().position(|name| *name == owner).unwrap();
        let missing = cluster.missing(&confirmed);
        println!(
            "ROUND {round} late_report changed={changed} owner={owner} epoch={epoch} \
             confirmed={} missing={missing:?}",
            confirmed.len(),
        );
        assert_eq!((changed, epoch), (1, 2), "nobody took over");
        lost += usize::from(!missing[node].is_empty());
        cluster.stop().await;
    }
    println!("SUM late_report: {lost} rounds lost confirmed rows");
    assert_eq!(lost, 0);
}

/// Only `n2` has the owner's last writes, and it can't tell its position. The
/// other copy must not become the owner, and nobody else is needed when `n2`
/// answers again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_waits_for_a_copy_that_may_have_more() {
    let cluster = Cluster::start_quiet().await;
    let mut confirmed = BTreeSet::new();
    for id in 1..=20 {
        cluster.insert(id).await.unwrap();
        confirmed.insert(id);
    }
    assert!(cluster.settle().await, "the first rows did not arrive");
    cluster.writes.hold();
    for id in 21..=25 {
        cluster.insert(id).await.unwrap();
        confirmed.insert(id);
    }
    // As after a restart of `n2`, before an owner has checked its copy.
    let end = PRODUCTION_HASH_SLOT_COUNT;
    let n2 = &cluster.coords[1];
    n2.snapshot_installs.begin(None, TABLE, 1, end).unwrap();
    cluster.lose_owner().await;
    assert_eq!(cluster.ask_and_decide().await, 0, "without an answer");

    // Its position on the disk is enough. It is the newest of both copies.
    let copy = n2.range_mirror_state(TABLE, 1);
    copy.state.lock().resume_epoch = Some(1);
    let position = n2.copies_at_start_proto().0.pop().unwrap();
    assert_eq!((position.row_epoch, position.applied_lsn), (Some(1), 25));
    assert_eq!(cluster.ask_and_decide().await, 1, "with its position");
    assert!(!n2.range_install_incomplete(TABLE, 1));
    assert_eq!(cluster.owner(), ("n2".into(), 2));
    assert!(cluster.missing(&confirmed)[1].is_empty());
    cluster.stop().await;
}

/// Only `n2` and the owner have the last confirmed writes. `n2` restarts, then
/// the owner dies for good, before it has checked the copy of `n2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_newest_copy_takes_over_after_its_restart() {
    let mut bad = 0;
    for round in 1..=rounds() {
        let mut cluster = Cluster::start().await;
        cluster.log_the_table().await;
        let mut confirmed = BTreeSet::new();
        for id in 1..=20 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the first rows did not arrive");
        cluster.writes.hold();
        for id in 21..=25 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        cluster.sups[2].stop();
        cluster.servers[2].abort();
        cluster.heartbeats.hold();
        cluster.restart(&[1]).await;
        let position = cluster.coords[1].copies_at_start_proto().0.pop().unwrap();
        assert_eq!((position.row_epoch, position.applied_lsn), (Some(1), 25));

        cluster.start_loops();
        let closed_ms = cluster
            .write_until_confirmed(0, 1_000, &mut confirmed)
            .await;
        let equal = cluster.settle_nodes(&[0, 1]).await;
        let [n1, n2, _] = cluster.missing(&confirmed);
        println!(
            "ROUND {round} newest_restarted closed_ms={closed_ms:?} owner={:?} equal={equal} \
             missing={:?}",
            cluster.owner(),
            [&n1, &n2],
        );
        assert_eq!(cluster.owner(), ("n2".into(), 2));
        bad += usize::from(closed_ms.is_none() || !equal || !n1.is_empty() || !n2.is_empty());
        cluster.stop().await;
    }
    println!("SUM newest_restarted: {bad} rounds lost rows or stayed closed");
    assert_eq!(bad, 0);
}

/// All nodes restart together, and the owner comes back or not. The last
/// confirmed writes are only on the owner and on `n2`.
async fn a_restart_of_all_nodes(owner_comes_back: bool) {
    let mut bad = 0;
    for round in 1..=rounds() {
        let mut cluster = Cluster::start().await;
        cluster.log_the_table().await;
        let mut confirmed = BTreeSet::new();
        for id in 1..=20 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the first rows did not arrive");
        cluster.writes.hold();
        for id in 21..=25 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        let alive: &[usize] = if owner_comes_back {
            &[0, 1, 2]
        } else {
            &[0, 1]
        };
        if !owner_comes_back {
            cluster.sups[2].stop();
            cluster.servers[2].abort();
            cluster.heartbeats.hold();
        }
        assert!(!cluster.restart(alive).await, "a lease from before");
        cluster.writes.release();
        cluster.start_loops();
        let closed_ms = cluster
            .write_until_confirmed(0, 1_000, &mut confirmed)
            .await;
        let equal = cluster.settle_nodes(alive).await;
        let missing = &cluster.missing(&confirmed)[..alive.len()];
        println!(
            "ROUND {round} all_restarted owner_comes_back={owner_comes_back} \
             closed_ms={closed_ms:?} owner={:?} equal={equal} missing={missing:?}",
            cluster.owner(),
        );
        bad +=
            usize::from(closed_ms.is_none() || !equal || missing.iter().any(|ids| !ids.is_empty()));
        cluster.stop().await;
    }
    println!(
        "SUM all_restarted owner_comes_back={owner_comes_back}: {bad} rounds lost rows or \
         stayed closed"
    );
    assert_eq!(bad, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_restart_of_all_nodes_the_cluster_writes_again() {
    a_restart_of_all_nodes(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_restart_of_all_nodes_a_copy_replaces_a_dead_owner() {
    a_restart_of_all_nodes(false).await;
}

/// A cluster of one server elects itself, writes, and does so again after a
/// restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_of_one_server_writes_before_and_after_a_restart() {
    let past_the_lease = Duration::from_millis(Times::from_env().lease_ms + 2_000);
    let mut cluster = Cluster::start_with(None, &[], Some(1)).await;
    cluster.log_the_table().await;
    cluster.start_loops();
    let mut confirmed = BTreeSet::new();
    for id in 1..=20 {
        cluster.insert(id).await.unwrap();
        confirmed.insert(id);
    }
    // No other server renews its lease.
    tokio::time::sleep(past_the_lease).await;
    cluster.insert(21).await.unwrap();
    confirmed.insert(21);
    cluster.restart(&[0]).await;
    cluster.start_loops();
    let closed_ms = cluster
        .write_until_confirmed(0, 1_000, &mut confirmed)
        .await;
    println!("ROUND 1 one_server closed_ms={closed_ms:?}");
    assert!(closed_ms.is_some());
    tokio::time::sleep(past_the_lease).await;
    let again_ms = cluster
        .write_until_confirmed(0, 2_000, &mut confirmed)
        .await;
    println!("ROUND 1 one_server again_ms={again_ms:?}");
    assert!(again_ms.is_some_and(|ms| ms < 1_000));
    assert_eq!(cluster.ids(0), confirmed);
    assert_eq!(cluster.owner(), ("n1".into(), 1));
    cluster.stop().await;
}

/// The leader has written down a takeover and dies before it is committed. The
/// next leader finishes it, and the former owner becomes a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_takeover_that_its_leader_left_open_is_finished() {
    let cluster = Cluster::start().await;
    cluster.log_the_table().await;
    let mut confirmed = BTreeSet::new();
    for id in 1..=20 {
        cluster.insert(id).await.unwrap();
        confirmed.insert(id);
    }
    assert!(cluster.settle().await, "the first rows did not arrive");
    let leader = &cluster.sups[0];
    let ranges = vec![WireRangeOwnership {
        collection: TABLE.into(),
        range_id: 1,
        slot_start: 0,
        slot_end: PRODUCTION_HASH_SLOT_COUNT,
        owner_id: "n2".into(),
        hot_mirror_replicas: vec!["n1".into()],
        replication_factor: 3,
        ownership_epoch: 2,
        catalog_version: 2,
        shard_key_mode: "hash".into(),
    }];
    let payload = serde_json::to_vec(&ClusterCatalogEvent::FailoverRanges {
        ranges,
        starts: BTreeMap::new(),
    })
    .unwrap();
    leader
        .control_log()
        .append(
            leader.current_term(),
            DurableControlPlaneKind::OwnershipTransition,
            payload,
        )
        .unwrap();
    leader.broadcast_heartbeat_once().await;
    assert_eq!(cluster.sups[1].open_decisions().len(), 1);
    assert_eq!(cluster.owner_known_to(1), ("n3".into(), 1));
    leader.stop();
    cluster.servers[0].abort();
    cluster.start_loops();
    // The owner may write until its lease ends. The takeover comes after that.
    let deadline = Instant::now() + Duration::from_secs(60);
    while cluster.owner_known_to(1).1 == 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let closed_ms = cluster
        .write_until_confirmed(1, 1_000, &mut confirmed)
        .await;
    let equal = cluster.settle_nodes(&[1, 2]).await;
    let [_, n2, n3] = cluster.missing(&confirmed);
    println!(
        "ROUND 1 left_open closed_ms={closed_ms:?} owner={:?} equal={equal} missing={:?}",
        cluster.owner_known_to(1),
        [&n2, &n3],
    );
    assert_eq!(cluster.owner_known_to(1), ("n2".into(), 2));
    assert!(closed_ms.is_some() && equal && n2.is_empty() && n3.is_empty());
    cluster.stop().await;
}

/// The copies store a write when the owner's lease is over. The leader may
/// have asked them before, so the client must not hear that it is safe.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_is_stored_after_the_lease_is_not_confirmed() {
    let cluster = Cluster::start_quiet().await;
    cluster.insert(1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(Times::from_env().lease_ms * 2 / 3)).await;
    cluster.writes.hold();
    cluster.other_writes.hold();
    let coord = Arc::clone(&cluster.coords[2]);
    let write = tokio::task::spawn_blocking(move || insert(&coord, 2));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(cluster.sups[2].has_valid_cluster_lease());
    while cluster.sups[2].has_valid_cluster_lease() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    cluster.writes.release();
    cluster.other_writes.release();
    let answer = write.await.unwrap();
    println!("ROUND 1 stored_late answer={answer:?}");
    let Err(RedDBError::CommitUncertain { detail, .. }) = answer else {
        panic!("{answer:?}");
    };
    assert!(
        detail.ends_with("ended before the write was confirmed"),
        "{detail}"
    );
    cluster.stop().await;
}

/// A takeover that is in the leader's log may still happen. The former owner
/// gets no lease before that is clear, although it answers again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_gets_no_lease_while_its_takeover_is_open() {
    let cluster = Cluster::start_quiet().await;
    let leader = &cluster.sups[0];
    let ranges = vec![WireRangeOwnership {
        collection: TABLE.into(),
        range_id: 1,
        slot_start: 0,
        slot_end: PRODUCTION_HASH_SLOT_COUNT,
        owner_id: "n2".into(),
        hot_mirror_replicas: vec!["n1".into()],
        replication_factor: 3,
        ownership_epoch: 2,
        catalog_version: 2,
        shard_key_mode: "hash".into(),
    }];
    let payload = serde_json::to_vec(&ClusterCatalogEvent::FailoverRanges {
        ranges,
        starts: BTreeMap::new(),
    })
    .unwrap();
    let kind = DurableControlPlaneKind::OwnershipTransition;
    leader
        .control_log()
        .append(leader.current_term(), kind, payload)
        .unwrap();
    let limit = Duration::from_millis(Times::from_env().lease_ms * 2);
    let started = Instant::now();
    while cluster.sups[2].has_valid_cluster_lease() {
        assert!(started.elapsed() < limit, "it still gets leases");
        leader.broadcast_heartbeat_once().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(cluster.owner_known_to(2), ("n3".into(), 1));

    let mut seen = None;
    for _ in 0..2 {
        leader.finish_open_decision(&mut seen).await;
    }
    for _ in 0..3 {
        leader.broadcast_heartbeat_once().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(cluster.owner_known_to(2), ("n2".into(), 2));
    assert!(cluster.sups[2].has_valid_cluster_lease());
    cluster.stop().await;
}

#[test]
fn enough_copies_answer_to_find_every_confirmed_row() {
    // Copies in the configuration, copies besides the owner, answers.
    for (replication_factor, copies, needed) in [
        (1, 0, 1),
        (2, 1, 1),
        (3, 2, 2),
        (3, 1, 1),
        (4, 3, 2),
        (5, 4, 3),
        (5, 3, 2),
    ] {
        assert_eq!(answers_for_takeover(replication_factor, copies), needed);
        // Any `needed` copies share one with any that confirmed a row.
        assert!(needed + replication_factor / 2 > copies);
    }
}

#[test]
fn the_newest_copy_is_the_one_with_the_newest_rows() {
    let copy = |name: &str, row_epoch: Option<u64>, lsn, unchecked| {
        let position = CopyPosition {
            row_epoch,
            lsn,
            unchecked,
        };
        (node_identity_for_id(name), position)
    };
    let chosen = |answers: &[(NodeIdentity, CopyPosition)]| {
        newest_copies(answers, 2).map(|(ids, _)| {
            let names = ids.iter().map(node_id_from_identity);
            names.collect::<Vec<_>>().join(" ")
        })
    };
    // `a` owned the range before and has rows that nobody confirmed.
    let former = copy("a", Some(1), 30, false);
    let current = copy("b", Some(2), 28, false);
    assert_eq!(chosen(&[former.clone(), current.clone()]).unwrap(), "b");
    assert_eq!(chosen(std::slice::from_ref(&current)), None, "one answer");
    let equal = copy("c", Some(2), 28, false);
    assert_eq!(chosen(&[current.clone(), equal]).unwrap(), "b c");
    // After its restart a copy only says how far it is.
    let behind = copy("c", Some(2), 27, true);
    assert_eq!(chosen(&[current.clone(), behind]).unwrap(), "b");
    let ahead = copy("c", Some(2), 29, true);
    assert_eq!(chosen(&[current.clone(), ahead]).unwrap(), "c");
    let as_new = copy("c", Some(2), 28, true);
    assert_eq!(chosen(&[as_new, current.clone()]).unwrap(), "b");
    // An older node says no epoch.
    let older = copy("c", None, 29, false);
    assert_eq!(chosen(&[current, older]).unwrap(), "c");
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
             refused={} first_refused={:?} settled={settled} at_the_end={:?} \
             missing={missing:?}",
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

/// What a row may be at the end: its value, or `None` if it isn't there.
type History = BTreeMap<i64, Vec<Option<i64>>>;

/// One client that inserts, changes and deletes rows which nobody else writes,
/// until `stop`. After an error it leaves the row alone: the statement may
/// have run or not.
fn change_rows(coord: &Arc<LiveClusterCoordinator>, client: i64, stop: &AtomicBool) -> History {
    let run = |sql: String| {
        coord
            .intercept_query(&sql, &[], Some(CommitPolicy::Quorum), 0, false)
            .map(|result| result.expect("a cluster statement").affected_rows)
    };
    let mut history = History::new();
    for id in (client..).step_by(8) {
        if stop.load(Ordering::Acquire) {
            break;
        }
        // The new row, the row before it, and the one before that.
        let insert = format!("INSERT INTO {TABLE} (id, value) VALUES ({id}, 0)");
        let mut steps = vec![(id, Some(0), insert)];
        for back in 1..=3 {
            let (id, value) = (id - 8 * back, back);
            let update = format!("UPDATE {TABLE} SET value = {value} WHERE id = {id}");
            steps.push((id, Some(value), update));
        }
        if id / 8 % 2 == 0 {
            let id = id - 8 * 4;
            steps.push((id, None, format!("DELETE FROM {TABLE} WHERE id = {id}")));
        }
        for (id, state, sql) in steps {
            let is_new = state == Some(0);
            let before = match history.get(&id).map(Vec::as_slice) {
                None if is_new => None,
                Some([Some(value)]) => Some(*value),
                _ => continue,
            };
            let states = match run(sql) {
                Ok(1) => vec![state],
                // The row was confirmed, and is not there any more.
                Ok(rows) => panic!("{rows} rows changed: row {id} had {before:?}"),
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(5));
                    vec![before, state]
                }
            };
            history.insert(id, states);
        }
    }
    history
}

/// The owner is replaced while clients insert, change and delete rows, and its
/// last statements reached no copy. It lives on as a copy: every node ends
/// with what the clients saw confirmed, also for an `UPDATE` or a `DELETE`
/// that the former owner has alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_owner_keeps_and_undoes_changes_as_the_clients_saw_them() {
    let (mut bad, mut undone) = (0, 0);
    for round in 1..=rounds() {
        let cluster = Cluster::start().await;
        cluster.start_loops();
        let stop = Arc::new(AtomicBool::new(false));
        let clients: Vec<_> = (1..=8)
            .map(|client| {
                let (coord, stop) = (Arc::clone(&cluster.coords[2]), Arc::clone(&stop));
                tokio::task::spawn_blocking(move || change_rows(&coord, client, &stop))
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        cluster.heartbeats.hold();
        cluster.writes.hold();
        cluster.other_writes.hold();
        let held = Instant::now();
        let longest = Duration::from_millis(Times::from_env().failover_ms + 10_000);
        while cluster.owner().1 == 1 && held.elapsed() < longest {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let rows = |node: usize| -> BTreeMap<i64, i64> {
            let _local = LocalExecGuard::enter();
            let sql = format!("SELECT id, value FROM {TABLE}");
            let answer = cluster.runtimes[node].execute_query(&sql).unwrap();
            let records = answer.result.records.iter();
            records
                .map(|record| match (record.get("id"), record.get("value")) {
                    (Some(Value::Integer(id)), Some(Value::Integer(value))) => (*id, *value),
                    other => panic!("unexpected row: {other:?}"),
                })
                .collect()
        };
        let (former, new) = (rows(2), rows(1));
        let alone = former.iter().filter(|(id, v)| new.get(id) != Some(v));
        let alone = alone.count() + new.keys().filter(|id| !former.contains_key(id)).count();
        let (owner, epoch) = cluster.owner();
        cluster.heartbeats.release();
        cluster.writes.release();
        cluster.other_writes.release();
        tokio::time::sleep(Duration::from_millis(3_000)).await;
        stop.store(true, Ordering::Release);
        let mut history = History::new();
        for client in clients {
            history.extend(client.await.unwrap());
        }

        let deadline = Instant::now() + Duration::from_secs(90);
        let mut quiet = 0;
        while quiet < 5 && Instant::now() < deadline {
            let first = rows(0);
            quiet = if rows(1) == first && rows(2) == first {
                quiet + 1
            } else {
                0
            };
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
        let wrong: [Vec<_>; 3] = std::array::from_fn(|node| {
            let rows = rows(node);
            let is_wrong =
                |(id, states): &(&i64, &Vec<_>)| !states.contains(&rows.get(id).copied());
            let wrong = history.iter().filter(is_wrong);
            wrong
                .map(|(id, states)| (*id, states.clone(), rows.get(id).copied()))
                .collect()
        });
        let open = history.values().filter(|states| states.len() > 1).count();
        println!(
            "ROUND {round} changes owner={owner} epoch={epoch} rows={} not_confirmed={open} \
             other_rows_at_the_former_owner={alone} equal={} wrong={wrong:?}",
            history.len(),
            quiet == 5,
        );
        assert!(epoch > 1, "nobody took over");
        undone += alone;
        bad += usize::from(quiet < 5 || wrong.iter().any(|rows| !rows.is_empty()));
        cluster.stop().await;
    }
    println!("SUM changes: {bad} rounds ended with other rows than the clients saw");
    assert_eq!(bad, 0);
    // One round in ten has nothing to undo.
    assert!(undone > 0 || rounds() < 5, "no former owner had rows alone");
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

/// Five nodes under load, and the network breaks in two: the leader `n1` and
/// the owner `n3` on one side, the majority on the other. Two leaders at the
/// same time never lead to two owners, and no confirmed write is lost.
async fn a_cut_in_two_sides(mirrors: [&str; 2]) -> usize {
    let times = Times::from_env();
    let mut bad = 0;
    for round in 1..=rounds() {
        let cluster = Cluster::start_with(None, &mirrors, Some(5)).await;
        cluster.start_loops();
        let load = Load::start(&cluster.coords[2]);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let before = cluster.ids(2).len();
        cluster.cut(&[0, 2]);
        let cut = Instant::now();

        // Long enough for an election, the last leases and the takeover.
        let longest = Duration::from_millis(times.failover_ms * 2 + 15_000);
        let (mut elected_ms, mut taken_ms, mut two_owners) = (None, None, false);
        while cut.elapsed() < longest {
            if elected_ms.is_none()
                && [1, 3, 4]
                    .iter()
                    .any(|n| cluster.sups[*n].is_control_leader())
            {
                elected_ms = Some(cut.elapsed().as_millis());
            }
            if [1, 3, 4].iter().any(|n| cluster.owner_known_to(*n).1 > 1) {
                taken_ms.get_or_insert(cut.elapsed().as_millis());
                two_owners |= cluster.sups[2].has_valid_cluster_lease();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let leases = [0, 2].map(|n| cluster.sups[n].has_valid_cluster_lease());

        // The new owner takes a write while the network is still cut.
        let mut late = BTreeSet::new();
        let mut open_in_the_cut = false;
        if taken_ms.is_some() {
            let coord = Arc::clone(&cluster.coords[cluster.holders_known_to(1)[0]]);
            let answer = tokio::task::spawn_blocking(move || insert(&coord, 100_000_000)).await;
            open_in_the_cut = answer.unwrap().is_ok();
            if open_in_the_cut {
                late.insert(100_000_000);
            }
        }

        cluster.heal();
        let healed = Instant::now();
        let mut open_ms = None;
        let mut id = 100_000_001;
        while open_ms.is_none() && healed.elapsed() < Duration::from_secs(60) {
            let coord = Arc::clone(&cluster.coords[1]);
            let answer = tokio::task::spawn_blocking(move || insert(&coord, id)).await;
            if answer.unwrap().is_ok() {
                late.insert(id);
                open_ms = Some(healed.elapsed().as_millis());
            }
            id += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (mut confirmed, _) = load.stop().await;
        confirmed.append(&mut late);
        let holders = cluster.settle_holders().await;
        let nodes = holders
            .clone()
            .unwrap_or_else(|| cluster.holders_known_to(1));
        let missing: Vec<Vec<i64>> = nodes
            .iter()
            .map(|node| confirmed.difference(&cluster.ids(*node)).copied().collect())
            .collect();
        println!(
            "ROUND {round} cut mirrors={mirrors:?} before={before} elected_ms={elected_ms:?} \
             taken_ms={taken_ms:?} two_owners={two_owners} leases={leases:?} \
             open_in_the_cut={open_in_the_cut} open_ms={open_ms:?} owner={:?} \
             confirmed={} holders={nodes:?} equal={} missing={missing:?}",
            cluster.owner_known_to(1),
            confirmed.len(),
            holders.is_some(),
        );
        assert!(elected_ms.is_some(), "the majority has no leader");
        // Without an answer of a copy on the other side nobody takes over.
        let expected = !mirrors.contains(&"n1");
        assert_eq!((taken_ms.is_some(), open_in_the_cut), (expected, expected));
        assert!(
            !two_owners,
            "the former owner had a lease after the takeover"
        );
        assert_eq!(leases, [false, false]);
        bad += usize::from(
            open_ms.is_none() || holders.is_none() || missing.iter().any(|ids| !ids.is_empty()),
        );
        cluster.stop().await;
    }
    println!("SUM cut mirrors={mirrors:?}: {bad} rounds lost rows or ended with different copies");
    bad
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_with_the_copies_in_the_majority_loses_no_write() {
    assert_eq!(a_cut_in_two_sides(["n2", "n4"]).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_with_a_copy_on_each_side_loses_no_write() {
    assert_eq!(a_cut_in_two_sides(["n1", "n2"]).await, 0);
}

/// The answers of the voters were on their way for a second. The leader's
/// lease counts from its question, because they may have elected another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_answers_do_not_make_the_leaders_lease_longer() {
    let cluster = Cluster::start_with(Some(3_600_000), &["n1", "n2"], Some(3)).await;
    let leader = Arc::clone(&cluster.sups[0]);
    cluster.cut(&[0]);
    let asked = Instant::now();
    let round = tokio::spawn({
        let leader = Arc::clone(&leader);
        async move { leader.broadcast_heartbeat_once().await }
    });
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    cluster.heal();
    assert!(round.await.unwrap() >= 2, "no majority answered");
    while leader.has_valid_cluster_lease() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let lease_ms = asked.elapsed().as_millis() as u64;
    println!("ROUND 1 slow_answers lease_ms={lease_ms}");
    assert!(lease_ms < Times::from_env().margin_ms + 600);
    cluster.stop().await;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Disk {
    Kept,
    /// From before the last confirmed writes.
    Old,
    Empty,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provisional_leader_cannot_serve_an_empty_catalog() {
    #[derive(Debug)]
    struct Admission {
        leader: bool,
        lease: bool,
        confirmed: bool,
        applied: u64,
        committed: u64,
        log: reddb_file::RdbFileResult<(u64, u64, u64)>,
        ranges: usize,
        ready: bool,
    }

    let mut cluster = Cluster::start_with(None, &["n1", "n2"], Some(3)).await;
    cluster.log_the_table().await;
    let expected = seed_recovery_rows(&cluster, 1).await;
    check_recovery_copies(&cluster, &expected).await;
    cluster.stop_nodes(&[0]).await;
    cluster.change_disk(0, None);
    // serve_on starts a heartbeat before its first sleep. Hold both directions.
    cluster.cut(&[0]);
    let initial_lease = cluster.start_stopped(&[0]).await;
    let table = {
        let _local = LocalExecGuard::enter();
        cluster.runtimes[0].execute_query(&format!(
            "CREATE TABLE {TABLE} (id INT PRIMARY KEY, value INT)"
        ))
    };
    let first = &cluster.sups[0];
    let coord = &cluster.coords[0];
    let observe = || Admission {
        leader: first.is_control_leader(),
        lease: first.has_valid_cluster_lease(),
        confirmed: first.has_confirmed_leadership(),
        applied: coord.applied_cp_index.load(Ordering::Acquire),
        committed: first.cached_control_plane_commit_index(),
        log: first.control_log().summary(),
        ranges: coord.catalog_snapshot().range_count(),
        ready: coord.ready_to_route(),
    };
    let before = observe();
    let read = tokio::time::timeout(Duration::from_secs(10), cluster.client_read(0, "id, value"))
        .await
        .expect("isolated read timed out");
    let after = observe();
    println!(
        "isolated first server initial_lease={initial_lease} before={before:?} \
         read={read:?} after={after:?}"
    );
    table.unwrap();
    assert!(
        matches!(
            &read,
            Err(RedDBError::ReadOnly(message)) if message == CLUSTER_NOT_READY
        ),
        "unexpected isolated read: {read:?}"
    );
    assert!(
        initial_lease && before.lease && after.lease,
        "inconclusive: the provisional lease did not cover the read"
    );
    assert!(first.inventory_id().is_none() && first.asks_copies_at_start());
    for state in [before, after] {
        assert!(
            state.leader && state.lease && state.applied >= state.committed,
            "the old guard would not have admitted the read: {state:?}"
        );
        assert_eq!(state.applied, 0);
        assert_eq!(state.committed, 0);
        assert_eq!(state.log.unwrap(), (0, 0, 0));
        assert_eq!(state.ranges, 0);
        assert!(!state.confirmed && !state.ready);
    }

    // Let the two intact peers elect a leader before the empty node rejoins.
    let until = Instant::now() + Duration::from_secs(30);
    while !cluster.sups[1..]
        .iter()
        .any(|peer| peer.has_confirmed_leadership() && peer.current_term() > first.current_term())
    {
        assert!(
            Instant::now() < until,
            "the intact peers did not elect a leader"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    cluster.heal();
    first_recovery_read(&cluster, 0, &expected).await;
    let placement = cluster.owner_known_to(0);
    let owner = cluster.holders_known_to(0)[0];
    if owner != 0 {
        assert_eq!(cluster.owner_known_to(owner), placement);
        first_recovery_read(&cluster, owner, &expected).await;
    }
    assert_eq!(cluster.owner_known_to(owner), placement);
    check_recovery_copies(&cluster, &expected).await;
    first_recovery_read(&cluster, owner, &expected).await;
    assert_eq!(cluster.owner_known_to(owner), placement);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_with_quorum_waits_for_its_local_catalog() {
    let cluster = Cluster::start_quiet().await;
    cluster.log_the_table().await;
    let leader = &cluster.sups[0];
    assert!(leader.has_confirmed_leadership());
    assert!(leader.cached_control_plane_commit_index() > 0);
    // Rebuild the local routing state against an already committed log.
    let coord = LiveClusterCoordinator::new(cluster.coords[0].config().clone(), Arc::clone(leader));
    assert_eq!(coord.catalog_snapshot().range_count(), 0);
    assert!(!coord.ready_to_route());
    coord.sync_from_supervisor_log();
    assert_eq!(coord.catalog_snapshot().range_count(), 1);
    assert!(coord.ready_to_route());
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_without_its_catalog_cannot_answer_from_an_empty_table() {
    let mut cluster = Cluster::start_quiet().await;
    cluster.log_the_table().await;
    cluster.insert(1).await.unwrap();
    assert!(cluster.settle().await);
    cluster.stop_nodes(&[2]).await;
    cluster.change_disk(2, None);
    cluster.start_stopped(&[2]).await;
    // Recreate the definition before the first heartbeat brings the placement.
    {
        let _local = LocalExecGuard::enter();
        cluster.runtimes[2]
            .execute_query(&format!(
                "CREATE TABLE {TABLE} (id INT PRIMARY KEY, value INT)"
            ))
            .unwrap();
    }
    assert_eq!(cluster.coords[2].catalog_snapshot().range_count(), 0);
    let read = cluster.read_at(2).await;
    assert!(
        matches!(&read, Err(RedDBError::ReadOnly(message)) if message == CLUSTER_NOT_READY),
        "read before the first catalog: {read:?}"
    );
    assert!(!cluster.coords[2].ready_to_route());
    for _ in 0..3 {
        cluster.sups[0].broadcast_heartbeat_once().await;
    }
    assert!(cluster.coords[2].ready_to_route());
    assert_eq!(cluster.coords[2].catalog_snapshot().range_count(), 1);
    assert!(
        cluster.read_at(2).await.is_err(),
        "owner still needs its copies"
    );
    cluster.stop().await;
}

// Only n2 can acknowledge the owner's last write. Drop any delayed delivery
// to n1 when the owner stops, before the next heartbeat chooses a successor.
async fn promote_second_member(cluster: &mut Cluster, expected: &mut RecoveryRows) {
    let polls = if cluster.bounded_restart {
        PROMOTE_POLLS
    } else {
        300
    };
    if cluster.bounded_restart {
        println!("bounded promotion polls={polls}");
    }
    cluster.links[&(2, 0)].hold();
    let sql = format!("INSERT INTO {TABLE} (id, value) VALUES (3, 30)");
    assert!(
        recovery_write(cluster, sql).await,
        "missing late acknowledgement"
    );
    assert_eq!(local_recovery_rows(cluster, 0), *expected);
    expected.insert(3, 30);
    for node in [1, 2] {
        assert_eq!(local_recovery_rows(cluster, node), *expected);
    }
    cluster.stop_nodes(&[2]).await;
    cluster.links[&(2, 0)].reset();
    assert!(!local_recovery_rows(cluster, 0).contains_key(&3));
    let promoted = ("n2".to_owned(), 2);
    let original = ("n3".to_owned(), 1);
    let mut served = false;
    // The default failure detector needs 7.5 seconds of silence. Spread
    // bounded observations across that window plus time for propagation.
    let interval = if cluster.bounded_restart {
        Duration::from_millis(Times::from_env().failover_ms + 5_000) / (PROMOTE_POLLS - 1) as u32
    } else {
        Duration::from_millis(100)
    };
    for _ in 0..polls {
        let placement = cluster.owner_known_to(1);
        if placement == promoted {
            if !served {
                first_recovery_read(cluster, 1, expected).await;
                assert_eq!(cluster.owner_known_to(1), promoted);
                served = true;
                println!("n2 served the last confirmed row before n3 rejoined");
            }
            // The two members can apply the same decision on different heartbeats.
            let peer = cluster.owner_known_to(0);
            if peer == promoted {
                println!("n1 and n2 agree on n2 at epoch 2 before n3 rejoined");
                return;
            }
            assert_eq!(peer, original, "unexpected placement on n1");
        } else {
            assert!(!served, "n2 lost ownership before n3 returned");
            assert_eq!(placement, original, "unexpected promotion");
        }
        tokio::time::sleep(interval).await;
    }
    panic!(
        "takeover incomplete: n2 served={served}, n1 sees {:?}",
        cluster.owner()
    );
}

// A retained copy can already contain all the rows while it is still excluded
// from placement. Require the owner and both mirrors back in all three catalogs.
fn all_copies_assigned(cluster: &Cluster, placement: &(String, u64)) -> bool {
    (0..3).all(|node| {
        let mut holders = cluster.holders_known_to(node);
        holders.sort_unstable();
        holders == [0, 1, 2] && cluster.owner_known_to(node) == *placement
    })
}

async fn verify_rejoined_range(cluster: &Cluster, expected: &RecoveryRows) {
    let mut placement = cluster.owner();
    let mut quiet = 0;
    let polls = if cluster.bounded_restart {
        REJOIN_POLLS
    } else {
        150
    };
    let promoted = cluster.bounded_restart && cluster.bounded_recovery_limit == Some(4);
    let started = Instant::now();
    for poll in 1..=polls {
        let current = cluster.owner();
        if current != placement {
            placement = current;
            quiet = 0;
        }
        let assigned = all_copies_assigned(cluster, &placement);
        let matches = if promoted {
            let rows: [_; 3] = std::array::from_fn(|node| local_recovery_rows(cluster, node));
            println!(
                "promotion sample {poll} ms={} assigned={assigned} copies={rows:?}",
                started.elapsed().as_millis()
            );
            assigned && rows.iter().all(|copy| copy == expected)
        } else {
            assigned && (0..3).all(|node| local_recovery_rows(cluster, node) == *expected)
        };
        if matches {
            quiet += 1;
            if quiet == 5 {
                let owner = cluster.holders_known_to(0)[0];
                first_recovery_read(cluster, owner, expected).await;
                if cluster.bounded_restart {
                    assert_eq!(NODES[owner], placement.0.as_str());
                    println!(
                        "five stable placements at poll {poll}, final read at {}",
                        NODES[owner]
                    );
                }
                assert!(all_copies_assigned(cluster, &placement));
                for node in 0..3 {
                    assert_eq!(local_recovery_rows(cluster, node), *expected);
                }
                println!("converged owner={placement:?} all three copies={expected:?}");
                return;
            }
        } else {
            quiet = 0;
        }
        if cluster.bounded_restart && poll == polls {
            break;
        }
        // Keep the original 2.6 s observation and sample past the active
        // mirror's 5 s stall grace, still requiring five consecutive matches.
        let delay = if promoted && poll <= 2 {
            1_300
        } else if promoted && quiet == 0 {
            1_000
        } else {
            200
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let rows: [_; 3] = std::array::from_fn(|node| local_recovery_rows(cluster, node));
    panic!("did not converge: {placement:?}, copies={rows:?}, expected={expected:?}");
}

async fn read_across_reconnection(cluster: &Cluster, node: usize, expected: &RecoveryRows) {
    let (started, ready) = tokio::sync::oneshot::channel();
    let mut read = cluster.start_client_read(node, "id, value", Some(started));
    let dispatched = matches!(
        tokio::time::timeout(Duration::from_secs(2), ready).await,
        Ok(Ok(()))
    );
    // Borrow the handle. An elapsed observation window says nothing about
    // the answer, and a second query could hide the first one's stale result.
    let early = tokio::time::timeout(Duration::from_millis(250), &mut read).await;
    let (phase, served) = match early {
        Ok(reply) => {
            let served = recovery_reply(reply.expect("isolated read task failed"), node, expected);
            cluster.heal();
            ("isolated", served)
        }
        Err(_) => {
            println!("{} read still pending at reconnection", NODES[node]);
            cluster.heal();
            let reply = tokio::time::timeout(Duration::from_secs(30), read)
                .await
                .expect("isolated read unanswered after reconnection")
                .expect("isolated read task failed");
            ("after reconnection", recovery_reply(reply, node, expected))
        }
    };
    assert!(
        dispatched,
        "could not establish read start during isolation"
    );
    println!("{} original read {phase}: served={served}", NODES[node]);
}

// The fixture has one range. Reject a divergent, truncated, unapplied or
// still-open log rather than inferring a reopen from the final owner alone.
fn warm_views(
    cluster: &Cluster,
    expected: &WireRangeOwnership,
) -> Vec<reddb_file::DurableControlPlaneEntry> {
    warm_views_with_limit(cluster, expected, WARM_LOG_LIMIT)
}

fn warm_views_with_limit(
    cluster: &Cluster,
    expected: &WireRangeOwnership,
    log_limit: usize,
) -> Vec<reddb_file::DurableControlPlaneEntry> {
    let views: [_; 3] = std::array::from_fn(|node| {
        let coord = &cluster.coords[node];
        let log = cluster.sups[node].control_log();
        let summary = log.summary().unwrap();
        assert_eq!(summary.0, summary.1, "open decision on {}", NODES[node]);
        assert!((1..=log_limit as u64).contains(&summary.0));
        let state = log.load_state().unwrap();
        assert_eq!(state.commit_index, summary.0);
        assert_eq!(state.entries.len() as u64, summary.0);
        for (i, entry) in state.entries.iter().enumerate() {
            assert_eq!(entry.index, i as u64 + 1);
            assert!(entry.term > 0);
        }
        assert_eq!(coord.applied_cp_index.load(Ordering::Acquire), summary.0);
        let catalog = coord.catalog.read();
        let range = catalog
            .range(&CollectionId::new(TABLE).unwrap(), RangeId::new(1))
            .unwrap();
        let actual = WireRangeOwnership::from_range(range);
        drop(catalog);
        assert_eq!(&actual, expected, "wrong placement on {}", NODES[node]);
        assert_eq!(
            log.summary().unwrap(),
            summary,
            "decision changed during observation"
        );
        state.entries
    });
    let [first, second, third] = views;
    assert_eq!(first, second, "n1 and n2 disagree");
    assert_eq!(first, third, "n1 and n3 disagree");
    first
}

struct WarmBaseline {
    start: u64,
    entries: Vec<reddb_file::DurableControlPlaneEntry>,
    probe: Arc<owner_start::OpenProbe>,
}

impl WarmBaseline {
    fn capture(cluster: &Cluster) -> Self {
        let ClusterCatalogEvent::EstablishCollection { ranges, .. } = &cluster.table else {
            panic!("missing original assignment");
        };
        let [before] = ranges.as_slice() else {
            panic!("expected a single range")
        };
        assert_eq!((before.collection.as_str(), before.range_id), (TABLE, 1));
        assert_eq!(
            (before.owner_id.as_str(), before.ownership_epoch),
            ("n3", 1)
        );
        assert_eq!(
            before
                .hot_mirror_replicas
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["n1", "n2"]
        );
        let entries = warm_views(cluster, before);
        let mut ownership = entries
            .iter()
            .filter(|e| e.kind == DurableControlPlaneKind::OwnershipTransition);
        let original = ownership.next().expect("missing committed establishment");
        assert_eq!(
            original.payload,
            serde_json::to_vec(&cluster.table).unwrap()
        );
        assert!(ownership.next().is_none(), "unexpected earlier transition");
        let start = cluster.coords[2].start_id();
        assert_ne!(start, 0);
        let probe = Arc::new(owner_start::OpenProbe {
            before: before.clone(),
            committed: std::sync::OnceLock::new(),
        });
        for coord in &cluster.coords {
            assert!(coord.owner_start.open_probe.set(Arc::clone(&probe)).is_ok());
        }
        println!("warm baseline kept/1 owner=n3 epoch=1 mirrors=n1,n2 start={start} established={} committed={} views=3", original.index, entries.len());
        Self {
            start,
            entries,
            probe,
        }
    }

    async fn verify(self, cluster: &Cluster) {
        let start = cluster.coords[2].start_id();
        assert_ne!(start, 0);
        assert_ne!(start, self.start);
        for poll in 1..=WARM_DECISION_POLLS {
            if self.probe.committed.get().is_some() {
                break;
            }
            assert!(
                poll < WARM_DECISION_POLLS,
                "no committed Open for the original range"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let proof = self
            .probe
            .committed
            .get()
            .expect("no committed Open for the original range");
        assert_eq!(proof.start_id, start, "compared the wrong start");
        let mut expected = self.probe.before.clone();
        assert_eq!(
            proof.answers + proof.silent.len(),
            expected.hot_mirror_replicas.len()
        );
        let reason = match proof.silent.as_slice() {
            [] => "none",
            [copy] if expected.hot_mirror_replicas.contains(copy) => {
                expected.ownership_epoch += 1;
                copy.as_str()
            }
            _ => panic!("invalid silent copies: {:?}", proof.silent),
        };
        expected.catalog_version += 1;
        // The owner can answer as soon as its own catalog applies the entry.
        // Require its two peers to apply that same committed entry as well.
        for poll in 1..=WARM_DECISION_POLLS {
            let mut applied_everywhere = true;
            for node in 0..3 {
                let (commit, last, _) = cluster.sups[node].control_log().summary().unwrap();
                let applied = cluster.coords[node]
                    .applied_cp_index
                    .load(Ordering::Acquire);
                assert!(
                    last <= WARM_LOG_LIMIT as u64,
                    "unbounded log at {}",
                    NODES[node]
                );
                assert!(
                    commit <= proof.entry.index,
                    "extra decision on {}",
                    NODES[node]
                );
                assert!(applied <= commit, "catalog ahead of log on {}", NODES[node]);
                applied_everywhere &= commit == proof.entry.index && applied == commit;
            }
            if applied_everywhere {
                break;
            }
            assert!(
                poll < WARM_DECISION_POLLS,
                "committed Open did not reach all three nodes"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let entries = warm_views(cluster, &expected);
        assert!(
            entries.starts_with(&self.entries),
            "committed prefix changed"
        );
        let [decision] = &entries[self.entries.len()..] else {
            panic!("expected exactly one committed reopen");
        };
        assert_eq!(decision, &proof.entry, "different committed decision");
        assert!(decision.term >= self.entries.last().unwrap().term);
        let ClusterCatalogEvent::FailoverRanges { ranges, starts } =
            serde_json::from_slice(&decision.payload).unwrap()
        else {
            panic!("not an owner reopen");
        };
        assert_eq!(starts, BTreeMap::from([("n3".to_owned(), start)]));
        assert_eq!(ranges.as_slice(), std::slice::from_ref(&expected));
        println!("warm reopen kept/1 owner=n3 epoch={} mirrors=n1,n2 start={start} index={} term={} verdict=Open answers={} silent={reason} views=3",
            expected.ownership_epoch, decision.index, decision.term, proof.answers);
    }
}

// A returning mirror has no owner-start decision to justify an epoch change.
// Elections can add other control entries, but none may change this range.
struct MirrorBaseline {
    node: usize,
    start: u64,
    entries: Vec<reddb_file::DurableControlPlaneEntry>,
    range: WireRangeOwnership,
}

impl MirrorBaseline {
    fn capture(cluster: &Cluster, node: usize) -> Self {
        assert!(node < 2);
        let ClusterCatalogEvent::EstablishCollection { ranges, .. } = &cluster.table else {
            panic!("missing original assignment");
        };
        let [before] = ranges.as_slice() else {
            panic!("expected a single range");
        };
        assert_eq!((before.collection.as_str(), before.range_id), (TABLE, 1));
        assert_eq!(
            (before.owner_id.as_str(), before.ownership_epoch),
            ("n3", 1)
        );
        assert_eq!(
            before
                .hot_mirror_replicas
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["n1", "n2"]
        );
        let entries = warm_views_with_limit(cluster, before, MIRROR_LOG_LIMIT);
        let mut ownership = entries
            .iter()
            .filter(|entry| entry.kind == DurableControlPlaneKind::OwnershipTransition);
        let original = ownership.next().expect("missing committed establishment");
        assert_eq!(
            original.payload,
            serde_json::to_vec(&cluster.table).unwrap()
        );
        assert!(ownership.next().is_none(), "unexpected earlier transition");
        let start = cluster.coords[node].start_id();
        assert_ne!(start, 0);
        println!("mirror baseline kept/1 node={} fixed_voters={} owner=n3 epoch=1 mirrors=n1,n2 start={start} established={} committed={} views=3",
            NODES[node], cluster.fixed_voters, original.index, entries.len());
        Self {
            node,
            start,
            entries,
            range: before.clone(),
        }
    }

    async fn verify(self, cluster: &Cluster) {
        let start = cluster.coords[self.node].start_id();
        assert_ne!(start, 0);
        assert_ne!(start, self.start);
        for poll in 1..=WARM_DECISION_POLLS {
            let states: [_; 3] = std::array::from_fn(|node| {
                let (committed, last, _) = cluster.sups[node].control_log().summary().unwrap();
                let applied = cluster.coords[node]
                    .applied_cp_index
                    .load(Ordering::Acquire);
                assert!(
                    last <= MIRROR_LOG_LIMIT as u64,
                    "unbounded log at {}",
                    NODES[node]
                );
                (committed, last, applied)
            });
            if states.iter().all(|(committed, last, applied)| {
                *committed == *last && *applied == *committed && *committed == states[0].0
            }) {
                break;
            }
            assert!(
                poll < WARM_DECISION_POLLS,
                "mirror log did not settle: {states:?}"
            );
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        let entries = warm_views_with_limit(cluster, &self.range, MIRROR_LOG_LIMIT);
        assert!(
            entries.starts_with(&self.entries),
            "committed prefix changed"
        );
        let appended = &entries[self.entries.len()..];
        assert!(
            appended
                .iter()
                .all(|entry| entry.kind != DurableControlPlaneKind::OwnershipTransition),
            "unexpected ownership change during mirror restart: {appended:?}"
        );
        println!("mirror warm kept/1 node={} fixed_voters={} owner=n3 epoch=1 mirrors=n1,n2 previous_start={} start={start} committed={} appended={} decisions=0 views=3",
            NODES[self.node], cluster.fixed_voters, self.start, entries.len(), appended.len());
    }
}

enum WarmCheck {
    Owner(WarmBaseline),
    Mirror(MirrorBaseline),
}

async fn check_member_restart(cluster: &mut Cluster, node: usize, disk: Disk) {
    if cluster.bounded_restart {
        let expected_at_most = 2 + usize::from(node == 2 && disk == Disk::Kept);
        let limit = cluster
            .bounded_recovery_limit
            .expect("bounded restart without a row limit");
        assert_eq!(limit, expected_at_most + 1, "a surplus row could be hidden");
        println!("bounded recovery limit={limit} expected_at_most={expected_at_most}");
        println!("bounded restart opens={OPEN_TRIES} reads={READ_TRIES} copies={COPY_POLLS} rejoin={REJOIN_POLLS}");
    }
    println!(
        "restart {} disk={disk:?} fixed_voters={}",
        NODES[node], cluster.fixed_voters
    );
    cluster.log_the_table().await;
    let mut expected = seed_recovery_rows(cluster, 2).await;
    check_recovery_copies(cluster, &expected).await;

    let mut saved = None;
    let before = expected.clone();
    if disk == Disk::Old {
        let baseline = if cluster.bounded_restart {
            assert!(
                check_recovery_read(cluster, 2, &before).await,
                "original owner refused the baseline"
            );
            println!("original n3 served {before:?}");
            Some(if node == 2 {
                WarmCheck::Owner(WarmBaseline::capture(cluster))
            } else {
                WarmCheck::Mirror(MirrorBaseline::capture(cluster, node))
            })
        } else {
            None
        };
        cluster.stop_nodes(&[node]).await;
        saved = Some(cluster.save_disk(node));
        cluster.start_stopped(&[node]).await;
        first_recovery_read(cluster, node, &before).await;
        check_recovery_copies(cluster, &before).await;
        match baseline {
            Some(WarmCheck::Owner(baseline)) => baseline.verify(cluster).await,
            Some(WarmCheck::Mirror(baseline)) => baseline.verify(cluster).await,
            None => assert_eq!(cluster.owner(), ("n3".to_owned(), 1)),
        }
        for sql in [
            format!("UPDATE {TABLE} SET value = 73 WHERE id = 1"),
            format!("DELETE FROM {TABLE} WHERE id = 2"),
            format!("INSERT INTO {TABLE} (id, value) VALUES (3, 30)"),
        ] {
            assert!(recovery_write(cluster, sql).await);
        }
        expected = RecoveryRows::from([(1, 73), (3, 30)]);
        check_recovery_copies(cluster, &expected).await;
    }

    if node == 2 && disk == Disk::Kept {
        promote_second_member(cluster, &mut expected).await;
    } else {
        cluster.stop_nodes(&[node]).await;
    }
    if disk != Disk::Kept {
        cluster.change_disk(node, saved.as_ref());
    }

    // Establish the actual disk state before a heartbeat can repair it.
    cluster.cut(&[node]);
    cluster.start_stopped(&[node]).await;
    assert!(cluster
        .sups
        .iter()
        .all(|sup| sup.inventory_id().is_some() == cluster.fixed_voters));
    if disk == Disk::Empty {
        // This fixture supplies the definition, never the placement or rows.
        let _local = LocalExecGuard::enter();
        cluster.runtimes[node]
            .execute_query(&format!(
                "CREATE TABLE {TABLE} (id INT PRIMARY KEY, value INT)"
            ))
            .unwrap();
    }
    let restored = local_recovery_rows(cluster, node);
    match disk {
        Disk::Kept => assert_eq!(restored, expected),
        Disk::Old => assert_eq!(restored, before),
        Disk::Empty => assert!(restored.is_empty(), "unexpected rows: {restored:?}"),
    }
    println!("reopened {} rows={restored:?}", NODES[node]);
    if disk == Disk::Kept {
        cluster.heal();
    } else {
        read_across_reconnection(cluster, node, &expected).await;
    }
    tokio::join!(
        first_recovery_read(cluster, 0, &expected),
        first_recovery_read(cluster, 1, &expected),
        first_recovery_read(cluster, 2, &expected),
    );
    if cluster.bounded_restart {
        println!("first successful reads verified on all three members");
    }
    verify_rejoined_range(cluster, &expected).await;
}

macro_rules! restart_case {
    ($name:ident, $node:expr, $disk:ident, $fixed:literal) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            let mut cluster = Cluster::start_with_voters(
                None,
                &["n1", "n2"],
                Some(3),
                $fixed,
                bounded_restart_limit(stringify!($name)),
            )
            .await;
            let case = check_member_restart(&mut cluster, $node, Disk::$disk);
            let result = tokio::time::timeout(
                Duration::from_secs(90),
                AssertUnwindSafe(case).catch_unwind(),
            )
            .await;
            cluster.stop().await;
            if let Err(panic) = result.expect("restart case timed out") {
                std::panic::resume_unwind(panic);
            }
        }
    };
}

restart_case!(restart_n3_kept_promotes_n2_dynamic, 2, Kept, false);
restart_case!(restart_n3_kept_promotes_n2_fixed, 2, Kept, true);
restart_case!(restart_n1_kept_dynamic, 0, Kept, false);
restart_case!(restart_n1_kept_fixed, 0, Kept, true);
restart_case!(restart_n2_kept_dynamic, 1, Kept, false);
restart_case!(restart_n2_kept_fixed, 1, Kept, true);
restart_case!(restart_n1_old_dynamic, 0, Old, false);
restart_case!(restart_n1_old_fixed, 0, Old, true);
restart_case!(restart_n2_old_dynamic, 1, Old, false);
restart_case!(restart_n2_old_fixed, 1, Old, true);
restart_case!(restart_n3_old_dynamic, 2, Old, false);
restart_case!(restart_n3_old_fixed, 2, Old, true);
// The provisional-leader case checks admission before catalog import. This
// separate case checks confirmed rows, the original read and convergence.
restart_case!(restart_n1_empty_dynamic, 0, Empty, false);
restart_case!(restart_n1_empty_fixed, 0, Empty, true);
restart_case!(restart_n2_empty_dynamic, 1, Empty, false);
restart_case!(restart_n2_empty_fixed, 1, Empty, true);
restart_case!(restart_n3_empty_dynamic, 2, Empty, false);
restart_case!(restart_n3_empty_fixed, 2, Empty, true);

/// The owner stops and comes back after `away` with this disk. No read may
/// miss a confirmed row, and no server may lose one.
async fn the_owner_comes_back(disk: Disk, away: Duration) {
    let mut bad = 0;
    for round in 1..=rounds() {
        let mut cluster = Cluster::start().await;
        cluster.log_the_table().await;
        let mut confirmed = BTreeSet::new();
        for id in 1..=20 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the first rows did not arrive");
        let mut saved = None;
        if disk == Disk::Old {
            cluster.stop_nodes(&[2]).await;
            saved = Some(cluster.save_disk(2));
            cluster.start_stopped(&[2]).await;
        }
        cluster.start_loops();
        let written = cluster.write_until_confirmed(2, 21, &mut confirmed).await;
        assert!(written.is_some(), "the owner does not write");
        for id in 101..=140 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the last rows did not arrive");

        cluster.stop_nodes(&[2]).await;
        if disk != Disk::Kept {
            cluster.change_disk(2, saved.as_ref());
        }
        tokio::time::sleep(away).await;
        cluster.start_stopped(&[2]).await;
        if disk == Disk::Empty {
            // Not part of this test: the definition comes from the other nodes.
            let _local = LocalExecGuard::enter();
            cluster.runtimes[2]
                .execute_query(&format!(
                    "CREATE TABLE {TABLE} (id INT PRIMARY KEY, value INT)"
                ))
                .unwrap();
        }
        let started = Instant::now();
        cluster.sups[2].start_background_loop(&tokio::runtime::Handle::current());

        let (mut short, mut open_ms) = (Vec::new(), [None; 3]);
        while started.elapsed() < Duration::from_secs(60) && open_ms.contains(&None) {
            for node in 0..3 {
                let Ok(read) = cluster.read_at(node).await else {
                    continue;
                };
                let missing = confirmed.difference(&read).count();
                if missing > 0 {
                    short.push((node, started.elapsed().as_millis(), missing));
                }
                open_ms[node].get_or_insert(started.elapsed().as_millis());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for first_id in [1_000, 2_000, 3_000] {
            let written = cluster
                .write_until_confirmed(0, first_id, &mut confirmed)
                .await;
            assert!(written.is_some(), "the range stays closed");
        }
        let write_ms = started.elapsed().as_millis();
        let equal = cluster.settle().await;
        let missing = cluster.missing(&confirmed);
        println!(
            "ROUND {round} owner_back disk={disk:?} away_ms={} read_ms={open_ms:?} \
             write_ms={write_ms} owner={:?} equal={equal} short_reads={:?} missing={missing:?}",
            away.as_millis(),
            cluster.owner(),
            short.first(),
        );
        if disk != Disk::Kept {
            assert_ne!(cluster.owner().0, "n3", "it lacked rows");
        }
        bad +=
            usize::from(!equal || !short.is_empty() || missing.iter().any(|ids| !ids.is_empty()));
        cluster.stop().await;
    }
    println!(
        "SUM owner_back disk={disk:?} away_ms={}: {bad} rounds lost rows",
        away.as_millis()
    );
    assert_eq!(bad, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_comes_back_at_once_with_an_empty_disk_loses_no_row() {
    the_owner_comes_back(Disk::Empty, Duration::ZERO).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_comes_back_after_two_seconds_with_an_empty_disk_loses_no_row() {
    the_owner_comes_back(Disk::Empty, Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_was_replaced_and_comes_back_with_an_empty_disk_loses_no_row() {
    the_owner_comes_back(Disk::Empty, Duration::from_secs(10)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_comes_back_at_once_with_an_old_disk_loses_no_row() {
    the_owner_comes_back(Disk::Old, Duration::ZERO).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_comes_back_after_two_seconds_with_an_old_disk_loses_no_row() {
    the_owner_comes_back(Disk::Old, Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_comes_back_with_its_own_disk_opens_at_once() {
    the_owner_comes_back(Disk::Kept, Duration::ZERO).await;
}

/// The first server led the cluster and comes back without its files, in the
/// term of the others. It must not lead without the decisions that they have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_server_does_not_lead_after_the_loss_of_its_files() {
    let mut bad = 0;
    for round in 1..=rounds() {
        let mut cluster = Cluster::start().await;
        cluster.log_the_table().await;
        let mut confirmed = BTreeSet::new();
        for id in 1..=20 {
            cluster.insert(id).await.unwrap();
            confirmed.insert(id);
        }
        assert!(cluster.settle().await, "the first rows did not arrive");
        cluster.start_loops();
        let written = cluster.write_until_confirmed(2, 21, &mut confirmed).await;
        assert!(written.is_some(), "the owner does not write");
        let term = cluster.sups[0].current_term();
        let decisions = cluster.sups[1].control_log_entries().unwrap().1.len();

        cluster.stop_nodes(&[0]).await;
        cluster.change_disk(0, None);
        cluster.start_stopped(&[0]).await;
        {
            let _local = LocalExecGuard::enter();
            cluster.runtimes[0]
                .execute_query(&format!("CREATE TABLE {TABLE} (id INT PRIMARY KEY)"))
                .unwrap();
        }
        // Without its files it leads at once, unless the others were faster.
        let led = cluster.sups[0].is_control_leader();
        if led {
            cluster.runtimes[0].adopt_replication_term(term).unwrap();
        }
        let back = Instant::now();
        cluster.sups[0].start_background_loop(&tokio::runtime::Handle::current());
        let mut left_ms = None;
        while left_ms.is_none() && back.elapsed() < Duration::from_secs(5) {
            if !cluster.sups[0].is_control_leader() {
                left_ms = Some(back.elapsed().as_millis());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let write_ms = cluster
            .write_until_confirmed(1, 1_000, &mut confirmed)
            .await;
        let equal = cluster.settle().await;
        let missing = cluster.missing(&confirmed);
        let logs = [0, 1, 2].map(|n| cluster.sups[n].control_log_entries().unwrap().1.len());
        println!(
            "ROUND {round} first_server led={led} left_ms={left_ms:?} write_ms={write_ms:?} owner={:?} \
             decisions={decisions} logs={logs:?} equal={equal} missing={missing:?}",
            cluster.owner(),
        );
        bad += usize::from(
            left_ms.is_none()
                || write_ms.is_none()
                || !equal
                || logs.iter().any(|len| *len < decisions)
                || missing.iter().any(|ids| !ids.is_empty()),
        );
        cluster.stop().await;
    }
    println!("SUM first_server: {bad} rounds lost rows or decisions");
    assert_eq!(bad, 0);
}

async fn wait_for_a_leader(
    cluster: &Cluster,
    decisions: &[reddb_file::DurableControlPlaneEntry],
    time: Duration,
) -> Option<usize> {
    let start = Instant::now();
    while start.elapsed() < time {
        for (i, sup) in cluster.sups.iter().enumerate() {
            if !sup.is_control_leader() {
                continue;
            }
            // The initial cluster lease on an empty disk precedes any vote.
            // Even that server must have the prefix as soon as it can serve.
            let provisional =
                !sup.has_confirmed_leadership() && !cluster.coords[i].ready_to_route();
            let (committed, known) = sup.control_log_entries().unwrap();
            if known.is_empty() && provisional {
                continue;
            }
            // A stale leader is a failure even if it never commits its marker.
            assert!(
                known.starts_with(decisions),
                "{} leads without the original decisions: {known:?}",
                NODES[i]
            );
            // Without a fixed voter list, promotion appends the marker and
            // finish_open_decision commits it on a later heartbeat round.
            let term = sup.current_term();
            if known[decisions.len()..].iter().any(|entry| {
                entry.kind == DurableControlPlaneKind::LeaderConfiguration
                    && entry.term == term
                    && entry.index <= committed
            }) {
                return Some(i);
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    None
}

/// The first node lost its files, the second one missed a decision, and the
/// third one, which knows it, is away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_without_its_files_gives_no_majority() {
    let mut cluster = Cluster::start().await;
    cluster.log_the_table().await;
    cluster.stop_nodes(&[1]).await;
    let mut later = cluster.table.clone();
    if let ClusterCatalogEvent::EstablishCollection {
        collection, ranges, ..
    } = &mut later
    {
        *collection = "later".into();
        ranges[0].collection = "later".into();
    }
    cluster.decide(&later).await;
    // Now `n1` and `n3`, in the first two places.
    let known =
        |cluster: &Cluster, i: usize| cluster.sups[i].control_log_entries().unwrap().1.len();
    assert_eq!((known(&cluster, 0), known(&cluster, 1)), (2, 2));
    let decisions = cluster.sups[1].control_log_entries().unwrap().1;
    cluster.stop_nodes(&[0, 1]).await;
    cluster.change_disk(0, None);

    cluster.start_stopped(&[0, 1]).await;
    assert_eq!((known(&cluster, 0), known(&cluster, 1)), (0, 1));
    cluster.start_loops();
    let leader = wait_for_a_leader(&cluster, &decisions, Duration::from_secs(5)).await;
    assert_eq!(leader, None);

    cluster.start_stopped(&[2]).await;
    cluster.sups[2].start_background_loop(&tokio::runtime::Handle::current());
    let back = Instant::now();
    let leader = wait_for_a_leader(&cluster, &decisions, Duration::from_secs(20)).await;
    println!("RUN all three: {leader:?} leads after {:?}", back.elapsed());
    assert!(leader.is_some(), "no leader with all three");
    cluster.stop().await;
}

/// Of two nodes one lost its files. The other one can't get another vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_servers_the_one_with_its_files_leads() {
    let mut cluster = Cluster::start_with(None, &["n1"], Some(2)).await;
    cluster.log_the_table().await;
    let decisions = cluster.sups[1].control_log_entries().unwrap().1;
    assert_eq!(decisions.len(), 1);
    cluster.stop_nodes(&[0, 1]).await;
    cluster.change_disk(0, None);
    cluster.start_stopped(&[0, 1]).await;
    cluster.start_loops();
    let back = Instant::now();
    let leader = wait_for_a_leader(&cluster, &decisions, Duration::from_secs(20)).await;
    println!("RUN two: {leader:?} leads after {:?}", back.elapsed());
    assert!(leader.is_some(), "no leader with both");
    cluster.stop().await;
}

/// A range that never had a row, after a restart of all nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_range_opens_after_a_restart_of_all_nodes() {
    let mut cluster = Cluster::start().await;
    cluster.log_the_table().await;
    cluster.restart(&[0, 1, 2]).await;
    cluster.start_loops();
    let mut confirmed = BTreeSet::new();
    let closed_ms = cluster.write_until_confirmed(1, 1, &mut confirmed).await;
    println!(
        "ROUND 1 empty_range closed_ms={closed_ms:?} owner={:?}",
        cluster.owner()
    );
    assert!(closed_ms.is_some());
    assert!(cluster.settle().await);
    assert_eq!(cluster.ids(0), confirmed);
    cluster.stop().await;
}

/// The owner is back with all its rows, and the only copy is down. The leader
/// knows the owner's last position, so it opens the range. With an older disk
/// the range waits, and the error names the server that it waits for.
async fn an_owner_without_its_only_copy(disk: Disk) {
    let mut cluster = Cluster::start_with(None, &["n2"], None).await;
    cluster.log_the_table().await;
    let mut confirmed = BTreeSet::new();
    for id in 1..=20 {
        cluster.insert(id).await.unwrap();
        confirmed.insert(id);
    }
    assert!(cluster.settle_nodes(&[1, 2]).await);
    let mut saved = None;
    if disk == Disk::Old {
        cluster.stop_nodes(&[2]).await;
        saved = Some(cluster.save_disk(2));
        cluster.start_stopped(&[2]).await;
    }
    cluster.start_loops();
    let written = cluster.write_until_confirmed(2, 21, &mut confirmed).await;
    assert!(written.is_some());
    // The next heartbeat brings the position to the leader.
    tokio::time::sleep(Duration::from_secs(2)).await;
    cluster.sups[1].stop();
    cluster.servers[1].abort();
    cluster.stop_nodes(&[2]).await;
    if let Some(saved) = &saved {
        cluster.change_disk(2, Some(saved));
    }
    cluster.start_stopped(&[2]).await;
    cluster.sups[2].start_background_loop(&tokio::runtime::Handle::current());
    let started = Instant::now();
    let mut answer = cluster.read_at(2).await;
    while answer.is_err() && started.elapsed() < Duration::from_secs(6) {
        tokio::time::sleep(Duration::from_millis(20)).await;
        answer = cluster.read_at(2).await;
    }
    println!(
        "ROUND 1 only_copy_down disk={disk:?} ms={} answer={answer:?}",
        started.elapsed().as_millis()
    );
    if disk == Disk::Kept {
        assert_eq!(answer.unwrap(), confirmed);
    } else {
        let error = answer.unwrap_err().to_string();
        assert!(error.contains("kept/1 on n3 waits for n2"), "{error}");
        let ready = cluster.coords[2].readiness_snapshot();
        assert_eq!(ready.ranges_not_compared, 1);
        assert_eq!(ready.waits_for, ["n2"]);
        // A client at another server gets the same answer.
        let error = cluster.read_at(0).await.unwrap_err().to_string();
        assert!(error.contains("kept/1 on n3 waits for n2"), "{error}");
    }
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_with_all_its_rows_opens_without_its_only_copy() {
    an_owner_without_its_only_copy(Disk::Kept).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_with_an_old_disk_waits_for_its_only_copy() {
    an_owner_without_its_only_copy(Disk::Old).await;
}

/// The rule of the copy, whatever opened the owner: here a leader of an older
/// version, which compares nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_keeps_the_rows_that_its_owner_lacks() {
    let mut cluster = Cluster::start_quiet().await;
    cluster.log_the_table().await;
    let mut confirmed = BTreeSet::new();
    for id in 1..=20 {
        cluster.insert(id).await.unwrap();
        confirmed.insert(id);
    }
    assert!(cluster.settle().await);
    cluster.stop_nodes(&[2]).await;
    cluster.change_disk(2, None);
    cluster.start_stopped(&[2]).await;
    {
        let _local = LocalExecGuard::enter();
        cluster.runtimes[2]
            .execute_query(&format!(
                "CREATE TABLE {TABLE} (id INT PRIMARY KEY, value INT)"
            ))
            .unwrap();
    }
    for _ in 0..3 {
        cluster.sups[0].broadcast_heartbeat_once().await;
    }
    assert_eq!(cluster.coords[2].owned_at_start_proto().len(), 1);
    cluster.coords[2].heard_leader(false, true, Vec::new());
    assert!(cluster.coords[2].owned_at_start_proto().is_empty());
    for node in [0, 1] {
        let answer = cluster.coords[2]
            .stream_range_snapshot_to_peer(
                TABLE,
                1,
                NODES[node],
                &format!("http://{}", cluster.addrs[node]),
            )
            .await;
        println!("ROUND 1 copy_keeps_rows node={node} answer={answer:?}");
        assert!(answer.is_err(), "the empty owner replaced the rows");
        assert_eq!(cluster.ids(node), confirmed);
    }
    cluster.stop().await;
}
