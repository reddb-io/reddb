use super::*;
use crate::json::Value;
use crate::storage::unified::store::disk_room::DISK_RESERVE_BYTES;
use reddb_grpc_proto::supervisor::SupervisorStatusReply;

const DISK_PRESSURE_OBSERVATION_MAX_AGE: Duration = Duration::from_secs(15);
/// Upper bound on free disk space where `disk_room` can refuse writes
/// (`DISK_RESERVE_BYTES` = 64 MiB plus multi-lane WAL / replica-log reserve headroom
/// and hysteresis). Prevents mistaking a normal booting node on a large disk for disk-full.
const DISK_PRESSURE_AVAILABLE_BYTES_MAX: u64 = 256 << 20;
/// On small volumes (such as a 20 MiB tmpfs), `disk_room` scales its reserve down to
/// `total / 10` plus hysteresis and WAL headroom; require free space at or below 25% of
/// volume capacity so a freshly booting node on an empty small volume is not flagged.
const DISK_PRESSURE_FREE_PERCENT_MAX: u64 = 25;

const _: () = {
    assert!(DISK_PRESSURE_AVAILABLE_BYTES_MAX >= DISK_RESERVE_BYTES);
    assert!(DISK_PRESSURE_FREE_PERCENT_MAX > 0 && DISK_PRESSURE_FREE_PERCENT_MAX < 50);
};

pub(super) fn is_reply_disk_pressured(status: &SupervisorStatusReply) -> bool {
    if status.profile == "witness" || status.role == "witness" {
        return false;
    }
    if status.ready_to_route != Some(false) {
        return false;
    }
    let Some(available) = status.volume_available_bytes else {
        return false;
    };
    if available > DISK_PRESSURE_AVAILABLE_BYTES_MAX {
        return false;
    }
    match status.volume_total_bytes {
        Some(total) if total > 0 => {
            u128::from(available) * 100
                <= u128::from(total) * u128::from(DISK_PRESSURE_FREE_PERCENT_MAX)
        }
        _ => available <= DISK_RESERVE_BYTES,
    }
}

#[derive(Default)]
pub(super) struct Samples {
    refresh: Option<(Instant, tokio::task::JoinHandle<()>)>,
    peers: BTreeMap<String, (Instant, Option<SupervisorStatusReply>)>,
}

impl Samples {
    fn snapshot_object(&self, now: Instant) -> Object {
        let mut members = Object::new();
        for (id, (at, reply)) in &self.peers {
            let age = now.saturating_duration_since(*at);
            if age >= Duration::from_secs(5) {
                continue;
            }
            let mut item = Object::new();
            item.insert("age_ms".into(), Value::Integer(age.as_millis() as i64));
            item.insert("reachable".into(), Value::Bool(reply.is_some()));
            if let Some(status) = reply {
                let is_witness = status.profile == "witness" || status.role == "witness";
                if is_witness {
                    item.insert("role".into(), Value::String("witness".into()));
                    item.insert("kind".into(), Value::String("witness".into()));
                } else {
                    if let Some(ready) = status.ready_to_route {
                        item.insert("ready".into(), Value::Bool(ready));
                    }
                    if let (Some(total), Some(free)) =
                        (status.volume_total_bytes, status.volume_available_bytes)
                    {
                        item.insert("volume_total_bytes".into(), Value::Number(total as f64));
                        item.insert("volume_available_bytes".into(), Value::Number(free as f64));
                    }
                }
            }
            members.insert(id.clone(), Value::Object(item));
        }
        members
    }
    #[cfg(test)]
    fn snapshot(&self, now: Instant) -> Value {
        Value::Object(self.snapshot_object(now))
    }
}

impl LiveClusterCoordinator {
    pub(crate) fn describe_health(&self, reply: &mut SupervisorStatusReply) {
        if let Ok(runtime) = self.runtime_ref() {
            reply.ready_to_route = Some(
                self.ready_to_route()
                    && runtime.lifecycle().phase().accepts_queries()
                    && !runtime.is_disk_full(),
            );
            if let Some((total, available)) = runtime.local_volume_bytes() {
                reply.volume_total_bytes = Some(total);
                reply.volume_available_bytes = Some(available);
            }
        }
    }
    pub(crate) fn disk_pressured_peers(&self) -> BTreeSet<String> {
        self.disk_pressured_peers_at(Instant::now())
    }
    fn disk_pressured_peers_at(&self, now: Instant) -> BTreeSet<String> {
        let (admitted_data_peers, local_is_witness) = {
            let peers = self.peers.read();
            let local_is_witness = peers
                .get(&self.config.node_id)
                .is_some_and(|peer| peer.is_witness);
            let data_ids: BTreeSet<String> = peers
                .values()
                .filter(|peer| !peer.is_witness)
                .map(|peer| peer.node_id.clone())
                .collect();
            (data_ids, local_is_witness)
        };
        let mut pressured = BTreeSet::new();
        if !local_is_witness && self.runtime_ref().is_ok_and(|rt| rt.is_disk_full()) {
            pressured.insert(self.config.node_id.clone());
        }
        let samples = self.managed.observations.lock();
        for (peer_id, (observed_at, reply)) in &samples.peers {
            if peer_id == &self.config.node_id || !admitted_data_peers.contains(peer_id) {
                continue;
            }
            if now.saturating_duration_since(*observed_at) >= DISK_PRESSURE_OBSERVATION_MAX_AGE {
                continue;
            }
            if reply.as_ref().is_some_and(is_reply_disk_pressured) {
                pressured.insert(peer_id.clone());
            }
        }
        pressured
    }
    pub(crate) fn refresh_peer_observations_if_due(self: &Arc<Self>, min_interval: Duration) {
        let Some(handle) = self.tokio_handle.get() else {
            return;
        };
        if self.supervisor.inventory_id().is_none() || self.supervisor.is_stopped() {
            return;
        }
        let mut samples = self.managed.observations.lock();
        let now = Instant::now();
        if samples.refresh.as_ref().is_some_and(|(at, task)| {
            !task.is_finished() || now.saturating_duration_since(*at) < min_interval
        }) {
            return;
        }
        let coord = Arc::clone(self);
        let task = handle.spawn(async move {
            let mut jobs = tokio::task::JoinSet::new();
            for member in &coord.config.peers {
                if coord.supervisor.is_stopped() {
                    break;
                }
                if member.is_witness
                    || member.node_id == coord.config.node_id
                    || !coord.peers.read().contains_key(&member.node_id)
                {
                    continue;
                }
                if jobs.len() == 16 {
                    jobs.join_next().await;
                }
                let peer = member.to_supervisor_peer();
                let node = Arc::clone(&coord);
                jobs.spawn(async move {
                    let reply = node.supervisor.inventory_status(&peer, true).await;
                    node.managed
                        .observations
                        .lock()
                        .peers
                        .insert(peer.id, (Instant::now(), reply));
                });
            }
            while jobs.join_next().await.is_some() {}
        });
        samples.refresh = Some((now, task));
    }
    #[cfg(test)]
    pub(super) fn record_peer_observation_for_test(
        &self,
        peer_id: &str,
        observed_at: Instant,
        reply: Option<SupervisorStatusReply>,
    ) {
        self.managed
            .observations
            .lock()
            .peers
            .insert(peer_id.to_owned(), (observed_at, reply));
    }
    pub(crate) fn describe_topology(
        &self,
        object: &mut Object,
        volume: Option<(u64, u64)>,
        ready: bool,
    ) {
        let local = self.node_id();
        let local_disk_full = self.runtime_ref().is_ok_and(|rt| rt.is_disk_full());
        let routable = ready && self.ready_to_route() && !local_disk_full;
        let health = object.get("member_health");
        let nodes: Vec<_> = self
            .peers
            .read()
            .values()
            .map(|peer| {
                let mut fields = health
                    .and_then(|m| m.get(&peer.node_id))
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                fields.insert("node_id".into(), Value::String(peer.node_id.clone()));
                let role = if peer.is_witness { "witness" } else { "member" };
                fields.insert("role".into(), Value::String(role.into()));
                if peer.is_witness {
                    fields.insert("kind".into(), Value::String("witness".into()));
                    fields.remove("ready");
                    fields.remove("volume_total_bytes");
                    fields.remove("volume_available_bytes");
                    if !peer.http_addr.is_empty() {
                        fields.insert("http_addr".into(), Value::String(peer.http_addr.clone()));
                    }
                } else {
                    fields.insert("http_addr".into(), Value::String(peer.http_addr.clone()));
                    if peer.node_id == local {
                        fields.insert("ready".into(), Value::Bool(routable));
                        fields.insert("age_ms".into(), Value::Integer(0));
                        if let Some((total, free)) = volume {
                            fields.insert("volume_total_bytes".into(), Value::Number(total as f64));
                            fields.insert(
                                "volume_available_bytes".into(),
                                Value::Number(free as f64),
                            );
                        }
                    }
                }
                Value::Object(fields)
            })
            .collect();
        object.insert(
            "topology".into(),
            crate::json!({
                "version": 1, "kind": "sharded", "group_id": self.cluster_id.as_str(),
                "node_id": local, "nodes": nodes
            }),
        );
    }
    pub(crate) fn describe_members(self: &Arc<Self>, object: &mut Object) {
        object.insert("node_id".into(), Value::String(self.config.node_id.clone()));
        object.insert(
            "cluster_id".into(),
            Value::String(self.config.cluster_id.clone()),
        );
        if self.tokio_handle.get().is_none() {
            return;
        }
        if self.supervisor.inventory_id().is_none() || self.supervisor.is_stopped() {
            return;
        }
        let witness_ids: Vec<String> = self
            .peers
            .read()
            .values()
            .filter(|peer| peer.is_witness && peer.node_id != self.config.node_id)
            .map(|peer| peer.node_id.clone())
            .collect();
        let witness_health: Vec<(String, bool)> = if witness_ids.is_empty() {
            Vec::new()
        } else {
            let seen = self
                .supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
            witness_ids
                .into_iter()
                .map(|id| {
                    let reachable = seen.contains(&id);
                    (id, reachable)
                })
                .collect()
        };
        let samples = self.managed.observations.lock();
        let now = Instant::now();
        let mut health = samples.snapshot_object(now);
        for (witness_id, reachable) in witness_health {
            health.entry(witness_id).or_insert_with(|| {
                let mut item = Object::new();
                item.insert("age_ms".into(), Value::Integer(0));
                item.insert("reachable".into(), Value::Bool(reachable));
                item.insert("role".into(), Value::String("witness".into()));
                item.insert("kind".into(), Value::String("witness".into()));
                Value::Object(item)
            });
        }
        object.insert("member_health".into(), Value::Object(health));
        drop(samples);
        self.refresh_peer_observations_if_due(Duration::from_secs(1));
    }
}

#[test]
fn observations_distinguish_no_reply_legacy_and_full_disk_then_expire() {
    let now = Instant::now();
    let mut data = Samples::default();
    data.peers.insert("lost".into(), (now, None));
    data.peers
        .insert("legacy".into(), (now, Some(Default::default())));
    data.peers.insert(
        "full".into(),
        (
            now,
            Some(SupervisorStatusReply {
                ready_to_route: Some(false),
                volume_available_bytes: Some(0),
                volume_total_bytes: Some(1024),
                ..Default::default()
            }),
        ),
    );
    let Value::Object(view) = data.snapshot(now) else {
        panic!()
    };
    let Value::Object(lost) = &view["lost"] else {
        panic!()
    };
    let Value::Object(legacy) = &view["legacy"] else {
        panic!()
    };
    let Value::Object(full) = &view["full"] else {
        panic!()
    };
    assert_eq!(lost["reachable"], Value::Bool(false));
    assert_eq!(legacy["reachable"], Value::Bool(true));
    assert!(!legacy.contains_key("ready"));
    assert!(!legacy.contains_key("volume_available_bytes"));
    assert_eq!(full["volume_available_bytes"], Value::Number(0.0));
    assert_eq!(full["ready"], Value::Bool(false));
    assert_eq!(
        data.snapshot(now + Duration::from_secs(5)),
        Value::Object(Object::new())
    );
}

#[test]
fn witness_snapshot_reports_role_and_kind_without_data_only_fields() {
    let now = Instant::now();
    let mut data = Samples::default();
    data.peers.insert(
        "w1".into(),
        (
            now,
            Some(SupervisorStatusReply {
                node_id: "w1".into(),
                profile: "witness".into(),
                role: "witness".into(),
                ready_to_route: Some(true),
                volume_total_bytes: Some(2048),
                volume_available_bytes: Some(1024),
                ..Default::default()
            }),
        ),
    );
    let Value::Object(view) = data.snapshot(now) else {
        panic!("expected snapshot object")
    };
    let Value::Object(witness) = &view["w1"] else {
        panic!("expected witness health object")
    };
    assert_eq!(witness["reachable"], Value::Bool(true));
    assert_eq!(witness["role"], Value::String("witness".into()));
    assert_eq!(witness["kind"], Value::String("witness".into()));
    assert!(!witness.contains_key("ready"));
    assert!(!witness.contains_key("volume_total_bytes"));
    assert!(!witness.contains_key("volume_available_bytes"));
}

#[tokio::test]
async fn describe_members_and_topology_report_witness_without_data_fields() {
    use crate::replication::FailoverProfile;
    let peers = vec![
        ClusterPeerInfo::data("obs-a", "http://obs-a:55055", "http://obs-a:8080", ""),
        ClusterPeerInfo::data("obs-b", "http://obs-b:55055", "http://obs-b:8080", ""),
        ClusterPeerInfo::witness("obs-w", "http://obs-w:55055"),
    ];
    let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
    let sup = SupervisorNode::new_data_with_inventory(
        runtime,
        SupervisorConfig::from_failover_profile(
            "obs-a",
            "http://obs-a:55055",
            peers
                .iter()
                .map(ClusterPeerInfo::to_supervisor_peer)
                .collect(),
            FailoverProfile::AGGRESSIVE,
        ),
        Some("inv-obs-witness".into()),
    );
    let cfg = ClusterConfig::new(
        "cluster",
        "obs-a",
        "http://obs-a:55055",
        "http://obs-a:8080",
        "",
        peers,
    )
    .with_replication_factor(2);
    let coord = LiveClusterCoordinator::new(cfg, sup);
    coord
        .tokio_handle
        .set(tokio::runtime::Handle::current())
        .expect("invariant: tokio_handle unset");
    let mut object = Object::new();
    coord.describe_members(&mut object);
    if let Some((_, task)) = coord.managed.observations.lock().refresh.take() {
        task.abort();
    }
    coord.describe_topology(&mut object, Some((4096, 2048)), true);
    let health = object
        .get("member_health")
        .and_then(Value::as_object)
        .expect("member_health object");
    let witness_health = health
        .get("obs-w")
        .and_then(Value::as_object)
        .expect("witness entry in member_health");
    assert_eq!(witness_health["reachable"], Value::Bool(true));
    assert_eq!(witness_health["role"], Value::String("witness".into()));
    assert_eq!(witness_health["kind"], Value::String("witness".into()));
    assert!(!witness_health.contains_key("ready"));
    assert!(!witness_health.contains_key("volume_total_bytes"));
    assert!(!witness_health.contains_key("volume_available_bytes"));
    let nodes = object
        .get("topology")
        .and_then(|topo| topo.get("nodes"))
        .and_then(Value::as_array)
        .expect("topology nodes array");
    let witness_node = nodes
        .iter()
        .find_map(|node| {
            let map = node.as_object()?;
            (map.get("node_id") == Some(&Value::String("obs-w".into()))).then_some(map)
        })
        .expect("witness node in topology");
    assert_eq!(witness_node["role"], Value::String("witness".into()));
    assert_eq!(witness_node["kind"], Value::String("witness".into()));
    assert_eq!(witness_node["reachable"], Value::Bool(true));
    assert!(!witness_node.contains_key("http_addr"));
    assert!(!witness_node.contains_key("ready"));
    assert!(!witness_node.contains_key("volume_total_bytes"));
    assert!(!witness_node.contains_key("volume_available_bytes"));
    let local_node = nodes
        .iter()
        .find_map(|node| {
            let map = node.as_object()?;
            (map.get("node_id") == Some(&Value::String("obs-a".into()))).then_some(map)
        })
        .expect("local data node in topology");
    assert_eq!(local_node["role"], Value::String("member".into()));
    assert_eq!(
        local_node["http_addr"],
        Value::String("http://obs-a:8080".into())
    );
    assert!(local_node.contains_key("ready"));
    assert_eq!(local_node["volume_total_bytes"], Value::Number(4096.0));
    assert_eq!(local_node["volume_available_bytes"], Value::Number(2048.0));
}

#[test]
fn describe_health_reports_not_ready_when_disk_is_full() {
    use crate::replication::FailoverProfile;
    use crate::{RedDBOptions, StorageDeployPreset};

    const MIB: u64 = 1 << 20;
    let folder = tempfile::tempdir().expect("tempdir");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(folder.path().join("health.rdb"))
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("paged profile"),
    )
    .expect("persistent runtime");
    let peers = vec![ClusterPeerInfo::data(
        "obs-local",
        "http://obs-local:55055",
        "http://obs-local:8080",
        "",
    )];
    let sup = SupervisorNode::new_data(
        runtime.clone(),
        SupervisorConfig::from_failover_profile(
            "obs-local",
            "http://obs-local:55055",
            peers
                .iter()
                .map(ClusterPeerInfo::to_supervisor_peer)
                .collect(),
            FailoverProfile::AGGRESSIVE,
        ),
    );
    let cfg = ClusterConfig::new(
        "cluster",
        "obs-local",
        "http://obs-local:55055",
        "http://obs-local:8080",
        "",
        peers,
    );
    let coord = LiveClusterCoordinator::new(cfg, sup);
    assert!(
        coord.runtime.set(runtime.clone()).is_ok(),
        "invariant: runtime unset"
    );
    let store = runtime.db().store();

    let mut reply = SupervisorStatusReply::default();
    coord.describe_health(&mut reply);
    assert_eq!(reply.ready_to_route, Some(true));
    assert!(coord.disk_pressured_peers().is_empty());

    store.set_free_disk_for_test(Some(DISK_RESERVE_BYTES / 8 * 5 - 1));
    let mut full_reply = SupervisorStatusReply::default();
    coord.describe_health(&mut full_reply);
    assert_eq!(full_reply.ready_to_route, Some(false));
    assert_eq!(
        coord.disk_pressured_peers(),
        BTreeSet::from(["obs-local".to_owned()])
    );

    store.set_free_disk_for_test(Some(1024 * MIB));
    let mut recovered_reply = SupervisorStatusReply::default();
    coord.describe_health(&mut recovered_reply);
    assert_eq!(recovered_reply.ready_to_route, Some(true));
    assert!(coord.disk_pressured_peers().is_empty());

    store.fail_writes_for_test("io error");
    let mut failed_reply = SupervisorStatusReply::default();
    coord.describe_health(&mut failed_reply);
    assert_eq!(failed_reply.ready_to_route, Some(false));
    assert_eq!(
        coord.disk_pressured_peers(),
        BTreeSet::from(["obs-local".to_owned()])
    );
}

#[test]
fn disk_pressured_peers_flags_low_disk_unready_peers_ignores_booting_and_clears_on_recovery() {
    use crate::replication::FailoverProfile;

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    let peers = vec![
        ClusterPeerInfo::data("n1", "http://n1:55055", "http://n1:8080", ""),
        ClusterPeerInfo::data("n2", "http://n2:55055", "http://n2:8080", ""),
        ClusterPeerInfo::data("n3", "http://n3:55055", "http://n3:8080", ""),
        ClusterPeerInfo::data("n4", "http://n4:55055", "http://n4:8080", ""),
        ClusterPeerInfo::data("n5", "http://n5:55055", "http://n5:8080", ""),
        ClusterPeerInfo::witness("w1", "http://w1:55055"),
    ];
    let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
    let sup = SupervisorNode::new_data(
        runtime,
        SupervisorConfig::from_failover_profile(
            "n1",
            "http://n1:55055",
            peers
                .iter()
                .map(ClusterPeerInfo::to_supervisor_peer)
                .collect(),
            FailoverProfile::AGGRESSIVE,
        ),
    );
    let cfg = ClusterConfig::new(
        "cluster",
        "n1",
        "http://n1:55055",
        "http://n1:8080",
        "",
        peers,
    );
    let coord = LiveClusterCoordinator::new(cfg, sup);
    let now = Instant::now();

    // n2: normal booting peer with 42 GiB free -> NOT disk-pressured.
    coord.record_peer_observation_for_test(
        "n2",
        now,
        Some(SupervisorStatusReply {
            node_id: "n2".into(),
            profile: "data".into(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(50 * GIB),
            volume_available_bytes: Some(42 * GIB),
            ..Default::default()
        }),
    );
    // n3: 20 MiB tmpfs at 1.9 MiB free (9.5%) and unready -> DISK-PRESSURED.
    coord.record_peer_observation_for_test(
        "n3",
        now,
        Some(SupervisorStatusReply {
            node_id: "n3".into(),
            profile: "data".into(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(20 * MIB),
            volume_available_bytes: Some(1_992_294),
            ..Default::default()
        }),
    );
    // n4: 20 MiB tmpfs freshly booting with 19 MiB free (95%) -> NOT disk-pressured.
    coord.record_peer_observation_for_test(
        "n4",
        now,
        Some(SupervisorStatusReply {
            node_id: "n4".into(),
            profile: "data".into(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(20 * MIB),
            volume_available_bytes: Some(19 * MIB),
            ..Default::default()
        }),
    );
    // n5: 500 GiB disk booting with 60 GiB free (12%, > 256 MiB) -> NOT disk-pressured.
    coord.record_peer_observation_for_test(
        "n5",
        now,
        Some(SupervisorStatusReply {
            node_id: "n5".into(),
            profile: "data".into(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(500 * GIB),
            volume_available_bytes: Some(60 * GIB),
            ..Default::default()
        }),
    );
    // w1: witness -> ignored even with 0 bytes free.
    coord.record_peer_observation_for_test(
        "w1",
        now,
        Some(SupervisorStatusReply {
            node_id: "w1".into(),
            profile: "witness".into(),
            role: "witness".into(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(20 * MIB),
            volume_available_bytes: Some(0),
            ..Default::default()
        }),
    );

    assert_eq!(
        coord.disk_pressured_peers_at(now),
        BTreeSet::from(["n3".to_owned()])
    );

    // Large disk hitting WAL/replica reserve (120 MiB free on 50 GiB) -> flagged.
    coord.record_peer_observation_for_test(
        "n5",
        now,
        Some(SupervisorStatusReply {
            node_id: "n5".into(),
            profile: "data".into(),
            ready_to_route: Some(false),
            volume_total_bytes: Some(50 * GIB),
            volume_available_bytes: Some(120 * MIB),
            ..Default::default()
        }),
    );
    assert_eq!(
        coord.disk_pressured_peers_at(now),
        BTreeSet::from(["n3".to_owned(), "n5".to_owned()])
    );

    // Stale observation (>= 15s) expires.
    assert!(coord
        .disk_pressured_peers_at(now + Duration::from_secs(15))
        .is_empty());

    // Once space returns and peer becomes ready_to_route, pressure clears immediately.
    coord.record_peer_observation_for_test(
        "n3",
        now,
        Some(SupervisorStatusReply {
            node_id: "n3".into(),
            profile: "data".into(),
            ready_to_route: Some(true),
            volume_total_bytes: Some(20 * MIB),
            volume_available_bytes: Some(15 * MIB),
            ..Default::default()
        }),
    );
    coord.record_peer_observation_for_test("n5", now, None);
    assert!(coord.disk_pressured_peers_at(now).is_empty());
}
