use super::*;
use crate::json::Value;
use reddb_grpc_proto::supervisor::SupervisorStatusReply;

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
            reply.ready_to_route =
                Some(self.ready_to_route() && runtime.lifecycle().phase().accepts_queries());
            if let Some((total, available)) = runtime.local_volume_bytes() {
                reply.volume_total_bytes = Some(total);
                reply.volume_available_bytes = Some(available);
            }
        }
    }

    pub(crate) fn describe_topology(
        &self,
        object: &mut Object,
        volume: Option<(u64, u64)>,
        ready: bool,
    ) {
        let local = self.node_id();
        let routable = ready && self.ready_to_route();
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
        let Some(handle) = self.tokio_handle.get() else {
            return;
        };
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
        let mut samples = self.managed.observations.lock();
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
        if samples.refresh.as_ref().is_some_and(|(at, task)| {
            !task.is_finished() || now.duration_since(*at) < Duration::from_secs(1)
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
