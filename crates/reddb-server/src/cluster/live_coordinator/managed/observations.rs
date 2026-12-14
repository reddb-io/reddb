//! Operator-only observations. Neither voting nor placement reads these samples.
use super::*;
use crate::json::Value;
use reddb_grpc_proto::supervisor::SupervisorStatusReply;

#[derive(Default)]
pub(super) struct Samples {
    refresh: Option<(Instant, tokio::task::JoinHandle<()>)>,
    peers: BTreeMap<String, (Instant, Option<SupervisorStatusReply>)>,
}

impl Samples {
    fn snapshot(&self, now: Instant) -> Value {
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
            members.insert(id.clone(), Value::Object(item));
        }
        Value::Object(members)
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
                fields.insert("http_addr".into(), Value::String(peer.http_addr.clone()));
                let role = if peer.is_witness { "witness" } else { "member" };
                fields.insert("role".into(), Value::String(role.into()));
                if peer.node_id == local {
                    fields.insert("ready".into(), Value::Bool(routable));
                    fields.insert("age_ms".into(), Value::Integer(0));
                    if let Some((total, free)) = volume {
                        fields.insert("volume_total_bytes".into(), Value::Number(total as f64));
                        fields.insert("volume_available_bytes".into(), Value::Number(free as f64));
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

    /// Serve the last observation immediately and coalesce concurrent panel polls.
    /// Only probe admitted members at addresses from the validated startup inventory.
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
        let mut samples = self.managed.observations.lock();
        let now = Instant::now();
        object.insert("member_health".into(), samples.snapshot(now));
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
                if member.node_id == coord.config.node_id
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
