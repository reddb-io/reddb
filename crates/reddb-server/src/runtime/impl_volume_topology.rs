//! Operator observations only. No slot registration, heartbeat, ACK or routing decisions.
use super::RedDBRuntime;
use crate::grpc::proto::{red_db_client::RedDbClient, ReplicaVolume, ReplicaVolumes};
use crate::json::Value;
use crate::replication::{request_auth::ReplicaRequestAuth, ReplicationRole};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tonic::{transport::Channel, Status};

const EXPIRE_MS: u64 = 8_000;

#[derive(Default)]
pub(super) struct Observations {
    reports: BTreeMap<String, (Instant, ReplicaVolume)>,
    upstream: Option<(String, Instant, ReplicaVolumes)>,
}

fn observed(node: &ReplicaVolume, role: &str, elapsed: Duration) -> Value {
    let age = node.age_ms.saturating_add(elapsed.as_millis() as u64);
    let current = age < EXPIRE_MS;
    crate::json!({
        "node_id": node.node_id,
        "role": role,
        "http_addr": node.http_addr,
        "age_ms": age,
        "ready": node.ready.filter(|_| current),
        "volume_total_bytes": node.total_bytes.filter(|_| current),
        "volume_available_bytes": node.available_bytes.filter(|_| current)
    })
}

impl RedDBRuntime {
    fn local_report(&self, node_id: String, volume: Option<(u64, u64)>) -> ReplicaVolume {
        let mut addresses = self.routing_endpoints();
        ReplicaVolume {
            node_id,
            ready: Some(self.lifecycle().phase().accepts_queries()),
            http_addr: addresses
                .remove("https")
                .or_else(|| addresses.remove("http"))
                .unwrap_or_default(),
            total_bytes: volume.map(|v| v.0),
            available_bytes: volume.map(|v| v.1),
            age_ms: 0,
        }
    }

    fn replica_reports(&self, report: Option<ReplicaVolume>) -> Result<Vec<ReplicaVolume>, Status> {
        let primary = self
            .primary_replication()
            .ok_or_else(|| Status::failed_precondition("not a primary"))?;
        let replicas = primary.replicas.read().unwrap_or_else(|e| e.into_inner());
        let mut cache = self.inner.volume_observations.lock();
        if let Some(node) = report {
            if !replicas.iter().any(|r| r.id == node.node_id) {
                return Err(Status::permission_denied("replica not registered"));
            }
            cache
                .reports
                .insert(node.node_id.clone(), (Instant::now(), node));
        }
        cache
            .reports
            .retain(|_, (at, _)| at.elapsed().as_millis() < EXPIRE_MS as u128);
        Ok(replicas
            .iter()
            .map(|replica| {
                if let Some((at, data)) = cache.reports.get(&replica.id) {
                    let mut current = data.clone();
                    current.age_ms = at.elapsed().as_millis() as u64;
                    current
                } else {
                    ReplicaVolume {
                        node_id: replica.id.clone(),
                        ..Default::default()
                    }
                }
            })
            .collect())
    }

    pub(crate) fn exchange_volumes(
        &self,
        mut node: ReplicaVolume,
    ) -> Result<ReplicaVolumes, Status> {
        let valid_size = match (node.total_bytes, node.available_bytes) {
            (Some(total), Some(free)) => total > 0 && free <= total,
            (None, None) => true,
            _ => false,
        };
        if node.node_id.is_empty()
            || node.node_id.len() > 512
            || node.http_addr.len() > 4096
            || !valid_size
        {
            return Err(Status::invalid_argument("invalid volume sample"));
        }
        if !node.http_addr.is_empty() {
            let protocol = if node.http_addr.starts_with("https://") {
                "https"
            } else {
                "http"
            };
            node.http_addr = reddb_wire::routing::routing_endpoint(protocol, &node.http_addr)
                .ok_or_else(|| Status::invalid_argument("invalid HTTP address"))?;
        }
        node.age_ms = 0;
        let mut nodes = self.replica_reports(Some(node))?;
        let primary_id = self.node_id();
        nodes.push(self.local_report(primary_id.clone(), self.local_volume_bytes()));
        Ok(ReplicaVolumes { primary_id, nodes })
    }

    pub(super) async fn observe_volumes(
        self,
        mut client_rx: tokio::sync::watch::Receiver<RedDbClient<Channel>>,
        auth: ReplicaRequestAuth,
        id: String,
        endpoint: String,
    ) {
        let mut client = client_rx.borrow_and_update().clone();
        loop {
            // Keep filesystem calls off the WAL executor. A legacy primary may not implement this RPC.
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                changed = client_rx.changed() => {
                    match changed {
                        Ok(()) => client = client_rx.borrow_and_update().clone(),
                        Err(_) => return,
                    }
                }
            }
            if client_rx.has_changed().unwrap_or(false) {
                client = client_rx.borrow_and_update().clone();
            }
            let runtime = self.clone();
            let local = id.clone();
            let Ok(report) = tokio::task::spawn_blocking(move || {
                runtime.local_report(local, runtime.local_volume_bytes())
            })
            .await
            else {
                continue;
            };
            let mut request = auth.request(report);
            request.set_timeout(Duration::from_secs(1));
            let at = Instant::now();
            match client.exchange_replica_volumes(request).await {
                Ok(reply) => {
                    self.inner.volume_observations.lock().upstream =
                        Some((endpoint.clone(), at, reply.into_inner()));
                }
                Err(status) if status.code() == tonic::Code::Unimplemented => return,
                Err(_) => {
                    // Pick up a rotated channel from the WAL loop or re-dial fresh DNS
                    // if the primary Pod IP changed (`B-49`).
                    if client_rx.has_changed().unwrap_or(false) {
                        client = client_rx.borrow_and_update().clone();
                    } else if let Ok(fresh) =
                        super::impl_replica_loop::connect_replica_client(&endpoint).await
                    {
                        client = fresh;
                    }
                }
            }
        }
    }

    pub(crate) fn volume_topology(&self, id: String, volume: Option<(u64, u64)>) -> Value {
        let mut nodes = Vec::new();
        let (kind, role, group) = match self.write_gate().role() {
            ReplicationRole::Standalone => ("standalone", "standalone", Some(id.clone())),
            ReplicationRole::Primary => {
                for node in self.replica_reports(None).unwrap_or_default() {
                    nodes.push(observed(&node, "replica", Duration::ZERO));
                }
                ("replicated", "primary", Some(id.clone()))
            }
            ReplicationRole::Replica { primary_addr } => {
                let cache = self.inner.volume_observations.lock();
                let mut group = None;
                if let Some((addr, at, reply)) = &cache.upstream {
                    if *addr == primary_addr || *addr == format!("http://{primary_addr}") {
                        group = Some(reply.primary_id.clone());
                        for remote in reply.nodes.iter().filter(|n| n.node_id != id) {
                            let role = if remote.node_id == reply.primary_id {
                                "primary"
                            } else {
                                "replica"
                            };
                            nodes.push(observed(remote, role, at.elapsed()));
                        }
                    }
                }
                ("replicated", "replica", group)
            }
        };
        nodes.push(observed(
            &self.local_report(id.clone(), volume),
            role,
            Duration::ZERO,
        ));
        crate::json!({
            "version": 1, "kind": kind, "group_id": group, "node_id": id, "nodes": nodes
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::ReplicationConfig;

    #[test]
    fn registered_volumes_are_distinct_and_do_not_advance_acknowledgements() {
        let runtime = RedDBRuntime::with_options(
            crate::RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
        )
        .unwrap();
        let primary = runtime.primary_replication().unwrap();
        let mut report = ReplicaVolume {
            node_id: "west".into(),
            total_bytes: Some(100),
            available_bytes: Some(0),
            ready: Some(true),
            ..Default::default()
        };
        assert_eq!(
            runtime.exchange_volumes(report.clone()).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(primary.replica_count(), 0);
        primary.register_replica("west".into());
        primary.register_replica("east".into());
        let before = primary.replica_snapshots();
        runtime.exchange_volumes(report.clone()).unwrap();
        report.node_id = "east".into();
        report.available_bytes = Some(77);
        let reply = runtime.exchange_volumes(report.clone()).unwrap();
        assert_eq!(reply.nodes.len(), 3);
        let west = reply.nodes.iter().find(|n| n.node_id == "west").unwrap();
        assert_eq!(west.available_bytes, Some(0));
        assert_eq!(
            observed(west, "replica", Duration::from_secs(8)).get("volume_available_bytes"),
            Some(&Value::Null)
        );
        let after = primary.replica_snapshots();
        for (a, b) in before.iter().zip(after.iter()) {
            assert_eq!(a.last_acked_lsn, b.last_acked_lsn);
            assert_eq!(a.last_seen_at_unix_ms, b.last_seen_at_unix_ms);
        }
        report.available_bytes = Some(101);
        assert_eq!(
            runtime.exchange_volumes(report).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let replica = RedDBRuntime::with_options(
            crate::RedDBOptions::in_memory()
                .with_replica_loop_enabled(false)
                .with_replication(ReplicationConfig::replica("http://host:5000")),
        )
        .unwrap();
        replica.inner.volume_observations.lock().upstream =
            Some(("http://host:5000".into(), Instant::now(), reply));
        let topology = replica.volume_topology("west".into(), Some((100, 0)));
        let nodes = topology.get("nodes").unwrap().as_array().unwrap();
        assert_eq!(nodes.len(), 3);
        let east = nodes
            .iter()
            .find(|n| n.get("node_id").and_then(Value::as_str) == Some("east"))
            .unwrap();
        assert_eq!(
            east.get("volume_available_bytes"),
            Some(&Value::Number(77.0))
        );
        assert_eq!(
            topology.get("group_id"),
            Some(&Value::String(runtime.node_id()))
        );
    }
}
