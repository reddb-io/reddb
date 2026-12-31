use std::collections::HashMap;

use crate::api::{RedDBError, RedDBResult};
use crate::catalog::AnalyticsOutput;
use crate::replication::topology_advertiser::DEFAULT_REPLICA_TIMEOUT_MS;
use crate::storage::engine::graph_algorithms::{self, Weight};
use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use crate::RedDBRuntime;
use reddb_types::Value;

pub const CLUSTER: &str = "red.topology.cluster";

pub const META: &str = "red.topology.meta";

pub const OUTPUTS: &[AnalyticsOutput] = &[
    AnalyticsOutput::Communities,
    AnalyticsOutput::Components,
    AnalyticsOutput::Centrality,
];

const EDGE_KIND: &str = "replicates_to";

const SPECTRAL_MAX_ITERATIONS: usize = 200;

const SPECTRAL_TOLERANCE: f64 = 1e-9;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberRole {
    Primary,
    Replica,
}

impl MemberRole {
    fn as_str(self) -> &'static str {
        match self {
            MemberRole::Primary => "primary",
            MemberRole::Replica => "replica",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClusterMember {
    pub addr: String,
    pub region: String,
    pub role: MemberRole,
    pub healthy: bool,
    pub last_applied_lsn: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct RefreshOutcome {
    pub changed: bool,
    pub graph_version: u64,
    pub computed_at: u64,
}

impl RefreshOutcome {
    pub fn cache_status(&self) -> &'static str {
        if self.changed {
            "cold"
        } else {
            "hit"
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NodeHint {
    pub x: f64,
    pub y: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopologyNode {
    pub id: String,
    pub kind: String,
    pub region: String,
    pub healthy: bool,
    pub lsn: u64,
    pub island_id: u64,
    pub community_id: u64,
    pub hint: Option<NodeHint>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopologyEdge {
    pub source: String,
    pub target: String,
    pub kind: String,
    pub weight: f64,
    pub lag_lsn: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopologyGroup {
    pub community_id: u64,
    pub members: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopologyMetadata {
    pub graph_version: u64,
    pub computed_at: u64,
    pub cache_status: String,
    pub node_count: usize,
    pub edge_count: usize,
    pub island_count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TopologyGraphDoc {
    pub nodes: Vec<TopologyNode>,
    pub edges: Vec<TopologyEdge>,
    pub groups: Vec<TopologyGroup>,
    pub metadata: TopologyMetadata,
}

impl TopologyGraphDoc {
    pub fn to_json(&self) -> crate::json::Value {
        let nodes: Vec<crate::json::Value> = self
            .nodes
            .iter()
            .map(|n| {
                let mut node = crate::json!({
                    "id": n.id,
                    "kind": n.kind,
                    "region": n.region,
                    "healthy": n.healthy,
                    "lsn": n.lsn,
                    "island_id": n.island_id,
                    "community_id": n.community_id,
                });
                if let (Some(hint), crate::json::Value::Object(map)) = (n.hint, &mut node) {
                    map.insert(
                        "hint".to_string(),
                        crate::json!({ "x": hint.x, "y": hint.y }),
                    );
                }
                node
            })
            .collect();
        let edges: Vec<crate::json::Value> = self
            .edges
            .iter()
            .map(|e| {
                crate::json!({
                    "source": e.source,
                    "target": e.target,
                    "kind": e.kind,
                    "weight": e.weight,
                    "lag_lsn": e.lag_lsn,
                })
            })
            .collect();
        let groups: Vec<crate::json::Value> = self
            .groups
            .iter()
            .map(|g| {
                crate::json!({
                    "community_id": g.community_id,
                    "members": g.members,
                })
            })
            .collect();
        let metadata = crate::json!({
            "graph_version": self.metadata.graph_version,
            "computed_at": self.metadata.computed_at,
            "cache_status": self.metadata.cache_status,
            "node_count": self.metadata.node_count as u64,
            "edge_count": self.metadata.edge_count as u64,
            "island_count": self.metadata.island_count as u64,
        });
        crate::json!({
            "nodes": nodes,
            "edges": edges,
            "groups": groups,
            "metadata": metadata,
        })
    }
}

pub fn ensure(rt: &RedDBRuntime) -> RedDBResult<()> {
    lock_topology(rt).map(drop)
}

fn lock_topology(rt: &RedDBRuntime) -> RedDBResult<parking_lot::MutexGuard<'_, ()>> {
    let guard = rt.lock_system_graph_with_analytics(CLUSTER, OUTPUTS)?;
    rt.db().store().get_or_create_collection(META);
    Ok(guard)
}

pub fn refresh(rt: &RedDBRuntime, members: &[ClusterMember]) -> RedDBResult<RefreshOutcome> {
    let edges = derive_edges(members);
    let fingerprint = fingerprint(members, &edges);
    let _guard = lock_topology(rt)?;
    let prev = read_meta(rt);
    let collection_populated = rt
        .db()
        .store()
        .get_collection(CLUSTER)
        .map(|c| !c.query_all(|_| true).is_empty())
        .unwrap_or(false);
    if let Some(prev) = prev.as_ref() {
        if prev.fingerprint == fingerprint && collection_populated {
            return Ok(RefreshOutcome {
                changed: false,
                graph_version: prev.graph_version,
                computed_at: prev.computed_at,
            });
        }
    }
    let store = rt.db().store();
    if let Some(manager) = store.get_collection(CLUSTER) {
        let ids: Vec<EntityId> = manager
            .query_all(|_| true)
            .into_iter()
            .map(|e| e.id)
            .collect();
        for id in ids {
            let _ = store.delete(CLUSTER, id);
        }
    }
    let node_entities: Vec<UnifiedEntity> = members
        .iter()
        .map(|m| {
            let mut props: HashMap<String, Value> = HashMap::new();
            props.insert("role".to_string(), Value::text(m.role.as_str()));
            props.insert("region".to_string(), Value::text(m.region.clone()));
            props.insert("healthy".to_string(), Value::Boolean(m.healthy));
            props.insert(
                "lsn".to_string(),
                Value::UnsignedInteger(m.last_applied_lsn),
            );
            UnifiedEntity::graph_node(EntityId::new(0), m.addr.clone(), m.role.as_str(), props)
        })
        .collect();
    store
        .bulk_insert(CLUSTER, node_entities)
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    let addr_to_id = node_id_by_addr(rt);
    let edge_entities: Vec<UnifiedEntity> = edges
        .iter()
        .filter_map(|e| {
            let from = addr_to_id.get(&e.source)?;
            let to = addr_to_id.get(&e.target)?;
            let mut props: HashMap<String, Value> = HashMap::new();
            props.insert("kind".to_string(), Value::text(EDGE_KIND));
            props.insert("lag_lsn".to_string(), Value::UnsignedInteger(e.lag_lsn));
            Some(UnifiedEntity::graph_edge(
                EntityId::new(0),
                EDGE_KIND,
                from.clone(),
                to.clone(),
                e.weight as f32,
                props,
            ))
        })
        .collect();
    if !edge_entities.is_empty() {
        store
            .bulk_insert(CLUSTER, edge_entities)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
    }
    let graph_version = prev.map(|p| p.graph_version).unwrap_or(0) + 1;
    let computed_at = crate::utils::now_unix_millis();
    write_meta(rt, graph_version, computed_at, &fingerprint);
    rt.invalidate_result_cache();
    Ok(RefreshOutcome {
        changed: true,
        graph_version,
        computed_at,
    })
}

pub fn refresh_from_runtime(rt: &RedDBRuntime) -> RedDBResult<RefreshOutcome> {
    let db = rt.db();
    let primary_addr = rt.config_string("grpc.advertise_addr", "");
    let primary_region = db.options().replication.region.clone();
    let primary_lsn = rt
        .primary_replication()
        .map(|repl| repl.wal_buffer.current_lsn())
        .unwrap_or(0);
    let now_ms = crate::utils::now_unix_millis() as u128;
    let mut members = Vec::new();
    members.push(ClusterMember {
        addr: if primary_addr.is_empty() {
            "primary".to_string()
        } else {
            primary_addr
        },
        region: if primary_region.is_empty() {
            "unknown".to_string()
        } else {
            primary_region
        },
        role: MemberRole::Primary,
        healthy: true,
        last_applied_lsn: primary_lsn,
    });
    for replica in rt.primary_replica_snapshots() {
        let healthy = now_ms < replica.last_seen_at_unix_ms
            || now_ms - replica.last_seen_at_unix_ms <= DEFAULT_REPLICA_TIMEOUT_MS;
        members.push(ClusterMember {
            addr: replica.id,
            region: replica.region.unwrap_or_else(|| "unknown".to_string()),
            role: MemberRole::Replica,
            healthy,
            last_applied_lsn: replica.last_acked_lsn,
        });
    }
    refresh(rt, &members)
}

pub fn build_graph_doc(
    rt: &RedDBRuntime,
    cache_status: &str,
    include_hint: bool,
) -> RedDBResult<TopologyGraphDoc> {
    let (entities, meta) = {
        let _guard = lock_topology(rt)?;
        let store = rt.db().store();
        let manager = store
            .get_collection(CLUSTER)
            .ok_or_else(|| RedDBError::Internal(format!("{CLUSTER} collection missing")))?;
        (manager.query_all(|_| true), read_meta(rt))
    };
    let mut raw_nodes: Vec<(String, String, String, String, bool, u64)> = Vec::new();
    let mut id_to_addr: HashMap<String, String> = HashMap::new();
    let mut raw_edges: Vec<(String, String, f64, u64)> = Vec::new();
    for entity in &entities {
        match &entity.kind {
            EntityKind::GraphNode(node) => {
                let id = entity.id.raw().to_string();
                let props = match &entity.data {
                    EntityData::Node(n) => Some(n),
                    _ => None,
                };
                let role = props
                    .and_then(|p| text_prop(p.get("role")))
                    .unwrap_or_else(|| node.node_type.clone());
                let region = props
                    .and_then(|p| text_prop(p.get("region")))
                    .unwrap_or_else(|| "unknown".to_string());
                let healthy = props
                    .and_then(|p| bool_prop(p.get("healthy")))
                    .unwrap_or(true);
                let lsn = props.and_then(|p| u64_prop(p.get("lsn"))).unwrap_or(0);
                id_to_addr.insert(id.clone(), node.label.clone());
                raw_nodes.push((id, node.label.clone(), role, region, healthy, lsn));
            }
            EntityKind::GraphEdge(edge) => {
                let weight = match &entity.data {
                    EntityData::Edge(e) => e.weight as f64,
                    _ => 0.0,
                };
                let lag_lsn = match &entity.data {
                    EntityData::Edge(e) => u64_prop(e.properties.get("lag_lsn")).unwrap_or(0),
                    _ => 0,
                };
                raw_edges.push((
                    edge.from_node.clone(),
                    edge.to_node.clone(),
                    weight,
                    lag_lsn,
                ));
            }
            _ => {}
        }
    }
    let node_addrs: Vec<String> = raw_nodes.iter().map(|n| n.1.clone()).collect();
    let algo_edges: Vec<(String, String, Weight)> = raw_edges
        .iter()
        .filter_map(|(from, to, weight, _)| {
            let from_addr = id_to_addr.get(from)?.clone();
            let to_addr = id_to_addr.get(to)?.clone();
            Some((from_addr, to_addr, *weight as Weight))
        })
        .collect();
    let islands: HashMap<String, u64> =
        graph_algorithms::connected_components(&node_addrs, &algo_edges)
            .into_iter()
            .map(|(addr, island)| (addr, island as u64))
            .collect();
    let communities: HashMap<String, u64> =
        graph_algorithms::louvain(&node_addrs, &algo_edges, 1.0)
            .into_iter()
            .map(|(addr, community)| (addr, community as u64))
            .collect();
    let hints: HashMap<String, NodeHint> = if include_hint {
        graph_algorithms::spectral_embedding(
            &node_addrs,
            &algo_edges,
            SPECTRAL_MAX_ITERATIONS,
            SPECTRAL_TOLERANCE,
        )
        .into_iter()
        .map(|(addr, (x, y))| (addr, NodeHint { x, y }))
        .collect()
    } else {
        HashMap::new()
    };
    let mut nodes: Vec<TopologyNode> = raw_nodes
        .into_iter()
        .map(|(_, addr, kind, region, healthy, lsn)| {
            let island_id = islands.get(&addr).copied().unwrap_or(0);
            let community_id = communities.get(&addr).copied().unwrap_or(0);
            let hint = hints.get(&addr).copied();
            TopologyNode {
                id: addr,
                kind,
                region,
                healthy,
                lsn,
                island_id,
                community_id,
                hint,
            }
        })
        .collect();
    nodes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    let mut edges: Vec<TopologyEdge> = algo_edges
        .iter()
        .zip(raw_edges.iter())
        .map(
            |((from_addr, to_addr, _), (_, _, weight, lag_lsn))| TopologyEdge {
                source: from_addr.clone(),
                target: to_addr.clone(),
                kind: EDGE_KIND.to_string(),
                weight: *weight,
                lag_lsn: *lag_lsn,
            },
        )
        .collect();
    edges.sort_by(|a, b| {
        (a.source.clone(), a.target.clone()).cmp(&(b.source.clone(), b.target.clone()))
    });
    let mut grouped: HashMap<u64, Vec<String>> = HashMap::new();
    for node in &nodes {
        grouped
            .entry(node.community_id)
            .or_default()
            .push(node.id.clone());
    }
    let mut groups: Vec<TopologyGroup> = grouped
        .into_iter()
        .map(|(community_id, mut members)| {
            members.sort();
            TopologyGroup {
                community_id,
                members,
            }
        })
        .collect();
    groups.sort_unstable_by_key(|g| g.community_id);
    let island_count = nodes
        .iter()
        .map(|n| n.island_id)
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    let metadata = TopologyMetadata {
        graph_version: meta.as_ref().map(|m| m.graph_version).unwrap_or(0),
        computed_at: meta.as_ref().map(|m| m.computed_at).unwrap_or(0),
        cache_status: cache_status.to_string(),
        node_count: nodes.len(),
        edge_count: edges.len(),
        island_count,
    };
    Ok(TopologyGraphDoc {
        nodes,
        edges,
        groups,
        metadata,
    })
}

#[derive(Debug, Clone)]
struct DerivedEdge {
    source: String,
    target: String,
    weight: f64,
    lag_lsn: u64,
}

fn derive_edges(members: &[ClusterMember]) -> Vec<DerivedEdge> {
    let Some(primary) = members.iter().find(|m| m.role == MemberRole::Primary) else {
        return Vec::new();
    };
    members
        .iter()
        .filter(|m| m.role == MemberRole::Replica && m.healthy)
        .map(|replica| DerivedEdge {
            source: primary.addr.clone(),
            target: replica.addr.clone(),
            weight: 1.0,
            lag_lsn: primary
                .last_applied_lsn
                .saturating_sub(replica.last_applied_lsn),
        })
        .collect()
}

fn fingerprint(members: &[ClusterMember], edges: &[DerivedEdge]) -> String {
    let mut node_lines: Vec<String> = members
        .iter()
        .map(|m| {
            format!(
                "{}|{}|{}|{}|{}",
                m.addr,
                m.role.as_str(),
                m.region,
                m.healthy,
                m.last_applied_lsn
            )
        })
        .collect();
    node_lines.sort();
    let mut edge_lines: Vec<String> = edges
        .iter()
        .map(|e| format!("{}->{}|{}|{}", e.source, e.target, e.weight, e.lag_lsn))
        .collect();
    edge_lines.sort();
    format!("N[{}]E[{}]", node_lines.join(","), edge_lines.join(","))
}

fn node_id_by_addr(rt: &RedDBRuntime) -> HashMap<String, String> {
    let store = rt.db().store();
    let Some(manager) = store.get_collection(CLUSTER) else {
        return HashMap::new();
    };
    let mut map = HashMap::new();
    for entity in manager.query_all(|_| true) {
        if let EntityKind::GraphNode(node) = &entity.kind {
            map.insert(node.label.clone(), entity.id.raw().to_string());
        }
    }
    map
}

#[derive(Debug, Clone)]
struct MetaRow {
    graph_version: u64,
    computed_at: u64,
    fingerprint: String,
}

fn read_meta(rt: &RedDBRuntime) -> Option<MetaRow> {
    let store = rt.db().store();
    let manager = store.get_collection(META)?;
    manager.query_all(|_| true).into_iter().find_map(|entity| {
        let EntityData::Row(row) = &entity.data else {
            return None;
        };
        let named = row.named.as_ref()?;
        Some(MetaRow {
            graph_version: u64_prop(named.get("graph_version")).unwrap_or(0),
            computed_at: u64_prop(named.get("computed_at")).unwrap_or(0),
            fingerprint: text_prop(named.get("fingerprint")).unwrap_or_default(),
        })
    })
}

fn write_meta(rt: &RedDBRuntime, graph_version: u64, computed_at: u64, fingerprint: &str) {
    let store = rt.db().store();
    if let Some(manager) = store.get_collection(META) {
        let ids: Vec<EntityId> = manager
            .query_all(|_| true)
            .into_iter()
            .map(|e| e.id)
            .collect();
        for id in ids {
            let _ = store.delete(META, id);
        }
    }
    let mut named: HashMap<String, Value> = HashMap::new();
    named.insert(
        "graph_version".to_string(),
        Value::UnsignedInteger(graph_version),
    );
    named.insert(
        "computed_at".to_string(),
        Value::UnsignedInteger(computed_at),
    );
    named.insert("fingerprint".to_string(), Value::text(fingerprint));
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: std::sync::Arc::from(META),
            row_id: 0,
        },
        EntityData::Row(RowData {
            named: Some(Box::new(named)),
            ..Default::default()
        }),
    );
    let _ = store.insert_auto(META, entity);
}

fn text_prop(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Text(s) => Some(s.to_string()),
        _ => None,
    }
}

fn bool_prop(value: Option<&Value>) -> Option<bool> {
    match value? {
        Value::Boolean(b) => Some(*b),
        _ => None,
    }
}

fn u64_prop(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::UnsignedInteger(n) => Some(*n),
        Value::Integer(n) => Some((*n).max(0) as u64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn adaptive_topology_first_use_after_read_only_paged_reopen() {
        let dir = tempfile::tempdir().expect("temporary database directory");
        let mut options = crate::RedDBOptions::persistent(dir.path().join("topology.rdb"))
            .with_bounded_disk_residency(true)
            .with_memory_budget(64 * 1024 * 1024)
            .with_background_work(false);
        options.prepare_topology = false;
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("create database");
            assert!(rt.db().store().get_collection(CLUSTER).is_none());
            rt.checkpoint().expect("checkpoint without topology");
        }
        let options = options.with_read_only(true);
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open read-only database");
            assert!(rt.db().is_paged());
            assert!(rt.db().collection_contract_arc(CLUSTER).is_none());
            std::thread::scope(|scope| {
                let first = scope.spawn(|| refresh_from_runtime(&rt).expect("refresh topology"));
                let second = refresh_from_runtime(&rt).expect("concurrent topology refresh");
                let first = first.join().expect("refresh thread");
                assert_ne!(first.changed, second.changed);
                assert_eq!(first.graph_version, second.graph_version);
            });
            let graph = build_graph_doc(&rt, "hit", false).expect("read topology");
            assert_eq!(graph.nodes.len(), 1);
            assert_eq!(graph.metadata.graph_version, 1);
            let contract = rt
                .db()
                .collection_contract(CLUSTER)
                .expect("cached contract");
            assert_eq!(
                contract.declared_model,
                crate::catalog::CollectionModel::GRAPH
            );
            assert_eq!(contract.analytics_config.len(), OUTPUTS.len());
        }
        let rt = RedDBRuntime::with_options(options).expect("reopen read-only database");
        assert!(rt.db().collection_contract_arc(CLUSTER).is_none());
        assert!(rt.db().store().get_collection(CLUSTER).is_none());
    }
    #[test]
    fn adaptive_topology_repairs_missing_contract_without_replacing_collection() {
        let mut options = crate::RedDBOptions::in_memory();
        options.prepare_topology = false;
        let rt = RedDBRuntime::with_options(options).expect("local runtime");
        let db = rt.db();
        let original = db.store().get_or_create_collection(CLUSTER);
        assert!(db.collection_contract_arc(CLUSTER).is_none());
        ensure(&rt).expect("repair missing contract");
        rt.ensure_system_graph_with_analytics(CLUSTER, &[])
            .expect("reuse existing contract");
        let collection = db.store().get_collection(CLUSTER).expect("existing graph");
        assert!(std::sync::Arc::ptr_eq(&original, &collection));
        let contract = db.collection_contract(CLUSTER).expect("repaired contract");
        assert_eq!(contract.analytics_config.len(), OUTPUTS.len());
    }
    fn member(addr: &str, role: MemberRole, healthy: bool, lsn: u64) -> ClusterMember {
        ClusterMember {
            addr: addr.to_string(),
            region: "us-east-1".to_string(),
            role,
            healthy,
            last_applied_lsn: lsn,
        }
    }
    #[test]
    fn derive_edges_connects_only_healthy_replicas() {
        let members = vec![
            member("primary:5050", MemberRole::Primary, true, 100),
            member("replica-a:5050", MemberRole::Replica, true, 90),
            member("replica-b:5050", MemberRole::Replica, false, 0),
        ];
        let edges = derive_edges(&members);
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].source, "primary:5050");
        assert_eq!(edges[0].target, "replica-a:5050");
        assert_eq!(edges[0].lag_lsn, 10);
    }
    #[test]
    fn derive_edges_without_primary_is_empty() {
        let members = vec![member("replica-a:5050", MemberRole::Replica, true, 90)];
        assert!(derive_edges(&members).is_empty());
    }
    #[test]
    fn fingerprint_is_order_independent_but_change_sensitive() {
        let a = vec![
            member("primary:5050", MemberRole::Primary, true, 100),
            member("replica-a:5050", MemberRole::Replica, true, 90),
        ];
        let mut b = a.clone();
        b.reverse();
        assert_eq!(
            fingerprint(&a, &derive_edges(&a)),
            fingerprint(&b, &derive_edges(&b))
        );
        let mut c = a.clone();
        c[1].healthy = false;
        assert_ne!(
            fingerprint(&a, &derive_edges(&a)),
            fingerprint(&c, &derive_edges(&c))
        );
    }
}
