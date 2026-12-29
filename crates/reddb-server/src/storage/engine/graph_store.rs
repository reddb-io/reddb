use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::RwLock;

use super::page::{Page, PageType, PAGE_SIZE};

pub const MAX_ID_SIZE: usize = reddb_file::GRAPH_MAX_ID_SIZE;

pub const MAX_LABEL_SIZE: usize = reddb_file::GRAPH_MAX_LABEL_SIZE;

pub const NODE_HEADER_SIZE_V1: usize = reddb_file::GRAPH_NODE_HEADER_SIZE_V1;

pub const NODE_HEADER_SIZE: usize = reddb_file::GRAPH_NODE_HEADER_SIZE;

pub const TABLE_REF_SIZE: usize = reddb_file::GRAPH_TABLE_REF_SIZE;

pub const NODE_FLAG_HAS_TABLE_REF: u8 = reddb_file::GRAPH_NODE_FLAG_HAS_TABLE_REF;
pub const NODE_FLAG_HAS_VECTOR_REF: u8 = reddb_file::GRAPH_NODE_FLAG_HAS_VECTOR_REF;

pub const VECTOR_REF_HEADER_SIZE: usize = reddb_file::GRAPH_VECTOR_REF_HEADER_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableRef {
    pub table_id: u16,
    pub row_id: u64,
}

impl TableRef {
    pub fn new(table_id: u16, row_id: u64) -> Self {
        Self { table_id, row_id }
    }

    pub fn encode(&self) -> [u8; TABLE_REF_SIZE] {
        reddb_file::encode_graph_table_ref(reddb_file::GraphTableRef {
            table_id: self.table_id,
            row_id: self.row_id,
        })
    }

    pub fn decode(data: &[u8]) -> Option<Self> {
        let decoded = reddb_file::decode_graph_table_ref(data)?;
        Some(Self {
            table_id: decoded.table_id,
            row_id: decoded.row_id,
        })
    }
}

pub const EDGE_HEADER_SIZE_V1: usize = reddb_file::GRAPH_EDGE_HEADER_SIZE_V1;

pub const EDGE_HEADER_SIZE: usize = reddb_file::GRAPH_EDGE_HEADER_SIZE;

#[derive(Debug, Clone)]
pub struct StoredNode {
    pub id: String,
    pub label: String,
    pub node_type: String,
    pub label_id: LabelId,
    pub flags: u8,
    pub out_edge_count: u32,
    pub in_edge_count: u32,
    pub page_id: u32,
    pub slot: u16,
    pub table_ref: Option<TableRef>,
    pub vector_ref: Option<(String, u64)>,
}

impl StoredNode {
    pub fn encode(&self) -> Vec<u8> {
        reddb_file::encode_graph_node_record_v2(&self.as_file_record())
    }

    pub fn decode(data: &[u8], page_id: u32, slot: u16) -> Option<Self> {
        Self::decode_with_registry(data, page_id, slot, None)
    }

    fn decode_with_registry(
        data: &[u8],
        page_id: u32,
        slot: u16,
        registry: Option<&LabelRegistry>,
    ) -> Option<Self> {
        let record = reddb_file::decode_graph_node_record_v2(data)?;
        let label_id = LabelId::new(record.label_id);
        let node_type = registry
            .and_then(|labels| labels.label_of(Namespace::Node, label_id))
            .unwrap_or_else(|| label_id_to_node_label(label_id));
        Some(Self::from_file_record(
            record, page_id, slot, node_type, label_id,
        ))
    }

    pub fn decode_v1(data: &[u8], page_id: u32, slot: u16) -> Option<Self> {
        let record = reddb_file::decode_graph_node_record_v1(data)?;
        if record.legacy_type > 8 {
            return None;
        }
        let label_id = LabelRegistry::legacy_node_label_id(record.legacy_type);
        let node_type = label_id_to_node_label(label_id);
        Some(Self::from_legacy_file_record(
            record, page_id, slot, node_type, label_id,
        ))
    }

    fn as_file_record(&self) -> reddb_file::GraphNodeRecord {
        reddb_file::GraphNodeRecord {
            id: self.id.clone(),
            label: self.label.clone(),
            label_id: self.label_id.as_u32(),
            flags: self.flags,
            out_edge_count: self.out_edge_count,
            in_edge_count: self.in_edge_count,
            table_ref: self.table_ref.map(|t| reddb_file::GraphTableRef {
                table_id: t.table_id,
                row_id: t.row_id,
            }),
            vector_ref: self.vector_ref.as_ref().map(|(collection, vector_id)| {
                reddb_file::GraphVectorRef {
                    collection: collection.clone(),
                    vector_id: *vector_id,
                }
            }),
        }
    }

    fn from_file_record(
        record: reddb_file::GraphNodeRecord,
        page_id: u32,
        slot: u16,
        node_type: String,
        label_id: LabelId,
    ) -> Self {
        Self {
            id: record.id,
            label: record.label,
            node_type,
            label_id,
            flags: record.flags,
            out_edge_count: record.out_edge_count,
            in_edge_count: record.in_edge_count,
            page_id,
            slot,
            table_ref: record
                .table_ref
                .map(|t| TableRef::new(t.table_id, t.row_id)),
            vector_ref: record.vector_ref.map(|v| (v.collection, v.vector_id)),
        }
    }

    fn from_legacy_file_record(
        record: reddb_file::LegacyGraphNodeRecord,
        page_id: u32,
        slot: u16,
        node_type: String,
        label_id: LabelId,
    ) -> Self {
        Self {
            id: record.id,
            label: record.label,
            node_type,
            label_id,
            flags: record.flags,
            out_edge_count: record.out_edge_count,
            in_edge_count: record.in_edge_count,
            page_id,
            slot,
            table_ref: record
                .table_ref
                .map(|t| TableRef::new(t.table_id, t.row_id)),
            vector_ref: record.vector_ref.map(|v| (v.collection, v.vector_id)),
        }
    }

    pub fn encoded_size(&self) -> usize {
        reddb_file::graph_node_record_v2_encoded_size(&self.as_file_record())
    }

    pub fn link_to_row(&mut self, table_id: u16, row_id: u64) {
        self.table_ref = Some(TableRef::new(table_id, row_id));
    }

    pub fn unlink_from_row(&mut self) {
        self.table_ref = None;
    }

    pub fn link_to_vector(&mut self, collection: String, vector_id: u64) {
        self.vector_ref = Some((collection, vector_id));
    }

    pub fn unlink_from_vector(&mut self) {
        self.vector_ref = None;
    }

    pub fn is_linked(&self) -> bool {
        self.table_ref.is_some()
    }
}

#[derive(Debug, Clone)]
pub struct StoredEdge {
    pub source_id: String,
    pub target_id: String,
    pub edge_type: String,
    pub label_id: LabelId,
    pub weight: f32,
    pub page_id: u32,
    pub slot: u16,
}

impl StoredEdge {
    pub fn encode(&self) -> Vec<u8> {
        reddb_file::encode_graph_edge_record_v2(&self.as_file_record())
    }

    pub fn decode(data: &[u8], page_id: u32, slot: u16) -> Option<Self> {
        let record = reddb_file::decode_graph_edge_record_v2(data)?;
        let label_id = LabelId::new(record.label_id);
        let edge_type = label_id_to_edge_label(label_id);
        Some(Self::from_file_record(
            record, page_id, slot, edge_type, label_id,
        ))
    }

    pub fn decode_v1(data: &[u8], page_id: u32, slot: u16) -> Option<Self> {
        let record = reddb_file::decode_graph_edge_record_v1(data)?;
        if record.legacy_type > 9 {
            return None;
        }
        let label_id = LabelRegistry::legacy_edge_label_id(record.legacy_type);
        let edge_type = label_id_to_edge_label(label_id);
        Some(Self::from_legacy_file_record(
            record, page_id, slot, edge_type, label_id,
        ))
    }

    pub fn encoded_size(&self) -> usize {
        reddb_file::graph_edge_record_v2_encoded_size(&self.as_file_record())
    }

    fn as_file_record(&self) -> reddb_file::GraphEdgeRecord {
        reddb_file::GraphEdgeRecord {
            source_id: self.source_id.clone(),
            target_id: self.target_id.clone(),
            label_id: self.label_id.as_u32(),
            weight: self.weight,
        }
    }

    fn from_file_record(
        record: reddb_file::GraphEdgeRecord,
        page_id: u32,
        slot: u16,
        edge_type: String,
        label_id: LabelId,
    ) -> Self {
        Self {
            source_id: record.source_id,
            target_id: record.target_id,
            edge_type,
            label_id,
            weight: record.weight,
            page_id,
            slot,
        }
    }

    fn from_legacy_file_record(
        record: reddb_file::LegacyGraphEdgeRecord,
        page_id: u32,
        slot: u16,
        edge_type: String,
        label_id: LabelId,
    ) -> Self {
        Self {
            source_id: record.source_id,
            target_id: record.target_id,
            edge_type,
            label_id,
            weight: record.weight,
            page_id,
            slot,
        }
    }
}

fn label_id_to_node_label(id: LabelId) -> String {
    match id.as_u32() {
        1 => "host".to_string(),
        2 => "service".to_string(),
        3 => "credential".to_string(),
        4 => "vulnerability".to_string(),
        5 => "endpoint".to_string(),
        6 => "technology".to_string(),
        7 => "user".to_string(),
        8 => "domain".to_string(),
        9 => "certificate".to_string(),
        n => format!("label_{}", n),
    }
}

fn label_id_to_edge_label(id: LabelId) -> String {
    match id.as_u32() {
        10 => "has_service".to_string(),
        11 => "has_endpoint".to_string(),
        12 => "uses_tech".to_string(),
        13 => "auth_access".to_string(),
        14 => "affected_by".to_string(),
        15 => "contains".to_string(),
        16 => "connects_to".to_string(),
        17 => "related_to".to_string(),
        18 => "has_user".to_string(),
        19 => "has_cert".to_string(),
        n => format!("label_{}", n),
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RecordLocation {
    pub page_id: u32,
    pub slot: u16,
}

#[derive(Debug, Clone, Default)]
pub struct GraphStats {
    pub node_count: u64,
    pub edge_count: u64,
    pub node_pages: u32,
    pub edge_pages: u32,
    pub nodes_by_label: HashMap<String, u64>,
    pub edges_by_label: HashMap<String, u64>,
}

pub struct ShardedIndex<V> {
    shards: Vec<RwLock<HashMap<String, V>>>,
    shard_count: usize,
}

impl<V: Clone> ShardedIndex<V> {
    pub fn new(shard_count: usize) -> Self {
        let shards = (0..shard_count)
            .map(|_| RwLock::new(HashMap::new()))
            .collect();
        Self {
            shards,
            shard_count,
        }
    }

    #[inline]
    fn shard_for(&self, key: &str) -> usize {
        let hash: u64 = key
            .bytes()
            .fold(0u64, |acc, b| acc.wrapping_mul(31).wrapping_add(b as u64));
        (hash as usize) % self.shard_count
    }

    pub fn get(&self, key: &str) -> Option<V> {
        let shard = self.shard_for(key);
        self.shards[shard].read().ok()?.get(key).cloned()
    }

    pub fn insert(&self, key: String, value: V) {
        let shard = self.shard_for(&key);
        if let Ok(mut guard) = self.shards[shard].write() {
            guard.insert(key, value);
        }
    }

    pub fn remove(&self, key: &str) -> Option<V> {
        let shard = self.shard_for(key);
        self.shards[shard].write().ok()?.remove(key)
    }

    pub fn contains(&self, key: &str) -> bool {
        let shard = self.shard_for(key);
        self.shards[shard]
            .read()
            .ok()
            .map(|g| g.contains_key(key))
            .unwrap_or(false)
    }

    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .filter_map(|s| s.read().ok())
            .map(|g| g.len())
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub struct EdgeIndex {
    forward: ShardedIndex<Vec<(String, String, f32)>>,
    backward: ShardedIndex<Vec<(String, String, f32)>>,
}

impl EdgeIndex {
    pub fn new(shard_count: usize) -> Self {
        Self {
            forward: ShardedIndex::new(shard_count),
            backward: ShardedIndex::new(shard_count),
        }
    }

    pub fn add_edge(&self, source: &str, target: &str, edge_label: &str, weight: f32) {
        let shard = self.forward.shard_for(source);
        if let Ok(mut guard) = self.forward.shards[shard].write() {
            guard
                .entry(source.to_string())
                .or_insert_with(Vec::new)
                .push((edge_label.to_string(), target.to_string(), weight));
        }

        let shard = self.backward.shard_for(target);
        if let Ok(mut guard) = self.backward.shards[shard].write() {
            guard
                .entry(target.to_string())
                .or_insert_with(Vec::new)
                .push((edge_label.to_string(), source.to_string(), weight));
        }
    }

    pub fn remove_edge(&self, source: &str, target: &str, edge_label: &str) {
        let shard = self.forward.shard_for(source);
        if let Ok(mut guard) = self.forward.shards[shard].write() {
            if let Some(edges) = guard.get_mut(source) {
                edges.retain(|(et, t, _)| !(et == edge_label && t == target));
            }
        }

        let shard = self.backward.shard_for(target);
        if let Ok(mut guard) = self.backward.shards[shard].write() {
            if let Some(edges) = guard.get_mut(target) {
                edges.retain(|(et, s, _)| !(et == edge_label && s == source));
            }
        }
    }

    pub fn outgoing(&self, source: &str) -> Vec<(String, String, f32)> {
        self.forward.get(source).unwrap_or_default()
    }

    pub fn incoming(&self, target: &str) -> Vec<(String, String, f32)> {
        self.backward.get(target).unwrap_or_default()
    }

    pub fn outgoing_of_type(&self, source: &str, edge_label: &str) -> Vec<(String, f32)> {
        self.forward
            .get(source)
            .unwrap_or_default()
            .into_iter()
            .filter(|(et, _, _)| et == edge_label)
            .map(|(_, t, w)| (t, w))
            .collect()
    }
}

pub struct GraphStore {
    node_index: ShardedIndex<RecordLocation>,
    edge_index: EdgeIndex,
    node_secondary: std::sync::Arc<secondary_index::NodeSecondaryIndex>,
    pub registry: Arc<LabelRegistry>,
    node_pages: RwLock<Vec<Page>>,
    edge_pages: RwLock<Vec<Page>>,
    current_node_page: AtomicU32,
    current_edge_page: AtomicU32,
    stats: GraphStats,
    node_count: AtomicU64,
    edge_count: AtomicU64,
}

#[path = "graph_store/impl.rs"]
mod graph_store_impl;
pub mod label_registry;
pub mod secondary_index;
pub use label_registry::{
    LabelId, LabelRegistry, LabelRegistryError, Namespace, FIRST_USER_LABEL_ID, MAX_LABEL_LEN,
    UNSET_LABEL_ID,
};
pub use secondary_index::NodeSecondaryIndex;
impl Default for GraphStore {
    fn default() -> Self {
        Self::new()
    }
}

pub struct NodeIterator<'a> {
    store: &'a GraphStore,
    page_idx: usize,
    cell_idx: usize,
}

impl<'a> Iterator for NodeIterator<'a> {
    type Item = StoredNode;

    fn next(&mut self) -> Option<Self::Item> {
        let pages = self.store.node_pages.read().ok()?;

        loop {
            if self.page_idx >= pages.len() {
                return None;
            }

            let page = &pages[self.page_idx];
            let cell_count = page.cell_count() as usize;

            if self.cell_idx >= cell_count {
                self.page_idx += 1;
                self.cell_idx = 0;
                continue;
            }

            if let Ok((_, value)) = page.read_cell(self.cell_idx) {
                self.cell_idx += 1;
                if let Some(node) = StoredNode::decode_with_registry(
                    &value,
                    self.page_idx as u32,
                    (self.cell_idx - 1) as u16,
                    Some(&self.store.registry),
                ) {
                    return Some(node);
                }
            } else {
                self.cell_idx += 1;
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum GraphStoreError {
    NodeExists(String),
    NodeNotFound(String),
    EdgeNotFound(String, String),
    PageFull,
    LockPoisoned,
    InvalidData(String),
    IoError(String),
}

impl std::fmt::Display for GraphStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NodeExists(id) => write!(f, "Node already exists: {}", id),
            Self::NodeNotFound(id) => write!(f, "Node not found: {}", id),
            Self::EdgeNotFound(s, t) => write!(f, "Edge not found: {} -> {}", s, t),
            Self::PageFull => write!(f, "Page is full"),
            Self::LockPoisoned => write!(f, "Lock poisoned"),
            Self::InvalidData(msg) => write!(f, "Invalid data: {}", msg),
            Self::IoError(msg) => write!(f, "I/O error: {}", msg),
        }
    }
}

impl std::error::Error for GraphStoreError {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn test_graph_store_basic() {
        let store = GraphStore::new();

        store
            .add_node_with_label("host:192.168.1.1", "Web Server", "host")
            .unwrap();
        store
            .add_node_with_label("host:192.168.1.2", "Database", "host")
            .unwrap();
        store
            .add_node_with_label("service:192.168.1.1:80:http", "HTTP", "service")
            .unwrap();

        assert_eq!(store.node_count(), 3);

        store
            .add_edge_with_label(
                "host:192.168.1.1",
                "service:192.168.1.1:80:http",
                "has_service",
                1.0,
            )
            .unwrap();
        store
            .add_edge_with_label("host:192.168.1.1", "host:192.168.1.2", "connects_to", 1.0)
            .unwrap();

        assert_eq!(store.edge_count(), 2);

        let node = store.get_node("host:192.168.1.1").unwrap();
        assert_eq!(node.label, "Web Server");

        let out_edges = store.outgoing_edges("host:192.168.1.1");
        assert_eq!(out_edges.len(), 2);
    }

    #[test]
    fn test_graph_store_serialization() {
        let store = GraphStore::new();

        store
            .add_node_with_label("host:10.0.0.1", "Server A", "host")
            .unwrap();
        store
            .add_node_with_label("host:10.0.0.2", "Server B", "host")
            .unwrap();
        store
            .add_edge_with_label("host:10.0.0.1", "host:10.0.0.2", "connects_to", 0.5)
            .unwrap();

        let bytes = store.serialize();

        let restored = GraphStore::deserialize(&bytes).unwrap();

        assert_eq!(restored.node_count(), 2);
        assert_eq!(restored.edge_count(), 1);

        let node = restored.get_node("host:10.0.0.1").unwrap();
        assert_eq!(node.label, "Server A");
    }

    #[test]
    fn test_concurrent_reads() {
        use std::thread;

        let store = Arc::new(GraphStore::new());

        for i in 0..100 {
            store
                .add_node_with_label(&format!("host:{}", i), &format!("Host {}", i), "host")
                .unwrap();
        }

        let mut handles = vec![];
        for _ in 0..4 {
            let store_clone = Arc::clone(&store);
            handles.push(thread::spawn(move || {
                for i in 0..100 {
                    let _ = store_clone.get_node(&format!("host:{}", i));
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        assert_eq!(store.node_count(), 100);
    }

    #[test]
    fn test_nodes_of_type_uses_secondary_index() {
        let store = GraphStore::new();
        store
            .add_node_with_label("host:1", "Web Server", "host")
            .unwrap();
        store
            .add_node_with_label("host:2", "DB Server", "host")
            .unwrap();
        store
            .add_node_with_label("svc:1", "HTTP", "service")
            .unwrap();
        store
            .add_node_with_label("vuln:1", "CVE-2024-1", "vulnerability")
            .unwrap();

        let hosts = store.nodes_with_category("host");
        assert_eq!(hosts.len(), 2);
        assert!(hosts.iter().all(|n| n.node_type == "host"));

        let services = store.nodes_with_category("service");
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].id, "svc:1");

        assert_eq!(store.nodes_with_category("user").len(), 0);
    }

    #[test]
    fn test_nodes_by_label_with_bloom_prune() {
        let store = GraphStore::new();
        store
            .add_node_with_label("host:1", "Edge Router", "host")
            .unwrap();
        store
            .add_node_with_label("host:2", "Edge Router", "host")
            .unwrap();
        store
            .add_node_with_label("host:3", "Core Switch", "host")
            .unwrap();

        let routers = store.nodes_by_label("Edge Router");
        assert_eq!(routers.len(), 2);

        let unknown = store.nodes_by_label("Quantum Router 9000");
        assert!(unknown.is_empty());
        assert!(store.may_contain_label("Edge Router"));
        assert!(store.may_contain_label("Core Switch"));
    }

    #[test]
    fn test_publish_indexes_to_registry() {
        use crate::storage::index::{IndexKind, IndexRegistry, IndexScope};

        let store = GraphStore::new();
        store.add_node_with_label("h:1", "Alpha", "host").unwrap();
        store.add_node_with_label("h:2", "Beta", "host").unwrap();
        store
            .add_node_with_label("svc:1", "HTTP", "service")
            .unwrap();

        let registry = IndexRegistry::new();
        store.publish_indexes(&registry, "infra");

        let shared = registry.get(&IndexScope::graph("infra")).unwrap();
        let stats = shared.stats();
        assert_eq!(stats.entries, 6);
        assert_eq!(stats.kind, IndexKind::Inverted);
        assert!(stats.has_bloom);

        store.add_node_with_label("h:3", "Gamma", "host").unwrap();
        let updated = registry.get(&IndexScope::graph("infra")).unwrap().stats();
        assert_eq!(updated.entries, 8);
    }

    #[test]
    fn test_secondary_index_rebuilt_after_deserialize() {
        let store = GraphStore::new();
        store
            .add_node_with_label("host:1", "Alpha", "host")
            .unwrap();
        store
            .add_node_with_label("svc:1", "HTTP", "service")
            .unwrap();

        let bytes = store.serialize();
        let restored = GraphStore::deserialize(&bytes).unwrap();

        assert_eq!(restored.nodes_with_category("host").len(), 1);
        assert_eq!(restored.nodes_by_label("HTTP").len(), 1);
        assert!(restored.may_contain_label("Alpha"));
    }

    #[test]
    fn test_node_iteration() {
        let store = GraphStore::new();

        for i in 0..50 {
            store
                .add_node_with_label(&format!("node:{}", i), &format!("Node {}", i), "host")
                .unwrap();
        }

        let nodes: Vec<_> = store.iter_nodes().collect();
        assert_eq!(nodes.len(), 50);
    }

    #[test]
    fn legacy_node_type_interns_into_registry() {
        let store = GraphStore::new();
        store.add_node_with_label("h1", "web", "host").unwrap();
        let id = store
            .registry
            .lookup(label_registry::Namespace::Node, "host")
            .expect("legacy enum name should be interned");
        let fetched = store.get_node("h1").unwrap();
        assert_eq!(fetched.label_id, id);
        assert_eq!(fetched.node_type, "host");
    }

    #[test]
    fn b177_match_filters_custom_node_types_live_and_after_cold_reopen() {
        use crate::{RedDBOptions, RedDBRuntime};
        use reddb_types::Value;

        let dir = tempfile::tempdir().expect("fixture");
        let path = dir.path().join("custom.rdb");
        let open = || {
            let runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .expect("open graph");
            runtime
                .execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            runtime
        };
        let check = |rt: &RedDBRuntime| {
            let result = rt
                .execute_query(
                    "MATCH (n)-[:calls]->(m) WHERE n.type = 'person' \
                     RETURN n.label AS who, n.type AS kind, m.node_type AS peer",
                )
                .expect("match by category")
                .result;
            assert_eq!(result.len(), 1, "expected only the person as source");
            let row = &result.records[0];
            assert_eq!(row.get("who"), Some(&Value::text("alice")));
            assert_eq!(row.get("kind"), Some(&Value::text("person")));
            assert_eq!(row.get("peer"), Some(&Value::text("team")));
        };
        let rt = open();
        for sql in [
            "CREATE GRAPH links",
            "INSERT INTO links NODE (label,node_type) VALUES ('alice','person')",
            "INSERT INTO links NODE (label,node_type) VALUES ('support','team')",
            "INSERT INTO links EDGE (label,from,to) VALUES ('calls','alice','support')",
            "INSERT INTO links EDGE (label,from,to) VALUES ('calls','support','alice')",
        ] {
            rt.execute_query(sql)
                .unwrap_or_else(|err| panic!("{sql}: {err}"));
        }
        check(&rt);
        rt.checkpoint().expect("checkpoint");
        drop(rt);
        check(&open());
    }

    #[test]
    fn b177_custom_categories_follow_each_graph_registry_on_all_reads() {
        for (store, category, expected_id) in [
            (GraphStore::new(), "person", FIRST_USER_LABEL_ID),
            (GraphStore::new(), "Customer_Équipe", FIRST_USER_LABEL_ID),
            (
                GraphStore::with_registry(Arc::new(LabelRegistry::empty())),
                "building",
                1,
            ),
        ] {
            let id = store.intern_node_label(category).expect("intern category");
            assert_eq!(id.as_u32(), expected_id);
            store
                .add_node_with_label("a", "Alice", category)
                .expect("node");
            let check = |graph: &GraphStore| {
                let by_id = graph.get_node("a").expect("point read");
                assert_eq!(by_id.label_id, id);
                assert_eq!(by_id.label, "Alice");
                assert_eq!(by_id.node_type, category);
                assert_eq!(graph.iter_nodes().next().expect("scan").node_type, category);
                assert_eq!(graph.nodes_with_category(category)[0].node_type, category);
                assert_eq!(graph.nodes_by_label("Alice")[0].node_type, category);
                assert_eq!(graph.stats().nodes_by_label.get(category), Some(&1));
            };
            check(&store);
            check(&GraphStore::deserialize(&store.serialize()).expect("restore registry"));
        }
    }

    #[test]
    fn b177_unresolved_and_edge_ids_keep_placeholders_on_reopen() {
        let store = GraphStore::new();
        store
            .add_node_with_label("a", "Alice", "person")
            .expect("node");
        let mut frame =
            reddb_file::decode_graph_store_frame(&store.serialize(), PAGE_SIZE).expect("v2 frame");
        let registry = LabelRegistry::with_legacy_seed();
        for edge in [false, true] {
            if edge {
                let id = registry.intern(Namespace::Edge, "calls").expect("edge");
                assert_eq!(id.as_u32(), FIRST_USER_LABEL_ID);
            }
            frame.registry_bytes = Some(registry.encode().expect("registry"));
            let bytes = reddb_file::encode_graph_store_frame(&frame).expect("frame");
            let restored = GraphStore::deserialize(&bytes).expect("reopen");
            let expected = format!("label_{FIRST_USER_LABEL_ID}");
            let node = restored.get_node("a").expect("point read");
            assert_eq!(node.node_type, expected);
            assert_eq!(
                restored.iter_nodes().next().expect("scan").node_type,
                expected
            );
            assert_eq!(
                StoredNode::decode(&node.encode(), 0, 0)
                    .expect("raw record")
                    .node_type,
                expected
            );
        }
    }

    #[test]
    fn b177_reserved_node_categories_keep_legacy_names() {
        let store = GraphStore::new();
        let names = [
            "host",
            "service",
            "credential",
            "vulnerability",
            "endpoint",
            "technology",
            "user",
            "domain",
            "certificate",
        ];
        for name in names {
            store
                .add_node_with_label(name, "display", name)
                .expect("reserved node");
        }
        let restored = GraphStore::deserialize(&store.serialize()).expect("reopen");
        for (disc, name) in (0u8..).zip(names) {
            let node = restored.get_node(name).expect("reserved category");
            assert_eq!(node.label_id, LabelRegistry::legacy_node_label_id(disc));
            assert_eq!(node.node_type, name);
            assert_eq!(
                StoredNode::decode(&node.encode(), 0, 0)
                    .expect("raw record")
                    .node_type,
                name
            );
        }
    }

    #[test]
    fn v2_round_trip_preserves_user_labels() {
        let store = GraphStore::new();
        let user_id = store.intern_node_label("order").unwrap();
        assert!(user_id.as_u32() >= label_registry::FIRST_USER_LABEL_ID);

        store.add_node_with_label("h1", "web-1", "host").unwrap();
        store.add_node_with_label("h2", "web-2", "service").unwrap();
        store
            .add_edge_with_label("h1", "h2", "connects_to", 1.0)
            .unwrap();

        let bytes = store.serialize();
        let frame = reddb_file::decode_graph_store_frame(&bytes, PAGE_SIZE).unwrap();
        assert_eq!(frame.version, reddb_file::GRAPH_STORE_VERSION_V2);

        let restored = GraphStore::deserialize(&bytes).unwrap();
        assert_eq!(
            restored
                .registry
                .lookup(label_registry::Namespace::Node, "order"),
            Some(user_id)
        );
        let h1 = restored.get_node("h1").unwrap();
        assert_eq!(h1.node_type, "host");
        assert_eq!(
            h1.label_id,
            restored
                .registry
                .lookup(label_registry::Namespace::Node, "host")
                .unwrap()
        );
        let outgoing = restored.outgoing_edges("h1");
        assert_eq!(outgoing.len(), 1);
        assert_eq!(outgoing[0].0, "connects_to");
    }

    #[test]
    fn v1_blob_deserializes_via_legacy_path() {
        let mut node_page = Page::new(PageType::GraphNode, 0);
        let mut v1_node = Vec::new();
        v1_node.extend_from_slice(&2u16.to_le_bytes());
        v1_node.extend_from_slice(&1u16.to_le_bytes());
        v1_node.push(0);
        v1_node.push(0);
        v1_node.extend_from_slice(&0u16.to_le_bytes());
        v1_node.extend_from_slice(&0u16.to_le_bytes());
        v1_node.extend_from_slice(b"n1");
        v1_node.extend_from_slice(b"L");
        node_page.insert_cell(b"n1", &v1_node).unwrap();

        let mut edge_page = Page::new(PageType::GraphEdge, 0);
        let mut v1_edge = Vec::new();
        v1_edge.extend_from_slice(&2u16.to_le_bytes());
        v1_edge.extend_from_slice(&2u16.to_le_bytes());
        v1_edge.push(0);
        v1_edge.extend_from_slice(&1.0f32.to_le_bytes());
        v1_edge.extend_from_slice(b"n1");
        v1_edge.extend_from_slice(b"n1");
        edge_page.insert_cell(b"n1|0|n1", &v1_edge).unwrap();

        let bytes = reddb_file::encode_graph_store_frame(&reddb_file::GraphStoreFrame {
            version: reddb_file::GRAPH_STORE_VERSION_V1,
            node_count: 1,
            edge_count: 1,
            registry_bytes: None,
            node_pages: vec![node_page.as_bytes().to_vec()],
            edge_pages: vec![edge_page.as_bytes().to_vec()],
        })
        .unwrap();

        let store = GraphStore::deserialize(&bytes).expect("v1 blob deserializes");
        let node = store.get_node("n1").unwrap();
        assert_eq!(node.node_type, "host");
        assert_eq!(node.label_id, LabelId::new(1));
        let out = store.outgoing_edges("n1");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, "has_service");
    }

    #[test]
    fn deserialize_rejects_unknown_version() {
        let mut bytes = [0u8; reddb_file::GRAPH_STORE_HEADER_LEN];
        bytes[0..4].copy_from_slice(&reddb_file::GRAPH_STORE_MAGIC);
        bytes[4..8].copy_from_slice(&999u32.to_le_bytes());
        match GraphStore::deserialize(&bytes) {
            Err(GraphStoreError::InvalidData(msg)) => assert!(msg.contains("unsupported")),
            Err(other) => panic!("unexpected error: {:?}", other),
            Ok(_) => panic!("expected error for unknown version"),
        }
    }
}
