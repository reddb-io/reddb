#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::RwLock;
use reddb_grpc_proto::supervisor::ClusterTopologyReply;
use reddb_grpc_proto::topology::{
    TopologyDeltaEvent, TopologyListPartitionMap, TopologyPeerEntry, TopologyRangeEntry,
    TopologyRangeKey,
};
use tokio::sync::broadcast;

pub const MAX_DELTA_HISTORY: usize = 256;
pub const CHANNEL_CAPACITY: usize = 64;
pub const MAX_LIST_PARTITION_COLLECTIONS: usize = 4_096;
pub const MAX_LIST_VALUES_PER_COLLECTION: usize = 65_536;

const _: () = assert!(MAX_DELTA_HISTORY > 0);
const _: () = assert!(CHANNEL_CAPACITY > 0);
const _: () = assert!(MAX_LIST_PARTITION_COLLECTIONS > 0);
const _: () = assert!(MAX_LIST_VALUES_PER_COLLECTION > 0);

#[derive(Debug, Clone, PartialEq, Eq)]
struct ListPartitionEntry {
    column: String,
    value_to_partition: HashMap<String, String>,
    default_partition: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListPartitionRoutingTable {
    entries: HashMap<String, ListPartitionEntry>,
}

impl ListPartitionRoutingTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn remove_collection(&mut self, collection: &str) -> bool {
        self.entries.remove(collection).is_some()
    }

    pub fn column_for_collection(&self, collection: &str) -> Option<&str> {
        self.entries
            .get(collection)
            .map(|entry| entry.column.as_str())
            .filter(|col| !col.is_empty())
    }

    pub fn resolve_partition_for_value<'a>(
        &'a self,
        collection: &str,
        raw_value: &str,
    ) -> Option<&'a str> {
        let entry = self.entries.get(collection)?;
        entry
            .value_to_partition
            .get(raw_value)
            .map(String::as_str)
            .or(entry.default_partition.as_deref())
    }

    pub fn upsert_collection(
        &mut self,
        collection: impl Into<String>,
        column: impl Into<String>,
        value_to_partition: HashMap<String, String>,
        default_partition: Option<String>,
    ) -> Result<(), String> {
        let collection = collection.into();
        let trimmed_coll = collection.trim();
        if trimmed_coll.is_empty() {
            return Err("list partition collection must not be empty".to_string());
        }
        if !self.entries.contains_key(trimmed_coll)
            && self.entries.len() >= MAX_LIST_PARTITION_COLLECTIONS
        {
            return Err(format!(
                "list partition table exceeds max collections ({MAX_LIST_PARTITION_COLLECTIONS})"
            ));
        }
        if value_to_partition.len() > MAX_LIST_VALUES_PER_COLLECTION {
            return Err(format!(
                "list partition map for '{trimmed_coll}' exceeds max values ({MAX_LIST_VALUES_PER_COLLECTION})"
            ));
        }
        let default_partition = default_partition
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let entry = ListPartitionEntry {
            column: column.into().trim().to_string(),
            value_to_partition,
            default_partition,
        };
        self.entries.insert(trimmed_coll.to_string(), entry);
        Ok(())
    }

    pub fn upsert_from_proto(&mut self, map: &TopologyListPartitionMap) -> Result<(), String> {
        let default_partition = (!map.default_partition.trim().is_empty())
            .then(|| map.default_partition.trim().to_string());
        self.upsert_collection(
            map.collection.clone(),
            map.column.clone(),
            map.value_to_partition.clone(),
            default_partition,
        )
    }

    pub fn replace_all(&mut self, maps: &[TopologyListPartitionMap]) -> Result<(), String> {
        let mut next = Self::new();
        for map in maps {
            if map.value_to_partition.is_empty() && map.default_partition.trim().is_empty() {
                continue;
            }
            next.upsert_from_proto(map)?;
        }
        self.entries = next.entries;
        Ok(())
    }

    pub fn to_proto_maps(&self, filter_collection: Option<&str>) -> Vec<TopologyListPartitionMap> {
        let filter = normalize_filter(filter_collection);
        let mut collections: Vec<&String> = self
            .entries
            .keys()
            .filter(|coll| filter.is_none_or(|wanted| coll.as_str() == wanted))
            .collect();
        collections.sort();
        collections
            .into_iter()
            .filter_map(|coll| {
                let entry = self.entries.get(coll)?;
                Some(TopologyListPartitionMap {
                    collection: coll.clone(),
                    column: entry.column.clone(),
                    value_to_partition: entry.value_to_partition.clone(),
                    default_partition: entry.default_partition.clone().unwrap_or_default(),
                })
            })
            .collect()
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TopologySnapshotState {
    pub catalog_version: u64,
    pub cluster_id: String,
    pub inventory_id: String,
    pub supervisor_term: u64,
    pub supervisor_leader_id: String,
    pub peers: BTreeMap<String, TopologyPeerEntry>,
    pub ranges: BTreeMap<(String, u64), TopologyRangeEntry>,
    pub list_partitions: BTreeMap<String, TopologyListPartitionMap>,
}

impl TopologySnapshotState {
    pub fn from_cluster_topology_reply(
        reply: &ClusterTopologyReply,
        inventory_id: impl Into<String>,
        list_partitions: Vec<TopologyListPartitionMap>,
    ) -> Self {
        let peers = reply
            .peers
            .iter()
            .map(|peer| {
                (
                    peer.node_id.clone(),
                    TopologyPeerEntry {
                        node_id: peer.node_id.clone(),
                        grpc_addr: peer.grpc_addr.clone(),
                        http_addr: peer.http_addr.clone(),
                        redwire_addr: peer.redwire_addr.clone(),
                        is_witness: peer.is_witness,
                        region: peer.region_id.clone(),
                        draining: false,
                    },
                )
            })
            .collect();
        let ranges = reply
            .ranges
            .iter()
            .map(|range| {
                (
                    (range.collection.clone(), range.range_id),
                    TopologyRangeEntry {
                        collection: range.collection.clone(),
                        range_id: range.range_id,
                        shard_key_mode: range.shard_key_mode.clone(),
                        shard_column: range.shard_column.clone(),
                        slot_start: range.slot_start,
                        slot_end: range.slot_end,
                        has_lower_bound: range.has_lower_bound,
                        lower_bound: range.lower_bound.clone(),
                        has_upper_bound: range.has_upper_bound,
                        upper_bound: range.upper_bound.clone(),
                        logical_partition_id: range.logical_partition_id.clone(),
                        owner_id: range.owner_id.clone(),
                        owner_grpc_addr: range.owner_grpc_addr.clone(),
                        hot_mirror_replicas: range.hot_mirror_replicas.clone(),
                        ownership_epoch: range.ownership_epoch,
                        catalog_version: range.catalog_version,
                    },
                )
            })
            .collect();
        let list_partitions = list_partitions
            .into_iter()
            .map(|map| (map.collection.clone(), map))
            .collect();
        Self {
            catalog_version: reply.catalog_version,
            cluster_id: reply.cluster_id.clone(),
            inventory_id: inventory_id.into(),
            supervisor_term: reply.supervisor_term,
            supervisor_leader_id: reply.supervisor_leader_id.clone(),
            peers,
            ranges,
            list_partitions,
        }
    }

    fn to_full_snapshot_event(&self) -> TopologyDeltaEvent {
        TopologyDeltaEvent {
            catalog_version: self.catalog_version,
            cluster_id: self.cluster_id.clone(),
            inventory_id: self.inventory_id.clone(),
            supervisor_term: self.supervisor_term,
            supervisor_leader_id: self.supervisor_leader_id.clone(),
            is_full_snapshot: true,
            upserted_peers: self.peers.values().cloned().collect(),
            removed_peer_ids: Vec::new(),
            upserted_ranges: self.ranges.values().cloned().collect(),
            removed_ranges: Vec::new(),
            list_partitions: self.list_partitions.values().cloned().collect(),
        }
    }
}

#[derive(Debug, Clone)]
struct HistoryEntry {
    prev_catalog_version: u64,
    event: Arc<TopologyDeltaEvent>,
}

#[derive(Debug, Default)]
struct BroadcasterState {
    current: TopologySnapshotState,
    has_published: bool,
    history: VecDeque<HistoryEntry>,
}

pub struct TopologyBroadcaster {
    state: RwLock<BroadcasterState>,
    tx: broadcast::Sender<Arc<TopologyDeltaEvent>>,
    max_history: usize,
}

impl Default for TopologyBroadcaster {
    fn default() -> Self {
        Self::new()
    }
}

impl TopologyBroadcaster {
    pub fn new() -> Self {
        Self::with_history_limit(MAX_DELTA_HISTORY)
    }

    pub fn with_history_limit(max_history: usize) -> Self {
        let bounded = max_history.clamp(1, MAX_DELTA_HISTORY);
        let (tx, _rx) = broadcast::channel(CHANNEL_CAPACITY);
        Self {
            state: RwLock::new(BroadcasterState::default()),
            tx,
            max_history: bounded,
        }
    }

    pub fn publish_snapshot(&self, mut state: TopologySnapshotState) -> u64 {
        let mut inner = self.state.write();
        let prev_version = if inner.has_published {
            inner.current.catalog_version
        } else {
            0
        };
        if !inner.has_published {
            if state.catalog_version == 0 {
                state.catalog_version = 1;
            }
        } else if state.catalog_version <= inner.current.catalog_version {
            state.catalog_version = inner.current.catalog_version.saturating_add(1);
        }
        assert!(
            state.catalog_version > prev_version,
            "invariant: published topology catalog_version must strictly advance"
        );
        let event = if inner.has_published {
            compute_delta(&inner.current, &state)
        } else {
            state.to_full_snapshot_event()
        };
        let delta = Arc::new(event);
        let version = delta.catalog_version;
        while inner.history.len() >= self.max_history {
            inner.history.pop_front();
        }
        inner.history.push_back(HistoryEntry {
            prev_catalog_version: prev_version,
            event: Arc::clone(&delta),
        });
        inner.current = state;
        inner.has_published = true;
        // Broadcast while holding the write lock so subscribe() sees a linearizable cut
        // between catch-up history and live broadcast events with zero gap or overlap.
        let _ = self.tx.send(delta);
        version
    }

    pub fn subscribe(
        &self,
        since_catalog_version: u64,
        filter_collection: Option<&str>,
    ) -> (
        Vec<Arc<TopologyDeltaEvent>>,
        broadcast::Receiver<Arc<TopologyDeltaEvent>>,
    ) {
        let filter = normalize_filter(filter_collection);
        let inner = self.state.read();
        let rx = self.tx.subscribe();
        if !inner.has_published {
            return (Vec::new(), rx);
        }
        if since_catalog_version > 0 && since_catalog_version >= inner.current.catalog_version {
            return (Vec::new(), rx);
        }
        if since_catalog_version > 0 {
            if let Some(start_idx) = inner
                .history
                .iter()
                .position(|entry| entry.prev_catalog_version == since_catalog_version)
            {
                let deltas = inner
                    .history
                    .iter()
                    .skip(start_idx)
                    .map(|entry| filter_delta_for_collection(&entry.event, filter))
                    .collect();
                return (deltas, rx);
            }
        }
        let snapshot = Arc::new(inner.current.to_full_snapshot_event());
        (vec![filter_delta_for_collection(&snapshot, filter)], rx)
    }

    pub fn full_snapshot_event(
        &self,
        filter_collection: Option<&str>,
    ) -> Option<Arc<TopologyDeltaEvent>> {
        let filter = normalize_filter(filter_collection);
        let inner = self.state.read();
        if !inner.has_published {
            return None;
        }
        let snapshot = Arc::new(inner.current.to_full_snapshot_event());
        Some(filter_delta_for_collection(&snapshot, filter))
    }

    pub fn current_catalog_version(&self) -> u64 {
        let inner = self.state.read();
        if inner.has_published {
            inner.current.catalog_version
        } else {
            0
        }
    }

    pub fn current_snapshot(&self) -> Option<TopologySnapshotState> {
        let inner = self.state.read();
        inner.has_published.then(|| inner.current.clone())
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    pub fn history_len(&self) -> usize {
        self.state.read().history.len()
    }
}

pub fn filter_delta_for_collection(
    event: &Arc<TopologyDeltaEvent>,
    filter_collection: Option<&str>,
) -> Arc<TopologyDeltaEvent> {
    let Some(collection) = normalize_filter(filter_collection) else {
        return Arc::clone(event);
    };
    Arc::new(TopologyDeltaEvent {
        catalog_version: event.catalog_version,
        cluster_id: event.cluster_id.clone(),
        inventory_id: event.inventory_id.clone(),
        supervisor_term: event.supervisor_term,
        supervisor_leader_id: event.supervisor_leader_id.clone(),
        is_full_snapshot: event.is_full_snapshot,
        upserted_peers: event.upserted_peers.clone(),
        removed_peer_ids: event.removed_peer_ids.clone(),
        upserted_ranges: event
            .upserted_ranges
            .iter()
            .filter(|range| range.collection == collection)
            .cloned()
            .collect(),
        removed_ranges: event
            .removed_ranges
            .iter()
            .filter(|key| key.collection == collection)
            .cloned()
            .collect(),
        list_partitions: event
            .list_partitions
            .iter()
            .filter(|map| map.collection == collection)
            .cloned()
            .collect(),
    })
}

fn normalize_filter(filter_collection: Option<&str>) -> Option<&str> {
    filter_collection
        .map(str::trim)
        .filter(|collection| !collection.is_empty())
}

fn compute_delta(
    previous: &TopologySnapshotState,
    next: &TopologySnapshotState,
) -> TopologyDeltaEvent {
    let upserted_peers = next
        .peers
        .iter()
        .filter(|(id, peer)| previous.peers.get(*id) != Some(*peer))
        .map(|(_, peer)| peer.clone())
        .collect();
    let removed_peer_ids = previous
        .peers
        .keys()
        .filter(|id| !next.peers.contains_key(*id))
        .cloned()
        .collect();
    let upserted_ranges = next
        .ranges
        .iter()
        .filter(|(key, range)| previous.ranges.get(*key) != Some(*range))
        .map(|(_, range)| range.clone())
        .collect();
    let removed_ranges = previous
        .ranges
        .keys()
        .filter(|key| !next.ranges.contains_key(*key))
        .map(|(collection, range_id)| TopologyRangeKey {
            collection: collection.clone(),
            range_id: *range_id,
        })
        .collect();
    let mut list_partitions: Vec<TopologyListPartitionMap> = next
        .list_partitions
        .iter()
        .filter(|(coll, map)| previous.list_partitions.get(*coll) != Some(*map))
        .map(|(_, map)| map.clone())
        .collect();
    for coll in previous.list_partitions.keys() {
        if !next.list_partitions.contains_key(coll) {
            list_partitions.push(TopologyListPartitionMap {
                collection: coll.clone(),
                column: String::new(),
                value_to_partition: HashMap::new(),
                default_partition: String::new(),
            });
        }
    }
    TopologyDeltaEvent {
        catalog_version: next.catalog_version,
        cluster_id: next.cluster_id.clone(),
        inventory_id: next.inventory_id.clone(),
        supervisor_term: next.supervisor_term,
        supervisor_leader_id: next.supervisor_leader_id.clone(),
        is_full_snapshot: false,
        upserted_peers,
        removed_peer_ids,
        upserted_ranges,
        removed_ranges,
        list_partitions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(node_id: &str, grpc_addr: &str, region: &str) -> TopologyPeerEntry {
        TopologyPeerEntry {
            node_id: node_id.to_string(),
            grpc_addr: grpc_addr.to_string(),
            http_addr: String::new(),
            redwire_addr: String::new(),
            is_witness: false,
            region: region.to_string(),
            draining: false,
        }
    }

    fn range(collection: &str, range_id: u64, owner_id: &str, epoch: u64) -> TopologyRangeEntry {
        TopologyRangeEntry {
            collection: collection.to_string(),
            range_id,
            shard_key_mode: "hash".to_string(),
            shard_column: "id".to_string(),
            slot_start: 0,
            slot_end: 16_384,
            has_lower_bound: false,
            lower_bound: Vec::new(),
            has_upper_bound: false,
            upper_bound: Vec::new(),
            logical_partition_id: String::new(),
            owner_id: owner_id.to_string(),
            owner_grpc_addr: format!("http://{owner_id}:55055"),
            hot_mirror_replicas: Vec::new(),
            ownership_epoch: epoch,
            catalog_version: epoch,
        }
    }

    fn sample_list_map(collection: &str, default_partition: &str) -> TopologyListPartitionMap {
        let mut value_to_partition = HashMap::new();
        value_to_partition.insert("eu-west".to_string(), "eu".to_string());
        value_to_partition.insert("eu-central".to_string(), "eu".to_string());
        value_to_partition.insert("us-east".to_string(), "us".to_string());
        TopologyListPartitionMap {
            collection: collection.to_string(),
            column: "region".to_string(),
            value_to_partition,
            default_partition: default_partition.to_string(),
        }
    }

    #[test]
    fn publish_snapshot_computes_exact_peer_range_and_list_partition_deltas() {
        let broadcaster = TopologyBroadcaster::new();
        let mut v1 = TopologySnapshotState {
            catalog_version: 1,
            cluster_id: "cluster-a".to_string(),
            inventory_id: "inv-1".to_string(),
            supervisor_term: 2,
            supervisor_leader_id: "node-1".to_string(),
            ..Default::default()
        };
        v1.peers.insert(
            "node-1".to_string(),
            peer("node-1", "http://127.0.0.1:1", "eu"),
        );
        v1.peers.insert(
            "node-2".to_string(),
            peer("node-2", "http://127.0.0.1:2", "us"),
        );
        v1.ranges
            .insert(("orders".to_string(), 1), range("orders", 1, "node-1", 1));
        v1.ranges
            .insert(("orders".to_string(), 2), range("orders", 2, "node-2", 1));
        v1.list_partitions
            .insert("geo_users".to_string(), sample_list_map("geo_users", ""));
        assert_eq!(broadcaster.publish_snapshot(v1.clone()), 1);

        let mut v2 = v1;
        v2.catalog_version = 2;
        v2.peers.remove("node-2");
        v2.peers.insert(
            "node-3".to_string(),
            peer("node-3", "http://127.0.0.1:3", "ap"),
        );
        v2.ranges.remove(&("orders".to_string(), 2));
        v2.ranges
            .insert(("orders".to_string(), 1), range("orders", 1, "node-3", 2));
        v2.list_partitions.insert(
            "geo_users".to_string(),
            sample_list_map("geo_users", "default-region"),
        );
        assert_eq!(broadcaster.publish_snapshot(v2), 2);

        let (deltas, _rx) = broadcaster.subscribe(1, None);
        assert_eq!(deltas.len(), 1);
        let d = &deltas[0];
        assert!(!d.is_full_snapshot);
        assert_eq!(d.catalog_version, 2);
        assert_eq!(d.removed_peer_ids, vec!["node-2".to_string()]);
        assert_eq!(d.upserted_peers.len(), 1);
        assert_eq!(d.upserted_peers[0].node_id, "node-3");
        assert_eq!(d.removed_ranges.len(), 1);
        assert_eq!(d.removed_ranges[0].range_id, 2);
        assert_eq!(d.upserted_ranges.len(), 1);
        assert_eq!(d.upserted_ranges[0].owner_id, "node-3");
        assert_eq!(d.list_partitions.len(), 1);
        assert_eq!(d.list_partitions[0].default_partition, "default-region");
    }

    #[test]
    fn subscribe_returns_full_snapshot_on_zero_or_evicted_and_exact_deltas_in_window() {
        let broadcaster = TopologyBroadcaster::with_history_limit(4);
        let mut state = TopologySnapshotState {
            cluster_id: "cluster-ring".to_string(),
            ..Default::default()
        };
        for version in 1..=7u64 {
            state.catalog_version = version;
            state.ranges.insert(
                ("orders".to_string(), 1),
                range("orders", 1, "node-1", version),
            );
            state.ranges.insert(
                ("events".to_string(), 2),
                range("events", 2, "node-2", version),
            );
            assert_eq!(broadcaster.publish_snapshot(state.clone()), version);
        }
        assert_eq!(broadcaster.history_len(), 4);

        let (from_zero, _rx0) = broadcaster.subscribe(0, None);
        assert_eq!(from_zero.len(), 1);
        assert!(from_zero[0].is_full_snapshot);
        assert_eq!(from_zero[0].catalog_version, 7);
        assert_eq!(from_zero[0].upserted_ranges.len(), 2);

        let (evicted, _rx_old) = broadcaster.subscribe(2, None);
        assert_eq!(evicted.len(), 1);
        assert!(evicted[0].is_full_snapshot);
        assert_eq!(evicted[0].catalog_version, 7);

        let (in_window, _rx_win) = broadcaster.subscribe(4, Some("orders"));
        let versions: Vec<u64> = in_window.iter().map(|e| e.catalog_version).collect();
        assert_eq!(versions, vec![5, 6, 7]);
        assert!(in_window.iter().all(|e| !e.is_full_snapshot));
        assert!(in_window
            .iter()
            .all(|e| e.upserted_ranges.len() == 1 && e.upserted_ranges[0].collection == "orders"));

        let (up_to_date, _rx_latest) = broadcaster.subscribe(7, None);
        assert!(up_to_date.is_empty());
    }

    #[test]
    fn list_partition_routing_table_resolves_values_defaults_and_bounds() {
        let mut table = ListPartitionRoutingTable::new();
        assert!(table.is_empty());
        table
            .upsert_from_proto(&sample_list_map("geo_users", "fallback"))
            .expect("valid list partition map");
        assert_eq!(table.len(), 1);
        assert_eq!(table.column_for_collection("geo_users"), Some("region"));
        assert_eq!(
            table.resolve_partition_for_value("geo_users", "eu-west"),
            Some("eu")
        );
        assert_eq!(
            table.resolve_partition_for_value("geo_users", "us-east"),
            Some("us")
        );
        assert_eq!(
            table.resolve_partition_for_value("geo_users", "ap-south"),
            Some("fallback")
        );
        assert_eq!(
            table.resolve_partition_for_value("unknown", "eu-west"),
            None
        );

        table
            .upsert_from_proto(&sample_list_map("geo_strict", ""))
            .expect("valid strict list map");
        assert_eq!(
            table.resolve_partition_for_value("geo_strict", "ap-south"),
            None
        );

        let invalid = TopologyListPartitionMap {
            collection: "   ".to_string(),
            column: "region".to_string(),
            value_to_partition: HashMap::new(),
            default_partition: String::new(),
        };
        assert!(table.upsert_from_proto(&invalid).is_err());
        assert!(table.remove_collection("geo_strict"));
        assert_eq!(table.to_proto_maps(Some("geo_users")).len(), 1);
    }
}
