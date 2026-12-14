//! Driver routing cache updates from cluster topology snapshots and MOVED redirects.

use std::collections::BTreeMap;

use reddb_wire::MovedRedirect;

/// Fixed production hash-slot count matching the server cluster slot map.
pub const PRODUCTION_HASH_SLOT_COUNT: u16 = 16_384;

/// Hash a logical shard key into the cluster's `0..16_384` hash-slot ring
/// using the exact same `blake3` prefix computation as `reddb-server`.
pub fn hash_shard_key_to_slot(shard_key: &[u8]) -> u16 {
    let digest = blake3::hash(shard_key);
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&digest.as_bytes()[..8]);
    (u64::from_be_bytes(prefix) % u64::from(PRODUCTION_HASH_SLOT_COUNT)) as u16
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedOwner {
    pub owner_addr: String,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
}

/// One hash-slot range route learned from `GET /cluster/topology`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterRangeRoute {
    pub collection: String,
    pub range_id: u64,
    pub slot_start: u16,
    pub slot_end: u16,
    pub owner_id: String,
    pub owner_addr: String,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
    pub shard_column: String,
}

impl ClusterRangeRoute {
    pub fn contains_slot(&self, slot: u16) -> bool {
        slot >= self.slot_start && slot < self.slot_end
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RangeKey {
    collection: String,
    range_id: u64,
    slot: Option<u64>,
}

#[derive(Debug, Default, Clone)]
pub struct RoutingCache {
    ranges: BTreeMap<RangeKey, CachedOwner>,
    slot_ranges: BTreeMap<String, Vec<ClusterRangeRoute>>,
}

impl RoutingCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_moved(&mut self, moved: &MovedRedirect) -> bool {
        let key = RangeKey {
            collection: moved.collection.clone(),
            range_id: moved.range_id,
            slot: moved.slot,
        };
        let incoming = CachedOwner {
            owner_addr: moved.owner_addr.clone(),
            ownership_epoch: moved.ownership_epoch,
            catalog_version: moved.catalog_version,
        };

        let updated = match self.ranges.get(&key) {
            Some(existing)
                if existing.catalog_version > incoming.catalog_version
                    || existing.ownership_epoch > incoming.ownership_epoch =>
            {
                false
            }
            _ => {
                self.ranges.insert(key, incoming);
                true
            }
        };

        if updated {
            if let Some(routes) = self.slot_ranges.get_mut(&moved.collection) {
                for route in routes.iter_mut() {
                    if route.range_id == moved.range_id
                        && route.ownership_epoch <= moved.ownership_epoch
                        && route.catalog_version <= moved.catalog_version
                    {
                        route.owner_addr = moved.owner_addr.clone();
                        route.ownership_epoch = moved.ownership_epoch;
                        route.catalog_version = moved.catalog_version;
                    }
                }
            }
        }
        updated
    }

    /// Replace or advance cached hash-slot ranges for collections learned from
    /// an authoritative `GET /cluster/topology` snapshot.
    pub fn apply_topology_ranges(&mut self, incoming: Vec<ClusterRangeRoute>) {
        let mut by_coll: BTreeMap<String, Vec<ClusterRangeRoute>> = BTreeMap::new();
        for route in incoming {
            by_coll
                .entry(route.collection.clone())
                .or_default()
                .push(route);
        }
        for (coll, mut routes) in by_coll {
            routes.sort_by_key(|r| (r.slot_start, r.range_id));
            for route in &routes {
                let key = RangeKey {
                    collection: route.collection.clone(),
                    range_id: route.range_id,
                    slot: None,
                };
                self.ranges.insert(
                    key,
                    CachedOwner {
                        owner_addr: route.owner_addr.clone(),
                        ownership_epoch: route.ownership_epoch,
                        catalog_version: route.catalog_version,
                    },
                );
            }
            self.slot_ranges.insert(coll, routes);
        }
    }

    /// Resolve a logical `(collection, shard_key)` directly to its cached range
    /// owner in O(ranges_per_collection) without any network hop.
    pub fn route_key(&self, collection: &str, shard_key: &[u8]) -> Option<&ClusterRangeRoute> {
        let slot = hash_shard_key_to_slot(shard_key);
        self.slot_ranges
            .get(collection)?
            .iter()
            .find(|route| route.contains_slot(slot))
    }

    pub fn ranges_for_collection(&self, collection: &str) -> &[ClusterRangeRoute] {
        self.slot_ranges
            .get(collection)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn owner_for(
        &self,
        collection: &str,
        range_id: u64,
        slot: Option<u64>,
    ) -> Option<&CachedOwner> {
        self.ranges.get(&RangeKey {
            collection: collection.to_string(),
            range_id,
            slot,
        })
    }

    pub fn retry_owner_after_moved(&mut self, moved: &MovedRedirect) -> &str {
        self.apply_moved(moved);
        &self
            .owner_for(&moved.collection, moved.range_id, moved.slot)
            .expect("MOVED update must populate retry owner")
            .owner_addr
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn moved(owner_addr: &str, epoch: u64, version: u64) -> MovedRedirect {
        MovedRedirect {
            slot: Some(12),
            collection: "orders".to_string(),
            range_id: 3,
            owner_addr: owner_addr.to_string(),
            ownership_epoch: epoch,
            catalog_version: version,
            reason: "transaction".to_string(),
        }
    }

    #[test]
    fn moved_redirect_updates_cache_and_retry_targets_current_owner() {
        let mut cache = RoutingCache::new();
        cache.apply_moved(&moved("node-a:5050", 1, 1));

        let retry_owner = cache.retry_owner_after_moved(&moved("node-b:5050", 2, 2));

        assert_eq!(retry_owner, "node-b:5050");
        assert_eq!(
            cache.owner_for("orders", 3, Some(12)),
            Some(&CachedOwner {
                owner_addr: "node-b:5050".to_string(),
                ownership_epoch: 2,
                catalog_version: 2,
            })
        );
    }

    #[test]
    fn stale_moved_payload_does_not_replace_newer_route() {
        let mut cache = RoutingCache::new();
        assert!(cache.apply_moved(&moved("node-b:5050", 3, 3)));

        assert!(!cache.apply_moved(&moved("node-a:5050", 2, 2)));

        assert_eq!(
            cache.owner_for("orders", 3, Some(12)).unwrap().owner_addr,
            "node-b:5050"
        );
    }

    #[test]
    fn topology_ranges_route_shard_keys_directly_to_owning_node() {
        let mut cache = RoutingCache::new();
        cache.apply_topology_ranges(vec![
            ClusterRangeRoute {
                collection: "orders".into(),
                range_id: 1,
                slot_start: 0,
                slot_end: 8192,
                owner_id: "node-1".into(),
                owner_addr: "http://127.0.0.1:8001".into(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
            },
            ClusterRangeRoute {
                collection: "orders".into(),
                range_id: 2,
                slot_start: 8192,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                owner_id: "node-2".into(),
                owner_addr: "http://127.0.0.1:8002".into(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
            },
        ]);

        let slot = hash_shard_key_to_slot(b"order-42");
        let route = cache.route_key("orders", b"order-42").expect("routed");
        assert!(route.contains_slot(slot));
        assert_eq!(
            route.owner_addr,
            if slot < 8192 {
                "http://127.0.0.1:8001"
            } else {
                "http://127.0.0.1:8002"
            }
        );

        // MOVED updates the range owner in-place.
        let mut moved_ev = moved("http://127.0.0.1:8003", 2, 2);
        moved_ev.range_id = route.range_id;
        cache.apply_moved(&moved_ev);
        assert_eq!(
            cache.route_key("orders", b"order-42").unwrap().owner_addr,
            "http://127.0.0.1:8003"
        );
    }
}
