//! Driver routing cache updates from cluster topology snapshots and MOVED redirects.

use std::collections::BTreeMap;

use reddb_wire::MovedRedirect;

/// Fixed production hash-slot count matching the server cluster slot map.
pub const PRODUCTION_HASH_SLOT_COUNT: u16 = reddb_wire::routing::HASH_SLOT_COUNT;

/// Default shard-key routing mode for legacy topology payloads without `shard_key_mode`.
pub const DEFAULT_SHARD_KEY_MODE: &str = "hash";

/// Hash a logical shard key into the cluster's `0..16_384` hash-slot ring
/// using the canonical `reddb_wire::routing::hash_shard_key_to_slot`.
#[inline]
pub fn hash_shard_key_to_slot(shard_key: &[u8]) -> u16 {
    reddb_wire::routing::hash_shard_key_to_slot(shard_key)
}

fn decode_hex_nibble(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(format!("invalid hex byte 0x{byte:02x}")),
    }
}

/// Decode a case-insensitive even-length hex string into raw bytes.
///
/// An empty string `""` decodes to `Ok(Vec::new())` (matching the concrete empty
/// key `b""`, distinct from an open bound represented by JSON `null` or absence).
/// Odd-length or non-hex inputs fail closed with `Err`.
pub fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>, String> {
    let raw = hex.as_bytes();
    if raw.len() % 2 != 0 {
        return Err(format!(
            "hex string has odd length {} (expected even length)",
            raw.len()
        ));
    }
    let mut out = Vec::with_capacity(raw.len() / 2);
    for pair in raw.chunks_exact(2) {
        let hi = decode_hex_nibble(pair[0])?;
        let lo = decode_hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

/// Encode raw bytes as a lowercase hexadecimal string.
pub fn encode_hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

/// Decode an optional JSON hex-encoded bound field (`lower_bound_hex` / `upper_bound_hex`).
///
/// - Absent field or JSON `null` -> `Ok(None)` (open `RangeBound::Min` / `RangeBound::Max`).
/// - Empty string `""` -> `Ok(Some(Vec::new()))` (concrete empty byte key `b""`).
/// - Valid even-length hex string -> `Ok(Some(bytes))`.
/// - Odd-length, non-hex, or non-string JSON value -> `Err(...)` (fail closed).
pub fn parse_optional_bound_hex(
    raw: &serde_json::Value,
    field: &str,
) -> Result<Option<Vec<u8>>, String> {
    match raw.get(field) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(hex)) => decode_hex_bytes(hex)
            .map(Some)
            .map_err(|err| format!("invalid topology field `{field}`: {err}")),
        Some(_) => Err(format!(
            "invalid topology field `{field}`: expected hex string or null"
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedOwner {
    pub owner_addr: String,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
}

/// One range route learned from `GET /cluster/topology`, supporting both
/// `"hash"` (`0..16_384` slot intervals) and `"ordered"` (arbitrary half-open
/// `[lower_bound, upper_bound)` byte intervals).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterRangeRoute {
    pub collection: String,
    pub range_id: u64,
    pub shard_key_mode: String,
    pub slot_start: u16,
    pub slot_end: u16,
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Option<Vec<u8>>,
    pub logical_partition_id: Option<String>,
    pub owner_id: String,
    pub owner_addr: String,
    pub hot_mirror_replica_addrs: Vec<String>,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
    pub shard_column: String,
}

impl ClusterRangeRoute {
    /// Returns `true` when this route uses ordered byte-interval routing rather
    /// than canonical BLAKE3 hash-slot routing.
    pub fn is_ordered(&self) -> bool {
        self.shard_key_mode.eq_ignore_ascii_case("ordered")
    }

    pub fn contains_slot(&self, slot: u16) -> bool {
        slot >= self.slot_start && slot < self.slot_end
    }

    /// Returns `true` when `key` falls inside the half-open `[lower_bound, upper_bound)`
    /// byte interval (`None` lower = open `Min`, `None` upper = open `Max`).
    pub fn contains_ordered_key(&self, key: &[u8]) -> bool {
        self.lower_bound.as_deref().is_none_or(|lo| key >= lo)
            && self.upper_bound.as_deref().is_none_or(|hi| key < hi)
    }

    /// Returns `true` when `key` belongs to this range under its `shard_key_mode`.
    pub fn contains_key(&self, key: &[u8]) -> bool {
        if self.is_ordered() {
            self.contains_ordered_key(key)
        } else {
            self.contains_slot(hash_shard_key_to_slot(key))
        }
    }

    /// Parse one `GET /cluster/topology` range JSON object using caller-resolved
    /// transport addresses, preserving full backward compatibility with older
    /// servers that omit `shard_key_mode`, `lower_bound_hex`, `upper_bound_hex`,
    /// or `logical_partition_id`.
    pub fn from_topology_json(
        raw: &serde_json::Value,
        owner_addr: String,
        hot_mirror_replica_addrs: Vec<String>,
    ) -> Result<Self, String> {
        let shard_key_mode = match raw.get("shard_key_mode") {
            None | Some(serde_json::Value::Null) => DEFAULT_SHARD_KEY_MODE.to_string(),
            Some(serde_json::Value::String(mode)) if mode.trim().is_empty() => {
                DEFAULT_SHARD_KEY_MODE.to_string()
            }
            Some(serde_json::Value::String(mode)) => mode.trim().to_string(),
            Some(_) => {
                return Err("invalid topology field `shard_key_mode`: expected string".to_string())
            }
        };
        let lower_bound = parse_optional_bound_hex(raw, "lower_bound_hex")?;
        let upper_bound = parse_optional_bound_hex(raw, "upper_bound_hex")?;
        if let (Some(lo), Some(hi)) = (&lower_bound, &upper_bound) {
            if lo >= hi {
                return Err(
                    "invalid topology range: lower_bound must be strictly less than upper_bound"
                        .to_string(),
                );
            }
        }
        let logical_partition_id = match raw.get("logical_partition_id") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(pid)) if pid.trim().is_empty() => None,
            Some(serde_json::Value::String(pid)) => Some(pid.clone()),
            Some(_) => {
                return Err(
                    "invalid topology field `logical_partition_id`: expected string".to_string(),
                )
            }
        };
        let slot_start = raw
            .get("slot_start")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or(0);
        let slot_end = raw
            .get("slot_end")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or(PRODUCTION_HASH_SLOT_COUNT);
        Ok(Self {
            collection: raw
                .get("collection")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string(),
            range_id: raw
                .get("range_id")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0),
            shard_key_mode,
            slot_start,
            slot_end,
            lower_bound,
            upper_bound,
            logical_partition_id,
            owner_id: raw
                .get("owner_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string(),
            owner_addr,
            hot_mirror_replica_addrs,
            ownership_epoch: raw
                .get("ownership_epoch")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(1),
            catalog_version: raw
                .get("catalog_version")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(1),
            shard_column: raw
                .get("shard_column")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("id")
                .to_string(),
        })
    }

    /// Render this route back to the additive `GET /cluster/topology` JSON shape.
    pub fn to_topology_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        map.insert(
            "collection".into(),
            serde_json::Value::String(self.collection.clone()),
        );
        map.insert("range_id".into(), serde_json::Value::from(self.range_id));
        map.insert(
            "shard_key_mode".into(),
            serde_json::Value::String(self.shard_key_mode.clone()),
        );
        map.insert(
            "slot_start".into(),
            serde_json::Value::from(self.slot_start),
        );
        map.insert("slot_end".into(), serde_json::Value::from(self.slot_end));
        if let Some(lo) = &self.lower_bound {
            map.insert(
                "lower_bound_hex".into(),
                serde_json::Value::String(encode_hex_bytes(lo)),
            );
        }
        if let Some(hi) = &self.upper_bound {
            map.insert(
                "upper_bound_hex".into(),
                serde_json::Value::String(encode_hex_bytes(hi)),
            );
        }
        if let Some(pid) = &self.logical_partition_id {
            map.insert(
                "logical_partition_id".into(),
                serde_json::Value::String(pid.clone()),
            );
        }
        map.insert(
            "owner_id".into(),
            serde_json::Value::String(self.owner_id.clone()),
        );
        map.insert(
            "owner_addr".into(),
            serde_json::Value::String(self.owner_addr.clone()),
        );
        map.insert(
            "hot_mirror_replicas".into(),
            serde_json::Value::Array(
                self.hot_mirror_replica_addrs
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
        map.insert(
            "ownership_epoch".into(),
            serde_json::Value::from(self.ownership_epoch),
        );
        map.insert(
            "catalog_version".into(),
            serde_json::Value::from(self.catalog_version),
        );
        map.insert(
            "shard_column".into(),
            serde_json::Value::String(self.shard_column.clone()),
        );
        serde_json::Value::Object(map)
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

    /// Replace or advance cached ranges for collections learned from an
    /// authoritative `GET /cluster/topology` snapshot.
    pub fn apply_topology_ranges(&mut self, incoming: Vec<ClusterRangeRoute>) {
        let mut by_coll: BTreeMap<String, Vec<ClusterRangeRoute>> = BTreeMap::new();
        for route in incoming {
            by_coll
                .entry(route.collection.clone())
                .or_default()
                .push(route);
        }
        for (coll, mut routes) in by_coll {
            if routes.first().is_some_and(ClusterRangeRoute::is_ordered) {
                routes.sort_by(|a, b| {
                    a.lower_bound
                        .as_deref()
                        .cmp(&b.lower_bound.as_deref())
                        .then_with(|| a.range_id.cmp(&b.range_id))
                });
            } else {
                routes.sort_by_key(|r| (r.slot_start, r.range_id));
            }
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
    /// owner in O(log ranges_per_collection) without any network hop.
    ///
    /// Routes `"hash"` collections via canonical BLAKE3 hash slots and
    /// `"ordered"` collections via half-open `[lower_bound, upper_bound)` byte
    /// intervals.
    pub fn route_key(&self, collection: &str, shard_key: &[u8]) -> Option<&ClusterRangeRoute> {
        let routes = self.slot_ranges.get(collection)?;
        if routes.first()?.is_ordered() {
            let idx =
                routes.partition_point(|route| route.lower_bound.as_deref() <= Some(shard_key));
            let candidate = routes.get(idx.checked_sub(1)?)?;
            candidate
                .contains_ordered_key(shard_key)
                .then_some(candidate)
        } else {
            let slot = hash_shard_key_to_slot(shard_key);
            self.route_slot(collection, slot)
        }
    }

    /// Resolve a pre-computed hash `slot` in `0..PRODUCTION_HASH_SLOT_COUNT` to
    /// its cached range owner in O(log ranges_per_collection).
    ///
    /// Returns `None` for `"ordered"` collections, which route by raw key bytes.
    pub fn route_slot(&self, collection: &str, slot: u16) -> Option<&ClusterRangeRoute> {
        let routes = self.slot_ranges.get(collection)?;
        if routes.first()?.is_ordered() {
            return None;
        }
        let idx = routes.partition_point(|route| route.slot_start <= slot);
        let candidate = routes.get(idx.checked_sub(1)?)?;
        candidate.contains_slot(slot).then_some(candidate)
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
                shard_key_mode: DEFAULT_SHARD_KEY_MODE.into(),
                slot_start: 0,
                slot_end: 8192,
                lower_bound: None,
                upper_bound: None,
                logical_partition_id: None,
                owner_id: "node-1".into(),
                owner_addr: "http://127.0.0.1:8001".into(),
                hot_mirror_replica_addrs: Vec::new(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
            },
            ClusterRangeRoute {
                collection: "orders".into(),
                range_id: 2,
                shard_key_mode: DEFAULT_SHARD_KEY_MODE.into(),
                slot_start: 8192,
                slot_end: PRODUCTION_HASH_SLOT_COUNT,
                lower_bound: None,
                upper_bound: None,
                logical_partition_id: None,
                owner_id: "node-2".into(),
                owner_addr: "http://127.0.0.1:8002".into(),
                hot_mirror_replica_addrs: Vec::new(),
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

    #[test]
    fn binary_search_routing_handles_boundaries_gaps_and_512_ranges() {
        let mut cache = RoutingCache::new();
        assert!(cache.route_key("missing", b"k").is_none());
        assert!(cache.route_slot("missing", 0).is_none());

        // 512 contiguous ranges covering 0..16_384 (width 32), supplied in reverse order.
        let mut routes = Vec::with_capacity(512);
        for idx in (0..512u16).rev() {
            let slot_start = idx * 32;
            let slot_end = slot_start + 32;
            routes.push(ClusterRangeRoute {
                collection: "orders".into(),
                range_id: u64::from(idx) + 1,
                shard_key_mode: DEFAULT_SHARD_KEY_MODE.into(),
                slot_start,
                slot_end,
                lower_bound: None,
                upper_bound: None,
                logical_partition_id: None,
                owner_id: format!("node-{}", idx % 5),
                owner_addr: format!("http://127.0.0.1:{}", 8000 + (idx % 5)),
                hot_mirror_replica_addrs: Vec::new(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
            });
        }
        cache.apply_topology_ranges(routes);

        // Verify boundary slots 0, mid, and 16_383, plus all 16,384 slots match linear scan.
        assert_eq!(cache.route_slot("orders", 0).unwrap().range_id, 1);
        assert_eq!(cache.route_slot("orders", 8_191).unwrap().range_id, 256);
        assert_eq!(cache.route_slot("orders", 8_192).unwrap().range_id, 257);
        assert_eq!(
            cache
                .route_slot("orders", PRODUCTION_HASH_SLOT_COUNT - 1)
                .unwrap()
                .range_id,
            512
        );

        let all_routes = cache.ranges_for_collection("orders");
        for slot in 0..PRODUCTION_HASH_SLOT_COUNT {
            let binary = cache.route_slot("orders", slot);
            let linear = all_routes.iter().find(|r| r.contains_slot(slot));
            assert_eq!(binary, linear, "mismatch at slot {slot}");
        }
        for i in 0..1_024u32 {
            let key = format!("customer:{i}");
            let slot = hash_shard_key_to_slot(key.as_bytes());
            let binary = cache.route_key("orders", key.as_bytes());
            let linear = all_routes.iter().find(|r| r.contains_slot(slot));
            assert_eq!(binary, linear, "mismatch for key {key}");
        }

        // Verify leading, middle, and trailing gaps return None.
        cache.apply_topology_ranges(vec![
            ClusterRangeRoute {
                collection: "gapped".into(),
                range_id: 10,
                shard_key_mode: DEFAULT_SHARD_KEY_MODE.into(),
                slot_start: 100,
                slot_end: 200,
                lower_bound: None,
                upper_bound: None,
                logical_partition_id: None,
                owner_id: "node-a".into(),
                owner_addr: "http://127.0.0.1:9001".into(),
                hot_mirror_replica_addrs: Vec::new(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
            },
            ClusterRangeRoute {
                collection: "gapped".into(),
                range_id: 20,
                shard_key_mode: DEFAULT_SHARD_KEY_MODE.into(),
                slot_start: 500,
                slot_end: 600,
                lower_bound: None,
                upper_bound: None,
                logical_partition_id: None,
                owner_id: "node-b".into(),
                owner_addr: "http://127.0.0.1:9002".into(),
                hot_mirror_replica_addrs: Vec::new(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
            },
        ]);
        for missing_slot in [0u16, 99, 200, 350, 499, 600, PRODUCTION_HASH_SLOT_COUNT - 1] {
            assert!(
                cache.route_slot("gapped", missing_slot).is_none(),
                "expected gap at slot {missing_slot}"
            );
        }
        assert_eq!(cache.route_slot("gapped", 100).unwrap().range_id, 10);
        assert_eq!(cache.route_slot("gapped", 199).unwrap().range_id, 10);
        assert_eq!(cache.route_slot("gapped", 500).unwrap().range_id, 20);
        assert_eq!(cache.route_slot("gapped", 599).unwrap().range_id, 20);
    }

    fn ordered_route(
        collection: &str,
        range_id: u64,
        lower_bound: Option<Vec<u8>>,
        upper_bound: Option<Vec<u8>>,
        logical_partition_id: Option<&str>,
        owner_addr: &str,
    ) -> ClusterRangeRoute {
        ClusterRangeRoute {
            collection: collection.to_string(),
            range_id,
            shard_key_mode: "ordered".to_string(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT,
            lower_bound,
            upper_bound,
            logical_partition_id: logical_partition_id.map(str::to_string),
            owner_id: format!("node-{range_id}"),
            owner_addr: owner_addr.to_string(),
            hot_mirror_replica_addrs: Vec::new(),
            ownership_epoch: 1,
            catalog_version: 1,
            shard_column: "k".to_string(),
        }
    }

    fn encode_ordered_ts(ts_ns: i64) -> [u8; 8] {
        (u64::from_be_bytes(ts_ns.to_be_bytes()) ^ (1u64 << 63)).to_be_bytes()
    }

    fn encode_composite_prefix(group: &str, ts_ns: i64, slot: u16) -> Vec<u8> {
        let mut out = Vec::new();
        for &b in group.as_bytes() {
            if b == 0x00 {
                out.extend_from_slice(&[0x00, 0xff]);
            } else {
                out.push(b);
            }
        }
        out.extend_from_slice(&[0x00, 0x00]);
        out.extend_from_slice(&encode_ordered_ts(ts_ns));
        out.extend_from_slice(&slot.to_be_bytes());
        out
    }

    #[test]
    fn ordered_range_routing_handles_open_bounds_empty_key_gaps_and_moved() {
        let mut cache = RoutingCache::new();
        // Supply out of order to verify sorting (`None` < `Some(b"")` < `Some(b"m")`).
        cache.apply_topology_ranges(vec![
            ordered_route(
                "events",
                3,
                Some(b"m".to_vec()),
                None,
                Some("p-high"),
                "http://127.0.0.1:8103",
            ),
            ordered_route(
                "events",
                2,
                Some(Vec::new()),
                Some(b"m".to_vec()),
                Some("p-mid"),
                "http://127.0.0.1:8102",
            ),
            ordered_route(
                "events",
                1,
                None,
                Some(Vec::new()),
                Some("p-min"),
                "http://127.0.0.1:8101",
            ),
        ]);

        // Ordered collections do not route via hash slots.
        assert!(cache.route_slot("events", 0).is_none());

        // Concrete empty key `b""` belongs to `[Key(b""), Key(b"m"))`, NOT `[Min, Key(b""))`.
        let r_empty = cache.route_key("events", b"").expect("empty key routes");
        assert_eq!(r_empty.range_id, 2);
        assert_eq!(r_empty.logical_partition_id.as_deref(), Some("p-mid"));

        assert_eq!(cache.route_key("events", b"\x00").unwrap().range_id, 2);
        assert_eq!(cache.route_key("events", b"l\xff").unwrap().range_id, 2);

        // Half-open boundary `b"m"` belongs to range 3, never range 2.
        let r_m = cache.route_key("events", b"m").expect("boundary routes");
        assert_eq!(r_m.range_id, 3);
        assert_eq!(r_m.logical_partition_id.as_deref(), Some("p-high"));
        assert_eq!(cache.route_key("events", b"\xff\xff").unwrap().range_id, 3);

        // Single open `[Min, Max)` range routes every key including empty key.
        cache.apply_topology_ranges(vec![ordered_route(
            "full_open",
            10,
            None,
            None,
            Some("all"),
            "http://127.0.0.1:8200",
        )]);
        for key in [b"".as_slice(), b"\x00", b"alpha", b"\xff\xff\xff"] {
            assert_eq!(cache.route_key("full_open", key).unwrap().range_id, 10);
        }

        // Gapped ordered ranges return None in leading, middle, and trailing gaps.
        cache.apply_topology_ranges(vec![
            ordered_route(
                "ordered_gaps",
                21,
                Some(b"b".to_vec()),
                Some(b"d".to_vec()),
                None,
                "http://127.0.0.1:8301",
            ),
            ordered_route(
                "ordered_gaps",
                22,
                Some(b"f".to_vec()),
                Some(b"h".to_vec()),
                None,
                "http://127.0.0.1:8302",
            ),
        ]);
        for gap_key in [b"".as_slice(), b"a", b"d", b"e", b"h", b"z"] {
            assert!(
                cache.route_key("ordered_gaps", gap_key).is_none(),
                "expected gap for {gap_key:?}"
            );
        }
        assert_eq!(cache.route_key("ordered_gaps", b"b").unwrap().range_id, 21);
        assert_eq!(
            cache.route_key("ordered_gaps", b"c\xff").unwrap().range_id,
            21
        );
        assert_eq!(cache.route_key("ordered_gaps", b"f").unwrap().range_id, 22);
        assert_eq!(
            cache.route_key("ordered_gaps", b"g\xff").unwrap().range_id,
            22
        );

        // MOVED updates an ordered range owner in-place without disturbing bounds.
        let moved_ordered = MovedRedirect {
            slot: None,
            collection: "events".to_string(),
            range_id: 3,
            owner_addr: "http://127.0.0.1:8999".to_string(),
            ownership_epoch: 2,
            catalog_version: 2,
            reason: "rebalance".to_string(),
        };
        assert!(cache.apply_moved(&moved_ordered));
        assert_eq!(
            cache.route_key("events", b"m").unwrap().owner_addr,
            "http://127.0.0.1:8999"
        );
    }

    #[test]
    fn ordered_range_binary_search_handles_negative_timestamps_and_composite_prefixes() {
        const HOUR_NS: i64 = 3_600_000_000_000;
        let mut cache = RoutingCache::new();

        // Build 64 contiguous ordered ranges spanning negative & positive timestamps
        // across two list groups and 4 hash-slot buckets, supplied in reverse order.
        let mut boundaries: Vec<Vec<u8>> = Vec::new();
        for group in ["eu", "us"] {
            for hour in [-2i64, -1, 0, 1, 2, 3, 4, 5] {
                for bucket in 0..4u16 {
                    boundaries.push(encode_composite_prefix(
                        group,
                        hour * HOUR_NS,
                        bucket * 4096,
                    ));
                }
            }
        }
        let mut routes = Vec::with_capacity(boundaries.len() + 1);
        for (idx, window) in boundaries.windows(2).enumerate() {
            routes.push(ordered_route(
                "metrics",
                u64::try_from(idx + 1).expect("range id"),
                Some(window[0].clone()),
                Some(window[1].clone()),
                Some(&format!("part-{idx}")),
                &format!("http://127.0.0.1:{}", 9000 + (idx % 4)),
            ));
        }
        routes.push(ordered_route(
            "metrics",
            u64::try_from(boundaries.len()).expect("tail range id"),
            boundaries.last().cloned(),
            None,
            Some("part-tail"),
            "http://127.0.0.1:9004",
        ));
        routes.push(ordered_route(
            "metrics",
            0,
            None,
            boundaries.first().cloned(),
            Some("part-head"),
            "http://127.0.0.1:9005",
        ));
        routes.reverse();
        cache.apply_topology_ranges(routes);

        let all_routes = cache.ranges_for_collection("metrics");
        let probes = [
            encode_composite_prefix("ap", i64::MIN, 0),
            encode_composite_prefix("eu", -3 * HOUR_NS, 0),
            encode_composite_prefix("eu", -2 * HOUR_NS, 0),
            encode_composite_prefix("eu", -1, 4095),
            encode_composite_prefix("eu", -1, 4096),
            encode_composite_prefix("eu", 0, 0),
            encode_composite_prefix("eu", 0, 16_383),
            encode_composite_prefix("us", -HOUR_NS, 8192),
            encode_composite_prefix("us", 5 * HOUR_NS, 12_288),
            encode_composite_prefix("us", i64::MAX, 16_383),
        ];
        for probe in &probes {
            let binary = cache.route_key("metrics", probe);
            let linear = all_routes.iter().find(|r| r.contains_ordered_key(probe));
            assert!(binary.is_some(), "probe {probe:?} must route");
            assert_eq!(binary, linear, "binary search diverged for {probe:?}");
        }
    }

    #[test]
    fn topology_json_round_trip_preserves_legacy_defaults_and_rejects_malformed_hex() {
        // Legacy server payload omitting optional ordered/partition metadata fields.
        let legacy = serde_json::json!({
            "collection": "orders",
            "range_id": 7,
            "slot_start": 4096,
            "slot_end": 8192,
            "owner_id": "node-1",
            "ownership_epoch": 3,
            "catalog_version": 9,
            "shard_column": "customer_id"
        });
        let parsed_legacy = ClusterRangeRoute::from_topology_json(
            &legacy,
            "http://127.0.0.1:8001".to_string(),
            vec!["http://127.0.0.1:8002".to_string()],
        )
        .expect("legacy json parses");
        assert_eq!(parsed_legacy.shard_key_mode, "hash");
        assert!(!parsed_legacy.is_ordered());
        assert_eq!(parsed_legacy.lower_bound, None);
        assert_eq!(parsed_legacy.upper_bound, None);
        assert_eq!(parsed_legacy.logical_partition_id, None);
        assert_eq!(parsed_legacy.slot_start, 4096);
        assert_eq!(parsed_legacy.slot_end, 8192);

        // Ordered route with explicit empty lower bound `""` vs null upper bound (`Max`),
        // uppercase hex, and logical_partition_id round-trips cleanly.
        let ordered_empty_lo = serde_json::json!({
            "collection": "events",
            "range_id": 11,
            "shard_key_mode": "ordered",
            "lower_bound_hex": "",
            "upper_bound_hex": "00FFab",
            "logical_partition_id": "eu:h0",
            "owner_id": "node-2",
            "ownership_epoch": 4,
            "catalog_version": 12,
            "shard_column": "pk"
        });
        let parsed_ordered = ClusterRangeRoute::from_topology_json(
            &ordered_empty_lo,
            "http://127.0.0.1:8002".to_string(),
            Vec::new(),
        )
        .expect("ordered json parses");
        assert!(parsed_ordered.is_ordered());
        assert_eq!(parsed_ordered.lower_bound, Some(Vec::new()));
        assert_eq!(parsed_ordered.upper_bound, Some(vec![0x00, 0xff, 0xab]));
        assert_eq!(
            parsed_ordered.logical_partition_id.as_deref(),
            Some("eu:h0")
        );

        let round_trip_json = parsed_ordered.to_topology_json();
        assert_eq!(round_trip_json["lower_bound_hex"], "");
        assert_eq!(round_trip_json["upper_bound_hex"], "00ffab");
        assert_eq!(round_trip_json["logical_partition_id"], "eu:h0");
        let reparsed = ClusterRangeRoute::from_topology_json(
            &round_trip_json,
            parsed_ordered.owner_addr.clone(),
            parsed_ordered.hot_mirror_replica_addrs.clone(),
        )
        .expect("round trip re-parses");
        assert_eq!(reparsed, parsed_ordered);

        // Explicit JSON null produces open None bounds (distinct from empty string "").
        let open_null = serde_json::json!({
            "collection": "events",
            "range_id": 12,
            "shard_key_mode": "ordered",
            "lower_bound_hex": null,
            "upper_bound_hex": null,
            "logical_partition_id": null,
            "owner_id": "node-3"
        });
        let parsed_open = ClusterRangeRoute::from_topology_json(
            &open_null,
            "http://127.0.0.1:8003".to_string(),
            Vec::new(),
        )
        .expect("null bounds parse as open");
        assert_eq!(parsed_open.lower_bound, None);
        assert_eq!(parsed_open.upper_bound, None);
        assert_eq!(parsed_open.logical_partition_id, None);

        // Fail closed on odd-length hex, bad hex chars, wrong JSON type, and inverted bounds.
        for bad in [
            serde_json::json!({"collection": "e", "lower_bound_hex": "abc"}),
            serde_json::json!({"collection": "e", "upper_bound_hex": "1"}),
            serde_json::json!({"collection": "e", "lower_bound_hex": "zzzz"}),
            serde_json::json!({"collection": "e", "upper_bound_hex": "0x01"}),
            serde_json::json!({"collection": "e", "lower_bound_hex": 1234}),
            serde_json::json!({
                "collection": "e",
                "lower_bound_hex": "62",
                "upper_bound_hex": "61"
            }),
            serde_json::json!({
                "collection": "e",
                "lower_bound_hex": "61",
                "upper_bound_hex": "61"
            }),
            serde_json::json!({"collection": "e", "shard_key_mode": 42}),
            serde_json::json!({"collection": "e", "logical_partition_id": true}),
        ] {
            assert!(
                ClusterRangeRoute::from_topology_json(
                    &bad,
                    "http://127.0.0.1:8001".to_string(),
                    Vec::new()
                )
                .is_err(),
                "expected malformed topology range to fail closed: {bad}"
            );
        }
    }
}
