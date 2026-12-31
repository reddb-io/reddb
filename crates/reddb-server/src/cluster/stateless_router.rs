use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use parking_lot::{Mutex, RwLock};
use reddb_grpc_proto::supervisor::{
    ClusterForwardReply, ClusterForwardRequest, ClusterTopologyMirror, ClusterTopologyRange,
    ClusterTopologyReply, ClusterTopologyRequest, SupervisorStatusRequest,
};
use reddb_rql::ast::{BinOp, CompareOp, Expr, FieldRef, Filter, KvCommand, QueryExpr};
use reddb_types::Value;
use reddb_wire::query_with_params::{
    decode_query_with_params_request, ParamValue as RedWireParamValue, FEATURE_PARAMS,
};
use reddb_wire::redwire::{
    build_dispatch_reply_frame, build_hello_ack_frame, choose_hello_minor_version,
    read_frame_async, write_frame_async, Frame, Hello, MessageKind, RedWireIoError,
    FEATURE_READ_ONLY, MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use reddb_wire::routing::{hash_shard_key_to_slot, HASH_SLOT_COUNT};
use reddb_wire::{decode_moved_redirect, MovedRedirect};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use crate::cluster::live_coordinator::{parse_cluster_peers, ClusterPeerInfo};
use crate::replication::supervisor::{answer_too_large, is_message_too_large, supervisor_client};
use ::serde_json::{self, json, Value as JsonValue};

const DEFAULT_TOPOLOGY_POLL_MS: u64 = 2_000;
const DEFAULT_RPC_TIMEOUT_MS: u64 = 10_000;
const ROUTER_REDWIRE_FEATURES: u32 = FEATURE_PARAMS | FEATURE_READ_ONLY;
const DEFAULT_SHARD_KEY_MODE: &str = "hash";
const INVENTORY_DIGEST_HEX_LEN: usize = 64;

#[derive(Debug, Clone)]
pub struct StatelessRouterConfig {
    pub node_id: String,
    pub seed_peers: Vec<ClusterPeerInfo>,
    pub shared_secret: Option<String>,
    pub inventory_id: Option<String>,
    pub http_bind_addr: String,
    pub wire_bind_addr: String,
    pub topology_poll_interval: Duration,
    pub rpc_timeout: Duration,
}

impl StatelessRouterConfig {
    pub fn validate(&self) -> Result<(), String> {
        crate::bail_if!(
            self.node_id.trim().is_empty(),
            "stateless router requires non-empty node_id".to_string()
        );
        crate::bail_if!(!self
            .seed_peers
            .iter()
            .any(|p| !p.is_witness && !p.grpc_addr.trim().is_empty()), "stateless router requires at least one seed data peer via REDDB_CLUSTER_PEERS or REDDB_SUPERVISOR_PEERS"
                    .to_string());
        crate::bail_if!(
            self.shared_secret.as_deref().is_none_or(|secret| {
                secret.trim().is_empty()
                    || MetadataValue::try_from(format!("Bearer {secret}")).is_err()
            }),
            "stateless router requires REDDB_SUPERVISOR_SHARED_SECRET (fail-closed)".to_string()
        );
        Ok(())
    }
    pub fn from_env(
        default_node_id: &str,
        http_bind_addr: String,
        wire_bind_addr: String,
    ) -> Result<Self, String> {
        let node_id = std::env::var("REDDB_NODE_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                std::env::var("REDDB_CLUSTER_NODE_ID")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            })
            .unwrap_or_else(|| default_node_id.to_string());
        let peers_raw = match crate::utils::secret_from_env("REDDB_CLUSTER_PEERS")? {
            Some(raw) => Some(raw),
            None => crate::utils::secret_from_env("REDDB_SUPERVISOR_PEERS")?,
        };
        let seed_peers = parse_cluster_peers(peers_raw.as_deref().unwrap_or_default())?;
        let shared_secret = std::env::var("REDDB_SUPERVISOR_SHARED_SECRET")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let inventory_id = std::env::var("REDDB_CLUSTER_INVENTORY_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let poll_ms = std::env::var("REDDB_ROUTER_TOPOLOGY_POLL_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|v| *v >= 100)
            .unwrap_or(DEFAULT_TOPOLOGY_POLL_MS);
        let rpc_timeout_ms = std::env::var("REDDB_ROUTER_RPC_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|v| *v >= 100)
            .unwrap_or(DEFAULT_RPC_TIMEOUT_MS);
        let cfg = Self {
            node_id,
            seed_peers,
            shared_secret,
            inventory_id,
            http_bind_addr,
            wire_bind_addr,
            topology_poll_interval: Duration::from_millis(poll_ms),
            rpc_timeout: Duration::from_millis(rpc_timeout_ms),
        };
        cfg.validate()?;
        Ok(cfg)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatelessRouterError {
    Unauthorized,
    ReadOnly(String),
    Moved(MovedRedirect),
    Unavailable(String),
    Upstream(String),
    InvalidRequest(String),
}

impl std::fmt::Display for StatelessRouterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unauthorized => f.write_str("authentication required"),
            Self::ReadOnly(msg) => write!(f, "read-only: {msg}"),
            Self::Moved(m) => write!(f, "MOVED {} ({})", m.owner_addr, m.reason),
            Self::Unavailable(msg) => write!(f, "router unavailable: {msg}"),
            Self::Upstream(msg) => write!(f, "upstream error: {msg}"),
            Self::InvalidRequest(msg) => write!(f, "invalid request: {msg}"),
        }
    }
}

impl std::error::Error for StatelessRouterError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedPeerTarget {
    pub node_id: String,
    pub grpc_addr: String,
    pub is_mirror: bool,
    pub collection: String,
    pub expected_range_id: u64,
    pub expected_epoch: u64,
    pub read_preference: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedRouterMirror {
    pub node_id: String,
    pub grpc_addr: String,
    pub applied_lsn: u64,
    pub lag_ms: u64,
    pub healthy: bool,
}

impl CachedRouterMirror {
    fn from_proto(mirror: &ClusterTopologyMirror) -> Self {
        Self {
            node_id: mirror.node_id.clone(),
            grpc_addr: mirror.grpc_addr.clone(),
            applied_lsn: mirror.applied_lsn,
            lag_ms: mirror.lag_ms,
            healthy: mirror.healthy,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedRouterRange {
    pub collection: String,
    pub range_id: u64,
    pub shard_key_mode: String,
    pub slot_start: u32,
    pub slot_end: u32,
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Option<Vec<u8>>,
    pub logical_partition_id: Option<String>,
    pub owner_id: String,
    pub owner_grpc_addr: String,
    pub hot_mirror_replicas: Vec<String>,
    pub hot_mirror_states: Vec<CachedRouterMirror>,
    pub owner_applied_lsn: u64,
    pub ownership_epoch: u64,
    pub catalog_version: u64,
    pub shard_column: String,
}

impl CachedRouterRange {
    pub fn from_proto(range: &ClusterTopologyRange) -> Self {
        let shard_key_mode = if range.shard_key_mode.trim().is_empty() {
            DEFAULT_SHARD_KEY_MODE.to_string()
        } else {
            range.shard_key_mode.trim().to_string()
        };
        let lower_bound = (range.has_lower_bound || !range.lower_bound.is_empty())
            .then(|| range.lower_bound.clone());
        let upper_bound = (range.has_upper_bound || !range.upper_bound.is_empty())
            .then(|| range.upper_bound.clone());
        let logical_partition_id = (!range.logical_partition_id.trim().is_empty())
            .then(|| range.logical_partition_id.clone());
        Self {
            collection: range.collection.clone(),
            range_id: range.range_id,
            shard_key_mode,
            slot_start: range.slot_start,
            slot_end: range.slot_end,
            lower_bound,
            upper_bound,
            logical_partition_id,
            owner_id: range.owner_id.clone(),
            owner_grpc_addr: range.owner_grpc_addr.clone(),
            hot_mirror_replicas: range.hot_mirror_replicas.clone(),
            hot_mirror_states: range
                .hot_mirror_states
                .iter()
                .map(CachedRouterMirror::from_proto)
                .collect(),
            owner_applied_lsn: range.owner_applied_lsn,
            ownership_epoch: range.ownership_epoch,
            catalog_version: range.catalog_version,
            shard_column: range.shard_column.clone(),
        }
    }
    pub fn from_topology_json(raw: &JsonValue) -> Result<Self, String> {
        let shard_key_mode = match raw.get("shard_key_mode") {
            None | Some(JsonValue::Null) => DEFAULT_SHARD_KEY_MODE.to_string(),
            Some(JsonValue::String(mode)) if mode.trim().is_empty() => {
                DEFAULT_SHARD_KEY_MODE.to_string()
            }
            Some(JsonValue::String(mode)) => mode.trim().to_string(),
            Some(_) => {
                return Err("invalid topology field `shard_key_mode`: expected string".to_string())
            }
        };
        let lower_bound = parse_optional_bound_hex(raw, "lower_bound_hex")?;
        let upper_bound = parse_optional_bound_hex(raw, "upper_bound_hex")?;
        if let (Some(lo), Some(hi)) = (&lower_bound, &upper_bound) {
            crate::bail_if!(
                lo >= hi,
                "invalid topology range: lower_bound must be strictly less than upper_bound"
                    .to_string()
            );
        }
        let logical_partition_id = match raw.get("logical_partition_id") {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::String(pid)) if pid.trim().is_empty() => None,
            Some(JsonValue::String(pid)) => Some(pid.clone()),
            Some(_) => {
                return Err(
                    "invalid topology field `logical_partition_id`: expected string".to_string(),
                )
            }
        };
        let slot_start = raw
            .get("slot_start")
            .and_then(JsonValue::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);
        let slot_end = raw
            .get("slot_end")
            .and_then(JsonValue::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or_else(|| u32::from(HASH_SLOT_COUNT));
        let hot_mirror_replicas = raw
            .get("hot_mirror_replicas")
            .and_then(JsonValue::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(JsonValue::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let hot_mirror_states = parse_router_mirror_states_json(raw);
        Ok(Self {
            collection: raw
                .get("collection")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            range_id: raw.get("range_id").and_then(JsonValue::as_u64).unwrap_or(0),
            shard_key_mode,
            slot_start,
            slot_end,
            lower_bound,
            upper_bound,
            logical_partition_id,
            owner_id: raw
                .get("owner_id")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            owner_grpc_addr: raw
                .get("owner_grpc_addr")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            hot_mirror_replicas,
            hot_mirror_states,
            owner_applied_lsn: raw
                .get("owner_applied_lsn")
                .and_then(JsonValue::as_u64)
                .unwrap_or(0),
            ownership_epoch: raw
                .get("ownership_epoch")
                .and_then(JsonValue::as_u64)
                .unwrap_or(1),
            catalog_version: raw
                .get("catalog_version")
                .and_then(JsonValue::as_u64)
                .unwrap_or(1),
            shard_column: raw
                .get("shard_column")
                .and_then(JsonValue::as_str)
                .unwrap_or("id")
                .to_string(),
        })
    }
    pub fn is_ordered(&self) -> bool {
        self.shard_key_mode.eq_ignore_ascii_case("ordered")
    }
    pub fn contains_slot(&self, slot: u32) -> bool {
        slot >= self.slot_start && slot < self.slot_end
    }
    pub fn contains_ordered_key(&self, key: &[u8]) -> bool {
        self.lower_bound.as_deref().is_none_or(|lo| key >= lo)
            && self.upper_bound.as_deref().is_none_or(|hi| key < hi)
    }
    pub fn contains_key(&self, key: &[u8]) -> bool {
        if self.is_ordered() {
            self.contains_ordered_key(key)
        } else {
            self.contains_slot(u32::from(hash_shard_key_to_slot(key)))
        }
    }
}

fn parse_router_mirror_states_json(raw: &JsonValue) -> Vec<CachedRouterMirror> {
    raw.get("hot_mirror_states")
        .and_then(JsonValue::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|m| {
                    Some(CachedRouterMirror {
                        node_id: m.get("node_id")?.as_str()?.to_string(),
                        grpc_addr: m
                            .get("grpc_addr")
                            .and_then(JsonValue::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        applied_lsn: m
                            .get("applied_lsn")
                            .and_then(JsonValue::as_u64)
                            .unwrap_or(0),
                        lag_ms: m.get("lag_ms").and_then(JsonValue::as_u64).unwrap_or(0),
                        healthy: m
                            .get("healthy")
                            .and_then(JsonValue::as_bool)
                            .unwrap_or(false),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn decode_hex_nibble(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(format!("invalid hex byte 0x{byte:02x}")),
    }
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>, String> {
    let raw = hex.as_bytes();
    crate::bail_if!(
        raw.len() % 2 != 0,
        format!(
            "hex string has odd length {} (expected even length)",
            raw.len()
        )
    );
    let mut out = Vec::with_capacity(raw.len() / 2);
    for pair in raw.chunks_exact(2) {
        let hi = decode_hex_nibble(pair[0])?;
        let lo = decode_hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn encode_hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn parse_optional_bound_hex(raw: &JsonValue, field: &str) -> Result<Option<Vec<u8>>, String> {
    match raw.get(field) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(hex)) => decode_hex_bytes(hex)
            .map(Some)
            .map_err(|err| format!("invalid topology field `{field}`: {err}")),
        Some(_) => Err(format!(
            "invalid topology field `{field}`: expected hex string or null"
        )),
    }
}

fn sort_cached_router_ranges(routes: &mut [CachedRouterRange]) {
    if routes.first().is_some_and(CachedRouterRange::is_ordered) {
        routes.sort_unstable_by(|a, b| {
            a.lower_bound
                .as_deref()
                .cmp(&b.lower_bound.as_deref())
                .then_with(|| a.range_id.cmp(&b.range_id))
        });
    } else {
        routes.sort_unstable_by_key(|r| (r.slot_start, r.range_id));
    }
}

#[derive(Debug, Clone)]
struct CachedTopology {
    reply: ClusterTopologyReply,
    ranges_by_collection: HashMap<String, Vec<CachedRouterRange>>,
}

impl CachedTopology {
    fn from_reply(reply: ClusterTopologyReply, previous: Option<&CachedTopology>) -> Self {
        let mut ranges_by_collection: HashMap<String, Vec<CachedRouterRange>> = HashMap::new();
        for proto_range in &reply.ranges {
            let mut cached = CachedRouterRange::from_proto(proto_range);
            if cached.lower_bound.is_none()
                && cached.upper_bound.is_none()
                && cached.logical_partition_id.is_none()
            {
                if let Some(prev_route) = previous
                    .and_then(|prev| prev.ranges_by_collection.get(&cached.collection))
                    .and_then(|routes| routes.iter().find(|r| r.range_id == cached.range_id))
                {
                    cached.lower_bound = prev_route.lower_bound.clone();
                    cached.upper_bound = prev_route.upper_bound.clone();
                    cached.logical_partition_id = prev_route.logical_partition_id.clone();
                }
            }
            ranges_by_collection
                .entry(cached.collection.clone())
                .or_default()
                .push(cached);
        }
        for routes in ranges_by_collection.values_mut() {
            sort_cached_router_ranges(routes);
        }
        Self {
            reply,
            ranges_by_collection,
        }
    }
    fn find_range_for_key(&self, collection: &str, key: &[u8]) -> Option<&CachedRouterRange> {
        let routes = self.ranges_by_collection.get(collection)?;
        let first = routes.first()?;
        if first.is_ordered() {
            let idx = routes.partition_point(|route| route.lower_bound.as_deref() <= Some(key));
            let candidate = routes.get(idx.checked_sub(1)?)?;
            candidate.contains_ordered_key(key).then_some(candidate)
        } else {
            let slot = u32::from(hash_shard_key_to_slot(key));
            let idx = routes.partition_point(|route| route.slot_start <= slot);
            let candidate = routes.get(idx.checked_sub(1)?)?;
            (!candidate.is_ordered() && candidate.contains_slot(slot)).then_some(candidate)
        }
    }
    fn all_ranges<'a>(
        &'a self,
        collection: Option<&'a str>,
    ) -> Box<dyn Iterator<Item = &'a CachedRouterRange> + 'a> {
        match collection {
            Some(name) => Box::new(
                self.ranges_by_collection
                    .get(name)
                    .into_iter()
                    .flat_map(|v| v.iter()),
            ),
            None => Box::new(self.ranges_by_collection.values().flat_map(|v| v.iter())),
        }
    }
}

#[derive(Clone, Default)]
struct Caller {
    username: String,
    tenant: String,
    role: Option<crate::auth::Role>,
    client_ip: Option<std::net::IpAddr>,
}

impl Caller {
    fn from_whoami(value: &JsonValue, presented: bool) -> Result<Self, StatelessRouterError> {
        use StatelessRouterError::Unauthorized;
        crate::bail_if!(
            value.get("denied").and_then(JsonValue::as_bool) == Some(true),
            Unauthorized
        );
        if !presented && value["authenticated"] == false && value["auth_method"] == "anonymous" {
            return Ok(Self::default());
        }
        crate::bail_if!(!presented || value["authenticated"] != true, Unauthorized);
        let username = value["username"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or(Unauthorized)?;
        let role = value["role"]
            .as_str()
            .and_then(crate::auth::Role::from_str)
            .ok_or(Unauthorized)?;
        let tenant = match value.get("tenant_id") {
            None => String::new(),
            Some(JsonValue::String(tenant)) if !tenant.is_empty() => tenant.clone(),
            _ => return Err(Unauthorized),
        };
        Ok(Self {
            username: username.to_owned(),
            tenant,
            role: Some(role),
            client_ip: None,
        })
    }
}

pub struct StatelessRouterNode {
    config: StatelessRouterConfig,
    topology: RwLock<Option<CachedTopology>>,
    discovered_inventory_id: RwLock<Option<String>>,
    channels: Mutex<HashMap<String, Channel>>,
    rr: AtomicUsize,
    ready: AtomicBool,
}

impl StatelessRouterNode {
    pub fn new(config: StatelessRouterConfig) -> Result<Arc<Self>, String> {
        config.validate()?;
        Ok(Arc::new(Self {
            config,
            topology: RwLock::new(None),
            discovered_inventory_id: RwLock::new(None),
            channels: Mutex::new(HashMap::new()),
            rr: AtomicUsize::new(0),
            ready: AtomicBool::new(false),
        }))
    }
    pub fn config(&self) -> &StatelessRouterConfig {
        &self.config
    }
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }
    pub fn topology_snapshot(&self) -> Option<ClusterTopologyReply> {
        self.topology
            .read()
            .as_ref()
            .filter(|_| self.is_ready())
            .map(|cached| cached.reply.clone())
    }
    pub fn cached_ranges_for_collection(&self, collection: &str) -> Vec<CachedRouterRange> {
        self.topology
            .read()
            .as_ref()
            .filter(|_| self.is_ready())
            .and_then(|cached| cached.ranges_by_collection.get(collection))
            .cloned()
            .unwrap_or_default()
    }
    pub fn route_range_for_key(
        &self,
        collection: &str,
        shard_key: &[u8],
    ) -> Option<CachedRouterRange> {
        self.topology
            .read()
            .as_ref()
            .filter(|_| self.is_ready())
            .and_then(|cached| cached.find_range_for_key(collection, shard_key))
            .cloned()
    }
    pub fn install_collection_routes(
        &self,
        collection: impl Into<String>,
        mut routes: Vec<CachedRouterRange>,
    ) -> Result<(), String> {
        let collection = collection.into();
        crate::bail_if!(
            collection.trim().is_empty(),
            "collection name must not be empty".to_string()
        );
        for route in &routes {
            crate::bail_if!(
                route.collection != collection,
                format!(
                    "route collection '{}' does not match target collection '{collection}'",
                    route.collection
                )
            );
            if let (Some(lo), Some(hi)) = (&route.lower_bound, &route.upper_bound) {
                crate::bail_if!(
                    lo >= hi,
                    format!(
                        "range {} has inverted bounds (lower_bound >= upper_bound)",
                        route.range_id
                    )
                );
            }
        }
        sort_cached_router_ranges(&mut routes);
        let mut guard = self.topology.write();
        match guard.as_mut() {
            Some(cached) => {
                cached.ranges_by_collection.insert(collection, routes);
            }
            None => {
                let mut ranges_by_collection = HashMap::new();
                ranges_by_collection.insert(collection, routes);
                *guard = Some(CachedTopology {
                    reply: ClusterTopologyReply::default(),
                    ranges_by_collection,
                });
            }
        }
        drop(guard);
        self.ready.store(true, Ordering::Release);
        Ok(())
    }
    fn cached_topology_json(&self) -> Option<JsonValue> {
        self.topology
            .read()
            .as_ref()
            .filter(|_| self.is_ready())
            .map(cached_topology_to_json)
    }
    fn decorate_auth_and_node_id<T>(&self, req: &mut Request<T>) {
        if let Some(secret) = &self.config.shared_secret {
            if let Ok(mut val) = MetadataValue::try_from(format!("Bearer {secret}")) {
                val.set_sensitive(true);
                req.metadata_mut().insert("authorization", val);
            }
        }
        if let Ok(node_val) = MetadataValue::try_from(self.config.node_id.as_str()) {
            req.metadata_mut().insert("x-reddb-node-id", node_val);
        }
    }
    fn decorate_outbound<T>(&self, message: T) -> Request<T> {
        let mut req = Request::new(message);
        let inventory_header = match self.config.inventory_id.as_deref() {
            Some(id) => MetadataValue::try_from(id).ok(),
            None => self
                .discovered_inventory_id
                .read()
                .as_deref()
                .and_then(|id| MetadataValue::try_from(id).ok()),
        };
        if let Some(val) = inventory_header {
            req.metadata_mut().insert("x-reddb-inventory", val);
        }
        self.decorate_auth_and_node_id(&mut req);
        req
    }
    async fn discover_inventory_id(
        &self,
        addr: &str,
        channel: Channel,
    ) -> Result<Option<String>, String> {
        if self.config.inventory_id.is_some() {
            return Ok(None);
        }
        let mut req = Request::new(SupervisorStatusRequest {});
        self.decorate_auth_and_node_id(&mut req);
        req.metadata_mut().insert(
            "x-reddb-inventory-only",
            MetadataValue::try_from("1").expect("invariant: static ASCII metadata value"),
        );
        req.metadata_mut().insert(
            "x-reddb-router-discover",
            MetadataValue::try_from("1").expect("invariant: static ASCII metadata value"),
        );
        assert!(
            req.metadata().get("x-reddb-inventory").is_none(),
            "invariant: inventory discovery request must not carry x-reddb-inventory"
        );
        let mut client = supervisor_client(channel);
        let resp = match tokio::time::timeout(
            self.config.rpc_timeout,
            client.supervisor_status(req),
        )
        .await
        {
            Ok(Ok(resp)) => resp,
            Ok(Err(status)) => {
                return Err(format!(
                    "{addr}: supervisor_status inventory discovery failed: {status}"
                ));
            }
            Err(_) => {
                return Err(format!(
                    "{addr}: supervisor_status inventory discovery timed out"
                ));
            }
        };
        let Some(raw_digest) = resp.metadata().get("x-reddb-inventory") else {
            return Ok(None);
        };
        let digest = raw_digest
            .to_str()
            .map_err(|_| format!("{addr}: invalid x-reddb-inventory metadata encoding"))?;
        if !is_valid_inventory_digest(digest) {
            return Err(format!(
                "{addr}: invalid discovered x-reddb-inventory digest"
            ));
        }
        let digest = digest.to_string();
        assert!(
            self.config.inventory_id.is_none(),
            "invariant: cannot store discovered inventory when explicit inventory_id is configured"
        );
        *self.discovered_inventory_id.write() = Some(digest.clone());
        tracing::info!(
            target: "reddb::cluster::stateless_router",
            node_id = %self.config.node_id,
            peer = %addr,
            "stateless router auto-discovered managed cluster inventory"
        );
        Ok(Some(digest))
    }
    async fn peer_channel(&self, raw_addr: &str) -> Result<Channel, String> {
        let addr = normalize_grpc_addr(raw_addr);
        if let Some(existing) = self.channels.lock().get(&addr).cloned() {
            return Ok(existing);
        }
        let endpoint = Endpoint::from_shared(addr.clone())
            .map_err(|err| format!("invalid peer gRPC address '{addr}': {err}"))?
            .connect_timeout(self.config.rpc_timeout)
            .timeout(self.config.rpc_timeout);
        let channel = endpoint
            .connect()
            .await
            .map_err(|err| format!("connect peer gRPC '{addr}': {err}"))?;
        self.channels.lock().insert(addr, channel.clone());
        Ok(channel)
    }
    async fn authenticate(&self, token: Option<&str>) -> Result<Caller, StatelessRouterError> {
        use reddb_grpc_proto::{red_db_client::RedDbClient, Empty};
        use StatelessRouterError::Unauthorized;
        for seed in self.config.seed_peers.iter().filter(|p| !p.is_witness) {
            let Ok(channel) = self.peer_channel(&seed.grpc_addr).await else {
                continue;
            };
            let mut req = Request::new(Empty {});
            if let Some(token) = token {
                crate::bail_if!(token.trim().is_empty(), Unauthorized);
                let mut value =
                    MetadataValue::try_from(format!("Bearer {token}")).map_err(|_| Unauthorized)?;
                value.set_sensitive(true);
                req.metadata_mut().insert("authorization", value);
            }
            let mut client = RedDbClient::new(channel);
            match client.auth_who_am_i(req).await {
                Ok(reply) => {
                    let reply = reply.into_inner();
                    crate::bail_if!(!reply.ok, Unauthorized);
                    let identity =
                        serde_json::from_str(&reply.payload).map_err(|_| Unauthorized)?;
                    return Caller::from_whoami(&identity, token.is_some());
                }
                Err(status)
                    if matches!(
                        status.code(),
                        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                    ) =>
                {
                    self.evict_channel(&seed.grpc_addr);
                }
                Err(_) => return Err(Unauthorized),
            }
        }
        Err(StatelessRouterError::Unavailable(
            "no authentication seed available".into(),
        ))
    }
    async fn http_caller(
        &self,
        headers: &HeaderMap,
        extensions: &axum::http::Extensions,
    ) -> Result<Caller, StatelessRouterError> {
        use StatelessRouterError::Unauthorized;
        for name in [
            "x-reddb-read-only",
            "x-reddb-allow-primary-fallback",
            "x-reddb-max-lag-ms",
        ] {
            crate::bail_if!(
                headers.contains_key(name)
                    && (headers.get_all(name).iter().count() != 1
                        || if name == "x-reddb-max-lag-ms" {
                            header_u64(headers, name).is_none()
                        } else {
                            header_bool(headers, name).is_none()
                        }),
                StatelessRouterError::InvalidRequest(format!("invalid {name} header"))
            );
        }
        let token = match (headers.get("authorization"), headers.get("x-reddb-token")) {
            (Some(header), None) => {
                let (method, value) = header
                    .to_str()
                    .map_err(|_| Unauthorized)?
                    .split_once(' ')
                    .ok_or(Unauthorized)?;
                crate::bail_if!(!method.eq_ignore_ascii_case("bearer"), Unauthorized);
                Some(value.trim())
            }
            (None, Some(header)) => Some(header.to_str().map_err(|_| Unauthorized)?),
            (None, None) => None,
            _ => return Err(Unauthorized),
        };
        let mut caller = self.authenticate(token).await?;
        caller.client_ip = extensions
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|peer| peer.0.ip());
        Ok(caller)
    }
    fn evict_channel(&self, raw_addr: &str) {
        let addr = normalize_grpc_addr(raw_addr);
        self.channels.lock().remove(&addr);
    }
    fn store_topology_reply(&self, reply: ClusterTopologyReply) -> ClusterTopologyReply {
        let mut guard = self.topology.write();
        let updated = CachedTopology::from_reply(reply.clone(), guard.as_ref());
        *guard = Some(updated);
        drop(guard);
        self.ready.store(true, Ordering::Release);
        reply
    }
    pub async fn refresh_topology(&self) -> Result<ClusterTopologyReply, String> {
        let mut candidates: Vec<String> = Vec::new();
        if let Some(current) = self.topology.read().as_ref() {
            for peer in &current.reply.peers {
                if !peer.is_witness && !peer.grpc_addr.trim().is_empty() {
                    let norm = normalize_grpc_addr(&peer.grpc_addr);
                    if !candidates.contains(&norm) {
                        candidates.push(norm);
                    }
                }
            }
        }
        for seed in &self.config.seed_peers {
            if !seed.is_witness && !seed.grpc_addr.trim().is_empty() {
                let norm = normalize_grpc_addr(&seed.grpc_addr);
                if !candidates.contains(&norm) {
                    candidates.push(norm);
                }
            }
        }
        let mut last_err = "no data seed peers configured".to_string();
        for addr in candidates {
            let channel = match self.peer_channel(&addr).await {
                Ok(ch) => ch,
                Err(err) => {
                    last_err = err;
                    continue;
                }
            };
            let mut client = supervisor_client(channel.clone());
            let req = self.decorate_outbound(ClusterTopologyRequest {
                collection: String::new(),
            });
            match tokio::time::timeout(self.config.rpc_timeout, client.get_cluster_topology(req))
                .await
            {
                Ok(Ok(resp)) => return Ok(self.store_topology_reply(resp.into_inner())),
                Ok(Err(status))
                    if is_inventory_mismatch_status(&status)
                        && self.config.inventory_id.is_none() =>
                {
                    *self.discovered_inventory_id.write() = None;
                    match self.discover_inventory_id(&addr, channel).await {
                        Ok(Some(_)) => {
                            let retry_req = self.decorate_outbound(ClusterTopologyRequest {
                                collection: String::new(),
                            });
                            match tokio::time::timeout(
                                self.config.rpc_timeout,
                                client.get_cluster_topology(retry_req),
                            )
                            .await
                            {
                                Ok(Ok(resp)) => {
                                    return Ok(self.store_topology_reply(resp.into_inner()));
                                }
                                Ok(Err(retry_status)) => {
                                    self.evict_channel(&addr);
                                    last_err = format!("{addr}: {retry_status}");
                                }
                                Err(_) => {
                                    self.evict_channel(&addr);
                                    last_err = format!("{addr}: get_cluster_topology timed out");
                                }
                            }
                        }
                        Ok(None) => {
                            self.evict_channel(&addr);
                            last_err = format!("{addr}: {status}");
                        }
                        Err(discover_err) => {
                            self.evict_channel(&addr);
                            last_err = discover_err;
                        }
                    }
                }
                Ok(Err(status)) => {
                    self.evict_channel(&addr);
                    last_err = format!("{addr}: {status}");
                }
                Err(_) => {
                    self.evict_channel(&addr);
                    last_err = format!("{addr}: get_cluster_topology timed out");
                }
            }
        }
        self.ready.store(false, Ordering::Release);
        Err(format!("cluster topology refresh failed: {last_err}"))
    }
    pub fn spawn_topology_watcher(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let router = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(router.config.topology_poll_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                if let Err(err) = router.refresh_topology().await {
                    tracing::warn!(
                        target: "reddb::cluster::stateless_router",
                        node_id = %router.config.node_id,
                        error = %err,
                        "stateless router topology poll failed"
                    );
                }
            }
        })
    }
    pub fn select_target(
        &self,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        read_only: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
    ) -> Result<RoutedPeerTarget, StatelessRouterError> {
        let current = self.topology.read();
        let cached = current
            .as_ref()
            .filter(|_| self.is_ready())
            .ok_or_else(|| {
                StatelessRouterError::Unavailable("cluster topology not yet loaded".to_string())
            })?;
        let snapshot = &cached.reply;
        if let (Some(coll), Some(key)) = (collection.filter(|c| !c.is_empty()), shard_key) {
            if let Some(range) = cached.find_range_for_key(coll, key) {
                return self.select_target_from_range(
                    snapshot,
                    range,
                    read_only,
                    max_lag_ms,
                    allow_primary_fallback,
                );
            }
        }
        if read_only {
            let healthy_mirrors: Vec<(String, String)> = cached
                .all_ranges(collection)
                .flat_map(|r| r.hot_mirror_states.iter())
                .filter(|m| {
                    m.healthy
                        && !m.grpc_addr.trim().is_empty()
                        && max_lag_ms.is_none_or(|limit| m.lag_ms <= limit)
                })
                .map(|m| (m.node_id.clone(), normalize_grpc_addr(&m.grpc_addr)))
                .collect();
            if !healthy_mirrors.is_empty() {
                let idx = self.rr.fetch_add(1, Ordering::Relaxed) % healthy_mirrors.len();
                let (node_id, grpc_addr) = healthy_mirrors[idx].clone();
                let read_preference = if max_lag_ms.is_some() {
                    "mirror_bounded".to_string()
                } else {
                    "mirror_only".to_string()
                };
                return Ok(RoutedPeerTarget {
                    node_id,
                    grpc_addr,
                    is_mirror: true,
                    collection: collection.unwrap_or_default().to_string(),
                    expected_range_id: 0,
                    expected_epoch: 0,
                    read_preference,
                });
            }
            crate::bail_if!(
                !allow_primary_fallback,
                StatelessRouterError::ReadOnly(
                    "no healthy lag-eligible hot mirror available and allowPrimaryFallback=false"
                        .to_string(),
                )
            );
        }
        let data_peers: Vec<(String, String)> = snapshot
            .peers
            .iter()
            .filter(|p| !p.is_witness && !p.grpc_addr.trim().is_empty())
            .map(|p| (p.node_id.clone(), normalize_grpc_addr(&p.grpc_addr)))
            .collect();
        crate::bail_if!(
            data_peers.is_empty(),
            StatelessRouterError::Unavailable("no live data peers in cluster topology".to_string(),)
        );
        if !read_only && !snapshot.supervisor_leader_addr.trim().is_empty() {
            let leader_addr = normalize_grpc_addr(&snapshot.supervisor_leader_addr);
            if let Some((node_id, grpc_addr)) = data_peers
                .iter()
                .find(|(id, addr)| id == &snapshot.supervisor_leader_id || addr == &leader_addr)
            {
                return Ok(RoutedPeerTarget {
                    node_id: node_id.clone(),
                    grpc_addr: grpc_addr.clone(),
                    is_mirror: false,
                    collection: collection.unwrap_or_default().to_string(),
                    expected_range_id: 0,
                    expected_epoch: 0,
                    read_preference: "owner_strong".into(),
                });
            }
        }
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % data_peers.len();
        let (node_id, grpc_addr) = data_peers[idx].clone();
        Ok(RoutedPeerTarget {
            node_id,
            grpc_addr,
            is_mirror: false,
            collection: collection.unwrap_or_default().to_string(),
            expected_range_id: 0,
            expected_epoch: 0,
            read_preference: "owner_strong".into(),
        })
    }
    fn select_target_from_range(
        &self,
        snapshot: &ClusterTopologyReply,
        range: &CachedRouterRange,
        read_only: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
    ) -> Result<RoutedPeerTarget, StatelessRouterError> {
        if read_only {
            let eligible_mirrors: Vec<(String, String)> = range
                .hot_mirror_states
                .iter()
                .filter(|m| {
                    m.healthy
                        && !m.grpc_addr.trim().is_empty()
                        && max_lag_ms.is_none_or(|limit| m.lag_ms <= limit)
                })
                .map(|m| (m.node_id.clone(), normalize_grpc_addr(&m.grpc_addr)))
                .collect();
            if !eligible_mirrors.is_empty() {
                let idx = self.rr.fetch_add(1, Ordering::Relaxed) % eligible_mirrors.len();
                let (node_id, grpc_addr) = eligible_mirrors[idx].clone();
                let read_preference = if max_lag_ms.is_some() {
                    "mirror_bounded".to_string()
                } else {
                    "mirror_only".to_string()
                };
                return Ok(RoutedPeerTarget {
                    node_id,
                    grpc_addr,
                    is_mirror: true,
                    collection: range.collection.clone(),
                    expected_range_id: range.range_id,
                    expected_epoch: range.ownership_epoch,
                    read_preference,
                });
            }
            crate::bail_if!(!allow_primary_fallback, StatelessRouterError::ReadOnly(format!(
                    "no healthy hot mirror for collection '{}' range {} and allowPrimaryFallback=false",
                    range.collection, range.range_id
                )));
        }
        let owner_addr = if !range.owner_grpc_addr.trim().is_empty() {
            normalize_grpc_addr(&range.owner_grpc_addr)
        } else if let Some(peer) = snapshot
            .peers
            .iter()
            .find(|p| p.node_id == range.owner_id && !p.grpc_addr.trim().is_empty())
        {
            normalize_grpc_addr(&peer.grpc_addr)
        } else {
            return Err(StatelessRouterError::Unavailable(format!(
                "owner '{}' for collection '{}' range {} has no gRPC address",
                range.owner_id, range.collection, range.range_id
            )));
        };
        Ok(RoutedPeerTarget {
            node_id: range.owner_id.clone(),
            grpc_addr: owner_addr,
            is_mirror: false,
            collection: range.collection.clone(),
            expected_range_id: range.range_id,
            expected_epoch: range.ownership_epoch,
            read_preference: "owner_strong".into(),
        })
    }
    #[allow(clippy::too_many_arguments)]
    async fn forward_sql(
        &self,
        caller: &Caller,
        sql: &str,
        params_json: Vec<u8>,
        commit_policy: Option<&str>,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        read_only: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
    ) -> Result<JsonValue, StatelessRouterError> {
        let commit_policy = commit_policy
            .map(|policy| {
                crate::replication::CommitPolicy::parse_strict(policy)
                    .map(|p| p.detail_label())
                    .ok_or_else(|| {
                        StatelessRouterError::InvalidRequest("invalid commit policy".into())
                    })
            })
            .transpose()?
            .unwrap_or_default();
        let read_only = read_only || caller.role.is_some_and(|role| !role.can_write());
        crate::bail_if!(
            read_only && !is_read_only_allowed_sql(sql),
            StatelessRouterError::ReadOnly(
                "mutating or read-write statement rejected on read-only router session".to_string(),
            )
        );
        if !self.is_ready() {
            self.refresh_topology()
                .await
                .map_err(StatelessRouterError::Unavailable)?;
        }
        let statement = parse_routing_statement(sql, &params_json);
        crate::bail_if!(
            matches!(statement, Some(QueryExpr::TransactionControl(_))),
            StatelessRouterError::InvalidRequest(
                "transactions require a connection to a data node".into(),
            )
        );
        let resolve = || {
            let inferred = statement.as_ref().and_then(|expr| {
                let guard = self.topology.read();
                routing_key(expr, &guard.as_ref()?.reply)
            });
            let (collection, shard_key) = match &inferred {
                Some((name, key)) => (Some(name.as_str()), Some(key.as_slice())),
                None => (collection, shard_key),
            };
            self.select_target(
                collection,
                shard_key,
                read_only,
                max_lag_ms,
                allow_primary_fallback,
            )
        };
        let mut target = resolve()?;
        for attempt in 0..2 {
            let channel = self
                .peer_channel(&target.grpc_addr)
                .await
                .map_err(StatelessRouterError::Unavailable)?;
            let mut client = supervisor_client(channel);
            let req = ClusterForwardRequest {
                sql: sql.to_string(),
                params_json: params_json.clone(),
                commit_policy: commit_policy.clone(),
                hop: 1,
                collection: target.collection.clone(),
                expected_range_id: target.expected_range_id,
                expected_epoch: target.expected_epoch,
                local_only: false,
                principal: caller.username.clone(),
                tenant: caller.tenant.clone(),
                role: caller
                    .role
                    .map(|role| role.as_str().to_owned())
                    .unwrap_or_default(),
                principal_tenant: caller.tenant.clone(),
                read_only,
                anonymous_request: caller.role.is_none(),
                read_preference: target.read_preference.clone(),
                max_lag_ms: max_lag_ms.unwrap_or(0),
                client_ip: caller
                    .client_ip
                    .filter(|_| caller.role.is_some())
                    .map(|ip| ip.to_string())
                    .unwrap_or_default(),
                ..Default::default()
            };
            let reply = match tokio::time::timeout(
                self.config.rpc_timeout,
                client.forward_query(self.decorate_outbound(req)),
            )
            .await
            {
                Ok(Ok(resp)) => resp.into_inner(),
                Ok(Err(status)) if is_message_too_large(&status) => {
                    return Err(StatelessRouterError::Upstream(answer_too_large(&status)));
                }
                Ok(Err(status)) => {
                    self.evict_channel(&target.grpc_addr);
                    return Err(StatelessRouterError::Unavailable(format!(
                        "forward_query to {} failed: {status}",
                        target.grpc_addr
                    )));
                }
                Err(_) => {
                    self.evict_channel(&target.grpc_addr);
                    return Err(StatelessRouterError::Unavailable(format!(
                        "forward_query to {} timed out",
                        target.grpc_addr
                    )));
                }
            };
            if reply.ok {
                return forward_reply_to_json(&reply);
            }
            if !reply.moved_json.is_empty() {
                if let Ok(moved) = decode_moved_redirect(&reply.moved_json) {
                    crate::bail_if!(
                        moved.reason.trim().eq_ignore_ascii_case("transaction")
                            || attempt >= 1
                            || !is_read_only_allowed_sql(sql),
                        StatelessRouterError::Moved(MovedRedirect {
                            owner_addr: String::new(),
                            ..moved
                        })
                    );
                    self.refresh_topology()
                        .await
                        .map_err(StatelessRouterError::Unavailable)?;
                    target = resolve()?;
                    continue;
                }
            }
            crate::bail_if!(
                reply.error.to_ascii_lowercase().contains("read-only")
                    || reply.error.to_ascii_lowercase().contains("read only"),
                StatelessRouterError::ReadOnly(reply.error)
            );
            return Err(StatelessRouterError::Upstream(if reply.error.is_empty() {
                "upstream data node rejected forwarded query".to_string()
            } else {
                reply.error
            }));
        }
        Err(StatelessRouterError::Unavailable(
            "router forwarding retry budget exhausted".to_string(),
        ))
    }
    pub fn build_http_router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/health/live", get(http_health_live))
            .route("/health/startup", get(http_health_live))
            .route("/health/ready", get(http_health_ready))
            .route("/health", get(http_health_ready))
            .route("/cluster/topology", get(http_cluster_topology))
            .route("/query", post(http_query))
            .route(
                "/kv/{collection}/{key}",
                get(http_kv_get).put(http_kv_put).delete(http_kv_delete),
            )
            .with_state(Arc::clone(self))
    }
    pub async fn serve_http(self: Arc<Self>, listener: TcpListener) -> Result<(), String> {
        let app = self.build_http_router();
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .map_err(|err| format!("stateless router HTTP server: {err}"))
    }
    pub async fn serve_redwire(self: Arc<Self>, listener: TcpListener) -> Result<(), String> {
        loop {
            let (socket, peer) = listener
                .accept()
                .await
                .map_err(|err| format!("stateless router RedWire accept: {err}"))?;
            let _ = socket.set_nodelay(true);
            let router = Arc::clone(&self);
            tokio::spawn(async move {
                if let Err(err) = handle_redwire_connection(router, socket, peer).await {
                    tracing::debug!(
                        target: "reddb::cluster::stateless_router",
                        peer = %peer,
                        error = %err,
                        "stateless router RedWire session closed"
                    );
                }
            });
        }
    }
}

fn is_valid_inventory_digest(digest: &str) -> bool {
    digest.len() == INVENTORY_DIGEST_HEX_LEN && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_inventory_mismatch_status(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::PermissionDenied
        && status.message().contains("cluster inventory mismatch")
}

fn normalize_grpc_addr(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

fn is_read_only_allowed_sql(sql: &str) -> bool {
    let _guard = crate::runtime::execution_context::SessionReadOnlyGuard::install(true);
    crate::runtime::query_request::check_session_read_only_sql(sql, None).is_ok()
}

fn parse_routing_statement(sql: &str, params_json: &[u8]) -> Option<QueryExpr> {
    let parsed = reddb_rql::modes::parse_multi(sql).ok()?;
    if params_json.is_empty() || matches!(parsed, QueryExpr::TransactionControl(_)) {
        return Some(parsed);
    }
    let json: Vec<JsonValue> = serde_json::from_slice(params_json).ok()?;
    let params = json
        .into_iter()
        .map(|v| {
            Some(match v {
                JsonValue::Null => Value::Null,
                JsonValue::Bool(v) => Value::Boolean(v),
                JsonValue::String(v) => Value::text(v),
                JsonValue::Number(v) => v
                    .as_i64()
                    .map(Value::Integer)
                    .or_else(|| v.as_u64().map(Value::UnsignedInteger))
                    .or_else(|| v.as_f64().map(Value::Float))?,
                _ => return None,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    crate::storage::query::user_params::bind(&parsed, &params).ok()
}

fn routing_key(
    statement: &QueryExpr,
    topology: &ClusterTopologyReply,
) -> Option<(String, Vec<u8>)> {
    use crate::cluster::live_coordinator::value_to_shard_key_bytes;
    fn matches_column(field: &FieldRef, name: &str) -> bool {
        matches!(field, FieldRef::TableColumn { column, .. } if column.eq_ignore_ascii_case(name))
    }
    fn equality<'a>(expr: &'a Expr, column: &str) -> Option<&'a Value> {
        match expr {
            Expr::BinaryOp {
                op: BinOp::Eq,
                lhs,
                rhs,
                ..
            } => match (&**lhs, &**rhs) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. })
                | (Expr::Literal { value, .. }, Expr::Column { field, .. })
                    if matches_column(field, column) =>
                {
                    Some(value)
                }
                _ => None,
            },
            Expr::BinaryOp {
                op: BinOp::And,
                lhs,
                rhs,
                ..
            } => equality(lhs, column).or_else(|| equality(rhs, column)),
            _ => None,
        }
    }
    fn filter_key<'a>(filter: &'a Filter, column: &str) -> Option<&'a Value> {
        match filter {
            Filter::Compare {
                field,
                op: CompareOp::Eq,
                value,
            } if matches_column(field, column) => Some(value),
            Filter::And(lhs, rhs) => filter_key(lhs, column).or_else(|| filter_key(rhs, column)),
            _ => None,
        }
    }
    let column = |name: &str| {
        topology
            .ranges
            .iter()
            .find(|r| {
                r.collection == name && r.shard_key_mode == "hash" && !r.shard_column.is_empty()
            })
            .map(|r| r.shard_column.as_str())
    };
    let point = |name: &str, expr: Option<&Expr>, filter: Option<&Filter>| {
        let col = column(name)?;
        let value = match expr {
            Some(expr) => equality(expr, col)?,
            None => filter_key(filter?, col)?,
        };
        (!matches!(value, Value::Null)).then(|| (name.to_owned(), value_to_shard_key_bytes(value)))
    };
    match statement {
        QueryExpr::Table(q) => point(&q.table, q.where_expr.as_ref(), q.filter.as_ref()),
        QueryExpr::Update(q) if q.source.is_none() => {
            point(&q.table, q.where_expr.as_ref(), q.filter.as_ref())
        }
        QueryExpr::Delete(q) => point(&q.table, q.where_expr.as_ref(), q.filter.as_ref()),
        QueryExpr::Insert(q) if q.source.is_none() => {
            let col = column(&q.table)?;
            let idx = if q.columns.is_empty() {
                0
            } else {
                q.columns.iter().position(|v| v.eq_ignore_ascii_case(col))?
            };
            let value = match q.values.as_slice() {
                [row] => row.get(idx)?,
                [] if q.value_exprs.len() == 1 => match q.value_exprs[0].get(idx)? {
                    Expr::Literal { value, .. } => value,
                    _ => return None,
                },
                _ => return None,
            };
            (!matches!(value, Value::Null))
                .then(|| (q.table.clone(), value_to_shard_key_bytes(value)))
        }
        QueryExpr::KvCommand(
            KvCommand::Get {
                collection, key, ..
            }
            | KvCommand::Put {
                collection, key, ..
            }
            | KvCommand::Delete {
                collection, key, ..
            }
            | KvCommand::Incr {
                collection, key, ..
            }
            | KvCommand::Cas {
                collection, key, ..
            },
        ) => Some((collection.clone(), key.as_bytes().to_vec())),
        _ => None,
    }
}

fn cached_topology_to_json(cached: &CachedTopology) -> JsonValue {
    let reply = &cached.reply;
    let peers: Vec<JsonValue> = reply
        .peers
        .iter()
        .map(|p| {
            json!({
                "node_id": p.node_id,
                "is_witness": p.is_witness,
            })
        })
        .collect();
    let mut collections: Vec<&String> = cached.ranges_by_collection.keys().collect();
    collections.sort();
    let mut ranges: Vec<JsonValue> = Vec::new();
    for coll in collections {
        if let Some(entries) = cached.ranges_by_collection.get(coll) {
            for r in entries {
                let mirror_states: Vec<JsonValue> = r
                    .hot_mirror_states
                    .iter()
                    .map(|m| {
                        json!({
                            "node_id": m.node_id,
                            "applied_lsn": m.applied_lsn,
                            "lag_ms": m.lag_ms,
                            "healthy": m.healthy,
                        })
                    })
                    .collect();
                let mut obj = serde_json::Map::new();
                obj.insert("collection".into(), JsonValue::String(r.collection.clone()));
                obj.insert("range_id".into(), JsonValue::from(r.range_id));
                obj.insert(
                    "shard_key_mode".into(),
                    JsonValue::String(r.shard_key_mode.clone()),
                );
                obj.insert("slot_start".into(), JsonValue::from(r.slot_start));
                obj.insert("slot_end".into(), JsonValue::from(r.slot_end));
                if let Some(lo) = &r.lower_bound {
                    obj.insert(
                        "lower_bound_hex".into(),
                        JsonValue::String(encode_hex_bytes(lo)),
                    );
                }
                if let Some(hi) = &r.upper_bound {
                    obj.insert(
                        "upper_bound_hex".into(),
                        JsonValue::String(encode_hex_bytes(hi)),
                    );
                }
                if let Some(pid) = &r.logical_partition_id {
                    obj.insert(
                        "logical_partition_id".into(),
                        JsonValue::String(pid.clone()),
                    );
                }
                obj.insert("owner_id".into(), JsonValue::String(r.owner_id.clone()));
                obj.insert("hot_mirror_replicas".into(), json!(r.hot_mirror_replicas));
                obj.insert("hot_mirror_states".into(), JsonValue::Array(mirror_states));
                obj.insert(
                    "owner_applied_lsn".into(),
                    JsonValue::from(r.owner_applied_lsn),
                );
                obj.insert("ownership_epoch".into(), JsonValue::from(r.ownership_epoch));
                obj.insert("catalog_version".into(), JsonValue::from(r.catalog_version));
                obj.insert(
                    "shard_column".into(),
                    JsonValue::String(r.shard_column.clone()),
                );
                ranges.push(JsonValue::Object(obj));
            }
        }
    }
    json!({
        "ok": true,
        "role": "router",
        "cluster_id": reply.cluster_id,
        "supervisor_term": reply.supervisor_term,
        "catalog_version": reply.catalog_version,
        "supervisor_leader_id": reply.supervisor_leader_id,
        "peers": peers,
        "ranges": ranges,
    })
}

fn topology_reply_to_json(reply: &ClusterTopologyReply) -> JsonValue {
    let peers: Vec<JsonValue> = reply
        .peers
        .iter()
        .map(|p| {
            json!({
                "node_id": p.node_id,
                "is_witness": p.is_witness,
            })
        })
        .collect();
    let ranges: Vec<JsonValue> = reply
        .ranges
        .iter()
        .map(|r| {
            let mirror_states: Vec<JsonValue> = r
                .hot_mirror_states
                .iter()
                .map(|m| {
                    json!({
                        "node_id": m.node_id,
                        "applied_lsn": m.applied_lsn,
                        "lag_ms": m.lag_ms,
                        "healthy": m.healthy,
                    })
                })
                .collect();
            json!({
                "collection": r.collection,
                "range_id": r.range_id,
                "shard_key_mode": r.shard_key_mode,
                "slot_start": r.slot_start,
                "slot_end": r.slot_end,
                "owner_id": r.owner_id,
                "hot_mirror_replicas": r.hot_mirror_replicas,
                "hot_mirror_states": mirror_states,
                "owner_applied_lsn": r.owner_applied_lsn,
                "ownership_epoch": r.ownership_epoch,
                "catalog_version": r.catalog_version,
                "shard_column": r.shard_column,
            })
        })
        .collect();
    json!({
        "ok": true,
        "role": "router",
        "cluster_id": reply.cluster_id,
        "supervisor_term": reply.supervisor_term,
        "catalog_version": reply.catalog_version,
        "supervisor_leader_id": reply.supervisor_leader_id,
        "peers": peers,
        "ranges": ranges,
    })
}

fn forward_reply_to_json(reply: &ClusterForwardReply) -> Result<JsonValue, StatelessRouterError> {
    #[derive(Deserialize)]
    struct ForwardRows {
        columns: Vec<String>,
        rows: Vec<serde_json::Map<String, JsonValue>>,
    }
    let data: ForwardRows = serde_json::from_slice(&reply.rows_json).map_err(|_| {
        StatelessRouterError::Unavailable("invalid result from cluster peer".into())
    })?;
    let records: Vec<JsonValue> = data
        .rows
        .iter()
        .map(|row| json!({ "values": row }))
        .collect();
    assert_eq!(
        records.len(),
        data.rows.len(),
        "invariant: result.records length must match rows length"
    );
    Ok(json!({
        "ok": true,
        "statement": reply.statement_type,
        "affected": reply.affected,
        "affected_rows": reply.affected,
        "columns": data.columns,
        "rows": data.rows,
        "result": {
            "columns": data.columns,
            "records": records,
        },
        "bookmark": if reply.bookmark.is_empty() { JsonValue::Null } else { JsonValue::String(reply.bookmark.clone()) },
    }))
}

fn json_body(value: JsonValue) -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        value.to_string(),
    )
}

fn router_error_response(err: StatelessRouterError) -> Response {
    match err {
        StatelessRouterError::Unauthorized => (
            StatusCode::UNAUTHORIZED,
            json_body(
                json!({"ok":false,"error_code":"unauthorized","error":"authentication required"}),
            ),
        )
            .into_response(),
        StatelessRouterError::ReadOnly(msg) => (
            StatusCode::FORBIDDEN,
            json_body(json!({ "ok": false, "error_code": "read_only", "error": msg })),
        )
            .into_response(),
        StatelessRouterError::Moved(moved) => (
            StatusCode::MISDIRECTED_REQUEST,
            json_body(json!({
                "ok": false,
                "error_code": "moved",
                "error": moved.reason,
                "collection": moved.collection,
                "range_id": moved.range_id,
                "slot": moved.slot,
                "ownership_epoch": moved.ownership_epoch,
                "catalog_version": moved.catalog_version,
                "reason": moved.reason,
            })),
        )
            .into_response(),
        StatelessRouterError::Unavailable(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            json_body(
                json!({ "ok": false, "error_code": "unavailable", "error": "cluster unavailable" }),
            ),
        )
            .into_response(),
        StatelessRouterError::InvalidRequest(msg) => (
            StatusCode::BAD_REQUEST,
            json_body(json!({ "ok": false, "error_code": "invalid_request", "error": msg })),
        )
            .into_response(),
        StatelessRouterError::Upstream(msg) => (
            StatusCode::BAD_REQUEST,
            json_body(json!({ "ok": false, "error_code": "engine_error", "error": msg })),
        )
            .into_response(),
    }
}

fn header_bool(headers: &HeaderMap, name: &str) -> Option<bool> {
    let raw = headers.get(name)?.to_str().ok()?.trim();
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn header_u64(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers.get(name)?.to_str().ok()?.trim().parse::<u64>().ok()
}

async fn http_health_live(State(router): State<Arc<StatelessRouterNode>>) -> Response {
    (
        StatusCode::OK,
        json_body(json!({
            "ok": true,
            "live": true,
            "role": "router",
            "stateless": true,
            "node_id": router.config.node_id,
        })),
    )
        .into_response()
}

async fn http_health_ready(State(router): State<Arc<StatelessRouterNode>>) -> Response {
    if router.is_ready() {
        (
            StatusCode::OK,
            json_body(json!({
                "ok": true,
                "ready": true,
                "role": "router",
                "stateless": true,
                "node_id": router.config.node_id,
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json_body(json!({
                "ok": false,
                "ready": false,
                "role": "router",
                "stateless": true,
                "reason": "awaiting initial cluster topology",
            })),
        )
            .into_response()
    }
}

async fn http_cluster_topology(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = router.http_caller(&headers, &extensions).await {
        return router_error_response(err);
    }
    match router.cached_topology_json() {
        Some(payload) => (StatusCode::OK, json_body(payload)).into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            json_body(json!({
                "ok": false,
                "error_code": "unavailable",
                "error": "cluster topology not yet loaded",
            })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
struct HttpQueryPayload {
    query: String,
    #[serde(default)]
    params: Option<Vec<JsonValue>>,
    #[serde(default)]
    commit_policy: Option<String>,
    #[serde(default)]
    collection: Option<String>,
    #[serde(default)]
    shard_key: Option<String>,
}

async fn http_query(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let body = match serde_json::from_slice::<HttpQueryPayload>(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(err.to_string()))
        }
    };
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    let read_only = header_bool(&headers, "x-reddb-read-only").unwrap_or(false);
    let max_lag_ms = header_u64(&headers, "x-reddb-max-lag-ms");
    let allow_primary_fallback =
        header_bool(&headers, "x-reddb-allow-primary-fallback").unwrap_or(false);
    let params_json = match body.params {
        Some(params) if !params.is_empty() => serde_json::to_vec(&params).unwrap_or_default(),
        _ => Vec::new(),
    };
    match router
        .forward_sql(
            &caller,
            &body.query,
            params_json,
            body.commit_policy.as_deref(),
            body.collection.as_deref(),
            body.shard_key.as_deref().map(str::as_bytes),
            read_only,
            max_lag_ms,
            allow_primary_fallback,
        )
        .await
    {
        Ok(reply) => (StatusCode::OK, json_body(reply)).into_response(),
        Err(err) => router_error_response(err),
    }
}

fn validate_kv_ident(ident: &str) -> Result<(), StatelessRouterError> {
    crate::bail_if!(
        ident.is_empty()
            || !ident
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.'),
        StatelessRouterError::InvalidRequest(format!("invalid KV identifier '{ident}'"))
    );
    Ok(())
}

async fn http_kv_get(
    State(router): State<Arc<StatelessRouterNode>>,
    Path((collection, key)): Path<(String, String)>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = validate_kv_ident(&collection).and_then(|_| validate_kv_ident(&key)) {
        return router_error_response(err);
    }
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    let read_only = header_bool(&headers, "x-reddb-read-only").unwrap_or(false);
    let max_lag_ms = header_u64(&headers, "x-reddb-max-lag-ms");
    let allow_primary_fallback =
        header_bool(&headers, "x-reddb-allow-primary-fallback").unwrap_or(false);
    let sql = format!("KV GET \"{collection}\".'{key}'");
    match router
        .forward_sql(
            &caller,
            &sql,
            Vec::new(),
            None,
            Some(&collection),
            Some(key.as_bytes()),
            read_only,
            max_lag_ms,
            allow_primary_fallback,
        )
        .await
    {
        Ok(reply) => (StatusCode::OK, json_body(reply)).into_response(),
        Err(err) => router_error_response(err),
    }
}

#[derive(Debug, Deserialize)]
struct HttpKvPutPayload {
    value: JsonValue,
}

async fn http_kv_put(
    State(router): State<Arc<StatelessRouterNode>>,
    Path((collection, key)): Path<(String, String)>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let body = match serde_json::from_slice::<HttpKvPutPayload>(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(err.to_string()))
        }
    };
    if let Err(err) = validate_kv_ident(&collection).and_then(|_| validate_kv_ident(&key)) {
        return router_error_response(err);
    }
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    let read_only = header_bool(&headers, "x-reddb-read-only").unwrap_or(false);
    let literal = match &body.value {
        JsonValue::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => other.to_string(),
    };
    let sql = format!("KV PUT \"{collection}\".'{key}' = {literal}");
    match router
        .forward_sql(
            &caller,
            &sql,
            Vec::new(),
            None,
            Some(&collection),
            Some(key.as_bytes()),
            read_only,
            None,
            true,
        )
        .await
    {
        Ok(reply) => (StatusCode::OK, json_body(reply)).into_response(),
        Err(err) => router_error_response(err),
    }
}

async fn http_kv_delete(
    State(router): State<Arc<StatelessRouterNode>>,
    Path((collection, key)): Path<(String, String)>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = validate_kv_ident(&collection).and_then(|_| validate_kv_ident(&key)) {
        return router_error_response(err);
    }
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    let read_only = header_bool(&headers, "x-reddb-read-only").unwrap_or(false);
    let sql = format!("KV DELETE \"{collection}\".'{key}'");
    match router
        .forward_sql(
            &caller,
            &sql,
            Vec::new(),
            None,
            Some(&collection),
            Some(key.as_bytes()),
            read_only,
            None,
            true,
        )
        .await
    {
        Ok(reply) => (StatusCode::OK, json_body(reply)).into_response(),
        Err(err) => router_error_response(err),
    }
}

async fn read_redwire_frame(socket: &mut TcpStream) -> Result<Option<Frame>, String> {
    match read_frame_async(socket).await {
        Ok(frame) => Ok(Some(frame)),
        Err(RedWireIoError::Io(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
        Err(err) => Err(format!("read RedWire frame: {err}")),
    }
}

async fn write_redwire_frame(socket: &mut TcpStream, frame: &Frame) -> Result<(), String> {
    write_frame_async(socket, frame)
        .await
        .map_err(|err| format!("write RedWire frame: {err}"))
}

fn redwire_param_to_json(param: &RedWireParamValue) -> JsonValue {
    match param {
        RedWireParamValue::Null => JsonValue::Null,
        RedWireParamValue::Bool(b) => JsonValue::Bool(*b),
        RedWireParamValue::Int(i) => JsonValue::Number((*i).into()),
        RedWireParamValue::Float(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        RedWireParamValue::Text(s) => JsonValue::String(s.clone()),
        RedWireParamValue::Bytes(b) => JsonValue::Array(
            b.iter()
                .map(|byte| JsonValue::Number((*byte).into()))
                .collect(),
        ),
        RedWireParamValue::Vector(v) => JsonValue::Array(
            v.iter()
                .map(|f| {
                    serde_json::Number::from_f64(f64::from(*f))
                        .map(JsonValue::Number)
                        .unwrap_or(JsonValue::Null)
                })
                .collect(),
        ),
        RedWireParamValue::Json(raw) => serde_json::from_slice(raw)
            .unwrap_or_else(|_| JsonValue::String(String::from_utf8_lossy(raw).into_owned())),
        RedWireParamValue::Timestamp(ns) => JsonValue::Number((*ns).into()),
        RedWireParamValue::Uuid(bytes) => {
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            JsonValue::String(hex)
        }
    }
}

async fn handle_redwire_connection(
    router: Arc<StatelessRouterNode>,
    mut socket: TcpStream,
    peer: SocketAddr,
) -> Result<(), String> {
    let mut preamble = [0u8; 2];
    socket
        .read_exact(&mut preamble)
        .await
        .map_err(|err| format!("read RedWire preamble: {err}"))?;
    crate::bail_if!(
        preamble[0] != REDWIRE_MAGIC || preamble[1] != MAX_KNOWN_MINOR_VERSION,
        format!(
            "unsupported RedWire preamble {:02x} {:02x}",
            preamble[0], preamble[1]
        )
    );
    let Some(hello_frame) = read_redwire_frame(&mut socket).await? else {
        return Ok(());
    };
    crate::bail_if!(
        hello_frame.kind != MessageKind::Hello,
        format!("expected RedWire Hello, got {:?}", hello_frame.kind)
    );
    let hello = Hello::from_payload(&hello_frame.payload)
        .map_err(|err| format!("parse RedWire Hello: {err}"))?;
    let session_read_only = hello.read_only || (hello.features & FEATURE_READ_ONLY) != 0;
    let version = choose_hello_minor_version(&hello.versions)
        .ok_or_else(|| "no supported RedWire version".to_string())?;
    let Some(method) = hello
        .auth_methods
        .iter()
        .map(String::as_str)
        .find(|method| matches!(*method, "anonymous" | "bearer"))
    else {
        let failure = reddb_wire::redwire::build_auth_fail_frame(
            hello_frame.correlation_id,
            "unsupported authentication method",
        )
        .map_err(|err| err.to_string())?;
        return write_redwire_frame(&mut socket, &failure).await;
    };
    let ack = build_hello_ack_frame(
        hello_frame.correlation_id,
        version,
        method,
        ROUTER_REDWIRE_FEATURES,
        None,
    )
    .map_err(|err| err.to_string())?;
    write_redwire_frame(&mut socket, &ack).await?;
    let Some(auth_frame) = read_redwire_frame(&mut socket).await? else {
        return Ok(());
    };
    crate::bail_if!(
        auth_frame.kind != MessageKind::AuthResponse,
        format!("expected RedWire AuthResponse, got {:?}", auth_frame.kind)
    );
    let token = match method {
        "bearer" => {
            reddb_wire::redwire::handshake::parse_auth_response_bearer_token(&auth_frame.payload)
                .map(Some)
        }
        _ if auth_frame.payload.is_empty() => Ok(None),
        _ => Err("unexpected authentication payload".to_string()),
    };
    let result = match token {
        Ok(token) => router.authenticate(token.as_deref()).await,
        Err(_) => Err(StatelessRouterError::Unauthorized),
    };
    let Ok(mut caller) = result else {
        let failure = reddb_wire::redwire::build_auth_fail_frame(
            auth_frame.correlation_id,
            "authentication failed",
        )
        .map_err(|err| err.to_string())?;
        return write_redwire_frame(&mut socket, &failure).await;
    };
    caller.client_ip = Some(peer.ip());
    let auth_ok_body = reddb_wire::redwire::build_auth_ok_payload(
        &format!("router-{}", router.config.node_id),
        if caller.role.is_some() {
            &caller.username
        } else {
            "anonymous"
        },
        if session_read_only {
            "read"
        } else {
            caller.role.map(|r| r.as_str()).unwrap_or("write")
        },
        ROUTER_REDWIRE_FEATURES,
    );
    write_redwire_frame(
        &mut socket,
        &build_dispatch_reply_frame(auth_frame.correlation_id, MessageKind::AuthOk, auth_ok_body),
    )
    .await?;
    while let Some(frame) = read_redwire_frame(&mut socket).await? {
        match frame.kind {
            MessageKind::Bye => return Ok(()),
            MessageKind::Ping => {
                write_redwire_frame(
                    &mut socket,
                    &build_dispatch_reply_frame(
                        frame.correlation_id,
                        MessageKind::Pong,
                        Vec::new(),
                    ),
                )
                .await?;
            }
            MessageKind::Query | MessageKind::QueryWithParams => {
                let (sql, params_json, commit_policy) =
                    if frame.kind == MessageKind::QueryWithParams {
                        match decode_query_with_params_request(&frame.payload) {
                            Ok(req) => {
                                let pj = if req.params.is_empty() {
                                    Vec::new()
                                } else {
                                    let vals: Vec<JsonValue> =
                                        req.params.iter().map(redwire_param_to_json).collect();
                                    serde_json::to_vec(&vals).unwrap_or_default()
                                };
                                (req.sql, pj, req.options.commit_policy)
                            }
                            Err(err) => {
                                let err_frame = build_dispatch_reply_frame(
                                    frame.correlation_id,
                                    MessageKind::Error,
                                    format!("invalid QueryWithParams payload: {err}").into_bytes(),
                                );
                                write_redwire_frame(&mut socket, &err_frame).await?;
                                continue;
                            }
                        }
                    } else {
                        match String::from_utf8(frame.payload) {
                            Ok(s) => (s, Vec::new(), None),
                            Err(err) => {
                                let err_frame = build_dispatch_reply_frame(
                                    frame.correlation_id,
                                    MessageKind::Error,
                                    format!("invalid UTF-8 query: {err}").into_bytes(),
                                );
                                write_redwire_frame(&mut socket, &err_frame).await?;
                                continue;
                            }
                        }
                    };
                let reply_frame = match router
                    .forward_sql(
                        &caller,
                        &sql,
                        params_json,
                        commit_policy.as_deref(),
                        None,
                        None,
                        session_read_only,
                        None,
                        false,
                    )
                    .await
                {
                    Ok(reply) => {
                        let body = serde_json::to_vec(&reply).map_err(|err| err.to_string())?;
                        build_dispatch_reply_frame(frame.correlation_id, MessageKind::Result, body)
                    }
                    Err(StatelessRouterError::Moved(moved)) => {
                        reddb_wire::build_moved_redirect_frame(frame.correlation_id, &moved)
                    }
                    Err(StatelessRouterError::ReadOnly(msg)) => {
                        let body = serde_json::to_vec(&json!({
                            "code": "READ_ONLY",
                            "message": format!("read-only: {msg}"),
                        }))
                        .unwrap_or_default();
                        build_dispatch_reply_frame(frame.correlation_id, MessageKind::Error, body)
                    }
                    Err(StatelessRouterError::Unavailable(_)) => build_dispatch_reply_frame(
                        frame.correlation_id,
                        MessageKind::Error,
                        b"cluster unavailable".to_vec(),
                    ),
                    Err(err) => build_dispatch_reply_frame(
                        frame.correlation_id,
                        MessageKind::Error,
                        err.to_string().into_bytes(),
                    ),
                };
                write_redwire_frame(&mut socket, &reply_frame).await?;
            }
            other => {
                let err_frame = build_dispatch_reply_frame(
                    frame.correlation_id,
                    MessageKind::Error,
                    format!("stateless router does not support frame kind {other:?}").into_bytes(),
                );
                write_redwire_frame(&mut socket, &err_frame).await?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_grpc_proto::supervisor::red_db_supervisor_server::{
        RedDbSupervisor, RedDbSupervisorServer,
    };
    use reddb_grpc_proto::supervisor::*;
    use reddb_wire::redwire::build_request_frame;
    use tokio::io::AsyncWriteExt;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{Response as TonicResponse, Status, Streaming};
    struct MockDataNode {
        node_id: String,
        expected_secret: String,
        expected_inventory: Option<String>,
        topology: Arc<RwLock<ClusterTopologyReply>>,
        recorded_forwards: Arc<Mutex<Vec<ClusterForwardRequest>>>,
        recorded_forward_inventories: Arc<Mutex<Vec<Option<String>>>>,
        discover_calls: Arc<AtomicUsize>,
        moved_reason: Option<String>,
        killed: Arc<AtomicBool>,
    }
    #[tonic::async_trait]
    impl RedDbSupervisor for MockDataNode {
        type ReplicateRangeStreamStream = ReceiverStream<Result<ClusterRangeStreamAck, Status>>;
        async fn get_cluster_topology(
            &self,
            req: Request<ClusterTopologyRequest>,
        ) -> Result<TonicResponse<ClusterTopologyReply>, Status> {
            crate::bail_if!(
                self.killed.load(Ordering::Acquire),
                Status::unavailable("mock node killed")
            );
            if let Some(expected_inv) = &self.expected_inventory {
                let presented = req
                    .metadata()
                    .get("x-reddb-inventory")
                    .and_then(|v| v.to_str().ok());
                crate::bail_if!(
                    presented != Some(expected_inv.as_str()),
                    Status::permission_denied("cluster inventory mismatch")
                );
            }
            let auth = req
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            crate::bail_if!(
                auth != format!("Bearer {}", self.expected_secret),
                Status::permission_denied("invalid supervisor secret")
            );
            Ok(TonicResponse::new(self.topology.read().clone()))
        }
        async fn forward_query(
            &self,
            req: Request<ClusterForwardRequest>,
        ) -> Result<TonicResponse<ClusterForwardReply>, Status> {
            crate::bail_if!(
                self.killed.load(Ordering::Acquire),
                Status::unavailable("mock node killed")
            );
            let presented_inv = req
                .metadata()
                .get("x-reddb-inventory")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            self.recorded_forward_inventories
                .lock()
                .push(presented_inv.clone());
            if let Some(expected_inv) = &self.expected_inventory {
                crate::bail_if!(
                    presented_inv.as_deref() != Some(expected_inv.as_str()),
                    Status::permission_denied("cluster inventory mismatch")
                );
            }
            let auth = req
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            crate::bail_if!(
                auth != format!("Bearer {}", self.expected_secret),
                Status::permission_denied("invalid supervisor secret")
            );
            let body = req.into_inner();
            self.recorded_forwards.lock().push(body.clone());
            if let Some(reason) = &self.moved_reason {
                let moved = MovedRedirect {
                    slot: Some(5554),
                    collection: "orders".into(),
                    range_id: 1,
                    owner_addr: "127.0.0.1:59999".into(),
                    ownership_epoch: 9,
                    catalog_version: 9,
                    reason: reason.clone(),
                };
                return Ok(TonicResponse::new(ClusterForwardReply {
                    ok: false,
                    moved_json: reddb_wire::encode_moved_redirect(&moved),
                    error: format!("MOVED {}", moved.owner_addr),
                    ..Default::default()
                }));
            }
            let rows = serde_json::to_vec(&json!({
                "columns": ["served_by", "read_only", "read_preference", "sql"],
                "rows": [{
                    "served_by": self.node_id,
                    "read_only": body.read_only,
                    "read_preference": body.read_preference,
                    "sql": body.sql,
                }],
            }))
            .unwrap();
            Ok(TonicResponse::new(ClusterForwardReply {
                ok: true,
                statement_type: "SELECT".into(),
                affected: 0,
                rows_json: rows,
                bookmark: String::new(),
                error: String::new(),
                moved_json: Vec::new(),
                served_ranges: vec![body.expected_range_id],
            }))
        }
        async fn request_vote(
            &self,
            _: Request<SupervisorVoteRequest>,
        ) -> Result<TonicResponse<SupervisorVoteReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn heartbeat(
            &self,
            _: Request<SupervisorHeartbeatRequest>,
        ) -> Result<TonicResponse<SupervisorHeartbeatReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn exchange_signals(
            &self,
            _: Request<SupervisorSignalFrame>,
        ) -> Result<TonicResponse<SupervisorSignalReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn propose_control_plane_entry(
            &self,
            _: Request<SupervisorControlPlaneProposal>,
        ) -> Result<TonicResponse<SupervisorControlPlaneReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn coordinated_switchover(
            &self,
            _: Request<SupervisorSwitchoverRequest>,
        ) -> Result<TonicResponse<SupervisorSwitchoverReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn supervisor_status(
            &self,
            req: Request<SupervisorStatusRequest>,
        ) -> Result<TonicResponse<SupervisorStatusReply>, Status> {
            let Some(expected_inv) = &self.expected_inventory else {
                return Err(Status::unimplemented("mock"));
            };
            crate::bail_if!(
                self.killed.load(Ordering::Acquire),
                Status::unavailable("mock node killed")
            );
            let meta = req.metadata();
            let router_discover = meta.get("x-reddb-inventory").is_none()
                && meta
                    .get("x-reddb-inventory-only")
                    .is_some_and(|v| v.as_bytes() == b"1")
                && meta
                    .get("x-reddb-router-discover")
                    .is_some_and(|v| v.as_bytes() == b"1");
            crate::bail_if!(
                !router_discover,
                Status::permission_denied("cluster inventory mismatch")
            );
            self.discover_calls.fetch_add(1, Ordering::Relaxed);
            let auth = meta
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            crate::bail_if!(
                auth != format!("Bearer {}", self.expected_secret),
                Status::permission_denied("invalid supervisor bearer token")
            );
            let mut resp = TonicResponse::new(SupervisorStatusReply {
                node_id: self.node_id.clone(),
                profile: "data".into(),
                ..Default::default()
            });
            resp.metadata_mut().insert(
                "x-reddb-inventory",
                expected_inv
                    .parse()
                    .expect("invariant: valid test inventory digest"),
            );
            Ok(resp)
        }
        async fn replicate_range_batch(
            &self,
            _: Request<ClusterRangeBatchRequest>,
        ) -> Result<TonicResponse<ClusterRangeBatchReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn recover_range_wal(
            &self,
            _: Request<ClusterRangeWalRequest>,
        ) -> Result<TonicResponse<ClusterRangeWalReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn replicate_range_ddl(
            &self,
            _: Request<ClusterDdlSyncRequest>,
        ) -> Result<TonicResponse<ClusterDdlSyncReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn forward_bulk_insert(
            &self,
            _: Request<ClusterBulkForwardRequest>,
        ) -> Result<TonicResponse<ClusterBulkForwardReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn backfill_range(
            &self,
            _: Request<ClusterBackfillRangeRequest>,
        ) -> Result<TonicResponse<ClusterBackfillRangeReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn transfer_range(
            &self,
            _: Request<ClusterBackfillRangeRequest>,
        ) -> Result<TonicResponse<ClusterBackfillRangeReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn store_archive_shard(
            &self,
            _: Request<ClusterArchiveShardStoreRequest>,
        ) -> Result<TonicResponse<ClusterArchiveShardStoreReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn fetch_archive_shard(
            &self,
            _: Request<ClusterArchiveShardFetchRequest>,
        ) -> Result<TonicResponse<ClusterArchiveShardFetchReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn delete_archive_shard(
            &self,
            _: Request<ClusterArchiveShardDeleteRequest>,
        ) -> Result<TonicResponse<ClusterArchiveShardDeleteReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn export_range_archive(
            &self,
            _: Request<ClusterExportRangeArchiveRequest>,
        ) -> Result<TonicResponse<ClusterExportRangeArchiveReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn replicate_range_stream(
            &self,
            _: Request<Streaming<ClusterRangeStreamFrame>>,
        ) -> Result<TonicResponse<Self::ReplicateRangeStreamStream>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn probe_range_cursor(
            &self,
            _: Request<ClusterRangeCursorProbeRequest>,
        ) -> Result<TonicResponse<ClusterRangeCursorProbeReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
        async fn fetch_range_wal_tail(
            &self,
            _: Request<ClusterFetchRangeWalTailRequest>,
        ) -> Result<TonicResponse<ClusterFetchRangeWalTailReply>, Status> {
            Err(Status::unimplemented("mock"))
        }
    }
    async fn spawn_killable_mock_data_node(
        node_id: &str,
        secret: &str,
        topology: Arc<RwLock<ClusterTopologyReply>>,
        moved_reason: Option<String>,
    ) -> (
        String,
        Arc<Mutex<Vec<ClusterForwardRequest>>>,
        Arc<AtomicBool>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("");
        let addr = format!("http://{}", listener.local_addr().expect(""));
        let forwards = Arc::new(Mutex::new(Vec::new()));
        let killed = Arc::new(AtomicBool::new(false));
        let svc = MockDataNode {
            node_id: node_id.to_string(),
            expected_secret: secret.to_string(),
            expected_inventory: None,
            topology,
            recorded_forwards: Arc::clone(&forwards),
            recorded_forward_inventories: Arc::new(Mutex::new(Vec::new())),
            discover_calls: Arc::new(AtomicUsize::new(0)),
            moved_reason,
            killed: Arc::clone(&killed),
        };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(RedDbSupervisorServer::new(svc))
                .serve_with_incoming(incoming)
                .await;
        });
        (addr, forwards, killed)
    }
    async fn spawn_mock_data_node(
        node_id: &str,
        secret: &str,
        topology: Arc<RwLock<ClusterTopologyReply>>,
        moved_reason: Option<String>,
    ) -> (String, Arc<Mutex<Vec<ClusterForwardRequest>>>) {
        let (addr, forwards, _killed) =
            spawn_killable_mock_data_node(node_id, secret, topology, moved_reason).await;
        (addr, forwards)
    }
    #[test]
    fn b118e_forwarded_results_preserve_columns_and_reject_broken_envelopes() {
        let mut reply = ClusterForwardReply {
            ok: true,
            rows_json: br#"{"columns":["z","a"],"rows":[]}"#.to_vec(),
            ..Default::default()
        };
        assert_eq!(
            forward_reply_to_json(&reply).unwrap()["columns"],
            json!(["z", "a"])
        );
        reply.rows_json =
            br#"{"columns":["probe"],"rows":[{"probe":1}],"unsigned":[[0,"probe"]]}"#.to_vec();
        assert_eq!(
            forward_reply_to_json(&reply).unwrap()["rows"][0]["probe"],
            1
        );
        for bad in ["[]", "{}", "broken"] {
            reply.rows_json = bad.as_bytes().to_vec();
            assert!(forward_reply_to_json(&reply).is_err());
        }
    }
    #[test]
    fn b118e_routes_bound_point_queries_without_guessing_scatter_keys() {
        let topology = ClusterTopologyReply {
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                shard_column: "id".into(),
                shard_key_mode: "hash".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let key = |sql: &str, params: &[u8]| {
            let expr = parse_routing_statement(sql, params).expect(sql);
            routing_key(&expr, &topology)
        };
        let expected = Some(("orders".into(), b"42".to_vec()));
        assert_eq!(key("SELECT * FROM orders WHERE id = $1", b"[42]"), expected);
        assert_eq!(
            key("SELECT * FROM orders WHERE 42 = id AND price > 0", b""),
            expected
        );
        assert_eq!(
            key("INSERT INTO orders (price, id) VALUES (9, 42)", b""),
            expected
        );
        assert_eq!(key("DELETE FROM orders WHERE id = 42", b""), expected);
        assert_eq!(
            key("KV GET orders.sample", b""),
            Some(("orders".into(), b"sample".to_vec()))
        );
        assert_eq!(
            key("SELECT * FROM orders WHERE id = 1 OR id = 2", b""),
            None
        );
        assert_eq!(key("INSERT INTO orders (id) VALUES (1), (2)", b""), None);
        assert_eq!(key("SELECT * FROM orders WHERE price = 42", b""), None);
    }
    #[test]
    fn b118e_stateless_router_rejects_missing_supervisor_secret_fail_closed() {
        let cfg = StatelessRouterConfig {
            node_id: "router-0".into(),
            seed_peers: vec![ClusterPeerInfo::data(
                "node-0",
                "http://127.0.0.1:55055",
                "",
                "",
            )],
            shared_secret: None,
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(2),
            rpc_timeout: Duration::from_secs(5),
        };
        let err = StatelessRouterNode::new(cfg).err().expect("");
        assert!(err.contains("REDDB_SUPERVISOR_SHARED_SECRET"));
        let no_seeds = StatelessRouterConfig {
            node_id: "router-0".into(),
            seed_peers: Vec::new(),
            shared_secret: Some("s3cr3t".into()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(2),
            rpc_timeout: Duration::from_secs(5),
        };
        let err = StatelessRouterNode::new(no_seeds).err().expect("");
        assert!(err.contains("REDDB_CLUSTER_PEERS"));
    }
    #[tokio::test]
    async fn b118e_stateless_router_watches_topology_and_routes_owner_and_hot_mirror_read_only() {
        let secret = "b118e-shared-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (owner_addr, owner_forwards) =
            spawn_mock_data_node("node-owner", secret, Arc::clone(&shared_topo), None).await;
        let (mirror_addr, mirror_forwards) =
            spawn_mock_data_node("node-mirror", secret, Arc::clone(&shared_topo), None).await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "test-cluster".into(),
            supervisor_term: 3,
            catalog_version: 5,
            supervisor_leader_id: "node-owner".into(),
            supervisor_leader_addr: owner_addr.clone(),
            peers: vec![
                ClusterPeerEndpoint {
                    node_id: "node-owner".into(),
                    grpc_addr: owner_addr.clone(),
                    http_addr: "http://192.0.2.1:5000".to_string(),
                    redwire_addr: "192.0.2.1:5050".into(),
                    is_witness: false,
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "node-mirror".into(),
                    grpc_addr: mirror_addr.clone(),
                    http_addr: "http://192.0.2.2:5000".to_string(),
                    redwire_addr: "192.0.2.2:5050".into(),
                    is_witness: false,
                    ..Default::default()
                },
            ],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: 16_384,
                owner_id: "node-owner".into(),
                owner_grpc_addr: owner_addr.clone(),
                owner_http_addr: "http://192.0.2.1:5000".to_string(),
                owner_redwire_addr: "192.0.2.1:5050".into(),
                hot_mirror_replicas: vec!["node-mirror".to_string()],
                ownership_epoch: 2,
                catalog_version: 5,
                shard_column: "id".into(),
                hot_mirror_states: vec![ClusterTopologyMirror {
                    node_id: "node-mirror".into(),
                    grpc_addr: mirror_addr.clone(),
                    http_addr: "http://192.0.2.2:5000".to_string(),
                    redwire_addr: "192.0.2.2:5050".into(),
                    applied_lsn: 100,
                    lag_ms: 8,
                    healthy: true,
                }],
                owner_applied_lsn: 100,
                ..Default::default()
            }],
        };
        let bad_router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-bad".into(),
            seed_peers: vec![ClusterPeerInfo::data("node-owner", &owner_addr, "", "")],
            shared_secret: Some("wrong-secret".into()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("");
        assert!(bad_router.refresh_topology().await.is_err());
        assert!(!bad_router.is_ready());
        let auth_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let auth_addr = format!("http://{}", auth_listener.local_addr().unwrap());
        let auth = Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: false,
            ..Default::default()
        }));
        let token = auth
            .bootstrap("router-test", "test-password")
            .unwrap()
            .api_key
            .key;
        let data = crate::grpc::RedDBGrpcServer::with_options(
            crate::runtime::RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory())
                .unwrap(),
            crate::grpc::GrpcServerOptions::default(),
            auth,
        );
        tokio::spawn(async move {
            data.serve_on(auth_listener).await.unwrap();
        });
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-0".into(),
            seed_peers: vec![
                ClusterPeerInfo::data("auth", auth_addr, "", ""),
                ClusterPeerInfo::data("node-owner", &owner_addr, "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("");
        assert!(!router.is_ready());
        let topo = router.refresh_topology().await.expect("");
        assert!(router.is_ready());
        assert_eq!(topo.cluster_id, "test-cluster");
        let public_topology = topology_reply_to_json(&topo).to_string();
        assert!(!public_topology.contains("_addr"));
        assert!(!public_topology.contains("192.0.2."));
        assert!(matches!(
            router.authenticate(Some("invalid")).await,
            Err(StatelessRouterError::Unauthorized)
        ));
        let rw_reply = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO orders VALUES (1)",
                Vec::new(),
                Some("quorum"),
                None,
                None,
                false,
                None,
                true,
            )
            .await
            .expect("");
        assert_eq!(rw_reply["ok"], true);
        assert_eq!(owner_forwards.lock()[0].expected_range_id, 1);
        assert_eq!(owner_forwards.lock()[0].commit_policy, "quorum");
        assert_eq!(owner_forwards.lock().len(), 1);
        assert_eq!(mirror_forwards.lock().len(), 0);
        let ro_reply = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"tenant-1"),
                true,
                Some(50),
                false,
            )
            .await
            .expect("");
        assert_eq!(ro_reply["ok"], true);
        let rows = &ro_reply["rows"];
        assert_eq!(rows[0]["served_by"], "node-mirror");
        assert_eq!(rows[0]["read_only"], true);
        assert_eq!(rows[0]["read_preference"], "mirror_bounded");
        assert_eq!(owner_forwards.lock().len(), 1);
        assert_eq!(mirror_forwards.lock().len(), 1);
        let ro_write_err = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO orders VALUES (2)",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"tenant-1"),
                true,
                None,
                false,
            )
            .await
            .expect_err("write on read-only must fail closed");
        assert!(matches!(ro_write_err, StatelessRouterError::ReadOnly(_)));
        assert_eq!(owner_forwards.lock().len(), 1);
        let wire_listener = TcpListener::bind("127.0.0.1:0").await.expect("");
        let wire_addr = wire_listener.local_addr().expect("");
        let wire_router = Arc::clone(&router);
        let wire_task = tokio::spawn(async move {
            let _ = wire_router.serve_redwire(wire_listener).await;
        });
        let mut sock = TcpStream::connect(wire_addr).await.expect("");
        sock.write_all(&[REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION])
            .await
            .unwrap();
        let hello = build_request_frame(
            1,
            MessageKind::Hello,
            serde_json::to_vec(&json!({
                "versions": [1],
                "auth_methods": ["anonymous"],
                "features": FEATURE_READ_ONLY,
                "read_only": true,
                "client_name": "b118e-test"
            }))
            .unwrap(),
        )
        .unwrap();
        write_redwire_frame(&mut sock, &hello).await.unwrap();
        let ack = read_redwire_frame(&mut sock).await.unwrap().unwrap();
        assert_eq!(ack.kind, MessageKind::HelloAck);
        write_redwire_frame(
            &mut sock,
            &build_request_frame(2, MessageKind::AuthResponse, Vec::new()).unwrap(),
        )
        .await
        .unwrap();
        let auth_ok = read_redwire_frame(&mut sock).await.unwrap().unwrap();
        assert_eq!(auth_ok.kind, MessageKind::AuthOk);
        write_redwire_frame(
            &mut sock,
            &build_request_frame(
                3,
                MessageKind::Query,
                b"SELECT * FROM orders WHERE id = 42".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let qres = read_redwire_frame(&mut sock).await.unwrap().unwrap();
        assert_eq!(qres.kind, MessageKind::Result);
        let qjson: JsonValue = serde_json::from_slice(&qres.payload).unwrap();
        assert_eq!(qjson["rows"][0]["served_by"], "node-mirror");
        assert_eq!(qjson["rows"][0]["read_only"], true);
        assert_eq!(mirror_forwards.lock().last().unwrap().expected_range_id, 1);
        write_redwire_frame(
            &mut sock,
            &build_request_frame(
                4,
                MessageKind::Query,
                b"INSERT INTO orders VALUES (9)".to_vec(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let err_frame = read_redwire_frame(&mut sock).await.unwrap().unwrap();
        assert_eq!(err_frame.kind, MessageKind::Error);
        let err_text = String::from_utf8_lossy(&err_frame.payload);
        assert!(err_text.contains("READ_ONLY"));
        assert_eq!(owner_forwards.lock().len(), 1);
        wire_task.abort();
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        headers.insert("x-reddb-read-only", "true".parse().unwrap());
        let response = http_kv_get(
            State(router.clone()),
            Path(("orders".into(), "tenant-1".into())),
            headers.clone(),
            Default::default(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let last = mirror_forwards.lock().last().unwrap().clone();
        assert!(matches!(
            parse_routing_statement(&last.sql, &last.params_json),
            Some(QueryExpr::KvCommand(KvCommand::Get { collection, key, .. }))
                if collection == "orders" && key == "tenant-1"
        ));
        assert_eq!(last.principal, "router-test");
        assert_eq!(last.role, "admin");
        assert!(!last.anonymous_request);
        assert!(last.read_only);
        assert_eq!(last.client_ip, "");
        let http_listener = TcpListener::bind("127.0.0.1:0").await.expect("");
        let http_addr = http_listener.local_addr().expect("");
        let http_task = tokio::spawn(Arc::clone(&router).serve_http(http_listener));
        let mut http = TcpStream::connect(http_addr).await.expect("");
        http.write_all(
            [
                "GET /kv/orders/tenant-1 HTTP/1.1",
                "host: router",
                "connection: close",
                &format!("authorization: Bearer {token}"),
                "x-reddb-read-only: true",
                "x-forwarded-for: 203.0.113.9",
                "\r\n",
            ]
            .join("\r\n")
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut reply = Vec::new();
        http.read_to_end(&mut reply).await.unwrap();
        assert!(reply.starts_with(b"HTTP/1.1 200"));
        assert_eq!(
            mirror_forwards.lock().last().unwrap().client_ip,
            "127.0.0.1"
        );
        http_task.abort();
        let forwarded = mirror_forwards.lock().len();
        headers.insert("authorization", "Bearer invalid".parse().unwrap());
        let denied = http_kv_get(
            State(router.clone()),
            Path(("orders".into(), "tenant-1".into())),
            headers,
            Default::default(),
        )
        .await;
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(mirror_forwards.lock().len(), forwarded);
        for (value, wanted) in [
            (Some("Bearer invalid".to_string()), StatusCode::UNAUTHORIZED),
            (Some(format!("Bearer {token}")), StatusCode::OK),
            (None, StatusCode::OK),
        ] {
            let mut headers = HeaderMap::new();
            if let Some(value) = &value {
                headers.insert("authorization", value.parse().unwrap());
            }
            let answer =
                http_cluster_topology(State(router.clone()), headers, Default::default()).await;
            assert_eq!(answer.status(), wanted);
        }
        assert!(matches!(
            Caller::from_whoami(&json!({"authenticated": false, "denied": true}), false),
            Err(StatelessRouterError::Unauthorized)
        ));
        shared_topo.write().ranges[0].hot_mirror_states[0].healthy = false;
        let watcher = router.spawn_topology_watcher();
        tokio::time::timeout(Duration::from_secs(5), async {
            while router
                .select_target(Some("orders"), Some(b"tenant-1"), true, None, false)
                .is_ok()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("");
        watcher.abort();
        assert_eq!(owner_forwards.lock().len(), 1);
    }
    #[tokio::test]
    async fn b118e_stateless_router_moved_transaction_is_terminal_and_non_retryable() {
        let secret = "b118e-tx-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (owner_addr, owner_forwards) = spawn_mock_data_node(
            "node-owner",
            secret,
            Arc::clone(&shared_topo),
            Some("transaction".to_string()),
        )
        .await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "tx-cluster".into(),
            supervisor_term: 1,
            catalog_version: 1,
            supervisor_leader_id: "node-owner".into(),
            supervisor_leader_addr: owner_addr.clone(),
            peers: vec![ClusterPeerEndpoint {
                node_id: "node-owner".into(),
                grpc_addr: owner_addr.clone(),
                http_addr: "http://192.0.2.1:5000".to_string(),
                redwire_addr: "192.0.2.1:5050".into(),
                is_witness: false,
                ..Default::default()
            }],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: 16_384,
                owner_id: "node-owner".into(),
                owner_grpc_addr: owner_addr.clone(),
                owner_http_addr: "http://192.0.2.1:5000".to_string(),
                owner_redwire_addr: "192.0.2.1:5050".into(),
                hot_mirror_replicas: Vec::new(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
                hot_mirror_states: Vec::new(),
                owner_applied_lsn: 10,
                ..Default::default()
            }],
        };
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-tx".into(),
            seed_peers: vec![ClusterPeerInfo::data("node-owner", &owner_addr, "", "")],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("");
        router.refresh_topology().await.expect("");
        let err = router
            .forward_sql(
                &Caller::default(),
                "SELECT 1",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"orders:1001"),
                false,
                None,
                true,
            )
            .await
            .expect_err("MOVED reason=transaction must be terminal");
        assert!(matches!(err, StatelessRouterError::Moved(ref m) if m.reason == "transaction"));
        assert_eq!(owner_forwards.lock().len(), 1);
    }
    #[test]
    fn ordered_range_routing_supports_open_bounds_composite_prefixes_and_half_open_boundaries() {
        use crate::cluster::partitioning::encode_partition_key_prefix;
        const HOUR_NS: i64 = 3_600_000_000_000;
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-ordered".into(),
            seed_peers: vec![ClusterPeerInfo::data(
                "node-a",
                "http://127.0.0.1:55101",
                "",
                "",
            )],
            shared_secret: Some("ordered-secret".into()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("");
        let eu_h_neg = encode_partition_key_prefix(Some("eu"), Some(-HOUR_NS), Some(0));
        let eu_h0 = encode_partition_key_prefix(Some("eu"), Some(0), Some(0));
        let us_h0 = encode_partition_key_prefix(Some("us"), Some(0), Some(0));
        let routes = vec![
            CachedRouterRange {
                collection: "metrics".into(),
                range_id: 30,
                shard_key_mode: "ordered".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                lower_bound: Some(us_h0.clone()),
                upper_bound: None,
                logical_partition_id: Some("us:h0".into()),
                owner_id: "node-us".into(),
                owner_grpc_addr: "http://127.0.0.1:55103".to_string(),
                hot_mirror_replicas: vec!["node-us-ro".to_string()],
                hot_mirror_states: vec![CachedRouterMirror {
                    node_id: "node-us-ro".into(),
                    grpc_addr: "http://127.0.0.1:55113".to_string(),
                    applied_lsn: 500,
                    lag_ms: 12,
                    healthy: true,
                }],
                owner_applied_lsn: 500,
                ownership_epoch: 3,
                catalog_version: 10,
                shard_column: "pk".into(),
            },
            CachedRouterRange {
                collection: "metrics".into(),
                range_id: 10,
                shard_key_mode: "ordered".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                lower_bound: None,
                upper_bound: Some(eu_h0.clone()),
                logical_partition_id: Some("eu:pre-epoch".into()),
                owner_id: "node-eu-old".into(),
                owner_grpc_addr: "http://127.0.0.1:55101".to_string(),
                hot_mirror_replicas: Vec::new(),
                hot_mirror_states: Vec::new(),
                owner_applied_lsn: 100,
                ownership_epoch: 1,
                catalog_version: 10,
                shard_column: "pk".into(),
            },
            CachedRouterRange {
                collection: "metrics".into(),
                range_id: 20,
                shard_key_mode: "ordered".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                lower_bound: Some(eu_h0.clone()),
                upper_bound: Some(us_h0.clone()),
                logical_partition_id: Some("eu:h0".into()),
                owner_id: "node-eu-cur".into(),
                owner_grpc_addr: "http://127.0.0.1:55102".to_string(),
                hot_mirror_replicas: Vec::new(),
                hot_mirror_states: Vec::new(),
                owner_applied_lsn: 200,
                ownership_epoch: 2,
                catalog_version: 10,
                shard_column: "pk".into(),
            },
        ];
        router
            .install_collection_routes("metrics", routes)
            .expect("");
        assert!(router.is_ready());
        for key in [b"".as_slice(), eu_h_neg.as_slice()] {
            let target = router
                .select_target(Some("metrics"), Some(key), false, None, true)
                .expect("");
            assert_eq!(target.node_id, "node-eu-old");
            assert_eq!(target.expected_range_id, 10);
            assert_eq!(target.expected_epoch, 1);
        }
        let at_eu_h0 = router
            .select_target(Some("metrics"), Some(&eu_h0), false, None, true)
            .expect("");
        assert_eq!(at_eu_h0.node_id, "node-eu-cur");
        assert_eq!(at_eu_h0.expected_range_id, 20);
        assert_eq!(
            router
                .route_range_for_key("metrics", &eu_h0)
                .and_then(|r| r.logical_partition_id),
            Some("eu:h0".to_string())
        );
        let eu_late = encode_partition_key_prefix(Some("eu"), Some(HOUR_NS), Some(16_383));
        assert_eq!(
            router
                .select_target(Some("metrics"), Some(&eu_late), false, None, true)
                .expect("")
                .expected_range_id,
            20
        );
        let at_us_h0 = router
            .select_target(Some("metrics"), Some(&us_h0), false, None, true)
            .expect("");
        assert_eq!(at_us_h0.node_id, "node-us");
        assert_eq!(at_us_h0.expected_range_id, 30);
        assert_eq!(at_us_h0.expected_epoch, 3);
        let mirror = router
            .select_target(Some("metrics"), Some(&us_h0), true, Some(25), false)
            .expect("");
        assert!(mirror.is_mirror);
        assert_eq!(mirror.node_id, "node-us-ro");
        assert_eq!(mirror.read_preference, "mirror_bounded");
        let lag_err = router
            .select_target(Some("metrics"), Some(&us_h0), true, Some(5), false)
            .expect_err("lag over bound with no fallback must fail closed");
        assert!(matches!(lag_err, StatelessRouterError::ReadOnly(_)));
        let public = router.cached_topology_json().expect("").to_string();
        assert!(public.contains("lower_bound_hex"));
        assert!(public.contains("upper_bound_hex"));
        assert!(public.contains("logical_partition_id"));
        assert!(!public.contains("_addr"));
        let legacy = CachedRouterRange::from_topology_json(&json!({
            "collection": "legacy",
            "range_id": 1,
            "slot_start": 0,
            "slot_end": 16384,
            "owner_id": "node-a"
        }))
        .expect("");
        assert_eq!(legacy.shard_key_mode, "hash");
        assert!(!legacy.is_ordered());
        assert_eq!(legacy.lower_bound, None);
        assert_eq!(legacy.upper_bound, None);
        assert_eq!(legacy.logical_partition_id, None);
        assert!(CachedRouterRange::from_topology_json(&json!({
            "collection": "bad",
            "shard_key_mode": "ordered",
            "lower_bound_hex": "abc"
        }))
        .is_err());
        assert!(router
            .install_collection_routes(
                "inverted",
                vec![CachedRouterRange {
                    collection: "inverted".into(),
                    range_id: 99,
                    shard_key_mode: "ordered".into(),
                    slot_start: 0,
                    slot_end: u32::from(HASH_SLOT_COUNT),
                    lower_bound: Some(b"z".to_vec()),
                    upper_bound: Some(b"a".to_vec()),
                    logical_partition_id: None,
                    owner_id: "node-a".into(),
                    owner_grpc_addr: "http://127.0.0.1:55101".to_string(),
                    hot_mirror_replicas: Vec::new(),
                    hot_mirror_states: Vec::new(),
                    owner_applied_lsn: 0,
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_column: "k".into(),
                }]
            )
            .is_err());
    }
    #[tokio::test]
    async fn ordered_range_routing_survives_topology_refresh_after_owner_kill() {
        use crate::cluster::partitioning::encode_partition_key_prefix;
        const HOUR_NS: i64 = 3_600_000_000_000;
        let secret = "ordered-failover-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (node_a_addr, node_a_forwards, node_a_killed) =
            spawn_killable_mock_data_node("node-a", secret, Arc::clone(&shared_topo), None).await;
        let (node_b_addr, node_b_forwards, _node_b_killed) =
            spawn_killable_mock_data_node("node-b", secret, Arc::clone(&shared_topo), None).await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "ordered-cluster".into(),
            supervisor_term: 1,
            catalog_version: 1,
            supervisor_leader_id: "node-a".into(),
            supervisor_leader_addr: node_a_addr.clone(),
            peers: vec![
                ClusterPeerEndpoint {
                    node_id: "node-a".into(),
                    grpc_addr: node_a_addr.clone(),
                    http_addr: "http://192.0.2.10:5000".to_string(),
                    redwire_addr: "192.0.2.10:5050".into(),
                    is_witness: false,
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "node-b".into(),
                    grpc_addr: node_b_addr.clone(),
                    http_addr: "http://192.0.2.11:5000".to_string(),
                    redwire_addr: "192.0.2.11:5050".into(),
                    is_witness: false,
                    ..Default::default()
                },
            ],
            ranges: vec![
                ClusterTopologyRange {
                    collection: "metrics".into(),
                    range_id: 1,
                    shard_key_mode: "ordered".into(),
                    slot_start: 0,
                    slot_end: u32::from(HASH_SLOT_COUNT),
                    owner_id: "node-a".into(),
                    owner_grpc_addr: node_a_addr.clone(),
                    owner_http_addr: "http://192.0.2.10:5000".to_string(),
                    owner_redwire_addr: "192.0.2.10:5050".into(),
                    hot_mirror_replicas: vec!["node-b".to_string()],
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_column: "pk".into(),
                    hot_mirror_states: Vec::new(),
                    owner_applied_lsn: 50,
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "metrics".into(),
                    range_id: 2,
                    shard_key_mode: "ordered".into(),
                    slot_start: 0,
                    slot_end: u32::from(HASH_SLOT_COUNT),
                    owner_id: "node-b".into(),
                    owner_grpc_addr: node_b_addr.clone(),
                    owner_http_addr: "http://192.0.2.11:5000".to_string(),
                    owner_redwire_addr: "192.0.2.11:5050".into(),
                    hot_mirror_replicas: Vec::new(),
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_column: "pk".into(),
                    hot_mirror_states: Vec::new(),
                    owner_applied_lsn: 50,
                    ..Default::default()
                },
            ],
        };
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-failover".into(),
            seed_peers: vec![
                ClusterPeerInfo::data("node-a", &node_a_addr, "", ""),
                ClusterPeerInfo::data("node-b", &node_b_addr, "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("");
        router.refresh_topology().await.expect("");
        let split = encode_partition_key_prefix(Some("us"), Some(0), Some(0));
        let mut initial_routes = router.cached_ranges_for_collection("metrics");
        assert_eq!(initial_routes.len(), 2);
        for route in &mut initial_routes {
            if route.range_id == 1 {
                route.lower_bound = None;
                route.upper_bound = Some(split.clone());
                route.logical_partition_id = Some("eu:h0".to_string());
            } else {
                route.lower_bound = Some(split.clone());
                route.upper_bound = None;
                route.logical_partition_id = Some("us:h0".to_string());
            }
        }
        router
            .install_collection_routes("metrics", initial_routes)
            .expect("");
        let eu_key = encode_partition_key_prefix(Some("eu"), Some(-HOUR_NS), Some(123));
        let us_key = encode_partition_key_prefix(Some("us"), Some(HOUR_NS), Some(456));
        let eu_before = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM metrics",
                Vec::new(),
                None,
                Some("metrics"),
                Some(&eu_key),
                false,
                None,
                true,
            )
            .await
            .expect("");
        assert_eq!(eu_before["rows"][0]["served_by"], "node-a");
        assert_eq!(node_a_forwards.lock().len(), 1);
        assert_eq!(node_a_forwards.lock()[0].expected_range_id, 1);
        assert_eq!(node_a_forwards.lock()[0].expected_epoch, 1);
        let us_before = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM metrics",
                Vec::new(),
                None,
                Some("metrics"),
                Some(&us_key),
                false,
                None,
                true,
            )
            .await
            .expect("");
        assert_eq!(us_before["rows"][0]["served_by"], "node-b");
        assert_eq!(node_b_forwards.lock().len(), 1);
        assert_eq!(node_b_forwards.lock()[0].expected_range_id, 2);
        node_a_killed.store(true, Ordering::Release);
        {
            let mut topo = shared_topo.write();
            topo.supervisor_term = 2;
            topo.catalog_version = 2;
            topo.supervisor_leader_id = "node-b".to_string();
            topo.supervisor_leader_addr = node_b_addr.clone();
            topo.ranges[0].owner_id = "node-b".to_string();
            topo.ranges[0].owner_grpc_addr = node_b_addr.clone();
            topo.ranges[0].ownership_epoch = 2;
            topo.ranges[0].catalog_version = 2;
        }
        let stale_err = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM metrics",
                Vec::new(),
                None,
                Some("metrics"),
                Some(&eu_key),
                false,
                None,
                true,
            )
            .await
            .expect_err("killed owner must fail before refresh");
        assert!(matches!(stale_err, StatelessRouterError::Unavailable(_)));
        router.refresh_topology().await.expect("");
        let refreshed_route = router.route_range_for_key("metrics", &eu_key).expect("");
        assert_eq!(refreshed_route.range_id, 1);
        assert_eq!(refreshed_route.owner_id, "node-b");
        assert_eq!(refreshed_route.ownership_epoch, 2);
        assert_eq!(
            refreshed_route.logical_partition_id.as_deref(),
            Some("eu:h0")
        );
        assert_eq!(refreshed_route.lower_bound, None);
        assert_eq!(
            refreshed_route.upper_bound.as_deref(),
            Some(split.as_slice())
        );
        let eu_after = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM metrics",
                Vec::new(),
                None,
                Some("metrics"),
                Some(&eu_key),
                false,
                None,
                true,
            )
            .await
            .expect("");
        assert_eq!(eu_after["rows"][0]["served_by"], "node-b");
        let last_forward = node_b_forwards.lock().last().expect("").clone();
        assert_eq!(last_forward.expected_range_id, 1);
        assert_eq!(last_forward.expected_epoch, 2);
    }
    #[test]
    fn cached_router_range_from_proto_maps_ordered_bounds_and_partition_id() {
        let legacy = CachedRouterRange::from_proto(&ClusterTopologyRange {
            collection: "legacy".to_string(),
            range_id: 1,
            shard_key_mode: String::new(),
            slot_start: 0,
            slot_end: u32::from(HASH_SLOT_COUNT),
            ..Default::default()
        });
        assert_eq!(legacy.shard_key_mode, "hash");
        assert_eq!(legacy.lower_bound, None);
        assert_eq!(legacy.upper_bound, None);
        assert_eq!(legacy.logical_partition_id, None);
        let empty_lower = CachedRouterRange::from_proto(&ClusterTopologyRange {
            collection: "metrics".to_string(),
            range_id: 10,
            shard_key_mode: "ordered".to_string(),
            has_lower_bound: true,
            lower_bound: Vec::new(),
            has_upper_bound: true,
            upper_bound: b"us".to_vec(),
            logical_partition_id: "eu:h0".to_string(),
            ..Default::default()
        });
        assert_eq!(empty_lower.lower_bound, Some(Vec::new()));
        assert_eq!(empty_lower.upper_bound, Some(b"us".to_vec()));
        assert_eq!(empty_lower.logical_partition_id.as_deref(), Some("eu:h0"));
        let topo = CachedTopology::from_reply(
            ClusterTopologyReply {
                ranges: vec![
                    ClusterTopologyRange {
                        collection: "metrics".to_string(),
                        range_id: 1,
                        shard_key_mode: "ordered".to_string(),
                        has_lower_bound: false,
                        has_upper_bound: true,
                        upper_bound: b"m".to_vec(),
                        logical_partition_id: "low".to_string(),
                        owner_id: "node-a".to_string(),
                        ..Default::default()
                    },
                    ClusterTopologyRange {
                        collection: "metrics".to_string(),
                        range_id: 2,
                        shard_key_mode: "ordered".to_string(),
                        has_lower_bound: true,
                        lower_bound: b"m".to_vec(),
                        has_upper_bound: false,
                        logical_partition_id: "high".to_string(),
                        owner_id: "node-b".to_string(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            None,
        );
        assert_eq!(
            topo.find_range_for_key("metrics", b"a")
                .map(|r| (r.range_id, r.logical_partition_id.as_deref())),
            Some((1, Some("low")))
        );
        assert_eq!(
            topo.find_range_for_key("metrics", b"m")
                .map(|r| (r.range_id, r.logical_partition_id.as_deref())),
            Some((2, Some("high")))
        );
    }
    async fn spawn_managed_mock_data_node(
        node_id: &str,
        secret: &str,
        inventory_id: &str,
        topology: Arc<RwLock<ClusterTopologyReply>>,
    ) -> (
        String,
        Arc<Mutex<Vec<ClusterForwardRequest>>>,
        Arc<Mutex<Vec<Option<String>>>>,
        Arc<AtomicUsize>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind managed mock data node");
        let addr = format!(
            "http://{}",
            listener.local_addr().expect("managed mock local addr")
        );
        let forwards = Arc::new(Mutex::new(Vec::new()));
        let forward_inventories = Arc::new(Mutex::new(Vec::new()));
        let discover_calls = Arc::new(AtomicUsize::new(0));
        let svc = MockDataNode {
            node_id: node_id.to_string(),
            expected_secret: secret.to_string(),
            expected_inventory: Some(inventory_id.to_string()),
            topology,
            recorded_forwards: Arc::clone(&forwards),
            recorded_forward_inventories: Arc::clone(&forward_inventories),
            discover_calls: Arc::clone(&discover_calls),
            moved_reason: None,
            killed: Arc::new(AtomicBool::new(false)),
        };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(RedDbSupervisorServer::new(svc))
                .serve_with_incoming(incoming)
                .await;
        });
        (addr, forwards, forward_inventories, discover_calls)
    }
    #[test]
    fn forward_reply_to_json_includes_result_records_envelope() {
        let reply = ClusterForwardReply {
            ok: true,
            statement_type: "SELECT".into(),
            affected: 2,
            rows_json: br#"{"columns":["id","name"],"rows":[{"id":1,"name":"alice"},{"id":2,"name":"bob"}]}"#.to_vec(),
            bookmark: "bm-1".into(),
            ..Default::default()
        };
        let payload = forward_reply_to_json(&reply).expect("valid forward reply");
        assert_eq!(payload["ok"], true);
        assert_eq!(payload["statement"], "SELECT");
        assert_eq!(payload["affected"], 2);
        assert_eq!(payload["affected_rows"], 2);
        assert_eq!(payload["bookmark"], "bm-1");
        assert_eq!(payload["columns"], json!(["id", "name"]));
        assert_eq!(
            payload["rows"],
            json!([
                {"id": 1, "name": "alice"},
                {"id": 2, "name": "bob"}
            ])
        );
        assert_eq!(payload["result"]["columns"], json!(["id", "name"]));
        assert_eq!(
            payload["result"]["records"],
            json!([
                {"values": {"id": 1, "name": "alice"}},
                {"values": {"id": 2, "name": "bob"}}
            ])
        );
        let empty_reply = ClusterForwardReply {
            ok: true,
            statement_type: "SELECT".into(),
            rows_json: br#"{"columns":["id"],"rows":[]}"#.to_vec(),
            ..Default::default()
        };
        let empty_payload = forward_reply_to_json(&empty_reply).expect("valid empty reply");
        assert_eq!(empty_payload["ok"], true);
        assert_eq!(empty_payload["columns"], json!(["id"]));
        assert_eq!(empty_payload["rows"], json!([]));
        assert_eq!(empty_payload["result"]["columns"], json!(["id"]));
        assert_eq!(empty_payload["result"]["records"], json!([]));
    }
    #[tokio::test]
    async fn managed_cluster_router_discovers_inventory_and_stays_fail_closed() {
        let secret = "managed-router-secret";
        let inventory = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert_eq!(inventory.len(), INVENTORY_DIGEST_HEX_LEN);
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (node_addr, forwards, forward_inventories, discover_calls) =
            spawn_managed_mock_data_node(
                "node-managed",
                secret,
                inventory,
                Arc::clone(&shared_topo),
            )
            .await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "managed-cluster".into(),
            supervisor_term: 1,
            catalog_version: 1,
            supervisor_leader_id: "node-managed".into(),
            supervisor_leader_addr: node_addr.clone(),
            peers: vec![ClusterPeerEndpoint {
                node_id: "node-managed".into(),
                grpc_addr: node_addr.clone(),
                http_addr: "http://192.0.2.30:5000".to_string(),
                redwire_addr: "192.0.2.30:5050".into(),
                is_witness: false,
                ..Default::default()
            }],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                owner_id: "node-managed".into(),
                owner_grpc_addr: node_addr.clone(),
                owner_http_addr: "http://192.0.2.30:5000".to_string(),
                owner_redwire_addr: "192.0.2.30:5050".into(),
                hot_mirror_replicas: Vec::new(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
                hot_mirror_states: Vec::new(),
                owner_applied_lsn: 10,
                ..Default::default()
            }],
        };

        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-managed".into(),
            seed_peers: vec![ClusterPeerInfo::data("node-managed", &node_addr, "", "")],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct managed router");
        assert!(!router.is_ready());
        let topo = router
            .refresh_topology()
            .await
            .expect("managed router must auto-discover inventory");
        assert!(router.is_ready());
        assert_eq!(topo.cluster_id, "managed-cluster");
        assert_eq!(discover_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            router.discovered_inventory_id.read().as_deref(),
            Some(inventory)
        );

        router
            .refresh_topology()
            .await
            .expect("subsequent refresh reuses discovered inventory");
        assert_eq!(discover_calls.load(Ordering::Relaxed), 1);

        let reply = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders WHERE id = 1",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"1"),
                false,
                None,
                true,
            )
            .await
            .expect("forwarded query must include discovered x-reddb-inventory");
        assert_eq!(reply["ok"], true);
        assert_eq!(
            reply["result"]["records"][0]["values"]["served_by"],
            "node-managed"
        );
        assert_eq!(forwards.lock().len(), 1);
        assert_eq!(
            *forward_inventories.lock(),
            vec![Some(inventory.to_string())]
        );

        *router.discovered_inventory_id.write() =
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string());
        router
            .refresh_topology()
            .await
            .expect("stale discovered inventory must be cleared and re-discovered");
        assert_eq!(discover_calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            router.discovered_inventory_id.read().as_deref(),
            Some(inventory)
        );

        let bad_secret_router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-bad-secret".into(),
            seed_peers: vec![ClusterPeerInfo::data("node-managed", &node_addr, "", "")],
            shared_secret: Some("wrong-secret".into()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct bad-secret router");
        let bad_secret_err = bad_secret_router
            .refresh_topology()
            .await
            .expect_err("wrong shared_secret must fail closed on discovery");
        assert!(
            bad_secret_err.contains("PermissionDenied")
                || bad_secret_err.contains("invalid supervisor bearer token"),
            "unexpected error for bad secret: {bad_secret_err}"
        );
        assert!(!bad_secret_router.is_ready());
        assert!(bad_secret_router.discovered_inventory_id.read().is_none());

        let discover_calls_before = discover_calls.load(Ordering::Relaxed);
        let explicit_wrong_router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-explicit-wrong-inv".into(),
            seed_peers: vec![ClusterPeerInfo::data("node-managed", &node_addr, "", "")],
            shared_secret: Some(secret.to_string()),
            inventory_id: Some(
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".into(),
            ),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct explicit-inventory router");
        let explicit_err = explicit_wrong_router
            .refresh_topology()
            .await
            .expect_err("explicit wrong inventory_id must remain fail-closed");
        assert!(
            explicit_err.contains("cluster inventory mismatch"),
            "unexpected error for explicit mismatch: {explicit_err}"
        );
        assert!(!explicit_wrong_router.is_ready());
        assert!(explicit_wrong_router
            .discovered_inventory_id
            .read()
            .is_none());
        assert_eq!(
            discover_calls.load(Ordering::Relaxed),
            discover_calls_before
        );
    }
    #[tokio::test]
    async fn supervisor_status_router_discovery_enforces_secret_and_headers() {
        use crate::grpc::GrpcSupervisorService;
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::FailoverProfile;

        let dir = tempfile::tempdir().expect("witness tempdir");
        let inventory = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
        let secret = "supervisor-discovery-secret";
        let peers = vec![
            SupervisorPeer::witness("witness-disc", "http://127.0.0.1:56501"),
            SupervisorPeer::data("data-1", "http://127.0.0.1:56502"),
            SupervisorPeer::data("data-2", "http://127.0.0.1:56503"),
        ];
        let cfg = SupervisorConfig::from_failover_profile(
            "witness-disc",
            "http://127.0.0.1:56501",
            peers.clone(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_cluster_id("managed-discovery-cluster")
        .with_mode(SupervisorMode::ShardedCluster)
        .with_shared_secret(secret);
        let node = SupervisorNode::new_witness_with_inventory(
            dir.path(),
            cfg,
            Some(inventory.to_string()),
        )
        .expect("boot managed witness");
        let service = GrpcSupervisorService::new(node);

        let make_req = |auth: Option<&str>, inv: Option<&str>, inv_only: bool, discover: bool| {
            let mut req = Request::new(SupervisorStatusRequest {});
            if let Some(auth) = auth {
                req.metadata_mut().insert(
                    "authorization",
                    MetadataValue::try_from(auth).expect("valid authorization header"),
                );
            }
            if let Some(inv) = inv {
                req.metadata_mut().insert(
                    "x-reddb-inventory",
                    MetadataValue::try_from(inv).expect("valid inventory header"),
                );
            }
            if inv_only {
                req.metadata_mut().insert(
                    "x-reddb-inventory-only",
                    MetadataValue::try_from("1").expect("valid inventory-only header"),
                );
            }
            if discover {
                req.metadata_mut().insert(
                    "x-reddb-router-discover",
                    MetadataValue::try_from("1").expect("valid router-discover header"),
                );
            }
            req
        };

        for auth in [format!("Bearer {secret}"), format!("bearer {secret}")] {
            let resp = RedDbSupervisor::supervisor_status(
                &service,
                make_req(Some(&auth), None, true, true),
            )
            .await
            .expect("valid shared secret must allow router inventory discovery");
            assert_eq!(
                resp.metadata()
                    .get("x-reddb-inventory")
                    .and_then(|v| v.to_str().ok()),
                Some(inventory)
            );
            assert_eq!(resp.get_ref().node_id, "witness-disc");
            assert_eq!(resp.get_ref().profile, "witness");
            assert_eq!(resp.get_ref().term, 0);
        }

        let missing_auth =
            RedDbSupervisor::supervisor_status(&service, make_req(None, None, true, true))
                .await
                .expect_err("missing authorization must be rejected");
        assert_eq!(missing_auth.code(), tonic::Code::PermissionDenied);

        let wrong_secret = RedDbSupervisor::supervisor_status(
            &service,
            make_req(Some("Bearer wrong-secret"), None, true, true),
        )
        .await
        .expect_err("wrong shared secret must be rejected");
        assert_eq!(wrong_secret.code(), tonic::Code::PermissionDenied);

        let wrong_scheme = RedDbSupervisor::supervisor_status(
            &service,
            make_req(Some(&format!("Basic {secret}")), None, true, true),
        )
        .await
        .expect_err("non-Bearer scheme must be rejected");
        assert_eq!(wrong_scheme.code(), tonic::Code::PermissionDenied);

        let normal_no_discover = RedDbSupervisor::supervisor_status(
            &service,
            make_req(Some(&format!("Bearer {secret}")), None, true, false),
        )
        .await
        .expect_err("normal call without x-reddb-router-discover must fail");
        assert_eq!(normal_no_discover.code(), tonic::Code::PermissionDenied);
        assert!(normal_no_discover
            .message()
            .contains("cluster inventory mismatch"));

        let missing_inventory_only = RedDbSupervisor::supervisor_status(
            &service,
            make_req(Some(&format!("Bearer {secret}")), None, false, true),
        )
        .await
        .expect_err("discovery without x-reddb-inventory-only must fail");
        assert_eq!(missing_inventory_only.code(), tonic::Code::PermissionDenied);
        assert!(missing_inventory_only
            .message()
            .contains("cluster inventory mismatch"));

        let explicit_wrong_inv = RedDbSupervisor::supervisor_status(
            &service,
            make_req(
                Some(&format!("Bearer {secret}")),
                Some("0000000000000000000000000000000000000000000000000000000000000000"),
                true,
                true,
            ),
        )
        .await
        .expect_err("discovery request carrying wrong x-reddb-inventory must fail");
        assert_eq!(explicit_wrong_inv.code(), tonic::Code::PermissionDenied);
        assert!(explicit_wrong_inv
            .message()
            .contains("cluster inventory mismatch"));

        let dir_no_secret = tempfile::tempdir().expect("no-secret witness tempdir");
        let cfg_no_secret = SupervisorConfig::from_failover_profile(
            "witness-disc",
            "http://127.0.0.1:56501",
            peers,
            FailoverProfile::AGGRESSIVE,
        )
        .with_cluster_id("managed-discovery-cluster")
        .with_mode(SupervisorMode::ShardedCluster);
        let node_no_secret = SupervisorNode::new_witness_with_inventory(
            dir_no_secret.path(),
            cfg_no_secret,
            Some(inventory.to_string()),
        )
        .expect("boot managed witness without secret");
        let service_no_secret = GrpcSupervisorService::new(node_no_secret);
        let no_secret_err = RedDbSupervisor::supervisor_status(
            &service_no_secret,
            make_req(Some(&format!("Bearer {secret}")), None, true, true),
        )
        .await
        .expect_err("discovery on node without shared_secret must fail closed");
        assert_eq!(no_secret_err.code(), tonic::Code::PermissionDenied);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind real supervisor service");
        let addr = format!(
            "http://{}",
            listener.local_addr().expect("real supervisor local addr")
        );
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(incoming)
                .await;
        });
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-wire-disc".into(),
            seed_peers: vec![ClusterPeerInfo::data("witness-disc", &addr, "", "")],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct wire-discovery router");
        let channel = router
            .peer_channel(&addr)
            .await
            .expect("connect to real GrpcSupervisorService");
        let discovered = router
            .discover_inventory_id(&addr, channel)
            .await
            .expect("discover inventory from real GrpcSupervisorService");
        assert_eq!(discovered.as_deref(), Some(inventory));
        assert_eq!(
            router.discovered_inventory_id.read().as_deref(),
            Some(inventory)
        );
        server_task.abort();
    }
}
