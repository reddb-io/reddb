use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::server_ports::RedDBRuntimeServerExt;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use parking_lot::{Mutex, RwLock};
use reddb_grpc_proto::supervisor::{
    ClusterForwardReply, ClusterForwardRequest, ClusterPeerEndpoint, ClusterTopologyMirror,
    ClusterTopologyRange, ClusterTopologyReply, ClusterTopologyRequest, SupervisorStatusRequest,
};
use reddb_grpc_proto::topology::{
    TopologyDeltaEvent, TopologyListPartitionMap, TopologyPeerEntry, TopologyRangeEntry,
    WatchTopologyRequest,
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
use reddb_wire::replication::range_bookmark::{decode_bookmark_compat, DecodedBookmark};
use reddb_wire::routing::{hash_shard_key_to_slot, HASH_SLOT_COUNT};
use reddb_wire::{decode_moved_redirect, MovedRedirect};
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use crate::cluster::live_coordinator::{parse_cluster_peers, ClusterPeerInfo};
use crate::cluster::topology_stream::{ListPartitionRoutingTable, MAX_LIST_VALUES_PER_COLLECTION};
use crate::replication::supervisor::{answer_too_large, is_message_too_large, supervisor_client};
use crate::server::tls_reload::{
    register_tls_reload_hook, ReloadableGrpcClientTls, TlsReloadGuard,
};
use ::serde_json::{self, json, Value as JsonValue};

mod client_grpc;
mod edge;

const DEFAULT_TOPOLOGY_POLL_MS: u64 = 2_000;
const DEFAULT_RPC_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_BOOKMARK_WAIT_TIMEOUT_MS: u64 = 2_000;
const ROUTER_REDWIRE_FEATURES: u32 = FEATURE_PARAMS | FEATURE_READ_ONLY;
const DEFAULT_SHARD_KEY_MODE: &str = "hash";
const INVENTORY_DIGEST_HEX_LEN: usize = 64;
const INVENTORY_PREFIX_LOG_LEN: usize = 12;
const MAX_ORIGIN_REGION_BYTES: usize = 128;

#[derive(Debug, Clone)]
pub struct StatelessRouterConfig {
    pub node_id: String,
    pub seed_peers: Vec<ClusterPeerInfo>,
    pub shared_secret: Option<String>,
    pub inventory_id: Option<String>,
    pub region: Option<String>,
    pub http_bind_addr: String,
    pub wire_bind_addr: String,
    pub pg_bind_addr: Option<String>,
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
        let region = std::env::var("REDDB_ROUTER_REGION")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let pg_bind_addr = std::env::var("REDDB_PG_BIND_ADDR")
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
            region,
            http_bind_addr,
            wire_bind_addr,
            pg_bind_addr,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchTopologyOutcome {
    FallbackPolled,
    StreamEnded { deltas_applied: u64 },
}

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
    pub fn from_topology_entry(entry: &TopologyRangeEntry) -> Self {
        let shard_key_mode = if entry.shard_key_mode.trim().is_empty() {
            DEFAULT_SHARD_KEY_MODE.to_string()
        } else {
            entry.shard_key_mode.trim().to_string()
        };
        let lower_bound = (entry.has_lower_bound || !entry.lower_bound.is_empty())
            .then(|| entry.lower_bound.clone());
        let upper_bound = (entry.has_upper_bound || !entry.upper_bound.is_empty())
            .then(|| entry.upper_bound.clone());
        let logical_partition_id = (!entry.logical_partition_id.trim().is_empty())
            .then(|| entry.logical_partition_id.clone());
        Self {
            collection: entry.collection.clone(),
            range_id: entry.range_id,
            shard_key_mode,
            slot_start: entry.slot_start,
            slot_end: entry.slot_end,
            lower_bound,
            upper_bound,
            logical_partition_id,
            owner_id: entry.owner_id.clone(),
            owner_grpc_addr: entry.owner_grpc_addr.clone(),
            hot_mirror_replicas: entry.hot_mirror_replicas.clone(),
            hot_mirror_states: Vec::new(),
            owner_applied_lsn: 0,
            ownership_epoch: entry.ownership_epoch,
            catalog_version: entry.catalog_version,
            shard_column: entry.shard_column.clone(),
        }
    }
    fn to_cluster_topology_range(&self) -> ClusterTopologyRange {
        ClusterTopologyRange {
            collection: self.collection.clone(),
            range_id: self.range_id,
            shard_key_mode: self.shard_key_mode.clone(),
            slot_start: self.slot_start,
            slot_end: self.slot_end,
            owner_id: self.owner_id.clone(),
            owner_grpc_addr: self.owner_grpc_addr.clone(),
            owner_http_addr: String::new(),
            owner_redwire_addr: String::new(),
            hot_mirror_replicas: self.hot_mirror_replicas.clone(),
            ownership_epoch: self.ownership_epoch,
            catalog_version: self.catalog_version,
            shard_column: self.shard_column.clone(),
            hot_mirror_states: self
                .hot_mirror_states
                .iter()
                .map(|m| ClusterTopologyMirror {
                    node_id: m.node_id.clone(),
                    grpc_addr: m.grpc_addr.clone(),
                    http_addr: String::new(),
                    redwire_addr: String::new(),
                    applied_lsn: m.applied_lsn,
                    lag_ms: m.lag_ms,
                    healthy: m.healthy,
                })
                .collect(),
            owner_applied_lsn: self.owner_applied_lsn,
            lower_bound: self.lower_bound.clone().unwrap_or_default(),
            upper_bound: self.upper_bound.clone().unwrap_or_default(),
            logical_partition_id: self.logical_partition_id.clone().unwrap_or_default(),
            has_lower_bound: self.lower_bound.is_some(),
            has_upper_bound: self.upper_bound.is_some(),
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
    pub fn is_list(&self) -> bool {
        self.shard_key_mode.eq_ignore_ascii_case("list")
    }
    pub fn contains_slot(&self, slot: u32) -> bool {
        slot >= self.slot_start && slot < self.slot_end
    }
    pub fn contains_ordered_key(&self, key: &[u8]) -> bool {
        self.lower_bound.as_deref().is_none_or(|lo| key >= lo)
            && self.upper_bound.as_deref().is_none_or(|hi| key < hi)
    }
    pub fn contains_list_key(&self, key: &[u8]) -> bool {
        if self
            .logical_partition_id
            .as_deref()
            .is_some_and(|pid| pid.as_bytes() == key)
        {
            return true;
        }
        if self.lower_bound.is_some() || self.upper_bound.is_some() {
            if self.contains_ordered_key(key) {
                return true;
            }
            if let Ok(group) = std::str::from_utf8(key) {
                let tagged = tagged_list_group_probe(group);
                if self.contains_ordered_key(&tagged) {
                    return true;
                }
            }
        }
        false
    }
    pub fn contains_key(&self, key: &[u8]) -> bool {
        if self.is_list() {
            self.contains_list_key(key)
        } else if self.is_ordered() {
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

fn tagged_list_group_probe(group: &str) -> Vec<u8> {
    let prefix =
        crate::cluster::partitioning::encode_partition_key_prefix(Some(group), None, Some(0));
    let mut out = Vec::with_capacity(1 + prefix.len());
    out.push(0x01);
    out.extend_from_slice(&prefix);
    out
}

fn find_ordered_route<'a>(
    routes: &'a [CachedRouterRange],
    key: &[u8],
) -> Option<&'a CachedRouterRange> {
    let idx = routes.partition_point(|route| route.lower_bound.as_deref() <= Some(key));
    let candidate = routes.get(idx.checked_sub(1)?)?;
    candidate.contains_ordered_key(key).then_some(candidate)
}

fn find_unique_logical_partition<'a>(
    routes: &'a [CachedRouterRange],
    key: &[u8],
) -> Option<&'a CachedRouterRange> {
    let mut matched = routes.iter().filter(|route| {
        route
            .logical_partition_id
            .as_deref()
            .is_some_and(|pid| pid.as_bytes() == key)
    });
    let first = matched.next()?;
    if matched.next().is_some() {
        return None;
    }
    Some(first)
}

fn routes_use_tagged_ordered_bounds(routes: &[CachedRouterRange]) -> bool {
    routes.iter().any(|route| {
        route
            .lower_bound
            .as_deref()
            .is_some_and(|b| b.first() == Some(&0x01))
            || route
                .upper_bound
                .as_deref()
                .is_some_and(|b| b.first() == Some(&0x01))
    })
}

fn routes_use_tagged_int_bounds(routes: &[CachedRouterRange]) -> bool {
    let mut saw_int_bound = false;
    for route in routes {
        for bound in [route.lower_bound.as_deref(), route.upper_bound.as_deref()]
            .into_iter()
            .flatten()
        {
            if matches!(bound, [0x00] | [0x01] | [0x02]) {
                continue;
            }
            if bound.len() == 9
                && bound[0] == 0x01
                && !bound[1..]
                    .iter()
                    .all(|byte| byte.is_ascii_graphic() || *byte == b' ')
            {
                saw_int_bound = true;
            } else {
                return false;
            }
        }
    }
    saw_int_bound
}

fn sort_cached_router_ranges(routes: &mut [CachedRouterRange]) {
    if routes
        .first()
        .is_some_and(|r| r.is_ordered() || r.is_list())
    {
        routes.sort_unstable_by(|a, b| {
            a.lower_bound
                .as_deref()
                .cmp(&b.lower_bound.as_deref())
                .then_with(|| {
                    a.logical_partition_id
                        .as_deref()
                        .cmp(&b.logical_partition_id.as_deref())
                })
                .then_with(|| a.range_id.cmp(&b.range_id))
        });
    } else {
        routes.sort_unstable_by_key(|r| (r.slot_start, r.range_id));
    }
}

fn find_list_partition_route<'a>(
    routes: &'a [CachedRouterRange],
    logical_partition: &str,
) -> Option<&'a CachedRouterRange> {
    if let Some(unique) = find_unique_logical_partition(routes, logical_partition.as_bytes()) {
        return Some(unique);
    }
    let has_bounds = routes
        .iter()
        .any(|r| r.lower_bound.is_some() || r.upper_bound.is_some());
    if has_bounds {
        let tagged = tagged_list_group_probe(logical_partition);
        if let Some(found) = find_ordered_route(routes, &tagged)
            .filter(|r| r.lower_bound.is_some() || r.upper_bound.is_some())
        {
            return Some(found);
        }
        if let Some(found) = find_ordered_route(routes, logical_partition.as_bytes())
            .filter(|r| r.lower_bound.is_some() || r.upper_bound.is_some())
        {
            return Some(found);
        }
    }
    None
}

#[derive(Debug, Clone)]
struct CachedTopology {
    reply: ClusterTopologyReply,
    ranges_by_collection: HashMap<String, Vec<CachedRouterRange>>,
    list_partitions: ListPartitionRoutingTable,
    watch_catalog_version: u64,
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
        let list_partitions = previous
            .map(|prev| prev.list_partitions.clone())
            .unwrap_or_default();
        let watch_catalog_version = previous.map_or(0, |prev| prev.watch_catalog_version);
        Self {
            reply,
            ranges_by_collection,
            list_partitions,
            watch_catalog_version,
        }
    }
    fn find_range_for_key(&self, collection: &str, key: &[u8]) -> Option<&CachedRouterRange> {
        let routes = self.ranges_by_collection.get(collection)?;
        let first = routes.first()?;
        if let Ok(raw_value) = std::str::from_utf8(key) {
            if let Some(logical_partition) = self
                .list_partitions
                .resolve_partition_for_value(collection, raw_value)
            {
                if let Some(found) = find_list_partition_route(routes, logical_partition) {
                    return Some(found);
                }
            }
        }
        if first.is_list() {
            if let Some(unique) = find_unique_logical_partition(routes, key) {
                return Some(unique);
            }
            let has_bounds = routes
                .iter()
                .any(|r| r.lower_bound.is_some() || r.upper_bound.is_some());
            if has_bounds {
                if let Some(found) = find_ordered_route(routes, key)
                    .filter(|r| r.lower_bound.is_some() || r.upper_bound.is_some())
                {
                    return Some(found);
                }
                if let Ok(group) = std::str::from_utf8(key) {
                    let tagged = tagged_list_group_probe(group);
                    if let Some(found) = find_ordered_route(routes, &tagged)
                        .filter(|r| r.lower_bound.is_some() || r.upper_bound.is_some())
                    {
                        return Some(found);
                    }
                }
            }
            return None;
        }
        if first.is_ordered() {
            if let Some(found) = find_ordered_route(routes, key) {
                return Some(found);
            }
            if let Some(unique) = find_unique_logical_partition(routes, key) {
                return Some(unique);
            }
            if routes_use_tagged_ordered_bounds(routes) {
                if routes_use_tagged_int_bounds(routes) {
                    if let Some(val) = std::str::from_utf8(key)
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        let mut tagged_int = Vec::with_capacity(9);
                        tagged_int.push(0x01);
                        tagged_int.extend_from_slice(
                            &crate::cluster::partitioning::encode_ordered_i64(val),
                        );
                        if let Some(found) = find_ordered_route(routes, &tagged_int) {
                            return Some(found);
                        }
                    }
                }
                let mut tagged_raw = Vec::with_capacity(1 + key.len());
                tagged_raw.push(0x01);
                tagged_raw.extend_from_slice(key);
                if let Some(found) = find_ordered_route(routes, &tagged_raw) {
                    return Some(found);
                }
            }
            return None;
        }
        let slot = u32::from(hash_shard_key_to_slot(key));
        let idx = routes.partition_point(|route| route.slot_start <= slot);
        let candidate = routes.get(idx.checked_sub(1)?)?;
        (!candidate.is_ordered() && !candidate.is_list() && candidate.contains_slot(slot))
            .then_some(candidate)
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
pub(crate) struct Caller {
    pub(crate) username: String,
    pub(crate) tenant: String,
    pub(crate) role: Option<crate::auth::Role>,
    pub(crate) client_ip: Option<std::net::IpAddr>,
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
    fn from_login_payload(value: &JsonValue) -> Result<Self, StatelessRouterError> {
        use StatelessRouterError::Unauthorized;
        let username = value["username"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or(Unauthorized)?;
        let role = value["role"]
            .as_str()
            .and_then(crate::auth::Role::from_str)
            .ok_or(Unauthorized)?;
        let tenant = match value.get("tenant_id") {
            None | Some(JsonValue::Null) => String::new(),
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

#[derive(Debug, Clone)]
pub(crate) struct RouterForwardResult {
    pub(crate) statement_type: String,
    pub(crate) affected: u64,
    pub(crate) columns: Vec<String>,
    pub(crate) rows: Vec<serde_json::Map<String, JsonValue>>,
    pub(crate) unsigned: Vec<(usize, String)>,
    pub(crate) blobs: Vec<(usize, String)>,
    pub(crate) bookmark: Option<String>,
}

impl RouterForwardResult {
    fn into_http_json(self) -> JsonValue {
        let records: Vec<JsonValue> = self
            .rows
            .iter()
            .map(|row| json!({ "values": row }))
            .collect();
        assert_eq!(
            records.len(),
            self.rows.len(),
            "invariant: result.records length must match rows length"
        );
        json!({
            "ok": true,
            "statement": self.statement_type,
            "affected": self.affected,
            "affected_rows": self.affected,
            "columns": self.columns,
            "rows": self.rows,
            "result": {
                "columns": self.columns,
                "records": records,
            },
            "bookmark": match self.bookmark {
                Some(bookmark) => JsonValue::String(bookmark),
                None => JsonValue::Null,
            },
        })
    }
}

#[derive(Default)]
struct RouterMetrics {
    forward_requests_total: AtomicU64,
    forward_errors_total: AtomicU64,
    mirror_routed_reads_total: AtomicU64,
    local_region_mirror_reads_total: AtomicU64,
    owner_routed_requests_total: AtomicU64,
    inventory_mismatch_total: AtomicU64,
    topology_refresh_ok_total: AtomicU64,
    topology_refresh_err_total: AtomicU64,
    moved_retries_total: AtomicU64,
    topology_watch_deltas_total: AtomicU64,
    pgwire_connections_total: AtomicU64,
    pgwire_active_connections: AtomicU64,
    pgwire_queries_total: AtomicU64,
    pgwire_txn_sessions_total: AtomicU64,
}

#[derive(Debug, Clone, Default)]
struct ForwardQueryOptions {
    read_only: bool,
    max_lag_ms: Option<u64>,
    allow_primary_fallback: bool,
    read_preference: Option<String>,
    min_bookmark: Option<String>,
    bookmark_wait_timeout_ms: Option<u64>,
    causal_fallback: Option<String>,
    allow_partial_regions: bool,
    operation_id: Option<String>,
    operation_created_at_ms: Option<u64>,
    origin_region: Option<String>,
}

#[derive(Debug, Clone)]
struct RankedMirrorCandidate {
    node_id: String,
    grpc_addr: String,
    is_local_region: bool,
    bookmark_satisfied: bool,
    lag_ms: u64,
}

impl RankedMirrorCandidate {
    fn rank_key(&self) -> (bool, bool, u64) {
        (!self.is_local_region, !self.bookmark_satisfied, self.lag_ms)
    }
}

fn peer_region<'a>(peers: &'a [ClusterPeerEndpoint], node_id: &str) -> Option<&'a str> {
    peers
        .iter()
        .find(|peer| peer.node_id == node_id)
        .map(|peer| peer.region_id.trim())
        .filter(|region| !region.is_empty())
}

fn parse_optional_bookmark(raw: Option<&str>) -> Option<DecodedBookmark> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    decode_bookmark_compat(trimmed).ok()
}

fn mirror_satisfies_bookmark(
    range: &CachedRouterRange,
    mirror: &CachedRouterMirror,
    bookmark: Option<&DecodedBookmark>,
) -> bool {
    match bookmark {
        None => true,
        Some(DecodedBookmark::Sharded(sharded)) => {
            match sharded.entry_for(&range.collection, range.range_id) {
                Some(entry) => {
                    range.ownership_epoch >= entry.ownership_epoch
                        && mirror.applied_lsn >= entry.range_lsn
                }
                None => true,
            }
        }
        Some(DecodedBookmark::LegacyLsn(required_lsn)) => mirror.applied_lsn >= *required_lsn,
    }
}

fn inventory_prefix(inventory: Option<&str>) -> &str {
    match inventory.map(str::trim).filter(|v| !v.is_empty()) {
        Some(raw) => {
            let end = raw
                .char_indices()
                .nth(INVENTORY_PREFIX_LOG_LEN)
                .map_or(raw.len(), |(idx, _)| idx);
            &raw[..end]
        }
        None => "<unset>",
    }
}

#[derive(Clone)]
struct CachedPeerChannel {
    channel: Channel,
    tls_generation: u64,
}

enum RouterAuthentication<'a> {
    Identity(Option<&'a str>),
    Login(&'a str),
}

pub struct StatelessRouterNode {
    config: StatelessRouterConfig,
    edge_http: Router,
    topology: RwLock<Option<CachedTopology>>,
    discovered_inventory_id: RwLock<Option<String>>,
    channels: Arc<Mutex<HashMap<String, CachedPeerChannel>>>,
    client_tls: Option<Arc<ReloadableGrpcClientTls>>,
    _tls_reload_guard: Option<TlsReloadGuard>,
    rr: AtomicUsize,
    ready: AtomicBool,
    metrics: RouterMetrics,
}

impl StatelessRouterNode {
    pub fn new(config: StatelessRouterConfig) -> Result<Arc<Self>, String> {
        config.validate()?;
        let client_tls = ReloadableGrpcClientTls::from_env()?.map(Arc::new);
        Self::new_with_optional_client_tls(config, client_tls)
    }
    pub fn with_client_tls(
        config: StatelessRouterConfig,
        client_tls: Arc<ReloadableGrpcClientTls>,
    ) -> Result<Arc<Self>, String> {
        config.validate()?;
        Self::new_with_optional_client_tls(config, Some(client_tls))
    }
    fn new_with_optional_client_tls(
        config: StatelessRouterConfig,
        client_tls: Option<Arc<ReloadableGrpcClientTls>>,
    ) -> Result<Arc<Self>, String> {
        let edge_http = edge::from_env(config.rpc_timeout)?;
        let channels = Arc::new(Mutex::new(HashMap::new()));
        let tls_reload_guard = client_tls.as_ref().map(|tls| {
            let hook_name = router_tls_reload_hook_name(&config.node_id);
            let tls_for_hook = Arc::clone(tls);
            let channels_for_hook = Arc::clone(&channels);
            let node_id_for_hook = config.node_id.clone();
            tracing::info!(
                target: "reddb::cluster::stateless_router",
                node_id = %config.node_id,
                ca = %tls.files().ca_cert_path.display(),
                mtls = tls.files().client_cert_path.is_some(),
                generation = tls.generation(),
                "stateless router enabled outbound gRPC client TLS with SIGHUP reload hook"
            );
            register_tls_reload_hook(hook_name, move || {
                let generation = tls_for_hook.reload()?;
                let evicted = {
                    let mut map = channels_for_hook.lock();
                    let count = map.len();
                    map.clear();
                    count
                };
                tracing::info!(
                    target: "reddb::cluster::stateless_router",
                    node_id = %node_id_for_hook,
                    generation,
                    evicted_channels = evicted,
                    "stateless router reloaded outbound gRPC TLS config and evicted cached peer channels"
                );
                Ok(())
            })
        });
        Ok(Arc::new(Self {
            config,
            edge_http,
            topology: RwLock::new(None),
            discovered_inventory_id: RwLock::new(None),
            channels,
            client_tls,
            _tls_reload_guard: tls_reload_guard,
            rr: AtomicUsize::new(0),
            ready: AtomicBool::new(false),
            metrics: RouterMetrics::default(),
        }))
    }
    pub fn client_tls(&self) -> Option<&Arc<ReloadableGrpcClientTls>> {
        self.client_tls.as_ref()
    }
    pub fn cached_channel_count(&self) -> usize {
        self.channels.lock().len()
    }
    fn normalize_peer_addr(&self, raw: &str) -> String {
        normalize_grpc_addr_with_tls(raw, self.client_tls.is_some())
    }
    pub fn config(&self) -> &StatelessRouterConfig {
        &self.config
    }
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }
    fn router_region(&self) -> Option<&str> {
        self.config
            .region
            .as_deref()
            .map(str::trim)
            .filter(|region| !region.is_empty())
    }
    fn current_inventory_prefix(&self) -> String {
        match self.config.inventory_id.as_deref() {
            Some(explicit) => inventory_prefix(Some(explicit)).to_string(),
            None => inventory_prefix(self.discovered_inventory_id.read().as_deref()).to_string(),
        }
    }
    fn record_inventory_mismatch(&self, peer_addr: &str, error_msg: &str) {
        self.metrics
            .inventory_mismatch_total
            .fetch_add(1, Ordering::Relaxed);
        let prefix = self.current_inventory_prefix();
        tracing::warn!(
            target: "reddb::cluster::stateless_router",
            node_id = %self.config.node_id,
            peer = %peer_addr,
            inventory_prefix = %prefix,
            error = %error_msg,
            "stateless router detected cluster inventory mismatch"
        );
    }
    pub(crate) fn record_pgwire_connection_open(&self) {
        self.metrics
            .pgwire_connections_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .pgwire_active_connections
            .fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_pgwire_connection_close(&self) {
        let _ = self.metrics.pgwire_active_connections.fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |current| Some(current.saturating_sub(1)),
        );
    }
    pub(crate) fn record_pgwire_query(&self) {
        self.metrics
            .pgwire_queries_total
            .fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_pgwire_txn_session(&self) {
        self.metrics
            .pgwire_txn_sessions_total
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn render_prometheus_metrics(&self) -> String {
        use std::fmt::Write as _;
        let ready = self.is_ready();
        let (peers_count, ranges_count) = {
            let guard = self.topology.read();
            match guard.as_ref().filter(|_| ready) {
                Some(cached) => (
                    cached.reply.peers.len(),
                    cached
                        .ranges_by_collection
                        .values()
                        .map(Vec::len)
                        .sum::<usize>(),
                ),
                None => (0, 0),
            }
        };
        let topology_loaded = u8::from(ready);
        let forward_requests = self.metrics.forward_requests_total.load(Ordering::Relaxed);
        let forward_errors = self.metrics.forward_errors_total.load(Ordering::Relaxed);
        let mirror_reads = self
            .metrics
            .mirror_routed_reads_total
            .load(Ordering::Relaxed);
        let local_mirror_reads = self
            .metrics
            .local_region_mirror_reads_total
            .load(Ordering::Relaxed);
        let owner_requests = self
            .metrics
            .owner_routed_requests_total
            .load(Ordering::Relaxed);
        let inventory_mismatches = self
            .metrics
            .inventory_mismatch_total
            .load(Ordering::Relaxed);
        let refresh_ok = self
            .metrics
            .topology_refresh_ok_total
            .load(Ordering::Relaxed);
        let refresh_err = self
            .metrics
            .topology_refresh_err_total
            .load(Ordering::Relaxed);
        let moved_retries = self.metrics.moved_retries_total.load(Ordering::Relaxed);
        let watch_deltas = self
            .metrics
            .topology_watch_deltas_total
            .load(Ordering::Relaxed);
        let pgwire_connections = self
            .metrics
            .pgwire_connections_total
            .load(Ordering::Relaxed);
        let pgwire_active = self
            .metrics
            .pgwire_active_connections
            .load(Ordering::Relaxed);
        let pgwire_queries = self.metrics.pgwire_queries_total.load(Ordering::Relaxed);
        let pgwire_txn_sessions = self
            .metrics
            .pgwire_txn_sessions_total
            .load(Ordering::Relaxed);
        let mut out = String::with_capacity(1792);
        let _ = writeln!(
            out,
            "# HELP reddb_router_up Whether the RedDB stateless router process is up (always 1)."
        );
        let _ = writeln!(out, "# TYPE reddb_router_up gauge");
        let _ = writeln!(out, "reddb_router_up 1");
        let _ = writeln!(
            out,
            "# HELP reddb_router_topology_loaded Whether the stateless router has loaded cluster topology (1) or not (0)."
        );
        let _ = writeln!(out, "# TYPE reddb_router_topology_loaded gauge");
        let _ = writeln!(out, "reddb_router_topology_loaded {topology_loaded}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_topology_peers Number of cluster peers known to the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_topology_peers gauge");
        let _ = writeln!(out, "reddb_router_topology_peers {peers_count}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_topology_ranges Number of cluster ranges known to the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_topology_ranges gauge");
        let _ = writeln!(out, "reddb_router_topology_ranges {ranges_count}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_forward_requests_total Total queries forwarded by the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_forward_requests_total counter");
        let _ = writeln!(
            out,
            "reddb_router_forward_requests_total {forward_requests}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_forward_errors_total Total forwarded queries that returned an error."
        );
        let _ = writeln!(out, "# TYPE reddb_router_forward_errors_total counter");
        let _ = writeln!(out, "reddb_router_forward_errors_total {forward_errors}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_mirror_routed_reads_total Total read queries routed to a hot mirror replica."
        );
        let _ = writeln!(out, "# TYPE reddb_router_mirror_routed_reads_total counter");
        let _ = writeln!(out, "reddb_router_mirror_routed_reads_total {mirror_reads}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_local_region_mirror_reads_total Total mirror-routed reads served by a mirror in the router's local region."
        );
        let _ = writeln!(
            out,
            "# TYPE reddb_router_local_region_mirror_reads_total counter"
        );
        let _ = writeln!(
            out,
            "reddb_router_local_region_mirror_reads_total {local_mirror_reads}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_owner_routed_requests_total Total queries routed to a range owner or data peer."
        );
        let _ = writeln!(
            out,
            "# TYPE reddb_router_owner_routed_requests_total counter"
        );
        let _ = writeln!(
            out,
            "reddb_router_owner_routed_requests_total {owner_requests}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_inventory_mismatch_total Total cluster inventory mismatch or rotation events observed by the router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_inventory_mismatch_total counter");
        let _ = writeln!(
            out,
            "reddb_router_inventory_mismatch_total {inventory_mismatches}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_topology_refresh_total Total topology refresh attempts by outcome."
        );
        let _ = writeln!(out, "# TYPE reddb_router_topology_refresh_total counter");
        let _ = writeln!(
            out,
            "reddb_router_topology_refresh_total{{outcome=\"ok\"}} {refresh_ok}"
        );
        let _ = writeln!(
            out,
            "reddb_router_topology_refresh_total{{outcome=\"error\"}} {refresh_err}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_moved_retries_total Total forwarded queries retried after a 421 MOVED redirect."
        );
        let _ = writeln!(out, "# TYPE reddb_router_moved_retries_total counter");
        let _ = writeln!(out, "reddb_router_moved_retries_total {moved_retries}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_topology_watch_deltas_total Total topology delta events applied from WatchTopology streams."
        );
        let _ = writeln!(
            out,
            "# TYPE reddb_router_topology_watch_deltas_total counter"
        );
        let _ = writeln!(
            out,
            "reddb_router_topology_watch_deltas_total {watch_deltas}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_pgwire_connections_total Total PGWire v3 client connections accepted by the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_pgwire_connections_total counter");
        let _ = writeln!(
            out,
            "reddb_router_pgwire_connections_total {pgwire_connections}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_pgwire_active_connections Current number of active PGWire v3 client connections on the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_pgwire_active_connections gauge");
        let _ = writeln!(
            out,
            "reddb_router_pgwire_active_connections {pgwire_active}"
        );
        let _ = writeln!(
            out,
            "# HELP reddb_router_pgwire_queries_total Total PGWire v3 queries executed through the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_pgwire_queries_total counter");
        let _ = writeln!(out, "reddb_router_pgwire_queries_total {pgwire_queries}");
        let _ = writeln!(
            out,
            "# HELP reddb_router_pgwire_txn_sessions_total Total sticky PGWire v3 transaction sessions opened through the stateless router."
        );
        let _ = writeln!(out, "# TYPE reddb_router_pgwire_txn_sessions_total counter");
        let _ = writeln!(
            out,
            "reddb_router_pgwire_txn_sessions_total {pgwire_txn_sessions}"
        );
        if let Some(tls) = &self.client_tls {
            let tls_generation = tls.generation();
            let tls_failures = tls.reload_failures_total();
            let _ = writeln!(
                out,
                "# HELP reddb_router_tls_reload_generation Monotonic generation of the stateless router's active outbound gRPC TLS configuration."
            );
            let _ = writeln!(out, "# TYPE reddb_router_tls_reload_generation gauge");
            let _ = writeln!(out, "reddb_router_tls_reload_generation {tls_generation}");
            let _ = writeln!(
                out,
                "# HELP reddb_router_tls_reload_failures_total Total failed outbound gRPC TLS reload attempts on the stateless router."
            );
            let _ = writeln!(out, "# TYPE reddb_router_tls_reload_failures_total counter");
            let _ = writeln!(out, "reddb_router_tls_reload_failures_total {tls_failures}");
        }
        out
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
                    list_partitions: ListPartitionRoutingTable::new(),
                    watch_catalog_version: 0,
                });
            }
        }
        drop(guard);
        self.ready.store(true, Ordering::Release);
        Ok(())
    }
    pub fn install_list_partition_map(&self, map: TopologyListPartitionMap) -> Result<(), String> {
        let mut guard = self.topology.write();
        match guard.as_mut() {
            Some(cached) => cached.list_partitions.upsert_from_proto(&map)?,
            None => {
                let mut list_partitions = ListPartitionRoutingTable::new();
                list_partitions.upsert_from_proto(&map)?;
                *guard = Some(CachedTopology {
                    reply: ClusterTopologyReply::default(),
                    ranges_by_collection: HashMap::new(),
                    list_partitions,
                    watch_catalog_version: 0,
                });
            }
        }
        Ok(())
    }
    pub fn resolve_list_partition(&self, collection: &str, raw_value: &str) -> Option<String> {
        self.topology
            .read()
            .as_ref()
            .and_then(|cached| {
                cached
                    .list_partitions
                    .resolve_partition_for_value(collection, raw_value)
            })
            .map(str::to_string)
    }
    pub fn apply_topology_delta(&self, delta: &TopologyDeltaEvent) -> Result<bool, String> {
        validate_topology_delta(delta)?;
        let mut guard = self.topology.write();
        if let Some(existing) = guard.as_ref() {
            let current_version = existing.watch_catalog_version;
            if delta.catalog_version > 0 {
                if delta.is_full_snapshot && delta.catalog_version < current_version {
                    return Ok(false);
                }
                if !delta.is_full_snapshot && delta.catalog_version <= current_version {
                    return Ok(false);
                }
            }
        }
        if delta.is_full_snapshot || guard.is_none() {
            let next = build_cached_topology_from_snapshot(delta, guard.as_ref())?;
            *guard = Some(next);
        } else if let Some(cached) = guard.as_mut() {
            apply_incremental_topology_delta(cached, delta)?;
        }
        drop(guard);
        self.ready.store(true, Ordering::Release);
        self.metrics
            .topology_watch_deltas_total
            .fetch_add(1, Ordering::AcqRel);
        Ok(true)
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
        let previous = self.discovered_inventory_id.write().replace(digest.clone());
        if let Some(prev) = previous.as_deref() {
            if prev != digest.as_str() {
                self.metrics
                    .inventory_mismatch_total
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    target: "reddb::cluster::stateless_router",
                    node_id = %self.config.node_id,
                    peer = %addr,
                    inventory_prefix = %inventory_prefix(Some(prev)),
                    discovered_inventory_prefix = %inventory_prefix(Some(&digest)),
                    error = "discovered cluster inventory digest changed",
                    "stateless router detected cluster inventory digest change during auto-discovery"
                );
            }
        }
        tracing::info!(
            target: "reddb::cluster::stateless_router",
            node_id = %self.config.node_id,
            peer = %addr,
            inventory_prefix = %inventory_prefix(Some(&digest)),
            "stateless router auto-discovered managed cluster inventory"
        );
        Ok(Some(digest))
    }
    async fn peer_channel(&self, raw_addr: &str) -> Result<Channel, String> {
        let addr = self.normalize_peer_addr(raw_addr);
        let tls_generation = self
            .client_tls
            .as_deref()
            .map_or(0, ReloadableGrpcClientTls::generation);
        if let Some(existing) = self
            .channels
            .lock()
            .get(&addr)
            .filter(|entry| entry.tls_generation == tls_generation)
        {
            return Ok(existing.channel.clone());
        }
        let mut endpoint = Endpoint::from_shared(addr.clone())
            .map_err(|err| format!("invalid peer gRPC address '{addr}': {err}"))?
            .connect_timeout(self.config.rpc_timeout)
            .timeout(self.config.rpc_timeout);
        if let Some(tls) = self
            .client_tls
            .as_ref()
            .filter(|_| is_https_grpc_addr(&addr))
        {
            endpoint = endpoint
                .tls_config(tls.current_config())
                .map_err(|err| format!("configure peer gRPC TLS '{addr}': {err}"))?;
        }
        let channel = endpoint
            .connect()
            .await
            .map_err(|err| format!("connect peer gRPC '{addr}': {err}"))?;
        let mut cache = self.channels.lock();
        let current_tls_generation = self
            .client_tls
            .as_deref()
            .map_or(0, ReloadableGrpcClientTls::generation);
        if current_tls_generation == tls_generation {
            cache.insert(
                addr,
                CachedPeerChannel {
                    channel: channel.clone(),
                    tls_generation,
                },
            );
        }
        Ok(channel)
    }
    fn router_auth_request<T>(&self, message: T) -> Request<T> {
        let mut req = self.decorate_outbound(message);
        if let Some(value) = req.metadata_mut().remove("authorization") {
            req.metadata_mut()
                .insert("x-reddb-router-authorization", value);
        }
        req
    }
    async fn authenticate_at(
        &self,
        addr: &str,
        channel: Channel,
        auth: RouterAuthentication<'_>,
    ) -> Result<reddb_grpc_proto::PayloadReply, tonic::Status> {
        use reddb_grpc_proto::{red_db_client::RedDbClient, Empty, JsonPayloadRequest};
        let mut client = RedDbClient::new(channel.clone());
        for attempt in 0..=1 {
            let result = tokio::time::timeout(self.config.rpc_timeout, async {
                match auth {
                    RouterAuthentication::Identity(token) => {
                        let mut req = self.router_auth_request(Empty {});
                        if let Some(token) = token {
                            if token.trim().is_empty() {
                                return Err(tonic::Status::unauthenticated("empty token"));
                            }
                            let mut value = MetadataValue::try_from(format!("Bearer {token}"))
                                .map_err(|_| tonic::Status::unauthenticated("invalid token"))?;
                            value.set_sensitive(true);
                            req.metadata_mut().insert("authorization", value);
                        }
                        client.auth_who_am_i(req).await
                    }
                    RouterAuthentication::Login(payload) => {
                        client
                            .auth_login(self.router_auth_request(JsonPayloadRequest {
                                payload_json: payload.into(),
                            }))
                            .await
                    }
                }
            })
            .await
            .map_err(|_| tonic::Status::deadline_exceeded("router authentication timeout"))?;
            match result {
                Err(status) if is_inventory_mismatch_status(&status) => {
                    self.record_inventory_mismatch(addr, status.message());
                    if attempt == 0
                        && self.config.inventory_id.is_none()
                        && matches!(
                            self.discover_inventory_id(addr, channel.clone()).await,
                            Ok(Some(_))
                        )
                    {
                        continue;
                    }
                    return Err(tonic::Status::unavailable("router inventory mismatch"));
                }
                other => return other.map(tonic::Response::into_inner),
            }
        }
        Err(tonic::Status::unavailable("router inventory unavailable"))
    }
    pub(crate) async fn authenticate(
        &self,
        token: Option<&str>,
    ) -> Result<Caller, StatelessRouterError> {
        use StatelessRouterError::Unauthorized;
        for seed in self.config.seed_peers.iter().filter(|p| !p.is_witness) {
            let Ok(channel) = self.peer_channel(&seed.grpc_addr).await else {
                continue;
            };
            match self
                .authenticate_at(
                    &seed.grpc_addr,
                    channel,
                    RouterAuthentication::Identity(token),
                )
                .await
            {
                Ok(reply) => {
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
    pub(crate) async fn authenticate_pg_password(
        &self,
        username: &str,
        password: &str,
        tenant: Option<&str>,
    ) -> Result<Caller, StatelessRouterError> {
        use StatelessRouterError::Unauthorized;
        crate::bail_if!(password.trim().is_empty(), Unauthorized);
        if !username.trim().is_empty() {
            let mut body = serde_json::Map::new();
            body.insert(
                "username".to_string(),
                JsonValue::String(username.to_string()),
            );
            body.insert(
                "password".to_string(),
                JsonValue::String(password.to_string()),
            );
            if let Some(tenant_id) = tenant.map(str::trim).filter(|t| !t.is_empty()) {
                body.insert(
                    "tenant_id".to_string(),
                    JsonValue::String(tenant_id.to_string()),
                );
            }
            let payload_json = JsonValue::Object(body).to_string();
            for addr in self.topology_candidate_addrs() {
                let Ok(channel) = self.peer_channel(&addr).await else {
                    continue;
                };
                match self
                    .authenticate_at(&addr, channel, RouterAuthentication::Login(&payload_json))
                    .await
                {
                    Ok(reply) => {
                        if !reply.ok {
                            break;
                        }
                        let identity: JsonValue =
                            serde_json::from_str(&reply.payload).map_err(|_| Unauthorized)?;
                        return Caller::from_login_payload(&identity);
                    }
                    Err(status)
                        if matches!(
                            status.code(),
                            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                        ) =>
                    {
                        self.evict_channel(&addr);
                    }
                    Err(status) if status.code() == tonic::Code::ResourceExhausted => {
                        return Err(Unauthorized);
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
        }
        self.authenticate(Some(password)).await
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
        let addr = self.normalize_peer_addr(raw_addr);
        self.channels.lock().remove(&addr);
    }
    fn store_topology_reply(&self, reply: ClusterTopologyReply) -> ClusterTopologyReply {
        let mut guard = self.topology.write();
        let stored_reply = if let Some(existing) = guard
            .as_mut()
            .filter(|existing| existing.reply.catalog_version > reply.catalog_version)
        {
            merge_mirror_telemetry_from_reply(existing, &reply);
            existing.reply.clone()
        } else {
            let updated = CachedTopology::from_reply(reply.clone(), guard.as_ref());
            *guard = Some(updated);
            reply
        };
        drop(guard);
        self.ready.store(true, Ordering::Release);
        stored_reply
    }
    pub async fn refresh_topology(&self) -> Result<ClusterTopologyReply, String> {
        self.refresh_topology_with_mode(true).await
    }
    async fn refresh_topology_with_mode(
        &self,
        clear_ready_on_err: bool,
    ) -> Result<ClusterTopologyReply, String> {
        match self.refresh_topology_inner(clear_ready_on_err).await {
            Ok(reply) => {
                self.metrics
                    .topology_refresh_ok_total
                    .fetch_add(1, Ordering::Relaxed);
                Ok(reply)
            }
            Err(err) => {
                self.metrics
                    .topology_refresh_err_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }
    fn topology_candidate_addrs(&self) -> Vec<String> {
        let mut candidates: Vec<String> = Vec::new();
        let mut push_unique = |raw: &str| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return;
            }
            let norm = self.normalize_peer_addr(trimmed);
            if !candidates.contains(&norm) {
                candidates.push(norm);
            }
        };
        let local_region = self.router_region();
        if let Some(current) = self.topology.read().as_ref() {
            let non_witness_peers: Vec<&ClusterPeerEndpoint> = current
                .reply
                .peers
                .iter()
                .filter(|peer| !peer.is_witness && !peer.grpc_addr.trim().is_empty())
                .collect();
            let leader_norm = (!current.reply.supervisor_leader_addr.trim().is_empty())
                .then(|| self.normalize_peer_addr(&current.reply.supervisor_leader_addr));
            let leader_is_non_witness = leader_norm.as_deref().is_some_and(|leader| {
                non_witness_peers
                    .iter()
                    .any(|peer| self.normalize_peer_addr(&peer.grpc_addr) == leader)
            });

            // 1. Local-region data peers first (local supervisor leader first): avoids WAN RTT
            //    and guarantees fresh local-region mirror watermarks even on Raft followers.
            if let Some(local) = local_region {
                if let Some(leader) = leader_norm.as_deref().filter(|_| leader_is_non_witness) {
                    if non_witness_peers.iter().any(|peer| {
                        peer.region_id.trim() == local
                            && self.normalize_peer_addr(&peer.grpc_addr) == leader
                    }) {
                        push_unique(leader);
                    }
                }
                for peer in &non_witness_peers {
                    if peer.region_id.trim() == local {
                        push_unique(&peer.grpc_addr);
                    }
                }
            }

            // 2. Non-witness supervisor leader next (authoritative global mirror watermarks).
            if let Some(leader) = leader_norm.as_deref().filter(|_| leader_is_non_witness) {
                push_unique(leader);
            }

            // 3. Remaining non-witness topology peers.
            for peer in &non_witness_peers {
                push_unique(&peer.grpc_addr);
            }
        }
        // 4. Configured seed peers as bootstrap / fallback.
        for seed in &self.config.seed_peers {
            if !seed.is_witness && !seed.grpc_addr.trim().is_empty() {
                push_unique(&seed.grpc_addr);
            }
        }
        candidates
    }
    async fn peer_stream_channel(&self, raw_addr: &str) -> Result<Channel, String> {
        let addr = self.normalize_peer_addr(raw_addr);
        let mut endpoint = Endpoint::from_shared(addr.clone())
            .map_err(|err| format!("invalid peer gRPC address '{addr}': {err}"))?
            .connect_timeout(self.config.rpc_timeout);
        if let Some(tls) = self
            .client_tls
            .as_ref()
            .filter(|_| is_https_grpc_addr(&addr))
        {
            endpoint = endpoint
                .tls_config(tls.current_config())
                .map_err(|err| format!("configure peer gRPC TLS '{addr}': {err}"))?;
        }
        endpoint
            .connect()
            .await
            .map_err(|err| format!("connect peer gRPC '{addr}': {err}"))
    }
    async fn open_watch_topology_stream(
        &self,
        seed_addr: &str,
        since_catalog_version: u64,
    ) -> Result<Option<tonic::Streaming<TopologyDeltaEvent>>, String> {
        let channel = self.peer_stream_channel(seed_addr).await?;
        let mut client = crate::grpc::topology_service::topology_client(channel.clone());
        let build_req = || {
            self.decorate_outbound(WatchTopologyRequest {
                since_catalog_version,
                subscriber_id: self.config.node_id.clone(),
                filter_collection: String::new(),
            })
        };
        match tokio::time::timeout(self.config.rpc_timeout, client.watch_topology(build_req()))
            .await
        {
            Ok(Ok(resp)) => Ok(Some(resp.into_inner())),
            Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => Ok(None),
            Ok(Err(status)) if is_inventory_mismatch_status(&status) => {
                self.record_inventory_mismatch(seed_addr, status.message());
                if self.config.inventory_id.is_some() {
                    return Err(format!("{seed_addr}: watch_topology failed: {status}"));
                }
                *self.discovered_inventory_id.write() = None;
                let discovered = self.discover_inventory_id(seed_addr, channel).await?;
                if discovered.is_none() {
                    return Err(format!("{seed_addr}: watch_topology failed: {status}"));
                }
                match tokio::time::timeout(
                    self.config.rpc_timeout,
                    client.watch_topology(build_req()),
                )
                .await
                {
                    Ok(Ok(resp)) => Ok(Some(resp.into_inner())),
                    Ok(Err(retry_status)) if retry_status.code() == tonic::Code::Unimplemented => {
                        Ok(None)
                    }
                    Ok(Err(retry_status)) => {
                        if is_inventory_mismatch_status(&retry_status) {
                            self.record_inventory_mismatch(seed_addr, retry_status.message());
                        }
                        Err(format!(
                            "{seed_addr}: watch_topology retry failed: {retry_status}"
                        ))
                    }
                    Err(_) => Err(format!("{seed_addr}: watch_topology timed out")),
                }
            }
            Ok(Err(status)) => Err(format!("{seed_addr}: watch_topology failed: {status}")),
            Err(_) => Err(format!("{seed_addr}: watch_topology timed out")),
        }
    }
    pub async fn run_watch_topology_once(
        &self,
        seed_addr: &str,
    ) -> Result<WatchTopologyOutcome, String> {
        self.run_watch_topology_once_with_flag(seed_addr, None)
            .await
    }
    async fn run_watch_topology_once_with_flag(
        &self,
        seed_addr: &str,
        active_flag: Option<&AtomicBool>,
    ) -> Result<WatchTopologyOutcome, String> {
        struct StreamActiveGuard<'a> {
            flag: Option<&'a AtomicBool>,
        }
        impl Drop for StreamActiveGuard<'_> {
            fn drop(&mut self) {
                if let Some(flag) = self.flag {
                    flag.store(false, Ordering::Release);
                }
            }
        }
        let since_catalog_version = self
            .topology
            .read()
            .as_ref()
            .filter(|_| self.is_ready())
            .map_or(0, |cached| cached.watch_catalog_version);
        let Some(mut stream) = self
            .open_watch_topology_stream(seed_addr, since_catalog_version)
            .await?
        else {
            tracing::info!(
                target: "reddb::cluster::stateless_router",
                node_id = %self.config.node_id,
                seed = %seed_addr,
                "peer does not implement WatchTopology; falling back to GetClusterTopology polling"
            );
            self.refresh_topology().await?;
            return Ok(WatchTopologyOutcome::FallbackPolled);
        };
        if let Some(flag) = active_flag {
            flag.store(true, Ordering::Release);
        }
        let _active_guard = StreamActiveGuard { flag: active_flag };
        let mut deltas_applied: u64 = 0;
        loop {
            match stream.message().await {
                Ok(Some(delta)) => {
                    if self.apply_topology_delta(&delta)? {
                        deltas_applied = deltas_applied.saturating_add(1);
                    }
                }
                Ok(None) => {
                    return Ok(WatchTopologyOutcome::StreamEnded { deltas_applied });
                }
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    self.refresh_topology().await?;
                    return Ok(WatchTopologyOutcome::FallbackPolled);
                }
                Err(status) => {
                    return Err(format!(
                        "{seed_addr}: watch_topology stream error: {status}"
                    ));
                }
            }
        }
    }
    async fn refresh_topology_inner(
        &self,
        clear_ready_on_err: bool,
    ) -> Result<ClusterTopologyReply, String> {
        let candidates = self.topology_candidate_addrs();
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
                Ok(Err(status)) if is_inventory_mismatch_status(&status) => {
                    self.record_inventory_mismatch(&addr, status.message());
                    if self.config.inventory_id.is_some() {
                        self.evict_channel(&addr);
                        last_err = format!("{addr}: {status}");
                        continue;
                    }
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
                                    if is_inventory_mismatch_status(&retry_status) {
                                        self.record_inventory_mismatch(
                                            &addr,
                                            retry_status.message(),
                                        );
                                    }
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
        if clear_ready_on_err {
            self.ready.store(false, Ordering::Release);
        }
        Err(format!("cluster topology refresh failed: {last_err}"))
    }
    pub fn spawn_topology_watcher(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let router = Arc::clone(self);
        tokio::spawn(async move {
            let watch_active = Arc::new(AtomicBool::new(false));
            let poll_router = Arc::clone(&router);
            let poll_watch_active = Arc::clone(&watch_active);
            let watch_task = async move {
                let mut watch_stream_supported = true;
                while watch_stream_supported {
                    let candidates = router.topology_candidate_addrs();
                    if candidates.is_empty() {
                        tokio::time::sleep(router.config.topology_poll_interval).await;
                        continue;
                    }
                    let mut all_unimplemented = true;
                    let mut streamed = false;
                    for addr in candidates {
                        match router
                            .run_watch_topology_once_with_flag(&addr, Some(watch_active.as_ref()))
                            .await
                        {
                            Ok(WatchTopologyOutcome::FallbackPolled) => {}
                            Ok(WatchTopologyOutcome::StreamEnded { .. }) => {
                                all_unimplemented = false;
                                streamed = true;
                                break;
                            }
                            Err(err) => {
                                all_unimplemented = false;
                                tracing::warn!(
                                    target: "reddb::cluster::stateless_router",
                                    node_id = %router.config.node_id,
                                    seed = %addr,
                                    error = %err,
                                    "stateless router WatchTopology stream failed; trying next seed"
                                );
                            }
                        }
                    }
                    if all_unimplemented {
                        watch_stream_supported = false;
                        break;
                    }
                    let retry_delay = if streamed {
                        Duration::from_millis(100)
                    } else {
                        router.config.topology_poll_interval
                    };
                    tokio::time::sleep(retry_delay).await;
                }
            };
            let poll_task = async move {
                let mut interval = tokio::time::interval(poll_router.config.topology_poll_interval);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    interval.tick().await;
                    let clear_ready_on_err = !poll_watch_active.load(Ordering::Acquire);
                    if let Err(err) = poll_router
                        .refresh_topology_with_mode(clear_ready_on_err)
                        .await
                    {
                        tracing::warn!(
                            target: "reddb::cluster::stateless_router",
                            node_id = %poll_router.config.node_id,
                            error = %err,
                            "stateless router topology poll failed"
                        );
                    }
                }
            };
            tokio::join!(watch_task, poll_task);
        })
    }
    fn resolve_peer_from_hint(
        &self,
        raw_hint: &str,
        peers: &[ClusterPeerEndpoint],
    ) -> Option<(String, String)> {
        let trimmed = raw_hint.trim();
        if trimmed.is_empty() {
            return None;
        }
        let normalized_hint = self.normalize_peer_addr(trimmed);
        for peer in peers {
            if peer.is_witness || peer.grpc_addr.trim().is_empty() {
                continue;
            }
            let peer_grpc = self.normalize_peer_addr(&peer.grpc_addr);
            if peer.node_id == trimmed
                || peer.grpc_addr == trimmed
                || peer_grpc == normalized_hint
                || (!peer.redwire_addr.is_empty() && peer.redwire_addr == trimmed)
                || (!peer.http_addr.is_empty() && peer.http_addr == trimmed)
            {
                return Some((peer.node_id.clone(), peer_grpc));
            }
        }
        for seed in &self.config.seed_peers {
            if seed.is_witness || seed.grpc_addr.trim().is_empty() {
                continue;
            }
            let seed_grpc = self.normalize_peer_addr(&seed.grpc_addr);
            if seed.node_id == trimmed
                || seed.grpc_addr == trimmed
                || seed_grpc == normalized_hint
                || (!seed.redwire_addr.is_empty() && seed.redwire_addr == trimmed)
                || (!seed.http_addr.is_empty() && seed.http_addr == trimmed)
            {
                return Some((seed.node_id.clone(), seed_grpc));
            }
        }
        if trimmed.contains(':') && Endpoint::from_shared(normalized_hint.clone()).is_ok() {
            return Some((trimmed.to_string(), normalized_hint));
        }
        None
    }
    fn resolve_and_apply_moved_hint(
        &self,
        moved: &MovedRedirect,
        current_target: &RoutedPeerTarget,
    ) -> Option<RoutedPeerTarget> {
        let mut guard = self.topology.write();
        let peers = guard
            .as_ref()
            .map(|cached| cached.reply.peers.as_slice())
            .unwrap_or(&[]);
        let (owner_id, owner_grpc_addr) = self.resolve_peer_from_hint(&moved.owner_addr, peers)?;
        if owner_grpc_addr == current_target.grpc_addr
            && moved.range_id == current_target.expected_range_id
            && moved.ownership_epoch <= current_target.expected_epoch
        {
            return None;
        }
        if let Some(cached) = guard.as_mut() {
            if let Some(routes) = cached.ranges_by_collection.get_mut(&moved.collection) {
                if let Some(range) = routes.iter_mut().find(|r| r.range_id == moved.range_id) {
                    if moved.ownership_epoch >= range.ownership_epoch {
                        range.owner_id = owner_id.clone();
                        range.owner_grpc_addr = owner_grpc_addr.clone();
                        range.ownership_epoch = moved.ownership_epoch;
                        range.catalog_version = range.catalog_version.max(moved.catalog_version);
                    }
                }
            }
            if let Some(proto_range) = cached
                .reply
                .ranges
                .iter_mut()
                .find(|r| r.collection == moved.collection && r.range_id == moved.range_id)
            {
                if moved.ownership_epoch >= proto_range.ownership_epoch {
                    proto_range.owner_id = owner_id.clone();
                    proto_range.owner_grpc_addr = owner_grpc_addr.clone();
                    proto_range.ownership_epoch = moved.ownership_epoch;
                    proto_range.catalog_version =
                        proto_range.catalog_version.max(moved.catalog_version);
                }
            }
        }
        Some(RoutedPeerTarget {
            node_id: owner_id,
            grpc_addr: owner_grpc_addr,
            is_mirror: false,
            collection: moved.collection.clone(),
            expected_range_id: moved.range_id,
            expected_epoch: moved.ownership_epoch,
            read_preference: "owner_strong".to_string(),
        })
    }
    fn pick_best_mirror(
        &self,
        candidates: Vec<RankedMirrorCandidate>,
    ) -> Option<RankedMirrorCandidate> {
        let best_rank = candidates
            .iter()
            .map(RankedMirrorCandidate::rank_key)
            .min()?;
        let mut top_tier: Vec<RankedMirrorCandidate> = candidates
            .into_iter()
            .filter(|candidate| candidate.rank_key() == best_rank)
            .collect();
        assert!(
            !top_tier.is_empty(),
            "invariant: best_rank came from candidates so top_tier is non-empty"
        );
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % top_tier.len();
        Some(top_tier.swap_remove(idx))
    }
    pub fn select_target(
        &self,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        read_only: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
    ) -> Result<RoutedPeerTarget, StatelessRouterError> {
        self.select_target_internal(
            collection,
            shard_key,
            read_only,
            max_lag_ms,
            allow_primary_fallback,
            None,
            None,
        )
        .map(|(target, _)| target)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn select_target_with_bookmark(
        &self,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        read_only: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
        min_bookmark: Option<&str>,
    ) -> Result<RoutedPeerTarget, StatelessRouterError> {
        self.select_target_internal(
            collection,
            shard_key,
            read_only,
            max_lag_ms,
            allow_primary_fallback,
            None,
            min_bookmark,
        )
        .map(|(target, _)| target)
    }
    #[allow(clippy::too_many_arguments)]
    fn select_target_internal(
        &self,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        read_only: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
        explicit_read_preference: Option<&str>,
        min_bookmark: Option<&str>,
    ) -> Result<(RoutedPeerTarget, bool), StatelessRouterError> {
        let current = self.topology.read();
        let cached = current
            .as_ref()
            .filter(|_| self.is_ready())
            .ok_or_else(|| {
                StatelessRouterError::Unavailable("cluster topology not yet loaded".to_string())
            })?;
        let snapshot = &cached.reply;
        let use_mirrors = match explicit_read_preference {
            Some("owner_strong") => false,
            Some("mirror_only" | "mirror_bounded") => true,
            _ => read_only,
        };
        let mirror_read_preference = match explicit_read_preference {
            Some("mirror_only") => "mirror_only".to_string(),
            Some("mirror_bounded") => "mirror_bounded".to_string(),
            _ if max_lag_ms.is_some() => "mirror_bounded".to_string(),
            _ => "mirror_only".to_string(),
        };
        let decoded_bookmark = parse_optional_bookmark(min_bookmark);
        if let (Some(coll), Some(key)) = (collection.filter(|c| !c.is_empty()), shard_key) {
            if let Some(range) = cached.find_range_for_key(coll, key) {
                return self.select_target_from_range(
                    snapshot,
                    range,
                    use_mirrors,
                    max_lag_ms,
                    allow_primary_fallback,
                    mirror_read_preference,
                    decoded_bookmark.as_ref(),
                );
            }
        }
        if use_mirrors {
            let local_region = self.router_region();
            let mut candidates: Vec<RankedMirrorCandidate> = Vec::new();
            for range in cached.all_ranges(collection) {
                for mirror in &range.hot_mirror_states {
                    if !mirror.healthy
                        || mirror.grpc_addr.trim().is_empty()
                        || !max_lag_ms.is_none_or(|limit| mirror.lag_ms <= limit)
                    {
                        continue;
                    }
                    let bookmark_satisfied =
                        mirror_satisfies_bookmark(range, mirror, decoded_bookmark.as_ref());
                    if let Some(existing) = candidates
                        .iter_mut()
                        .find(|candidate| candidate.node_id == mirror.node_id)
                    {
                        existing.bookmark_satisfied &= bookmark_satisfied;
                        existing.lag_ms = existing.lag_ms.max(mirror.lag_ms);
                    } else {
                        let is_local_region = local_region.is_some_and(|local| {
                            peer_region(&snapshot.peers, &mirror.node_id) == Some(local)
                        });
                        candidates.push(RankedMirrorCandidate {
                            node_id: mirror.node_id.clone(),
                            grpc_addr: self.normalize_peer_addr(&mirror.grpc_addr),
                            is_local_region,
                            bookmark_satisfied,
                            lag_ms: mirror.lag_ms,
                        });
                    }
                }
            }
            if let Some(picked) = self.pick_best_mirror(candidates) {
                return Ok((
                    RoutedPeerTarget {
                        node_id: picked.node_id,
                        grpc_addr: picked.grpc_addr,
                        is_mirror: true,
                        collection: collection.unwrap_or_default().to_string(),
                        expected_range_id: 0,
                        expected_epoch: 0,
                        read_preference: mirror_read_preference,
                    },
                    picked.is_local_region,
                ));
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
            .map(|p| (p.node_id.clone(), self.normalize_peer_addr(&p.grpc_addr)))
            .collect();
        crate::bail_if!(
            data_peers.is_empty(),
            StatelessRouterError::Unavailable("no live data peers in cluster topology".to_string(),)
        );
        if !read_only && !snapshot.supervisor_leader_addr.trim().is_empty() {
            let leader_addr = self.normalize_peer_addr(&snapshot.supervisor_leader_addr);
            if let Some((node_id, grpc_addr)) = data_peers
                .iter()
                .find(|(id, addr)| id == &snapshot.supervisor_leader_id || addr == &leader_addr)
            {
                return Ok((
                    RoutedPeerTarget {
                        node_id: node_id.clone(),
                        grpc_addr: grpc_addr.clone(),
                        is_mirror: false,
                        collection: collection.unwrap_or_default().to_string(),
                        expected_range_id: 0,
                        expected_epoch: 0,
                        read_preference: "owner_strong".into(),
                    },
                    false,
                ));
            }
        }
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % data_peers.len();
        let (node_id, grpc_addr) = data_peers[idx].clone();
        Ok((
            RoutedPeerTarget {
                node_id,
                grpc_addr,
                is_mirror: false,
                collection: collection.unwrap_or_default().to_string(),
                expected_range_id: 0,
                expected_epoch: 0,
                read_preference: "owner_strong".into(),
            },
            false,
        ))
    }
    #[allow(clippy::too_many_arguments)]
    fn select_target_from_range(
        &self,
        snapshot: &ClusterTopologyReply,
        range: &CachedRouterRange,
        use_mirrors: bool,
        max_lag_ms: Option<u64>,
        allow_primary_fallback: bool,
        mirror_read_preference: String,
        decoded_bookmark: Option<&DecodedBookmark>,
    ) -> Result<(RoutedPeerTarget, bool), StatelessRouterError> {
        if use_mirrors {
            let local_region = self.router_region();
            let candidates: Vec<RankedMirrorCandidate> = range
                .hot_mirror_states
                .iter()
                .filter(|m| {
                    m.healthy
                        && !m.grpc_addr.trim().is_empty()
                        && max_lag_ms.is_none_or(|limit| m.lag_ms <= limit)
                })
                .map(|m| RankedMirrorCandidate {
                    node_id: m.node_id.clone(),
                    grpc_addr: self.normalize_peer_addr(&m.grpc_addr),
                    is_local_region: local_region.is_some_and(|local| {
                        peer_region(&snapshot.peers, &m.node_id) == Some(local)
                    }),
                    bookmark_satisfied: mirror_satisfies_bookmark(range, m, decoded_bookmark),
                    lag_ms: m.lag_ms,
                })
                .collect();
            if let Some(picked) = self.pick_best_mirror(candidates) {
                return Ok((
                    RoutedPeerTarget {
                        node_id: picked.node_id,
                        grpc_addr: picked.grpc_addr,
                        is_mirror: true,
                        collection: range.collection.clone(),
                        expected_range_id: range.range_id,
                        expected_epoch: range.ownership_epoch,
                        read_preference: mirror_read_preference,
                    },
                    picked.is_local_region,
                ));
            }
            crate::bail_if!(!allow_primary_fallback, StatelessRouterError::ReadOnly(format!(
                    "no healthy hot mirror for collection '{}' range {} and allowPrimaryFallback=false",
                    range.collection, range.range_id
                )));
        }
        let owner_addr = if !range.owner_grpc_addr.trim().is_empty() {
            self.normalize_peer_addr(&range.owner_grpc_addr)
        } else if let Some(peer) = snapshot
            .peers
            .iter()
            .find(|p| p.node_id == range.owner_id && !p.grpc_addr.trim().is_empty())
        {
            self.normalize_peer_addr(&peer.grpc_addr)
        } else {
            return Err(StatelessRouterError::Unavailable(format!(
                "owner '{}' for collection '{}' range {} has no gRPC address",
                range.owner_id, range.collection, range.range_id
            )));
        };
        Ok((
            RoutedPeerTarget {
                node_id: range.owner_id.clone(),
                grpc_addr: owner_addr,
                is_mirror: false,
                collection: range.collection.clone(),
                expected_range_id: range.range_id,
                expected_epoch: range.ownership_epoch,
                read_preference: "owner_strong".into(),
            },
            false,
        ))
    }
    pub(crate) fn select_sticky_txn_peer(&self) -> Result<(String, String), StatelessRouterError> {
        let current = self.topology.read();
        let cached = current
            .as_ref()
            .filter(|_| self.is_ready())
            .ok_or_else(|| {
                StatelessRouterError::Unavailable("cluster topology not yet loaded".to_string())
            })?;
        let local_region = self.router_region();
        let mut local_peers: Vec<(String, String)> = Vec::new();
        let mut all_peers: Vec<(String, String)> = Vec::new();
        for peer in &cached.reply.peers {
            if peer.is_witness || peer.grpc_addr.trim().is_empty() {
                continue;
            }
            let entry = (
                peer.node_id.clone(),
                self.normalize_peer_addr(&peer.grpc_addr),
            );
            if local_region.is_some_and(|local| peer.region_id.trim() == local) {
                local_peers.push(entry.clone());
            }
            all_peers.push(entry);
        }
        if all_peers.is_empty() {
            for seed in &self.config.seed_peers {
                if seed.is_witness || seed.grpc_addr.trim().is_empty() {
                    continue;
                }
                all_peers.push((
                    seed.node_id.clone(),
                    self.normalize_peer_addr(&seed.grpc_addr),
                ));
            }
        }
        let pool = if !local_peers.is_empty() {
            &local_peers
        } else {
            &all_peers
        };
        crate::bail_if!(
            pool.is_empty(),
            StatelessRouterError::Unavailable("no live data peers in cluster topology".to_string())
        );
        let idx = self.rr.fetch_add(1, Ordering::Relaxed) % pool.len();
        Ok(pool[idx].clone())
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
        self.forward_sql_with_options(
            caller,
            sql,
            params_json,
            commit_policy,
            collection,
            shard_key,
            ForwardQueryOptions {
                read_only,
                max_lag_ms,
                allow_primary_fallback,
                ..Default::default()
            },
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn forward_sql_with_options(
        &self,
        caller: &Caller,
        sql: &str,
        params_json: Vec<u8>,
        commit_policy: Option<&str>,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        options: ForwardQueryOptions,
    ) -> Result<JsonValue, StatelessRouterError> {
        self.forward_sql_structured_with_options(
            caller,
            sql,
            params_json,
            commit_policy,
            collection,
            shard_key,
            options,
        )
        .await
        .map(RouterForwardResult::into_http_json)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn forward_sql_structured(
        &self,
        caller: &Caller,
        sql: &str,
        params_json: Vec<u8>,
        commit_policy: Option<&str>,
        read_only: bool,
    ) -> Result<RouterForwardResult, StatelessRouterError> {
        self.forward_sql_structured_with_options(
            caller,
            sql,
            params_json,
            commit_policy,
            None,
            None,
            ForwardQueryOptions {
                read_only,
                allow_primary_fallback: true,
                ..Default::default()
            },
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn forward_sql_structured_with_options(
        &self,
        caller: &Caller,
        sql: &str,
        params_json: Vec<u8>,
        commit_policy: Option<&str>,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        options: ForwardQueryOptions,
    ) -> Result<RouterForwardResult, StatelessRouterError> {
        self.metrics
            .forward_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let result = self
            .forward_sql_inner(
                caller,
                sql,
                params_json,
                commit_policy,
                collection,
                shard_key,
                options,
            )
            .await;
        if result.is_err() {
            self.metrics
                .forward_errors_total
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn forward_pinned_txn_sql(
        &self,
        peer_grpc_addr: &str,
        remote_conn_id: u64,
        caller: &Caller,
        sql: &str,
        params_json: Option<&str>,
        commit_policy: &str,
        read_only: bool,
    ) -> Result<RouterForwardResult, StatelessRouterError> {
        assert!(
            remote_conn_id > 0,
            "invariant: sticky remote_conn_id must be non-zero"
        );
        self.metrics
            .forward_requests_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .owner_routed_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let result = self
            .forward_pinned_txn_sql_inner(
                peer_grpc_addr,
                remote_conn_id,
                caller,
                sql,
                params_json,
                commit_policy,
                read_only,
            )
            .await;
        if result.is_err() {
            self.metrics
                .forward_errors_total
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    fn build_pinned_txn_request(
        &self,
        caller: &Caller,
        sql: &str,
        params_bytes: &[u8],
        encoded_policy: &str,
        effective_read_only: bool,
        origin_region: &str,
    ) -> ClusterForwardRequest {
        ClusterForwardRequest {
            sql: sql.to_string(),
            params_json: params_bytes.to_vec(),
            commit_policy: encoded_policy.to_string(),
            hop: 0,
            collection: String::new(),
            expected_range_id: 0,
            expected_epoch: 0,
            local_only: false,
            principal: caller.username.clone(),
            tenant: caller.tenant.clone(),
            role: caller
                .role
                .map(|role| role.as_str().to_owned())
                .unwrap_or_default(),
            principal_tenant: caller.tenant.clone(),
            read_only: effective_read_only,
            anonymous_request: caller.role.is_none(),
            read_preference: "owner_strong".to_string(),
            max_lag_ms: 0,
            client_ip: caller
                .client_ip
                .filter(|_| caller.role.is_some())
                .map(|ip| ip.to_string())
                .unwrap_or_default(),
            allow_partial_regions: false,
            min_bookmark: String::new(),
            bookmark_wait_timeout_ms: 0,
            causal_fallback: String::new(),
            operation_id: String::new(),
            operation_created_at_ms: 0,
            origin_region: origin_region.to_string(),
        }
    }
    #[allow(clippy::too_many_arguments)]
    async fn forward_pinned_txn_sql_inner(
        &self,
        peer_grpc_addr: &str,
        remote_conn_id: u64,
        caller: &Caller,
        sql: &str,
        params_json: Option<&str>,
        commit_policy: &str,
        read_only: bool,
    ) -> Result<RouterForwardResult, StatelessRouterError> {
        let normalized_policy = if commit_policy.trim().is_empty() {
            String::new()
        } else {
            crate::replication::CommitPolicy::parse_strict(commit_policy)
                .map(|p| p.detail_label().to_string())
                .ok_or_else(|| {
                    StatelessRouterError::InvalidRequest("invalid commit policy".into())
                })?
        };
        let encoded_policy = format!("__reddb_txn_v1:{normalized_policy}|{remote_conn_id}");
        let effective_read_only = read_only || caller.role.is_some_and(|role| !role.can_write());
        let params_bytes = params_json
            .filter(|raw| !raw.is_empty())
            .map(|raw| raw.as_bytes().to_vec())
            .unwrap_or_default();
        let origin_region = self.router_region().unwrap_or_default().to_string();
        for attempt in 0..2 {
            let channel = self
                .peer_channel(peer_grpc_addr)
                .await
                .map_err(StatelessRouterError::Unavailable)?;
            let mut client = supervisor_client(channel.clone());
            let req = self.build_pinned_txn_request(
                caller,
                sql,
                &params_bytes,
                &encoded_policy,
                effective_read_only,
                &origin_region,
            );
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
                Ok(Err(status)) if is_inventory_mismatch_status(&status) => {
                    self.record_inventory_mismatch(peer_grpc_addr, status.message());
                    if self.config.inventory_id.is_none() && attempt == 0 {
                        *self.discovered_inventory_id.write() = None;
                        if let Ok(Some(_)) =
                            self.discover_inventory_id(peer_grpc_addr, channel).await
                        {
                            continue;
                        }
                    }
                    self.evict_channel(peer_grpc_addr);
                    return Err(StatelessRouterError::Unavailable(format!(
                        "forward_pinned_txn_sql to {peer_grpc_addr} failed: {status}"
                    )));
                }
                Ok(Err(status)) => {
                    self.evict_channel(peer_grpc_addr);
                    return Err(StatelessRouterError::Unavailable(format!(
                        "forward_pinned_txn_sql to {peer_grpc_addr} failed: {status}"
                    )));
                }
                Err(_) => {
                    self.evict_channel(peer_grpc_addr);
                    return Err(StatelessRouterError::Unavailable(format!(
                        "forward_pinned_txn_sql to {peer_grpc_addr} timed out"
                    )));
                }
            };
            return decode_pinned_txn_reply(reply);
        }
        Err(StatelessRouterError::Unavailable(
            "pinned transaction retry budget exhausted".to_string(),
        ))
    }
    #[allow(clippy::too_many_arguments)]
    async fn forward_sql_inner(
        &self,
        caller: &Caller,
        sql: &str,
        params_json: Vec<u8>,
        commit_policy: Option<&str>,
        collection: Option<&str>,
        shard_key: Option<&[u8]>,
        options: ForwardQueryOptions,
    ) -> Result<RouterForwardResult, StatelessRouterError> {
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
        let pref_uses_mirrors = matches!(
            options.read_preference.as_deref(),
            Some("mirror_only" | "mirror_bounded")
        );
        let read_only = options.read_only
            || pref_uses_mirrors
            || caller.role.is_some_and(|role| !role.can_write());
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
        let is_distributed_join = matches!(statement, Some(QueryExpr::Join(_)));
        let is_explain =
            matches!(statement, Some(QueryExpr::Explain(_))) || is_explain_analyze_sql(sql);
        let rewritten_follower_sql = resolve_router_follower_read(sql, statement.as_ref())?;
        let is_follower_read = rewritten_follower_sql.is_some();
        let effective_sql = rewritten_follower_sql.as_deref().unwrap_or(sql);
        let effective_read_preference = if is_follower_read && options.read_preference.is_none() {
            Some("mirror_bounded")
        } else if (is_distributed_join || is_explain) && options.read_preference.is_none() {
            Some("owner_strong")
        } else {
            options.read_preference.as_deref()
        };
        let effective_max_lag_ms = if is_follower_read {
            options.max_lag_ms.or(Some(
                crate::cluster::follower_read::DEFAULT_FOLLOWER_READ_RETENTION_MS,
            ))
        } else {
            options.max_lag_ms
        };
        let effective_read_only = read_only || is_follower_read;
        let effective_allow_primary_fallback = options.allow_primary_fallback
            || is_distributed_join
            || is_explain
            || (is_follower_read && options.read_preference.is_none());
        let origin_region = options
            .origin_region
            .as_deref()
            .map(str::trim)
            .filter(|region| !region.is_empty())
            .or_else(|| self.router_region())
            .unwrap_or_default()
            .to_string();
        let bookmark_wait_timeout_ms = if options.min_bookmark.is_some() {
            options
                .bookmark_wait_timeout_ms
                .unwrap_or(DEFAULT_BOOKMARK_WAIT_TIMEOUT_MS)
                .min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS)
        } else {
            options
                .bookmark_wait_timeout_ms
                .unwrap_or(0)
                .min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS)
        };
        let resolve_with_pref = |pref: Option<&str>| {
            let inferred = statement.as_ref().and_then(|expr| {
                let guard = self.topology.read();
                routing_key_for_cached(expr, guard.as_ref()?)
            });
            let (collection, shard_key) = match &inferred {
                Some((name, key)) => (Some(name.as_str()), Some(key.as_slice())),
                None => (collection, shard_key),
            };
            self.select_target_internal(
                collection,
                shard_key,
                effective_read_only,
                effective_max_lag_ms,
                effective_allow_primary_fallback,
                pref,
                options.min_bookmark.as_deref(),
            )
        };
        let resolve = || resolve_with_pref(effective_read_preference);
        let (mut target, is_local_region_mirror) = resolve()?;
        if target.is_mirror {
            self.metrics
                .mirror_routed_reads_total
                .fetch_add(1, Ordering::Relaxed);
            if is_local_region_mirror {
                self.metrics
                    .local_region_mirror_reads_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        } else {
            self.metrics
                .owner_routed_requests_total
                .fetch_add(1, Ordering::Relaxed);
        }
        for attempt in 0..2 {
            let channel = self
                .peer_channel(&target.grpc_addr)
                .await
                .map_err(StatelessRouterError::Unavailable)?;
            let mut client = supervisor_client(channel.clone());
            let req = ClusterForwardRequest {
                sql: effective_sql.to_string(),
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
                read_only: effective_read_only,
                anonymous_request: caller.role.is_none(),
                read_preference: target.read_preference.clone(),
                max_lag_ms: effective_max_lag_ms.unwrap_or(0),
                client_ip: caller
                    .client_ip
                    .filter(|_| caller.role.is_some())
                    .map(|ip| ip.to_string())
                    .unwrap_or_default(),
                allow_partial_regions: options.allow_partial_regions,
                min_bookmark: options.min_bookmark.clone().unwrap_or_default(),
                bookmark_wait_timeout_ms,
                causal_fallback: options.causal_fallback.clone().unwrap_or_default(),
                operation_id: options.operation_id.clone().unwrap_or_default(),
                operation_created_at_ms: options.operation_created_at_ms.unwrap_or(0),
                origin_region: origin_region.clone(),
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
                Ok(Err(status)) if is_inventory_mismatch_status(&status) => {
                    self.record_inventory_mismatch(&target.grpc_addr, status.message());
                    if self.config.inventory_id.is_none() && attempt == 0 {
                        *self.discovered_inventory_id.write() = None;
                        if let Ok(Some(_)) =
                            self.discover_inventory_id(&target.grpc_addr, channel).await
                        {
                            continue;
                        }
                    }
                    self.evict_channel(&target.grpc_addr);
                    return Err(StatelessRouterError::Unavailable(format!(
                        "forward_query to {} failed: {status}",
                        target.grpc_addr
                    )));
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
                return decode_forward_reply(&reply);
            }
            if !reply.moved_json.is_empty() {
                if let Ok(moved) = decode_moved_redirect(&reply.moved_json) {
                    let terminal =
                        moved.reason.trim().eq_ignore_ascii_case("transaction") || attempt >= 1;
                    crate::bail_if!(
                        terminal,
                        StatelessRouterError::Moved(MovedRedirect {
                            owner_addr: String::new(),
                            ..moved
                        })
                    );
                    let hinted = if !(target.is_mirror && !options.allow_primary_fallback) {
                        self.resolve_and_apply_moved_hint(&moved, &target)
                    } else {
                        None
                    };
                    target = match hinted {
                        Some(next_target) => next_target,
                        None => {
                            self.refresh_topology()
                                .await
                                .map_err(StatelessRouterError::Unavailable)?;
                            let (next_target, _) = resolve()?;
                            next_target
                        }
                    };
                    self.metrics
                        .moved_retries_total
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            if attempt == 0
                && is_follower_read
                && target.is_mirror
                && effective_allow_primary_fallback
                && (reply.error.contains("SCATTER_UNAVAILABLE")
                    || reply.error.contains("FOLLOWER_READ_OWNER_FALLBACK"))
            {
                if let Ok((owner_target, _)) = resolve_with_pref(Some("owner_strong")) {
                    target = owner_target;
                    self.metrics
                        .owner_routed_requests_total
                        .fetch_add(1, Ordering::Relaxed);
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
            .route("/metrics", get(http_metrics))
            .route("/cluster/topology", get(http_cluster_topology))
            .route(
                "/cluster/schema-changes",
                get(http_cluster_schema_changes_list).post(http_cluster_schema_changes_start),
            )
            .route(
                "/v1/ops/cluster/schema-changes",
                get(http_cluster_schema_changes_list),
            )
            .route(
                "/v1/admin/cluster/schema-changes",
                post(http_cluster_schema_changes_start),
            )
            .route(
                "/cluster/schema-changes/{id}/cancel",
                post(http_cluster_schema_changes_cancel),
            )
            .route(
                "/v1/admin/cluster/schema-changes/{id}/cancel",
                post(http_cluster_schema_changes_cancel),
            )
            .route("/cluster/protocol", get(http_cluster_protocol))
            .route("/v1/ops/cluster/protocol", get(http_cluster_protocol))
            .route("/cluster/multi-raft", get(http_cluster_multi_raft_status))
            .route(
                "/v1/ops/cluster/multi-raft",
                get(http_cluster_multi_raft_status),
            )
            .route(
                "/cluster/multi-raft/propose",
                post(http_cluster_multi_raft_propose),
            )
            .route(
                "/v1/admin/cluster/multi-raft/propose",
                post(http_cluster_multi_raft_propose),
            )
            .route(
                "/cluster/multi-raft/transfer-leader",
                post(http_cluster_multi_raft_transfer_leader),
            )
            .route(
                "/v1/admin/cluster/multi-raft/transfer-leader",
                post(http_cluster_multi_raft_transfer_leader),
            )
            .route(
                "/cluster/changefeeds",
                get(http_cluster_changefeeds_list).post(http_cluster_changefeeds_create),
            )
            .route(
                "/v1/ops/cluster/changefeeds",
                get(http_cluster_changefeeds_list),
            )
            .route(
                "/v1/admin/cluster/changefeeds",
                post(http_cluster_changefeeds_create),
            )
            .route(
                "/cluster/changefeeds/{job_id}/events",
                get(http_cluster_changefeeds_events),
            )
            .route(
                "/v1/ops/cluster/changefeeds/{job_id}/events",
                get(http_cluster_changefeeds_events),
            )
            .route(
                "/cluster/changefeeds/{job_id}/pause",
                post(http_cluster_changefeeds_pause),
            )
            .route(
                "/v1/admin/cluster/changefeeds/{job_id}/pause",
                post(http_cluster_changefeeds_pause),
            )
            .route(
                "/cluster/changefeeds/{job_id}/resume",
                post(http_cluster_changefeeds_resume),
            )
            .route(
                "/v1/admin/cluster/changefeeds/{job_id}/resume",
                post(http_cluster_changefeeds_resume),
            )
            .route(
                "/cluster/changefeeds/{job_id}/cancel",
                post(http_cluster_changefeeds_cancel),
            )
            .route(
                "/v1/admin/cluster/changefeeds/{job_id}/cancel",
                post(http_cluster_changefeeds_cancel),
            )
            .route("/cluster/ranges/merge", post(http_cluster_ranges_merge))
            .route(
                "/v1/admin/cluster/ranges/merge",
                post(http_cluster_ranges_merge),
            )
            .route("/cluster/ranges/split", post(http_cluster_ranges_split))
            .route(
                "/v1/admin/cluster/ranges/split",
                post(http_cluster_ranges_split),
            )
            .route("/query", post(http_query))
            .route(
                "/kv/{collection}/{key}",
                get(http_kv_get).put(http_kv_put).delete(http_kv_delete),
            )
            .with_state(Arc::clone(self))
            .merge(self.edge_http.clone())
    }
    pub async fn serve_http(self: Arc<Self>, listener: TcpListener) -> Result<(), String> {
        self.serve_http_until(listener, std::future::pending())
            .await
    }
    pub(crate) async fn serve_http_until(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<(), String> {
        let app = self.build_http_router();
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown)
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
    pub async fn serve_pgwire(
        self: Arc<Self>,
        listener: TcpListener,
        tls: Option<crate::wire::WireTlsConfig>,
    ) -> Result<(), String> {
        crate::cluster::router_pgwire::serve_pgwire(self, listener, tls).await
    }
}

fn is_valid_inventory_digest(digest: &str) -> bool {
    digest.len() == INVENTORY_DIGEST_HEX_LEN && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_inventory_mismatch_status(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::PermissionDenied
        && status.message().contains("cluster inventory mismatch")
}

fn router_tls_reload_hook_name(node_id: &str) -> String {
    format!("stateless-router-grpc-client-tls:{node_id}")
}

fn normalize_grpc_addr_with_tls(raw: &str, tls_enabled: bool) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        if tls_enabled && scheme.eq_ignore_ascii_case("http") {
            format!("https://{rest}")
        } else {
            trimmed.to_string()
        }
    } else if tls_enabled {
        format!("https://{trimmed}")
    } else {
        format!("http://{trimmed}")
    }
}

fn is_https_grpc_addr(addr: &str) -> bool {
    addr.split_once("://")
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
}

fn is_read_only_allowed_sql(sql: &str) -> bool {
    let _guard = crate::runtime::execution_context::SessionReadOnlyGuard::install(true);
    crate::runtime::query_request::check_session_read_only_sql(sql, None).is_ok()
}

fn is_explain_analyze_sql(sql: &str) -> bool {
    let mut words = sql.split_whitespace();
    words
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("EXPLAIN"))
        && words
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("ANALYZE"))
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

fn is_supported_routing_shard_mode(mode: &str) -> bool {
    let trimmed = mode.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("hash")
        || trimmed.eq_ignore_ascii_case("ordered")
        || trimmed.eq_ignore_ascii_case("list")
}

fn topology_peer_to_endpoint(peer: &TopologyPeerEntry) -> ClusterPeerEndpoint {
    ClusterPeerEndpoint {
        node_id: peer.node_id.clone(),
        grpc_addr: peer.grpc_addr.clone(),
        http_addr: peer.http_addr.clone(),
        redwire_addr: peer.redwire_addr.clone(),
        is_witness: peer.is_witness,
        region_id: peer.region.clone(),
    }
}

fn validate_topology_delta(delta: &TopologyDeltaEvent) -> Result<(), String> {
    for range in &delta.upserted_ranges {
        crate::bail_if!(
            range.collection.trim().is_empty(),
            "topology delta range has empty collection".to_string()
        );
        let lower = (range.has_lower_bound || !range.lower_bound.is_empty())
            .then_some(range.lower_bound.as_slice());
        let upper = (range.has_upper_bound || !range.upper_bound.is_empty())
            .then_some(range.upper_bound.as_slice());
        if let (Some(lo), Some(hi)) = (lower, upper) {
            crate::bail_if!(
                lo >= hi,
                format!(
                    "topology delta range {} has inverted bounds (lower_bound >= upper_bound)",
                    range.range_id
                )
            );
        }
    }
    for map in &delta.list_partitions {
        crate::bail_if!(
            map.collection.trim().is_empty(),
            "topology delta list_partition has empty collection".to_string()
        );
        crate::bail_if!(
            map.value_to_partition.len() > MAX_LIST_VALUES_PER_COLLECTION,
            format!(
                "topology delta list_partition for '{}' exceeds max values ({MAX_LIST_VALUES_PER_COLLECTION})",
                map.collection
            )
        );
    }
    Ok(())
}

fn merge_mirror_telemetry_from_reply(cached: &mut CachedTopology, reply: &ClusterTopologyReply) {
    for incoming in &reply.ranges {
        if let Some(routes) = cached.ranges_by_collection.get_mut(&incoming.collection) {
            if let Some(range) = routes.iter_mut().find(|r| {
                r.range_id == incoming.range_id
                    && r.owner_id == incoming.owner_id
                    && r.ownership_epoch == incoming.ownership_epoch
            }) {
                range.owner_applied_lsn = incoming.owner_applied_lsn;
                range.hot_mirror_states = incoming
                    .hot_mirror_states
                    .iter()
                    .map(CachedRouterMirror::from_proto)
                    .collect();
            }
        }
        if let Some(proto_range) = cached.reply.ranges.iter_mut().find(|r| {
            r.collection == incoming.collection
                && r.range_id == incoming.range_id
                && r.owner_id == incoming.owner_id
                && r.ownership_epoch == incoming.ownership_epoch
        }) {
            proto_range.owner_applied_lsn = incoming.owner_applied_lsn;
            proto_range.hot_mirror_states = incoming.hot_mirror_states.clone();
        }
    }
}

fn preserve_mirror_telemetry(
    next_range: &mut CachedRouterRange,
    previous: Option<&CachedRouterRange>,
) {
    let Some(prev) = previous else {
        return;
    };
    if prev.owner_id == next_range.owner_id {
        next_range.owner_applied_lsn = prev.owner_applied_lsn;
    }
    next_range.hot_mirror_states = prev
        .hot_mirror_states
        .iter()
        .filter(|mirror| {
            next_range
                .hot_mirror_replicas
                .iter()
                .any(|id| id == &mirror.node_id)
        })
        .cloned()
        .collect();
}

fn build_cached_topology_from_snapshot(
    delta: &TopologyDeltaEvent,
    previous: Option<&CachedTopology>,
) -> Result<CachedTopology, String> {
    let peers: Vec<ClusterPeerEndpoint> = delta
        .upserted_peers
        .iter()
        .map(topology_peer_to_endpoint)
        .collect();
    let supervisor_leader_addr = peers
        .iter()
        .find(|peer| peer.node_id == delta.supervisor_leader_id)
        .map(|peer| peer.grpc_addr.clone())
        .unwrap_or_default();
    let mut list_partitions = ListPartitionRoutingTable::new();
    list_partitions.replace_all(&delta.list_partitions)?;
    let mut ranges_by_collection: HashMap<String, Vec<CachedRouterRange>> = HashMap::new();
    let mut proto_ranges = Vec::with_capacity(delta.upserted_ranges.len());
    for entry in &delta.upserted_ranges {
        let mut cached = CachedRouterRange::from_topology_entry(entry);
        if cached.shard_column.is_empty() {
            if let Some(col) = list_partitions.column_for_collection(&cached.collection) {
                cached.shard_column = col.to_string();
            }
        }
        let prev_range = previous
            .and_then(|prev| prev.ranges_by_collection.get(&cached.collection))
            .and_then(|routes| routes.iter().find(|r| r.range_id == cached.range_id));
        preserve_mirror_telemetry(&mut cached, prev_range);
        proto_ranges.push(cached.to_cluster_topology_range());
        ranges_by_collection
            .entry(cached.collection.clone())
            .or_default()
            .push(cached);
    }
    for routes in ranges_by_collection.values_mut() {
        sort_cached_router_ranges(routes);
    }
    Ok(CachedTopology {
        reply: ClusterTopologyReply {
            cluster_id: delta.cluster_id.clone(),
            supervisor_term: delta.supervisor_term,
            catalog_version: delta.catalog_version,
            supervisor_leader_id: delta.supervisor_leader_id.clone(),
            supervisor_leader_addr,
            peers,
            ranges: proto_ranges,
        },
        ranges_by_collection,
        list_partitions,
        watch_catalog_version: delta.catalog_version,
    })
}

fn apply_delta_peers(cached: &mut CachedTopology, delta: &TopologyDeltaEvent) {
    if !delta.removed_peer_ids.is_empty() {
        cached.reply.peers.retain(|peer| {
            !delta
                .removed_peer_ids
                .iter()
                .any(|removed| removed == &peer.node_id)
        });
    }
    for peer in &delta.upserted_peers {
        let endpoint = topology_peer_to_endpoint(peer);
        if let Some(existing) = cached
            .reply
            .peers
            .iter_mut()
            .find(|p| p.node_id == endpoint.node_id)
        {
            *existing = endpoint;
        } else {
            cached.reply.peers.push(endpoint);
        }
    }
    if let Some(leader) = cached
        .reply
        .peers
        .iter()
        .find(|peer| peer.node_id == cached.reply.supervisor_leader_id)
    {
        cached.reply.supervisor_leader_addr = leader.grpc_addr.clone();
    }
}

fn apply_delta_ranges(cached: &mut CachedTopology, delta: &TopologyDeltaEvent) {
    for key in &delta.removed_ranges {
        if let Some(routes) = cached.ranges_by_collection.get_mut(&key.collection) {
            routes.retain(|route| route.range_id != key.range_id);
            if routes.is_empty() {
                cached.ranges_by_collection.remove(&key.collection);
            }
        }
        cached
            .reply
            .ranges
            .retain(|r| !(r.collection == key.collection && r.range_id == key.range_id));
    }
    let mut touched_collections: Vec<String> = Vec::new();
    for entry in &delta.upserted_ranges {
        let mut next_range = CachedRouterRange::from_topology_entry(entry);
        if next_range.shard_column.is_empty() {
            if let Some(col) = cached
                .list_partitions
                .column_for_collection(&next_range.collection)
            {
                next_range.shard_column = col.to_string();
            }
        }
        let routes = cached
            .ranges_by_collection
            .entry(next_range.collection.clone())
            .or_default();
        let prev_range = routes.iter().find(|r| r.range_id == next_range.range_id);
        preserve_mirror_telemetry(&mut next_range, prev_range);
        let proto_range = next_range.to_cluster_topology_range();
        if let Some(slot) = routes
            .iter_mut()
            .find(|r| r.range_id == next_range.range_id)
        {
            *slot = next_range;
        } else {
            routes.push(next_range);
        }
        if let Some(proto_slot) =
            cached.reply.ranges.iter_mut().find(|r| {
                r.collection == proto_range.collection && r.range_id == proto_range.range_id
            })
        {
            *proto_slot = proto_range;
        } else {
            cached.reply.ranges.push(proto_range);
        }
        if !touched_collections
            .iter()
            .any(|coll| coll == &entry.collection)
        {
            touched_collections.push(entry.collection.clone());
        }
    }
    for coll in touched_collections {
        if let Some(routes) = cached.ranges_by_collection.get_mut(&coll) {
            sort_cached_router_ranges(routes);
        }
    }
}

fn apply_incremental_topology_delta(
    cached: &mut CachedTopology,
    delta: &TopologyDeltaEvent,
) -> Result<(), String> {
    if delta.catalog_version > 0 {
        cached.reply.catalog_version = cached.reply.catalog_version.max(delta.catalog_version);
        cached.watch_catalog_version = delta.catalog_version;
    }
    if !delta.cluster_id.is_empty() {
        cached.reply.cluster_id = delta.cluster_id.clone();
    }
    if delta.supervisor_term > 0 {
        cached.reply.supervisor_term = delta.supervisor_term;
    }
    if !delta.supervisor_leader_id.is_empty() {
        cached.reply.supervisor_leader_id = delta.supervisor_leader_id.clone();
    }
    apply_delta_peers(cached, delta);
    for map in &delta.list_partitions {
        if map.value_to_partition.is_empty() && map.default_partition.trim().is_empty() {
            cached.list_partitions.remove_collection(&map.collection);
        } else {
            cached.list_partitions.upsert_from_proto(map)?;
        }
    }
    apply_delta_ranges(cached, delta);
    Ok(())
}

fn routing_key(
    statement: &QueryExpr,
    topology: &ClusterTopologyReply,
) -> Option<(String, Vec<u8>)> {
    routing_key_with_column(statement, |name: &str| {
        topology
            .ranges
            .iter()
            .find(|r| {
                r.collection == name
                    && is_supported_routing_shard_mode(&r.shard_key_mode)
                    && !r.shard_column.is_empty()
            })
            .map(|r| r.shard_column.as_str())
    })
}

fn routing_key_for_cached(
    statement: &QueryExpr,
    cached: &CachedTopology,
) -> Option<(String, Vec<u8>)> {
    routing_key_with_column(statement, |name: &str| {
        cached
            .list_partitions
            .column_for_collection(name)
            .or_else(|| {
                cached
                    .ranges_by_collection
                    .get(name)
                    .and_then(|routes| {
                        routes.iter().find(|r| {
                            is_supported_routing_shard_mode(&r.shard_key_mode)
                                && !r.shard_column.is_empty()
                        })
                    })
                    .map(|r| r.shard_column.as_str())
            })
            .or_else(|| {
                cached
                    .reply
                    .ranges
                    .iter()
                    .find(|r| {
                        r.collection == name
                            && is_supported_routing_shard_mode(&r.shard_key_mode)
                            && !r.shard_column.is_empty()
                    })
                    .map(|r| r.shard_column.as_str())
            })
    })
}

fn routing_key_with_column<'a, F>(statement: &QueryExpr, column: F) -> Option<(String, Vec<u8>)>
where
    F: Fn(&str) -> Option<&'a str>,
{
    use crate::cluster::live_coordinator::value_to_shard_key_bytes;
    fn matches_column(field: &FieldRef, name: &str) -> bool {
        matches!(field, FieldRef::TableColumn { column, .. } if column.eq_ignore_ascii_case(name))
    }
    fn equality<'e>(expr: &'e Expr, column: &str) -> Option<&'e Value> {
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
    fn filter_key<'f>(filter: &'f Filter, column: &str) -> Option<&'f Value> {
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
    let column_ref = &column;
    let point = |name: &str, expr: Option<&Expr>, filter: Option<&Filter>| {
        let col = column_ref(name)?;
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
            let col = column_ref(&q.table)?;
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

fn router_now_epoch_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

fn resolve_router_follower_read(
    sql: &str,
    statement: Option<&QueryExpr>,
) -> Result<Option<String>, StatelessRouterError> {
    let Some(system_time) =
        statement.and_then(crate::cluster::follower_read::extract_system_time_clause)
    else {
        return Ok(None);
    };
    let target_hlc = crate::cluster::follower_read::resolve_system_time_hlc(
        system_time,
        router_now_epoch_ms(),
        crate::cluster::follower_read::DEFAULT_FOLLOWER_READ_RETENTION_MS,
    )
    .map_err(|err| StatelessRouterError::InvalidRequest(err.to_string()))?;
    Ok(Some(rewrite_as_of_system_time_sql(
        sql,
        target_hlc.physical_ms,
    )))
}

fn is_sql_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn next_sql_word(bytes: &[u8], mut pos: usize) -> Option<(&str, usize, usize)> {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos >= bytes.len() || !is_sql_ident_byte(bytes[pos]) {
        return None;
    }
    let start = pos;
    while pos < bytes.len() && is_sql_ident_byte(bytes[pos]) {
        pos += 1;
    }
    let word = std::str::from_utf8(&bytes[start..pos]).ok()?;
    Some((word, start, pos))
}

fn scan_system_time_value_end(bytes: &[u8], val_start: usize) -> Option<usize> {
    if val_start >= bytes.len() {
        return None;
    }
    if bytes[val_start] == b'\'' {
        let mut p = val_start + 1;
        while p < bytes.len() {
            if bytes[p] == b'\'' {
                p += 1;
                if p < bytes.len() && bytes[p] == b'\'' {
                    p += 1;
                    continue;
                }
                break;
            }
            p += 1;
        }
        return Some(p);
    }
    if bytes[val_start].is_ascii_digit() {
        let mut p = val_start;
        while p < bytes.len() && bytes[p].is_ascii_digit() {
            p += 1;
        }
        return Some(p);
    }
    let (fn_name, _, fn_end) = next_sql_word(bytes, val_start)?;
    if !fn_name.eq_ignore_ascii_case("follower_read_timestamp") {
        return None;
    }
    let mut p = fn_end;
    while p < bytes.len() && bytes[p].is_ascii_whitespace() {
        p += 1;
    }
    if bytes.get(p) != Some(&b'(') {
        return None;
    }
    p += 1;
    while p < bytes.len() && bytes[p].is_ascii_whitespace() {
        p += 1;
    }
    (bytes.get(p) == Some(&b')')).then_some(p + 1)
}

fn match_as_of_system_time_clause(bytes: &[u8], start: usize) -> Option<(usize, usize)> {
    let (w1, _, end1) = next_sql_word(bytes, start)?;
    if !w1.eq_ignore_ascii_case("AS") {
        return None;
    }
    let (w2, _, end2) = next_sql_word(bytes, end1)?;
    let (w3, _, end3) = next_sql_word(bytes, end2)?;
    let (w4, _, end4) = next_sql_word(bytes, end3)?;
    if !w2.eq_ignore_ascii_case("OF")
        || !w3.eq_ignore_ascii_case("SYSTEM")
        || !w4.eq_ignore_ascii_case("TIME")
    {
        return None;
    }
    let mut val_start = end4;
    while val_start < bytes.len() && bytes[val_start].is_ascii_whitespace() {
        val_start += 1;
    }
    let val_end = scan_system_time_value_end(bytes, val_start)?;
    Some((val_start, val_end))
}

fn rewrite_as_of_system_time_sql(sql: &str, target_ms: u64) -> String {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' => {
                let quote = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        i += 1;
                        if i < bytes.len() && bytes[i] == quote {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b if is_sql_ident_byte(b) => {
                let prev_ok = i == 0 || !is_sql_ident_byte(bytes[i - 1]);
                if prev_ok {
                    if let Some((val_start, val_end)) = match_as_of_system_time_clause(bytes, i) {
                        let mut rewritten = String::with_capacity(sql.len().saturating_add(24));
                        rewritten.push_str(&sql[..val_start]);
                        rewritten.push_str(&target_ms.to_string());
                        rewritten.push_str(&sql[val_end..]);
                        return rewritten;
                    }
                }
                i = next_sql_word(bytes, i).map_or(i + 1, |(_, _, end)| end);
            }
            _ => i += 1,
        }
    }
    sql.to_string()
}

fn decode_forward_reply(
    reply: &ClusterForwardReply,
) -> Result<RouterForwardResult, StatelessRouterError> {
    #[derive(Deserialize)]
    struct ForwardRows {
        columns: Vec<String>,
        rows: Vec<serde_json::Map<String, JsonValue>>,
        #[serde(default)]
        unsigned: Vec<(usize, String)>,
        #[serde(default)]
        blobs: Vec<(usize, String)>,
    }
    let data: ForwardRows = serde_json::from_slice(&reply.rows_json).map_err(|_| {
        StatelessRouterError::Unavailable("invalid result from cluster peer".into())
    })?;
    Ok(RouterForwardResult {
        statement_type: reply.statement_type.clone(),
        affected: reply.affected,
        columns: data.columns,
        rows: data.rows,
        unsigned: data.unsigned,
        blobs: data.blobs,
        bookmark: (!reply.bookmark.is_empty()).then(|| reply.bookmark.clone()),
    })
}

fn decode_pinned_txn_reply(
    reply: ClusterForwardReply,
) -> Result<RouterForwardResult, StatelessRouterError> {
    if reply.ok {
        return decode_forward_reply(&reply);
    }
    if let Some(moved) = (!reply.moved_json.is_empty())
        .then(|| decode_moved_redirect(&reply.moved_json).ok())
        .flatten()
    {
        return Err(StatelessRouterError::Moved(MovedRedirect {
            owner_addr: String::new(),
            ..moved
        }));
    }
    crate::bail_if!(
        reply.error.to_ascii_lowercase().contains("read-only")
            || reply.error.to_ascii_lowercase().contains("read only"),
        StatelessRouterError::ReadOnly(reply.error)
    );
    Err(StatelessRouterError::Upstream(if reply.error.is_empty() {
        "upstream data node rejected pinned transaction query".to_string()
    } else {
        reply.error
    }))
}

fn forward_reply_to_json(reply: &ClusterForwardReply) -> Result<JsonValue, StatelessRouterError> {
    decode_forward_reply(reply).map(RouterForwardResult::into_http_json)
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

fn single_header_str<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a str>, StatelessRouterError> {
    let mut all = headers.get_all(name).iter();
    let Some(first) = all.next() else {
        return Ok(None);
    };
    crate::bail_if!(
        all.next().is_some(),
        StatelessRouterError::InvalidRequest(format!("duplicate {name} header"))
    );
    let raw = first
        .to_str()
        .map_err(|_| StatelessRouterError::InvalidRequest(format!("invalid {name} header")))?;
    Ok(Some(raw))
}

fn validate_bounded_token(
    raw: &str,
    max_bytes: usize,
    label: &str,
) -> Result<String, StatelessRouterError> {
    let trimmed = raw.trim();
    crate::bail_if!(
        trimmed.is_empty(),
        StatelessRouterError::InvalidRequest(format!("'{label}' cannot be empty"))
    );
    crate::bail_if!(
        trimmed.len() > max_bytes,
        StatelessRouterError::InvalidRequest(format!(
            "'{label}' exceeds maximum length of {max_bytes} bytes"
        ))
    );
    crate::bail_if!(
        trimmed.bytes().any(|b| b.is_ascii_control()),
        StatelessRouterError::InvalidRequest(format!(
            "'{label}' must not contain control characters"
        ))
    );
    Ok(trimmed.to_string())
}

fn parse_header_bounded_token(
    headers: &HeaderMap,
    name: &str,
    max_bytes: usize,
) -> Result<Option<String>, StatelessRouterError> {
    let Some(raw) = single_header_str(headers, name)? else {
        return Ok(None);
    };
    validate_bounded_token(raw, max_bytes, name).map(Some)
}

fn parse_header_strict_bool(
    headers: &HeaderMap,
    name: &str,
) -> Result<Option<bool>, StatelessRouterError> {
    let Some(raw) = single_header_str(headers, name)? else {
        return Ok(None);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(Some(true)),
        "false" | "0" | "no" | "off" => Ok(Some(false)),
        _ => Err(StatelessRouterError::InvalidRequest(format!(
            "invalid {name} header"
        ))),
    }
}

fn parse_header_bookmark_wait_timeout_ms(
    headers: &HeaderMap,
) -> Result<Option<u64>, StatelessRouterError> {
    let Some(raw) = single_header_str(headers, "x-reddb-bookmark-wait-timeout-ms")? else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    crate::bail_if!(
        trimmed.is_empty() || trimmed.bytes().any(|b| !b.is_ascii_digit()),
        StatelessRouterError::InvalidRequest(
            "'X-RedDB-Bookmark-Wait-Timeout-Ms' must be a non-negative integer".to_string()
        )
    );
    let parsed = trimmed.parse::<u64>().map_err(|_| {
        StatelessRouterError::InvalidRequest(
            "'X-RedDB-Bookmark-Wait-Timeout-Ms' must be an unsigned 64-bit integer".to_string(),
        )
    })?;
    Ok(Some(
        parsed.min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS),
    ))
}

fn validate_causal_fallback(raw: &str, label: &str) -> Result<String, StatelessRouterError> {
    let trimmed = raw.trim();
    match trimmed {
        "wait_then_forward" | "route_owner" | "fail_closed" | "fail" | "serve_stale" => {
            Ok(trimmed.to_string())
        }
        _ => Err(StatelessRouterError::InvalidRequest(format!(
            "invalid {label} value '{trimmed}'; expected 'wait_then_forward', 'route_owner', 'fail_closed', 'fail', or 'serve_stale'"
        ))),
    }
}

fn validate_read_preference(raw: &str, label: &str) -> Result<String, StatelessRouterError> {
    let trimmed = raw.trim().to_ascii_lowercase();
    match trimmed.as_str() {
        "owner_strong" | "mirror_only" | "mirror_bounded" => Ok(trimmed),
        _ => Err(StatelessRouterError::InvalidRequest(format!(
            "invalid {label} value '{raw}'; expected 'owner_strong', 'mirror_only', or 'mirror_bounded'"
        ))),
    }
}

fn parse_http_forward_options(
    headers: &HeaderMap,
    payload: Option<&HttpQueryPayload>,
    default_allow_primary_fallback: bool,
) -> Result<ForwardQueryOptions, StatelessRouterError> {
    let read_only = header_bool(headers, "x-reddb-read-only").unwrap_or(false);
    let max_lag_ms = header_u64(headers, "x-reddb-max-lag-ms");
    let allow_primary_fallback = header_bool(headers, "x-reddb-allow-primary-fallback")
        .unwrap_or(default_allow_primary_fallback);
    let header_min_bookmark = parse_header_bounded_token(
        headers,
        "x-reddb-min-bookmark",
        crate::runtime::MAX_QUERY_MIN_BOOKMARK_BYTES,
    )?;
    let header_bookmark_wait_timeout_ms = parse_header_bookmark_wait_timeout_ms(headers)?;
    let header_causal_fallback = single_header_str(headers, "x-reddb-causal-fallback")?
        .map(|raw| validate_causal_fallback(raw, "X-RedDB-Causal-Fallback"))
        .transpose()?;
    let header_allow_partial_regions =
        parse_header_strict_bool(headers, "x-reddb-allow-partial-regions")?;
    let header_operation_id = parse_header_bounded_token(
        headers,
        "x-reddb-operation-id",
        crate::runtime::MAX_QUERY_OPERATION_ID_BYTES,
    )?;
    let header_read_preference = single_header_str(headers, "x-reddb-read-preference")?
        .map(|raw| validate_read_preference(raw, "X-RedDB-Read-Preference"))
        .transpose()?;
    let header_origin_region =
        parse_header_bounded_token(headers, "x-reddb-origin-region", MAX_ORIGIN_REGION_BYTES)?;
    let (
        body_min_bookmark,
        body_bookmark_wait_timeout_ms,
        body_causal_fallback,
        body_allow_partial_regions,
        body_operation_id,
        body_operation_created_at_ms,
        body_read_preference,
        body_origin_region,
    ) = match payload {
        Some(body) => (
            body.min_bookmark
                .as_deref()
                .map(|raw| {
                    validate_bounded_token(
                        raw,
                        crate::runtime::MAX_QUERY_MIN_BOOKMARK_BYTES,
                        "min_bookmark",
                    )
                })
                .transpose()?,
            body.bookmark_wait_timeout_ms
                .map(|ms| ms.min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS)),
            body.causal_fallback
                .as_deref()
                .map(|raw| validate_causal_fallback(raw, "causal_fallback"))
                .transpose()?,
            body.allow_partial_regions,
            body.operation_id
                .as_deref()
                .map(|raw| {
                    validate_bounded_token(
                        raw,
                        crate::runtime::MAX_QUERY_OPERATION_ID_BYTES,
                        "operation_id",
                    )
                })
                .transpose()?,
            body.operation_created_at_ms,
            body.read_preference
                .as_deref()
                .map(|raw| validate_read_preference(raw, "read_preference"))
                .transpose()?,
            body.origin_region
                .as_deref()
                .map(|raw| validate_bounded_token(raw, MAX_ORIGIN_REGION_BYTES, "origin_region"))
                .transpose()?,
        ),
        None => (None, None, None, None, None, None, None, None),
    };
    Ok(ForwardQueryOptions {
        read_only,
        max_lag_ms,
        allow_primary_fallback,
        read_preference: body_read_preference.or(header_read_preference),
        min_bookmark: body_min_bookmark.or(header_min_bookmark),
        bookmark_wait_timeout_ms: body_bookmark_wait_timeout_ms.or(header_bookmark_wait_timeout_ms),
        causal_fallback: body_causal_fallback.or(header_causal_fallback),
        allow_partial_regions: body_allow_partial_regions
            .or(header_allow_partial_regions)
            .unwrap_or(false),
        operation_id: body_operation_id.or(header_operation_id),
        operation_created_at_ms: body_operation_created_at_ms,
        origin_region: body_origin_region.or(header_origin_region),
    })
}

async fn http_metrics(State(router): State<Arc<StatelessRouterNode>>) -> Response {
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        router.render_prometheus_metrics(),
    )
        .into_response()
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
struct RouterSchemaChangeStartBody {
    #[serde(default)]
    collection: Option<String>,
    #[serde(default)]
    kind: Option<reddb_topology::online_schema::SchemaChangeKind>,
    #[serde(default)]
    direction: Option<reddb_topology::online_schema::SchemaChangeDirection>,
    #[serde(default)]
    sql: Option<String>,
}

fn require_router_platform_admin(caller: &Caller) -> Result<(), Response> {
    if let Some(role) = caller.role {
        if role != crate::auth::Role::Admin || !caller.tenant.is_empty() {
            return Err((
                StatusCode::FORBIDDEN,
                json_body(json!({
                    "ok": false,
                    "error_code": "forbidden",
                    "error": "platform admin privileges required for cluster schema changes",
                })),
            )
                .into_response());
        }
    }
    Ok(())
}

async fn resolve_router_schema_admin_target(
    router: &StatelessRouterNode,
) -> Result<String, Response> {
    if !router.is_ready() {
        if let Err(err) = router.refresh_topology().await {
            return Err(router_error_response(StatelessRouterError::Unavailable(
                err,
            )));
        }
    }
    let leader_addr = {
        let guard = router.topology.read();
        guard
            .as_ref()
            .map(|cached| cached.reply.supervisor_leader_addr.trim())
            .filter(|addr| !addr.is_empty())
            .map(|addr| router.normalize_peer_addr(addr))
    };
    if let Some(addr) = leader_addr {
        return Ok(addr);
    }
    match router.select_target_internal(None, None, false, None, true, Some("owner_strong"), None) {
        Ok((target, _)) => Ok(target.grpc_addr),
        Err(err) => Err(router_error_response(err)),
    }
}

fn decode_router_schema_admin_response(reply: &ClusterForwardReply) -> Response {
    use crate::cluster::live_coordinator::{
        decode_schema_change_admin_reply, SchemaChangeAdminRpcReply, SCHEMA_ADMIN_REPLY_COLUMN,
    };

    if !reply.ok {
        return router_error_response(StatelessRouterError::Upstream(if reply.error.is_empty() {
            "upstream data node rejected schema change admin RPC".to_owned()
        } else {
            reply.error.clone()
        }));
    }
    let decoded = match decode_forward_reply(reply) {
        Ok(res) => res,
        Err(err) => return router_error_response(err),
    };
    let raw_reply = decoded
        .rows
        .first()
        .and_then(|row| row.get(SCHEMA_ADMIN_REPLY_COLUMN))
        .and_then(JsonValue::as_str);
    let Some(raw_reply) = raw_reply else {
        return router_error_response(StatelessRouterError::Unavailable(
            "malformed schema change admin reply from cluster peer".to_owned(),
        ));
    };
    match decode_schema_change_admin_reply(raw_reply) {
        Ok(SchemaChangeAdminRpcReply::Ok { status, payload }) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
            json_body(payload),
        )
            .into_response(),
        Ok(SchemaChangeAdminRpcReply::Err {
            status,
            code,
            message,
            ..
        }) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            json_body(json!({
                "ok": false,
                "code": code,
                "error": message,
            })),
        )
            .into_response(),
        Err(err) => router_error_response(StatelessRouterError::Unavailable(err)),
    }
}

async fn forward_router_schema_admin_rpc(
    router: &StatelessRouterNode,
    rpc: &crate::cluster::live_coordinator::SchemaChangeAdminRpc,
) -> Response {
    let grpc_addr = match resolve_router_schema_admin_target(router).await {
        Ok(addr) => addr,
        Err(resp) => return resp,
    };
    let encoded_sql = match crate::cluster::live_coordinator::encode_schema_change_admin_rpc(rpc) {
        Ok(sql) => sql,
        Err(err) => return router_error_response(StatelessRouterError::InvalidRequest(err)),
    };
    let channel = match router.peer_channel(&grpc_addr).await {
        Ok(ch) => ch,
        Err(err) => return router_error_response(StatelessRouterError::Unavailable(err)),
    };
    let mut client = supervisor_client(channel);
    let req = ClusterForwardRequest {
        sql: encoded_sql,
        params_json: Vec::new(),
        commit_policy: String::new(),
        hop: 1,
        collection: String::new(),
        expected_range_id: 0,
        expected_epoch: 0,
        local_only: true,
        ..Default::default()
    };
    let reply = match tokio::time::timeout(
        router.config.rpc_timeout,
        client.forward_query(router.decorate_outbound(req)),
    )
    .await
    {
        Ok(Ok(resp)) => resp.into_inner(),
        Ok(Err(status)) => {
            router.evict_channel(&grpc_addr);
            return router_error_response(StatelessRouterError::Unavailable(format!(
                "schema change admin RPC to {grpc_addr} failed: {status}"
            )));
        }
        Err(_) => {
            router.evict_channel(&grpc_addr);
            return router_error_response(StatelessRouterError::Unavailable(format!(
                "schema change admin RPC to {grpc_addr} timed out"
            )));
        }
    };
    decode_router_schema_admin_response(&reply)
}

async fn http_cluster_schema_changes_list(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = router.http_caller(&headers, &extensions).await {
        return router_error_response(err);
    }
    forward_router_schema_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::SchemaChangeAdminRpc::List,
    )
    .await
}

async fn http_cluster_schema_changes_start(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let body: RouterSchemaChangeStartBody = match serde_json::from_slice(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid JSON body: {err}"
            )));
        }
    };
    let (collection, kind, direction) = if let Some(kind) = body.kind {
        let Some(collection) = body
            .collection
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty())
        else {
            return router_error_response(StatelessRouterError::InvalidRequest(
                "cluster schema change requires a non-empty `collection`".to_owned(),
            ));
        };
        let direction = body.direction.unwrap_or_else(|| kind.expected_direction());
        (collection, kind, direction)
    } else if let Some(sql) = body.sql {
        match crate::cluster::live_coordinator::parse_sql_to_online_schema_change(&sql) {
            Ok(parsed) => parsed,
            Err(err) => return router_error_response(StatelessRouterError::InvalidRequest(err)),
        }
    } else {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "cluster schema change request requires either `collection` + `kind` or `sql`"
                .to_owned(),
        ));
    };
    forward_router_schema_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::SchemaChangeAdminRpc::StartAsync {
            collection,
            kind,
            direction,
        },
    )
    .await
}

async fn http_cluster_schema_changes_cancel(
    State(router): State<Arc<StatelessRouterNode>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let trimmed = job_id.trim();
    if trimmed.is_empty() {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "schema change job id must not be empty".to_owned(),
        ));
    }
    forward_router_schema_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::SchemaChangeAdminRpc::Cancel {
            job_id: trimmed.to_owned(),
        },
    )
    .await
}

#[derive(Debug, Deserialize)]
struct RouterChangefeedCreateBody {
    collections: Vec<String>,
    #[serde(default)]
    sink: crate::cluster::changefeed::ChangefeedSinkKind,
    #[serde(default)]
    start_hlc: Option<crate::cluster::changefeed::ChangefeedHlc>,
    #[serde(default)]
    start_from_now: bool,
    #[serde(default)]
    resolved_interval_ms: Option<u64>,
    #[serde(default)]
    include_before: bool,
    #[serde(default)]
    max_batch_rows: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct RouterMultiRaftProposeBody {
    collection: String,
    range_id: u64,
    key: String,
    #[serde(default)]
    payload: String,
}

#[derive(Debug, Deserialize)]
struct RouterMultiRaftTransferLeaderBody {
    collection: String,
    range_id: u64,
    target_node_id: String,
}

#[derive(Debug, Deserialize)]
struct RouterRangeMergeBody {
    collection: String,
    left_range_id: u64,
    right_range_id: u64,
}

#[derive(Debug, Deserialize)]
struct RouterRangeSplitBody {
    collection: String,
    range_id: u64,
    #[serde(default)]
    target_replica_id: Option<String>,
}

async fn forward_router_internal_admin_sql(
    router: &StatelessRouterNode,
    encoded_sql: String,
    label: &str,
) -> Result<ClusterForwardReply, Response> {
    let grpc_addr = resolve_router_schema_admin_target(router).await?;
    let channel = router
        .peer_channel(&grpc_addr)
        .await
        .map_err(|err| router_error_response(StatelessRouterError::Unavailable(err)))?;
    let mut client = supervisor_client(channel);
    let req = ClusterForwardRequest {
        sql: encoded_sql,
        params_json: Vec::new(),
        commit_policy: String::new(),
        hop: 1,
        collection: String::new(),
        expected_range_id: 0,
        expected_epoch: 0,
        local_only: true,
        ..Default::default()
    };
    match tokio::time::timeout(
        router.config.rpc_timeout,
        client.forward_query(router.decorate_outbound(req)),
    )
    .await
    {
        Ok(Ok(resp)) => Ok(resp.into_inner()),
        Ok(Err(status)) => {
            router.evict_channel(&grpc_addr);
            Err(router_error_response(StatelessRouterError::Unavailable(
                format!("{label} RPC to {grpc_addr} failed: {status}"),
            )))
        }
        Err(_) => {
            router.evict_channel(&grpc_addr);
            Err(router_error_response(StatelessRouterError::Unavailable(
                format!("{label} RPC to {grpc_addr} timed out"),
            )))
        }
    }
}

async fn forward_router_changefeed_admin_rpc(
    router: &StatelessRouterNode,
    rpc: &crate::cluster::changefeed::ChangefeedAdminRpc,
) -> Response {
    use crate::cluster::changefeed::{
        decode_changefeed_admin_reply, encode_changefeed_admin_rpc, ChangefeedAdminRpcReply,
        CHANGEFEED_ADMIN_REPLY_COLUMN,
    };

    let encoded_sql = match encode_changefeed_admin_rpc(rpc) {
        Ok(sql) => sql,
        Err(err) => return router_error_response(StatelessRouterError::InvalidRequest(err)),
    };
    let reply =
        match forward_router_internal_admin_sql(router, encoded_sql, "changefeed admin").await {
            Ok(reply) => reply,
            Err(resp) => return resp,
        };
    if !reply.ok {
        return router_error_response(StatelessRouterError::Upstream(if reply.error.is_empty() {
            "upstream data node rejected changefeed admin RPC".to_owned()
        } else {
            reply.error
        }));
    }
    let decoded = match decode_forward_reply(&reply) {
        Ok(res) => res,
        Err(err) => return router_error_response(err),
    };
    let raw_reply = decoded
        .rows
        .first()
        .and_then(|row| row.get(CHANGEFEED_ADMIN_REPLY_COLUMN))
        .and_then(JsonValue::as_str);
    let Some(raw_reply) = raw_reply else {
        return router_error_response(StatelessRouterError::Unavailable(
            "malformed changefeed admin reply from cluster peer".to_owned(),
        ));
    };
    match decode_changefeed_admin_reply(raw_reply) {
        Ok(ChangefeedAdminRpcReply::Ok { status, payload }) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
            json_body(payload),
        )
            .into_response(),
        Ok(ChangefeedAdminRpcReply::Err {
            status,
            code,
            message,
        }) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            json_body(json!({
                "ok": false,
                "code": code,
                "error": message,
            })),
        )
            .into_response(),
        Err(err) => router_error_response(StatelessRouterError::Unavailable(err)),
    }
}

async fn forward_router_block3_admin_rpc(
    router: &StatelessRouterNode,
    rpc: &crate::cluster::live_coordinator::Block3AdminRpc,
) -> Response {
    use crate::cluster::live_coordinator::{
        decode_block3_admin_reply, encode_block3_admin_rpc, Block3AdminRpcReply,
        BLOCK3_ADMIN_REPLY_COLUMN,
    };

    let encoded_sql = match encode_block3_admin_rpc(rpc) {
        Ok(sql) => sql,
        Err(err) => return router_error_response(StatelessRouterError::InvalidRequest(err)),
    };
    let reply = match forward_router_internal_admin_sql(router, encoded_sql, "block3 admin").await {
        Ok(reply) => reply,
        Err(resp) => return resp,
    };
    if !reply.ok {
        return router_error_response(StatelessRouterError::Upstream(if reply.error.is_empty() {
            "upstream data node rejected block3 admin RPC".to_owned()
        } else {
            reply.error
        }));
    }
    let decoded = match decode_forward_reply(&reply) {
        Ok(res) => res,
        Err(err) => return router_error_response(err),
    };
    let raw_reply = decoded
        .rows
        .first()
        .and_then(|row| row.get(BLOCK3_ADMIN_REPLY_COLUMN))
        .and_then(JsonValue::as_str);
    let Some(raw_reply) = raw_reply else {
        return router_error_response(StatelessRouterError::Unavailable(
            "malformed block3 admin reply from cluster peer".to_owned(),
        ));
    };
    match decode_block3_admin_reply(raw_reply) {
        Ok(Block3AdminRpcReply::Ok { status, payload }) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
            json_body(payload),
        )
            .into_response(),
        Ok(Block3AdminRpcReply::Err {
            status,
            code,
            message,
        }) => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            json_body(json!({
                "ok": false,
                "code": code,
                "error": message,
            })),
        )
            .into_response(),
        Err(err) => router_error_response(StatelessRouterError::Unavailable(err)),
    }
}

async fn http_cluster_protocol(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = router.http_caller(&headers, &extensions).await {
        return router_error_response(err);
    }
    forward_router_block3_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::Block3AdminRpc::ProtocolStatus,
    )
    .await
}

async fn http_cluster_multi_raft_status(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = router.http_caller(&headers, &extensions).await {
        return router_error_response(err);
    }
    forward_router_block3_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::Block3AdminRpc::MultiRaftStatus,
    )
    .await
}

async fn http_cluster_multi_raft_propose(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let body: RouterMultiRaftProposeBody = match serde_json::from_slice(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid JSON body: {err}"
            )));
        }
    };
    if body.collection.trim().is_empty() || body.range_id == 0 {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "multi-raft propose requires non-empty `collection` and `range_id` > 0".to_owned(),
        ));
    }
    forward_router_block3_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::Block3AdminRpc::MultiRaftProposeProbe {
            collection: body.collection,
            range_id: body.range_id,
            key: body.key,
            payload: body.payload,
            forward_hop: 0,
        },
    )
    .await
}

async fn http_cluster_multi_raft_transfer_leader(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let body: RouterMultiRaftTransferLeaderBody = match serde_json::from_slice(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid JSON body: {err}"
            )));
        }
    };
    if body.collection.trim().is_empty()
        || body.range_id == 0
        || body.target_node_id.trim().is_empty()
    {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "multi-raft transfer requires `collection`, `range_id` > 0, and `target_node_id`"
                .to_owned(),
        ));
    }
    forward_router_block3_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::Block3AdminRpc::MultiRaftTransferLeader {
            collection: body.collection,
            range_id: body.range_id,
            target_node_id: body.target_node_id,
        },
    )
    .await
}

async fn http_cluster_changefeeds_list(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = router.http_caller(&headers, &extensions).await {
        return router_error_response(err);
    }
    forward_router_changefeed_admin_rpc(
        &router,
        &crate::cluster::changefeed::ChangefeedAdminRpc::List,
    )
    .await
}

async fn http_cluster_changefeeds_create(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    use crate::cluster::changefeed::{
        ChangefeedAdminRpc, ChangefeedHlc, ChangefeedSpec, DEFAULT_CHANGEFEED_MAX_BATCH_ROWS,
        DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
    };

    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let body: RouterChangefeedCreateBody = match serde_json::from_slice(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid JSON body: {err}"
            )));
        }
    };
    let mut start_hlc = body.start_hlc.unwrap_or(ChangefeedHlc::ZERO);
    if body.start_from_now && start_hlc.is_zero() {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        start_hlc = ChangefeedHlc::from_parts(now_ms, 0);
    }
    let raw_spec = ChangefeedSpec {
        collections: body.collections,
        sink: body.sink,
        start_hlc,
        resolved_interval_ms: body
            .resolved_interval_ms
            .unwrap_or(DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS),
        include_before: body.include_before,
        max_batch_rows: body
            .max_batch_rows
            .unwrap_or(DEFAULT_CHANGEFEED_MAX_BATCH_ROWS),
    };
    let spec = match raw_spec.normalized() {
        Ok(valid) => valid,
        Err(err) => return router_error_response(StatelessRouterError::InvalidRequest(err)),
    };
    forward_router_changefeed_admin_rpc(&router, &ChangefeedAdminRpc::Create { spec }).await
}

fn parse_changefeed_events_query(raw_query: Option<&str>) -> (u64, usize) {
    let mut after_seq = 0u64;
    let mut limit: Option<usize> = None;
    if let Some(q) = raw_query {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == "after_seq" {
                    if let Ok(parsed) = v.parse::<u64>() {
                        after_seq = parsed;
                    }
                } else if k == "limit" {
                    if let Ok(parsed) = v.parse::<usize>() {
                        limit = Some(parsed);
                    }
                }
            }
        }
    }
    let resolved_limit = limit
        .filter(|&v| v > 0)
        .unwrap_or(crate::cluster::changefeed::DEFAULT_POLL_EVENTS_LIMIT);
    (after_seq, resolved_limit)
}

async fn http_cluster_changefeeds_events(
    State(router): State<Arc<StatelessRouterNode>>,
    Path(job_id): Path<String>,
    uri: axum::http::Uri,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    if let Err(err) = router.http_caller(&headers, &extensions).await {
        return router_error_response(err);
    }
    let trimmed = job_id.trim();
    if trimmed.is_empty() {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "changefeed job_id must not be empty".to_owned(),
        ));
    }
    let (after_seq, limit) = parse_changefeed_events_query(uri.query());
    forward_router_changefeed_admin_rpc(
        &router,
        &crate::cluster::changefeed::ChangefeedAdminRpc::PollEvents {
            job_id: trimmed.to_owned(),
            after_seq,
            limit,
        },
    )
    .await
}

async fn http_cluster_changefeeds_pause(
    State(router): State<Arc<StatelessRouterNode>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let trimmed = job_id.trim();
    if trimmed.is_empty() {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "changefeed job_id must not be empty".to_owned(),
        ));
    }
    forward_router_changefeed_admin_rpc(
        &router,
        &crate::cluster::changefeed::ChangefeedAdminRpc::Pause {
            job_id: trimmed.to_owned(),
        },
    )
    .await
}

async fn http_cluster_changefeeds_resume(
    State(router): State<Arc<StatelessRouterNode>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let trimmed = job_id.trim();
    if trimmed.is_empty() {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "changefeed job_id must not be empty".to_owned(),
        ));
    }
    forward_router_changefeed_admin_rpc(
        &router,
        &crate::cluster::changefeed::ChangefeedAdminRpc::Resume {
            job_id: trimmed.to_owned(),
        },
    )
    .await
}

async fn http_cluster_changefeeds_cancel(
    State(router): State<Arc<StatelessRouterNode>>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let trimmed = job_id.trim();
    if trimmed.is_empty() {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "changefeed job_id must not be empty".to_owned(),
        ));
    }
    forward_router_changefeed_admin_rpc(
        &router,
        &crate::cluster::changefeed::ChangefeedAdminRpc::Cancel {
            job_id: trimmed.to_owned(),
        },
    )
    .await
}

async fn http_cluster_ranges_merge(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let body: RouterRangeMergeBody = match serde_json::from_slice(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid JSON body: {err}"
            )));
        }
    };
    if body.collection.trim().is_empty() || body.left_range_id == 0 || body.right_range_id == 0 {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "range merge requires `collection`, `left_range_id` > 0, and `right_range_id` > 0"
                .to_owned(),
        ));
    }
    forward_router_block3_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::Block3AdminRpc::MergeRanges {
            collection: body.collection,
            left_range_id: body.left_range_id,
            right_range_id: body.right_range_id,
        },
    )
    .await
}

async fn http_cluster_ranges_split(
    State(router): State<Arc<StatelessRouterNode>>,
    headers: HeaderMap,
    extensions: axum::http::Extensions,
    bytes: axum::body::Bytes,
) -> Response {
    let caller = match router.http_caller(&headers, &extensions).await {
        Ok(caller) => caller,
        Err(err) => return router_error_response(err),
    };
    if let Err(resp) = require_router_platform_admin(&caller) {
        return resp;
    }
    let body: RouterRangeSplitBody = match serde_json::from_slice(&bytes) {
        Ok(body) => body,
        Err(err) => {
            return router_error_response(StatelessRouterError::InvalidRequest(format!(
                "invalid JSON body: {err}"
            )));
        }
    };
    if body.collection.trim().is_empty() || body.range_id == 0 {
        return router_error_response(StatelessRouterError::InvalidRequest(
            "range split requires `collection` and `range_id` > 0".to_owned(),
        ));
    }
    forward_router_block3_admin_rpc(
        &router,
        &crate::cluster::live_coordinator::Block3AdminRpc::SplitRange {
            collection: body.collection,
            range_id: body.range_id,
            target_replica_id: body.target_replica_id,
        },
    )
    .await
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
    #[serde(default)]
    min_bookmark: Option<String>,
    #[serde(default)]
    bookmark_wait_timeout_ms: Option<u64>,
    #[serde(default)]
    causal_fallback: Option<String>,
    #[serde(default)]
    allow_partial_regions: Option<bool>,
    #[serde(default)]
    operation_id: Option<String>,
    #[serde(default)]
    operation_created_at_ms: Option<u64>,
    #[serde(default)]
    read_preference: Option<String>,
    #[serde(default)]
    origin_region: Option<String>,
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
    let options = match parse_http_forward_options(&headers, Some(&body), false) {
        Ok(options) => options,
        Err(err) => return router_error_response(err),
    };
    let params_json = match body.params {
        Some(params) if !params.is_empty() => serde_json::to_vec(&params).unwrap_or_default(),
        _ => Vec::new(),
    };
    match router
        .forward_sql_with_options(
            &caller,
            &body.query,
            params_json,
            body.commit_policy.as_deref(),
            body.collection.as_deref(),
            body.shard_key.as_deref().map(str::as_bytes),
            options,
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
    let options = match parse_http_forward_options(&headers, None, false) {
        Ok(options) => options,
        Err(err) => return router_error_response(err),
    };
    let sql = format!("KV GET \"{collection}\".'{key}'");
    match router
        .forward_sql_with_options(
            &caller,
            &sql,
            Vec::new(),
            None,
            Some(&collection),
            Some(key.as_bytes()),
            options,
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
    let options = match parse_http_forward_options(&headers, None, true) {
        Ok(options) => options,
        Err(err) => return router_error_response(err),
    };
    let literal = match &body.value {
        JsonValue::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => other.to_string(),
    };
    let sql = format!("KV PUT \"{collection}\".'{key}' = {literal}");
    match router
        .forward_sql_with_options(
            &caller,
            &sql,
            Vec::new(),
            None,
            Some(&collection),
            Some(key.as_bytes()),
            options,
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
    let options = match parse_http_forward_options(&headers, None, true) {
        Ok(options) => options,
        Err(err) => return router_error_response(err),
    };
    let sql = format!("KV DELETE \"{collection}\".'{key}'");
    match router
        .forward_sql_with_options(
            &caller,
            &sql,
            Vec::new(),
            None,
            Some(&collection),
            Some(key.as_bytes()),
            options,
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
        observed_client_certs: Arc<Mutex<Vec<Vec<u8>>>>,
        discover_calls: Arc<AtomicUsize>,
        moved_reason: Option<String>,
        moved_override: Option<MovedRedirect>,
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
            if let Some(certs) = req.peer_certs() {
                if let Some(leaf) = certs.first() {
                    self.observed_client_certs
                        .lock()
                        .push(leaf.as_ref().to_vec());
                }
            }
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
            if let Some(certs) = req.peer_certs() {
                if let Some(leaf) = certs.first() {
                    self.observed_client_certs
                        .lock()
                        .push(leaf.as_ref().to_vec());
                }
            }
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
            if let Some(moved) = &self.moved_override {
                return Ok(TonicResponse::new(ClusterForwardReply {
                    ok: false,
                    moved_json: reddb_wire::encode_moved_redirect(moved),
                    error: format!("MOVED {}", moved.owner_addr),
                    ..Default::default()
                }));
            }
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
            observed_client_certs: Arc::new(Mutex::new(Vec::new())),
            discover_calls: Arc::new(AtomicUsize::new(0)),
            moved_reason,
            moved_override: None,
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
    pub(super) async fn spawn_mock_data_node(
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            observed_client_certs: Arc::new(Mutex::new(Vec::new())),
            discover_calls: Arc::clone(&discover_calls),
            moved_reason: None,
            moved_override: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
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
    #[test]
    fn locality_aware_mirror_selection_prefers_local_region_and_falls_back_on_lag_or_unhealthy() {
        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-us-east".into(),
            seed_peers: vec![ClusterPeerInfo::data(
                "node-owner",
                "http://127.0.0.1:56100",
                "",
                "",
            )],
            shared_secret: Some("locality-secret".into()),
            inventory_id: None,
            region: Some("us-east".into()),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct locality router");
        let build_topology =
            |local_a_lag: u64, local_b_lag: u64, local_healthy: bool| ClusterTopologyReply {
                cluster_id: "geo-cluster".into(),
                supervisor_term: 1,
                catalog_version: 1,
                supervisor_leader_id: "node-owner".into(),
                supervisor_leader_addr: "http://127.0.0.1:56100".into(),
                peers: vec![
                    ClusterPeerEndpoint {
                        node_id: "node-owner".into(),
                        grpc_addr: "http://127.0.0.1:56100".into(),
                        region_id: "us-east".into(),
                        ..Default::default()
                    },
                    ClusterPeerEndpoint {
                        node_id: "mirror-remote".into(),
                        grpc_addr: "http://127.0.0.1:56101".into(),
                        region_id: "eu-west".into(),
                        ..Default::default()
                    },
                    ClusterPeerEndpoint {
                        node_id: "mirror-local-a".into(),
                        grpc_addr: "http://127.0.0.1:56102".into(),
                        region_id: "us-east".into(),
                        ..Default::default()
                    },
                    ClusterPeerEndpoint {
                        node_id: "mirror-local-b".into(),
                        grpc_addr: "http://127.0.0.1:56103".into(),
                        region_id: "us-east".into(),
                        ..Default::default()
                    },
                ],
                ranges: vec![ClusterTopologyRange {
                    collection: "orders".into(),
                    range_id: 1,
                    shard_key_mode: "hash".into(),
                    slot_start: 0,
                    slot_end: u32::from(HASH_SLOT_COUNT),
                    owner_id: "node-owner".into(),
                    owner_grpc_addr: "http://127.0.0.1:56100".into(),
                    hot_mirror_replicas: vec![
                        "mirror-remote".into(),
                        "mirror-local-a".into(),
                        "mirror-local-b".into(),
                    ],
                    ownership_epoch: 2,
                    catalog_version: 1,
                    shard_column: "id".into(),
                    hot_mirror_states: vec![
                        ClusterTopologyMirror {
                            node_id: "mirror-remote".into(),
                            grpc_addr: "http://127.0.0.1:56101".into(),
                            applied_lsn: 100,
                            lag_ms: 2,
                            healthy: true,
                            ..Default::default()
                        },
                        ClusterTopologyMirror {
                            node_id: "mirror-local-a".into(),
                            grpc_addr: "http://127.0.0.1:56102".into(),
                            applied_lsn: 100,
                            lag_ms: local_a_lag,
                            healthy: local_healthy,
                            ..Default::default()
                        },
                        ClusterTopologyMirror {
                            node_id: "mirror-local-b".into(),
                            grpc_addr: "http://127.0.0.1:56103".into(),
                            applied_lsn: 100,
                            lag_ms: local_b_lag,
                            healthy: local_healthy,
                            ..Default::default()
                        },
                    ],
                    owner_applied_lsn: 100,
                    ..Default::default()
                }],
            };

        router.store_topology_reply(build_topology(25, 25, true));
        let mut seen_local = std::collections::HashSet::new();
        for _ in 0..4 {
            let target = router
                .select_target(Some("orders"), Some(b"order-1"), true, Some(50), false)
                .expect("local mirrors within lag bound must be selected");
            assert!(target.is_mirror);
            assert!(
                target.node_id == "mirror-local-a" || target.node_id == "mirror-local-b",
                "local-region mirror must beat lower-lag remote mirror, got {}",
                target.node_id
            );
            seen_local.insert(target.node_id);
        }
        assert_eq!(
            seen_local.len(),
            2,
            "equally ranked local mirrors must round-robin"
        );

        let fallback_unkeyed = router
            .select_target(Some("orders"), None, true, Some(50), false)
            .expect("unkeyed read-only query must also prefer local mirror");
        assert!(
            fallback_unkeyed.node_id == "mirror-local-a"
                || fallback_unkeyed.node_id == "mirror-local-b"
        );

        router.store_topology_reply(build_topology(15, 30, true));
        for _ in 0..3 {
            let target = router
                .select_target(Some("orders"), Some(b"order-1"), true, Some(50), false)
                .expect("lowest-lag local mirror must win");
            assert_eq!(target.node_id, "mirror-local-a");
        }

        let lag_fallback = router
            .select_target(Some("orders"), Some(b"order-1"), true, Some(10), false)
            .expect("must fall back to cross-region mirror when local mirrors exceed max_lag_ms");
        assert!(lag_fallback.is_mirror);
        assert_eq!(lag_fallback.node_id, "mirror-remote");

        router.store_topology_reply(build_topology(5, 5, false));
        let unhealthy_fallback = router
            .select_target(Some("orders"), Some(b"order-1"), true, None, false)
            .expect("must fall back to cross-region mirror when local mirrors are unhealthy");
        assert!(unhealthy_fallback.is_mirror);
        assert_eq!(unhealthy_fallback.node_id, "mirror-remote");
    }
    #[test]
    fn causal_rbm2_bookmark_prefers_covered_mirror_in_same_region() {
        use reddb_wire::replication::{RangeBookmarkEntry, RangeCausalBookmark};

        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-eu-west".into(),
            seed_peers: vec![ClusterPeerInfo::data(
                "node-owner",
                "http://127.0.0.1:56200",
                "",
                "",
            )],
            shared_secret: Some("causal-secret".into()),
            inventory_id: None,
            region: Some("eu-west".into()),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct causal router");
        router.store_topology_reply(ClusterTopologyReply {
            cluster_id: "causal-cluster".into(),
            supervisor_term: 1,
            catalog_version: 5,
            supervisor_leader_id: "node-owner".into(),
            supervisor_leader_addr: "http://127.0.0.1:56200".into(),
            peers: vec![
                ClusterPeerEndpoint {
                    node_id: "node-owner".into(),
                    grpc_addr: "http://127.0.0.1:56200".into(),
                    region_id: "eu-west".into(),
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "mirror-behind".into(),
                    grpc_addr: "http://127.0.0.1:56201".into(),
                    region_id: "eu-west".into(),
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "mirror-caught-up".into(),
                    grpc_addr: "http://127.0.0.1:56202".into(),
                    region_id: "eu-west".into(),
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "mirror-remote-caught-up".into(),
                    grpc_addr: "http://127.0.0.1:56203".into(),
                    region_id: "us-east".into(),
                    ..Default::default()
                },
            ],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                owner_id: "node-owner".into(),
                owner_grpc_addr: "http://127.0.0.1:56200".into(),
                hot_mirror_replicas: vec![
                    "mirror-behind".into(),
                    "mirror-caught-up".into(),
                    "mirror-remote-caught-up".into(),
                ],
                ownership_epoch: 3,
                catalog_version: 5,
                shard_column: "id".into(),
                hot_mirror_states: vec![
                    ClusterTopologyMirror {
                        node_id: "mirror-behind".into(),
                        grpc_addr: "http://127.0.0.1:56201".into(),
                        applied_lsn: 80,
                        lag_ms: 4,
                        healthy: true,
                        ..Default::default()
                    },
                    ClusterTopologyMirror {
                        node_id: "mirror-caught-up".into(),
                        grpc_addr: "http://127.0.0.1:56202".into(),
                        applied_lsn: 150,
                        lag_ms: 18,
                        healthy: true,
                        ..Default::default()
                    },
                    ClusterTopologyMirror {
                        node_id: "mirror-remote-caught-up".into(),
                        grpc_addr: "http://127.0.0.1:56203".into(),
                        applied_lsn: 200,
                        lag_ms: 1,
                        healthy: true,
                        ..Default::default()
                    },
                ],
                owner_applied_lsn: 200,
                ..Default::default()
            }],
        });

        let rbm2_token =
            RangeCausalBookmark::single(5, RangeBookmarkEntry::for_collection("orders", 1, 3, 120))
                .expect("construct rbm2 bookmark")
                .encode_token();

        let with_bookmark = router
            .select_target_with_bookmark(
                Some("orders"),
                Some(b"k-1"),
                true,
                Some(50),
                false,
                Some(&rbm2_token),
            )
            .expect("select mirror with rbm2 bookmark");
        assert_eq!(
            with_bookmark.node_id, "mirror-caught-up",
            "rbm2-covered local mirror must beat behind local mirror even with higher lag"
        );

        let without_bookmark = router
            .select_target_with_bookmark(Some("orders"), Some(b"k-1"), true, Some(50), false, None)
            .expect("select mirror without bookmark");
        assert_eq!(
            without_bookmark.node_id, "mirror-behind",
            "without bookmark, lowest-lag local mirror wins"
        );

        let legacy_lsn = router
            .select_target_with_bookmark(
                Some("orders"),
                Some(b"k-1"),
                true,
                Some(50),
                false,
                Some("120"),
            )
            .expect("legacy numeric bookmark must select covered mirror");
        assert_eq!(legacy_lsn.node_id, "mirror-caught-up");

        let unparseable = router
            .select_target_with_bookmark(
                Some("orders"),
                Some(b"k-1"),
                true,
                Some(50),
                false,
                Some("not-a-bookmark"),
            )
            .expect("unparseable bookmark must fall back cleanly");
        assert_eq!(unparseable.node_id, "mirror-behind");

        let future_epoch_token =
            RangeCausalBookmark::single(5, RangeBookmarkEntry::for_collection("orders", 1, 4, 10))
                .expect("construct future-epoch rbm2 bookmark")
                .encode_token();
        let future_epoch = router
            .select_target_with_bookmark(
                Some("orders"),
                Some(b"k-1"),
                true,
                Some(50),
                false,
                Some(&future_epoch_token),
            )
            .expect("unmet future epoch falls back to lowest-lag local mirror");
        assert_eq!(future_epoch.node_id, "mirror-behind");
    }
    #[tokio::test]
    async fn http_query_and_kv_forward_causal_headers_body_and_origin_region() {
        use reddb_wire::replication::{RangeBookmarkEntry, RangeCausalBookmark};

        let secret = "causal-forward-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (owner_addr, owner_forwards) =
            spawn_mock_data_node("node-owner", secret, Arc::clone(&shared_topo), None).await;
        let (mirror_addr, mirror_forwards) =
            spawn_mock_data_node("node-mirror", secret, Arc::clone(&shared_topo), None).await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "causal-http-cluster".into(),
            supervisor_term: 1,
            catalog_version: 2,
            supervisor_leader_id: "node-owner".into(),
            supervisor_leader_addr: owner_addr.clone(),
            peers: vec![
                ClusterPeerEndpoint {
                    node_id: "node-owner".into(),
                    grpc_addr: owner_addr.clone(),
                    region_id: "us-east".into(),
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "node-mirror".into(),
                    grpc_addr: mirror_addr.clone(),
                    region_id: "us-east".into(),
                    ..Default::default()
                },
            ],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                owner_id: "node-owner".into(),
                owner_grpc_addr: owner_addr.clone(),
                hot_mirror_replicas: vec!["node-mirror".into()],
                ownership_epoch: 2,
                catalog_version: 2,
                shard_column: "id".into(),
                hot_mirror_states: vec![ClusterTopologyMirror {
                    node_id: "node-mirror".into(),
                    grpc_addr: mirror_addr.clone(),
                    applied_lsn: 200,
                    lag_ms: 5,
                    healthy: true,
                    ..Default::default()
                }],
                owner_applied_lsn: 200,
                ..Default::default()
            }],
        };

        let auth_listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind auth test server");
        let auth_addr = format!(
            "http://{}",
            auth_listener.local_addr().expect("auth local addr")
        );
        let auth = Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: false,
            ..Default::default()
        }));
        let data = crate::grpc::RedDBGrpcServer::with_options(
            crate::runtime::RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory())
                .expect("in-memory runtime"),
            crate::grpc::GrpcServerOptions::default(),
            auth,
        );
        tokio::spawn(async move {
            let _ = data.serve_on(auth_listener).await;
        });

        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-causal-http".into(),
            seed_peers: vec![
                ClusterPeerInfo::data("auth", auth_addr, "", ""),
                ClusterPeerInfo::data("node-owner", &owner_addr, "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            region: Some("us-east".into()),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct causal HTTP router");
        router
            .refresh_topology()
            .await
            .expect("refresh causal topology");

        let rbm2_token =
            RangeCausalBookmark::single(2, RangeBookmarkEntry::for_collection("orders", 1, 2, 150))
                .expect("build rbm2 token")
                .encode_token();

        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            "x-reddb-min-bookmark",
            rbm2_token.parse().expect("valid bookmark header"),
        );
        hdrs.insert(
            "x-reddb-bookmark-wait-timeout-ms",
            "999999".parse().expect("valid timeout header"),
        );
        hdrs.insert(
            "x-reddb-causal-fallback",
            "fail_closed".parse().expect("valid causal fallback header"),
        );
        hdrs.insert(
            "x-reddb-allow-partial-regions",
            "true".parse().expect("valid partial regions header"),
        );
        hdrs.insert(
            "x-reddb-operation-id",
            "op-hdr-1".parse().expect("valid operation id header"),
        );
        hdrs.insert(
            "x-reddb-origin-region",
            "eu-central".parse().expect("valid origin region header"),
        );
        hdrs.insert(
            "x-reddb-read-preference",
            "mirror_only".parse().expect("valid read preference header"),
        );
        let resp = http_query(
            State(Arc::clone(&router)),
            hdrs,
            Default::default(),
            axum::body::Bytes::from(r#"{"query":"SELECT * FROM orders WHERE id = 7"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let mirror_req = mirror_forwards
            .lock()
            .last()
            .expect("mirror received forwarded query")
            .clone();
        assert_eq!(mirror_req.min_bookmark, rbm2_token);
        assert_eq!(
            mirror_req.bookmark_wait_timeout_ms,
            crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS
        );
        assert_eq!(mirror_req.causal_fallback, "fail_closed");
        assert!(mirror_req.allow_partial_regions);
        assert_eq!(mirror_req.operation_id, "op-hdr-1");
        assert_eq!(mirror_req.origin_region, "eu-central");
        assert_eq!(mirror_req.read_preference, "mirror_only");
        assert!(mirror_req.read_only);

        let mut override_hdrs = HeaderMap::new();
        override_hdrs.insert(
            "x-reddb-read-only",
            "true".parse().expect("valid read-only header"),
        );
        override_hdrs.insert(
            "x-reddb-operation-id",
            "op-hdr-ignored".parse().expect("valid op id header"),
        );
        let body_json = json!({
            "query": "SELECT * FROM orders WHERE id = 8",
            "min_bookmark": &rbm2_token,
            "causal_fallback": "wait_then_forward",
            "allow_partial_regions": true,
            "operation_id": "op-body-2",
            "read_preference": "owner_strong"
        })
        .to_string();
        let body_resp = http_query(
            State(Arc::clone(&router)),
            override_hdrs,
            Default::default(),
            axum::body::Bytes::from(body_json),
        )
        .await;
        assert_eq!(body_resp.status(), StatusCode::OK);
        let owner_req = owner_forwards
            .lock()
            .last()
            .expect("owner received owner_strong query")
            .clone();
        assert_eq!(owner_req.min_bookmark, rbm2_token);
        assert_eq!(
            owner_req.bookmark_wait_timeout_ms,
            DEFAULT_BOOKMARK_WAIT_TIMEOUT_MS
        );
        assert_eq!(owner_req.causal_fallback, "wait_then_forward");
        assert!(owner_req.allow_partial_regions);
        assert_eq!(owner_req.operation_id, "op-body-2");
        assert_eq!(owner_req.origin_region, "us-east");
        assert_eq!(owner_req.read_preference, "owner_strong");
        assert!(owner_req.read_only);

        let mut kv_hdrs = HeaderMap::new();
        kv_hdrs.insert(
            "x-reddb-min-bookmark",
            rbm2_token.parse().expect("valid kv bookmark header"),
        );
        kv_hdrs.insert(
            "x-reddb-bookmark-wait-timeout-ms",
            "450".parse().expect("valid kv timeout header"),
        );
        kv_hdrs.insert(
            "x-reddb-causal-fallback",
            "wait_then_forward"
                .parse()
                .expect("valid kv fallback header"),
        );
        kv_hdrs.insert(
            "x-reddb-allow-partial-regions",
            "true".parse().expect("valid kv partial header"),
        );
        kv_hdrs.insert(
            "x-reddb-operation-id",
            "op-kv-3".parse().expect("valid kv op header"),
        );
        kv_hdrs.insert(
            "x-reddb-read-preference",
            "mirror_bounded".parse().expect("valid kv read preference"),
        );
        kv_hdrs.insert(
            "x-reddb-max-lag-ms",
            "50".parse().expect("valid kv max lag"),
        );
        let kv_resp = http_kv_get(
            State(Arc::clone(&router)),
            Path(("orders".into(), "k-1".into())),
            kv_hdrs,
            Default::default(),
        )
        .await;
        assert_eq!(kv_resp.status(), StatusCode::OK);
        let kv_req = mirror_forwards
            .lock()
            .last()
            .expect("mirror received kv forward")
            .clone();
        assert_eq!(kv_req.min_bookmark, rbm2_token);
        assert_eq!(kv_req.bookmark_wait_timeout_ms, 450);
        assert_eq!(kv_req.causal_fallback, "wait_then_forward");
        assert!(kv_req.allow_partial_regions);
        assert_eq!(kv_req.operation_id, "op-kv-3");
        assert_eq!(kv_req.origin_region, "us-east");
        assert_eq!(kv_req.read_preference, "mirror_bounded");
        assert_eq!(kv_req.max_lag_ms, 50);

        for (bad_header, bad_value) in [
            ("x-reddb-bookmark-wait-timeout-ms", "-5"),
            ("x-reddb-causal-fallback", "bogus"),
            ("x-reddb-read-preference", "invalid_pref"),
            ("x-reddb-min-bookmark", "   "),
        ] {
            let mut bad_hdrs = HeaderMap::new();
            bad_hdrs.insert(
                axum::http::header::HeaderName::from_bytes(bad_header.as_bytes())
                    .expect("valid header name"),
                bad_value.parse().expect("valid header value"),
            );
            let bad_resp = http_query(
                State(Arc::clone(&router)),
                bad_hdrs,
                Default::default(),
                axum::body::Bytes::from(r#"{"query":"SELECT 1"}"#),
            )
            .await;
            assert_eq!(
                bad_resp.status(),
                StatusCode::BAD_REQUEST,
                "invalid {bad_header}={bad_value} must be rejected with 400"
            );
        }
    }
    #[test]
    fn routing_key_and_range_lookup_resolve_hash_ordered_and_list_tables() {
        use crate::cluster::partitioning::{encode_ordered_i64, encode_partition_key_prefix};

        let mut int_split = Vec::with_capacity(9);
        int_split.push(0x01);
        int_split.extend_from_slice(&encode_ordered_i64(100));

        let make_list_bounds = |group: &str| {
            let lo_prefix = encode_partition_key_prefix(Some(group), None, Some(0));
            let hi_prefix = encode_partition_key_prefix(Some(group), None, Some(HASH_SLOT_COUNT));
            let mut lo = Vec::with_capacity(1 + lo_prefix.len());
            lo.push(0x01);
            lo.extend_from_slice(&lo_prefix);
            let mut hi = Vec::with_capacity(1 + hi_prefix.len());
            hi.push(0x01);
            hi.extend_from_slice(&hi_prefix);
            (lo, hi)
        };
        let (eu_lo, eu_hi) = make_list_bounds("eu");
        let (us_lo, us_hi) = make_list_bounds("us");

        let topology = ClusterTopologyReply {
            ranges: vec![
                ClusterTopologyRange {
                    collection: "orders".into(),
                    range_id: 1,
                    shard_key_mode: "hash".into(),
                    slot_start: 0,
                    slot_end: 8_192,
                    owner_id: "node-hash-a".into(),
                    shard_column: "id".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "orders".into(),
                    range_id: 2,
                    shard_key_mode: "hash".into(),
                    slot_start: 8_192,
                    slot_end: u32::from(HASH_SLOT_COUNT),
                    owner_id: "node-hash-b".into(),
                    shard_column: "id".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "events".into(),
                    range_id: 10,
                    shard_key_mode: "ordered".into(),
                    has_lower_bound: false,
                    has_upper_bound: true,
                    upper_bound: b"m".to_vec(),
                    owner_id: "node-ord-low".into(),
                    shard_column: "pk".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "events".into(),
                    range_id: 11,
                    shard_key_mode: "ordered".into(),
                    has_lower_bound: true,
                    lower_bound: b"m".to_vec(),
                    has_upper_bound: false,
                    owner_id: "node-ord-high".into(),
                    shard_column: "pk".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "readings".into(),
                    range_id: 20,
                    shard_key_mode: "ordered".into(),
                    has_lower_bound: true,
                    lower_bound: vec![0x01],
                    has_upper_bound: true,
                    upper_bound: int_split.clone(),
                    owner_id: "node-int-low".into(),
                    shard_column: "seq".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "readings".into(),
                    range_id: 21,
                    shard_key_mode: "ordered".into(),
                    has_lower_bound: true,
                    lower_bound: int_split,
                    has_upper_bound: true,
                    upper_bound: vec![0x02],
                    owner_id: "node-int-high".into(),
                    shard_column: "seq".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "geo_users".into(),
                    range_id: 30,
                    shard_key_mode: "list".into(),
                    logical_partition_id: "eu".into(),
                    owner_id: "node-eu".into(),
                    shard_column: "region".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "geo_users".into(),
                    range_id: 31,
                    shard_key_mode: "list".into(),
                    logical_partition_id: "us".into(),
                    owner_id: "node-us".into(),
                    shard_column: "region".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "geo_orders".into(),
                    range_id: 40,
                    shard_key_mode: "ordered".into(),
                    has_lower_bound: true,
                    lower_bound: eu_lo,
                    has_upper_bound: true,
                    upper_bound: eu_hi,
                    logical_partition_id: "eu".into(),
                    owner_id: "node-geo-eu".into(),
                    shard_column: "region".into(),
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "geo_orders".into(),
                    range_id: 41,
                    shard_key_mode: "ordered".into(),
                    has_lower_bound: true,
                    lower_bound: us_lo,
                    has_upper_bound: true,
                    upper_bound: us_hi,
                    logical_partition_id: "us".into(),
                    owner_id: "node-geo-us".into(),
                    shard_column: "region".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let cached = CachedTopology::from_reply(topology.clone(), None);
        let route_sql = |sql: &str| {
            let expr = parse_routing_statement(sql, b"").expect(sql);
            let (coll, key) = routing_key(&expr, &topology)?;
            cached
                .find_range_for_key(&coll, &key)
                .map(|r| (r.range_id, r.owner_id.as_str()))
        };

        assert!(route_sql("SELECT * FROM orders WHERE id = 42").is_some());
        assert_eq!(
            route_sql("SELECT * FROM events WHERE pk = 'alpha'"),
            Some((10, "node-ord-low"))
        );
        assert_eq!(
            route_sql("DELETE FROM events WHERE pk = 'zebra'"),
            Some((11, "node-ord-high"))
        );
        assert_eq!(
            route_sql("SELECT * FROM readings WHERE seq = 42"),
            Some((20, "node-int-low"))
        );
        assert_eq!(
            route_sql("SELECT * FROM readings WHERE seq = 250"),
            Some((21, "node-int-high"))
        );
        assert_eq!(
            route_sql("SELECT * FROM geo_users WHERE region = 'eu'"),
            Some((30, "node-eu"))
        );
        assert_eq!(
            route_sql("INSERT INTO geo_users (id, region) VALUES (1, 'us')"),
            Some((31, "node-us"))
        );
        assert_eq!(
            route_sql("SELECT * FROM geo_users WHERE region = 'apac'"),
            None,
            "unknown list partition must not falsely match an unbounded range"
        );
        assert_eq!(
            route_sql("SELECT * FROM geo_orders WHERE region = 'eu'"),
            Some((40, "node-geo-eu"))
        );
        assert_eq!(
            route_sql("SELECT * FROM geo_orders WHERE region = 'us'"),
            Some((41, "node-geo-us"))
        );
    }
    async fn spawn_killable_managed_mock_data_node(
        node_id: &str,
        secret: &str,
        inventory_id: &str,
        topology: Arc<RwLock<ClusterTopologyReply>>,
    ) -> (
        String,
        Arc<Mutex<Vec<ClusterForwardRequest>>>,
        Arc<AtomicBool>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind killable managed mock");
        let addr = format!(
            "http://{}",
            listener.local_addr().expect("killable managed local addr")
        );
        let forwards = Arc::new(Mutex::new(Vec::new()));
        let killed = Arc::new(AtomicBool::new(false));
        let svc = MockDataNode {
            node_id: node_id.to_string(),
            expected_secret: secret.to_string(),
            expected_inventory: Some(inventory_id.to_string()),
            topology,
            recorded_forwards: Arc::clone(&forwards),
            recorded_forward_inventories: Arc::new(Mutex::new(Vec::new())),
            observed_client_certs: Arc::new(Mutex::new(Vec::new())),
            discover_calls: Arc::new(AtomicUsize::new(0)),
            moved_reason: None,
            moved_override: None,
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
    #[tokio::test]
    async fn router_failover_kill_inventory_mismatch_rediscovery_metrics() {
        let secret = "kill-metrics-secret";
        let inventory = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (node_a_addr, _node_a_forwards, node_a_killed) = spawn_killable_managed_mock_data_node(
            "node-a",
            secret,
            inventory,
            Arc::clone(&shared_topo),
        )
        .await;
        let (node_b_addr, node_b_forwards, _node_b_killed) = spawn_killable_managed_mock_data_node(
            "node-b",
            secret,
            inventory,
            Arc::clone(&shared_topo),
        )
        .await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "kill-metrics-cluster".into(),
            supervisor_term: 1,
            catalog_version: 1,
            supervisor_leader_id: "node-a".into(),
            supervisor_leader_addr: node_a_addr.clone(),
            peers: vec![
                ClusterPeerEndpoint {
                    node_id: "node-a".into(),
                    grpc_addr: node_a_addr.clone(),
                    region_id: "us-east".into(),
                    ..Default::default()
                },
                ClusterPeerEndpoint {
                    node_id: "node-b".into(),
                    grpc_addr: node_b_addr.clone(),
                    region_id: "us-east".into(),
                    ..Default::default()
                },
            ],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                owner_id: "node-a".into(),
                owner_grpc_addr: node_a_addr.clone(),
                hot_mirror_replicas: vec!["node-b".into()],
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
                hot_mirror_states: vec![ClusterTopologyMirror {
                    node_id: "node-b".into(),
                    grpc_addr: node_b_addr.clone(),
                    applied_lsn: 100,
                    lag_ms: 4,
                    healthy: true,
                    ..Default::default()
                }],
                owner_applied_lsn: 100,
                ..Default::default()
            }],
        };

        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-kill-metrics".into(),
            seed_peers: vec![
                ClusterPeerInfo::data("node-a", &node_a_addr, "", ""),
                ClusterPeerInfo::data("node-b", &node_b_addr, "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            region: Some("us-east".into()),
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct kill-metrics router");

        let pre_load = router.render_prometheus_metrics();
        assert!(pre_load.contains("reddb_router_up 1\n"));
        assert!(pre_load.contains("reddb_router_topology_loaded 0\n"));
        assert!(pre_load.contains("reddb_router_topology_peers 0\n"));
        assert!(pre_load.contains("reddb_router_topology_ranges 0\n"));

        router
            .refresh_topology()
            .await
            .expect("initial refresh triggers inventory discovery");

        router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders WHERE id = 1",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"1"),
                true,
                Some(50),
                false,
            )
            .await
            .expect("local-region mirror read succeeds");

        router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO orders VALUES (1)",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"1"),
                false,
                None,
                true,
            )
            .await
            .expect("owner write succeeds before kill");

        node_a_killed.store(true, Ordering::Release);
        {
            let mut topo = shared_topo.write();
            topo.supervisor_term = 2;
            topo.catalog_version = 2;
            topo.supervisor_leader_id = "node-b".into();
            topo.supervisor_leader_addr = node_b_addr.clone();
            topo.ranges[0].owner_id = "node-b".into();
            topo.ranges[0].owner_grpc_addr = node_b_addr.clone();
            topo.ranges[0].ownership_epoch = 2;
            topo.ranges[0].hot_mirror_replicas.clear();
            topo.ranges[0].hot_mirror_states.clear();
        }

        let killed_err = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO orders VALUES (2)",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"2"),
                false,
                None,
                true,
            )
            .await
            .expect_err("write to killed owner must fail before refresh");
        assert!(matches!(killed_err, StatelessRouterError::Unavailable(_)));

        *router.discovered_inventory_id.write() =
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into());
        router
            .refresh_topology()
            .await
            .expect("refresh skips killed node-a and rediscovers inventory from node-b");

        *router.discovered_inventory_id.write() =
            Some("cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".into());
        let recovered = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO orders VALUES (3)",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"3"),
                false,
                None,
                true,
            )
            .await
            .expect("forward_sql rediscovers inventory on mismatch and succeeds on node-b");
        assert_eq!(recovered["rows"][0]["served_by"], "node-b");
        assert_eq!(
            node_b_forwards
                .lock()
                .last()
                .expect("node-b recorded write")
                .origin_region,
            "us-east"
        );

        let bad_explicit_router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-explicit-mismatch".into(),
            seed_peers: vec![ClusterPeerInfo::data("node-b", &node_b_addr, "", "")],
            shared_secret: Some(secret.to_string()),
            inventory_id: Some(
                "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd".into(),
            ),
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct explicit mismatch router");
        assert!(bad_explicit_router.refresh_topology().await.is_err());
        let err_metrics = bad_explicit_router.render_prometheus_metrics();
        assert!(err_metrics.contains("reddb_router_inventory_mismatch_total 1\n"));
        assert!(err_metrics.contains("reddb_router_topology_refresh_total{outcome=\"error\"} 1\n"));

        let http_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind router HTTP metrics listener");
        let http_addr = http_listener.local_addr().expect("metrics listener addr");
        let http_task = tokio::spawn(Arc::clone(&router).serve_http(http_listener));
        let mut stream = TcpStream::connect(http_addr)
            .await
            .expect("connect router metrics endpoint");
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nhost: router\r\nconnection: close\r\n\r\n")
            .await
            .expect("send GET /metrics");
        let mut raw_response = Vec::new();
        stream
            .read_to_end(&mut raw_response)
            .await
            .expect("read GET /metrics response");
        http_task.abort();

        let response_text = String::from_utf8(raw_response).expect("metrics response is UTF-8");
        assert!(
            response_text.starts_with("HTTP/1.1 200 OK\r\n"),
            "unexpected status line: {response_text}"
        );
        let lower_headers = response_text
            .split("\r\n\r\n")
            .next()
            .expect("HTTP headers")
            .to_ascii_lowercase();
        assert!(
            lower_headers.contains("content-type: text/plain; version=0.0.4; charset=utf-8"),
            "unexpected content-type header: {lower_headers}"
        );
        let body = response_text
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .expect("HTTP body");
        for expected in [
            "reddb_router_up 1\n",
            "reddb_router_topology_loaded 1\n",
            "reddb_router_topology_peers 2\n",
            "reddb_router_topology_ranges 1\n",
            "reddb_router_forward_requests_total 4\n",
            "reddb_router_forward_errors_total 1\n",
            "reddb_router_mirror_routed_reads_total 1\n",
            "reddb_router_local_region_mirror_reads_total 1\n",
            "reddb_router_owner_routed_requests_total 3\n",
            "reddb_router_inventory_mismatch_total 3\n",
            "reddb_router_topology_refresh_total{outcome=\"ok\"} 2\n",
            "reddb_router_topology_refresh_total{outcome=\"error\"} 0\n",
        ] {
            assert!(
                body.contains(expected),
                "GET /metrics missing expected line `{}` in:\n{}",
                expected.trim_end(),
                body
            );
        }
    }

    fn global_tls_reload_test_lock() -> &'static tokio::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    struct TestMtlsPki {
        ca_pem: String,
        server_cert_pem: String,
        server_key_pem: String,
        issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    }

    impl TestMtlsPki {
        fn generate() -> Self {
            let mut ca_params = rcgen::CertificateParams::new(Vec::new()).expect("ca params");
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            ca_params.key_usages = vec![
                rcgen::KeyUsagePurpose::KeyCertSign,
                rcgen::KeyUsagePurpose::CrlSign,
            ];
            ca_params.distinguished_name = rcgen::DistinguishedName::new();
            ca_params.distinguished_name.push(
                rcgen::DnType::CommonName,
                rcgen::DnValue::Utf8String("reddb-router-test-ca".to_string()),
            );
            let ca_key = rcgen::KeyPair::generate().expect("ca key");
            let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign ca");
            let ca_pem = ca_cert.pem();
            let issuer = rcgen::Issuer::new(ca_params, ca_key);

            let mut server_params =
                rcgen::CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".into()])
                    .expect("server params");
            server_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
            server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
            let server_key = rcgen::KeyPair::generate().expect("server key");
            let server_cert = server_params
                .signed_by(&server_key, &issuer)
                .expect("sign server cert");

            Self {
                ca_pem,
                server_cert_pem: server_cert.pem(),
                server_key_pem: server_key.serialize_pem(),
                issuer,
            }
        }

        fn issue_client(&self, cn: &str) -> (String, String, Vec<u8>) {
            let mut client_params =
                rcgen::CertificateParams::new(Vec::new()).expect("client params");
            client_params.distinguished_name = rcgen::DistinguishedName::new();
            client_params.distinguished_name.push(
                rcgen::DnType::CommonName,
                rcgen::DnValue::Utf8String(cn.to_string()),
            );
            client_params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
            client_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
            let client_key = rcgen::KeyPair::generate().expect("client key");
            let client_cert = client_params
                .signed_by(&client_key, &self.issuer)
                .expect("sign client cert");
            (
                client_cert.pem(),
                client_key.serialize_pem(),
                client_cert.der().as_ref().to_vec(),
            )
        }
    }

    async fn spawn_mtls_mock_data_node(
        node_id: &str,
        secret: &str,
        topology: Arc<RwLock<ClusterTopologyReply>>,
        pki: &TestMtlsPki,
    ) -> (
        String,
        String,
        Arc<Mutex<Vec<Vec<u8>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mTLS mock data node");
        let local_addr = listener.local_addr().expect("mTLS mock local addr");
        let bare_addr = local_addr.to_string();
        let https_addr = format!("https://{local_addr}");
        let observed_certs = Arc::new(Mutex::new(Vec::new()));
        let svc = MockDataNode {
            node_id: node_id.to_string(),
            expected_secret: secret.to_string(),
            expected_inventory: None,
            topology,
            recorded_forwards: Arc::new(Mutex::new(Vec::new())),
            recorded_forward_inventories: Arc::new(Mutex::new(Vec::new())),
            observed_client_certs: Arc::clone(&observed_certs),
            discover_calls: Arc::new(AtomicUsize::new(0)),
            moved_reason: None,
            moved_override: None,
            killed: Arc::new(AtomicBool::new(false)),
        };
        let tls_cfg = tonic::transport::ServerTlsConfig::new()
            .identity(tonic::transport::Identity::from_pem(
                &pki.server_cert_pem,
                &pki.server_key_pem,
            ))
            .client_ca_root(tonic::transport::Certificate::from_pem(&pki.ca_pem));
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .tls_config(tls_cfg)
                .expect("configure mTLS mock server")
                .add_service(RedDbSupervisorServer::new(svc))
                .serve_with_incoming(incoming)
                .await;
        });
        (https_addr, bare_addr, observed_certs, handle)
    }

    pub(super) fn single_owner_mtls_topology(
        owner_id: &str,
        owner_grpc_addr: &str,
    ) -> ClusterTopologyReply {
        ClusterTopologyReply {
            cluster_id: "mtls-router-cluster".into(),
            supervisor_term: 1,
            catalog_version: 1,
            supervisor_leader_id: owner_id.into(),
            supervisor_leader_addr: owner_grpc_addr.into(),
            peers: vec![ClusterPeerEndpoint {
                node_id: owner_id.into(),
                grpc_addr: owner_grpc_addr.into(),
                ..Default::default()
            }],
            ranges: vec![ClusterTopologyRange {
                collection: "orders".into(),
                range_id: 1,
                shard_key_mode: "hash".into(),
                slot_start: 0,
                slot_end: u32::from(HASH_SLOT_COUNT),
                owner_id: owner_id.into(),
                owner_grpc_addr: owner_grpc_addr.into(),
                ownership_epoch: 1,
                catalog_version: 1,
                shard_column: "id".into(),
                owner_applied_lsn: 10,
                ..Default::default()
            }],
        }
    }

    #[test]
    fn router_mtls_addr_normalization_respects_explicit_schemes() {
        assert_eq!(
            normalize_grpc_addr_with_tls("127.0.0.1:55055", false),
            "http://127.0.0.1:55055"
        );
        assert_eq!(
            normalize_grpc_addr_with_tls("127.0.0.1:55055", true),
            "https://127.0.0.1:55055"
        );
        assert_eq!(
            normalize_grpc_addr_with_tls("https://node-1:55055/", true),
            "https://node-1:55055"
        );
        assert_eq!(
            normalize_grpc_addr_with_tls("http://node-1:55055/", true),
            "https://node-1:55055"
        );
        assert_eq!(
            normalize_grpc_addr_with_tls("https://node-1:55055/", false),
            "https://node-1:55055"
        );
        assert!(is_https_grpc_addr("https://node-1:55055"));
        assert!(is_https_grpc_addr("HTTPS://node-1:55055"));
        assert!(!is_https_grpc_addr("http://node-1:55055"));
    }

    #[tokio::test]
    async fn router_mtls_sighup_reload_evicts_channels_and_rotates_client_cert_and_metrics() {
        use crate::server::tls_reload::{trigger_global_tls_reload, GrpcClientTlsFiles};

        let _lock = global_tls_reload_test_lock().lock().await;
        let dir = tempfile::tempdir().expect("tempdir");
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("router.pem");
        let key_path = dir.path().join("router.key");

        let pki = TestMtlsPki::generate();
        let (cert1_pem, key1_pem, cert1_der) = pki.issue_client("router-mtls-1");
        std::fs::write(&ca_path, &pki.ca_pem).expect("write ca");
        std::fs::write(&cert_path, &cert1_pem).expect("write cert1");
        std::fs::write(&key_path, &key1_pem).expect("write key1");

        let secret = "router-mtls-reload-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (_https_addr, bare_addr, observed_certs, server_task) =
            spawn_mtls_mock_data_node("node-mtls-a", secret, Arc::clone(&shared_topo), &pki).await;
        // Pass schemeless host:port so router promotes omitted scheme to https:// under client_tls.
        *shared_topo.write() = single_owner_mtls_topology("node-mtls-a", &bare_addr);

        let client_tls = Arc::new(
            ReloadableGrpcClientTls::load(GrpcClientTlsFiles {
                ca_cert_path: ca_path,
                client_cert_path: Some(cert_path.clone()),
                client_key_path: Some(key_path.clone()),
                domain_name: Some("localhost".to_string()),
            })
            .expect("load initial router client tls"),
        );
        let router = StatelessRouterNode::with_client_tls(
            StatelessRouterConfig {
                node_id: "router-mtls-1".into(),
                seed_peers: vec![ClusterPeerInfo::data("node-mtls-a", &bare_addr, "", "")],
                shared_secret: Some(secret.to_string()),
                inventory_id: None,
                region: None,
                http_bind_addr: "127.0.0.1:0".into(),
                wire_bind_addr: "127.0.0.1:0".into(),
                pg_bind_addr: None,
                topology_poll_interval: Duration::from_secs(10),
                rpc_timeout: Duration::from_secs(5),
            },
            Arc::clone(&client_tls),
        )
        .expect("build mTLS stateless router");

        assert!(router.client_tls().is_some());
        router
            .refresh_topology()
            .await
            .expect("mTLS topology refresh succeeds with cert1");
        router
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
            .expect("mTLS forward succeeds with cert1");
        assert_eq!(router.cached_channel_count(), 1);
        assert_eq!(
            observed_certs.lock().last().map(Vec::as_slice),
            Some(cert1_der.as_slice())
        );

        let metrics_before = router.render_prometheus_metrics();
        assert!(metrics_before.contains("reddb_router_tls_reload_generation 1\n"));
        assert!(metrics_before.contains("reddb_router_tls_reload_failures_total 0\n"));

        // Rotate client leaf cert/key on disk and trigger SIGHUP reload registry.
        let (cert2_pem, key2_pem, cert2_der) = pki.issue_client("router-mtls-1");
        assert_ne!(cert1_der, cert2_der);
        std::fs::write(&cert_path, &cert2_pem).expect("write cert2");
        std::fs::write(&key_path, &key2_pem).expect("write key2");

        let report = trigger_global_tls_reload();
        let expected_hook = router_tls_reload_hook_name("router-mtls-1");
        assert!(
            report.succeeded.contains(&expected_hook),
            "expected hook {expected_hook} in succeeded: {report:?}"
        );
        assert_eq!(client_tls.generation(), 2);
        assert_eq!(client_tls.reload_failures_total(), 0);
        assert_eq!(
            router.cached_channel_count(),
            0,
            "SIGHUP reload must immediately evict cached peer channels"
        );

        let metrics_after = router.render_prometheus_metrics();
        assert!(metrics_after.contains("reddb_router_tls_reload_generation 2\n"));
        assert!(metrics_after.contains("reddb_router_tls_reload_failures_total 0\n"));

        // Subsequent RPC transparently reconnects using the rotated client certificate.
        router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders WHERE id = 2",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"2"),
                false,
                None,
                true,
            )
            .await
            .expect("mTLS forward transparently reconnects with cert2");
        assert_eq!(router.cached_channel_count(), 1);
        assert_eq!(
            observed_certs.lock().last().map(Vec::as_slice),
            Some(cert2_der.as_slice())
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn router_mtls_kill_corrupted_cert_reload_preserves_channels_and_metrics() {
        use crate::server::tls_reload::{trigger_global_tls_reload, GrpcClientTlsFiles};

        let _lock = global_tls_reload_test_lock().lock().await;
        let dir = tempfile::tempdir().expect("tempdir");
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("router-kill.pem");
        let key_path = dir.path().join("router-kill.key");

        let pki = TestMtlsPki::generate();
        let (cert1_pem, key1_pem, cert1_der) = pki.issue_client("router-mtls-kill");
        std::fs::write(&ca_path, &pki.ca_pem).expect("write ca");
        std::fs::write(&cert_path, &cert1_pem).expect("write cert1");
        std::fs::write(&key_path, &key1_pem).expect("write key1");

        let secret = "router-mtls-kill-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (https_addr, _bare_addr, observed_certs, server_task) =
            spawn_mtls_mock_data_node("node-mtls-kill", secret, Arc::clone(&shared_topo), &pki)
                .await;
        *shared_topo.write() = single_owner_mtls_topology("node-mtls-kill", &https_addr);

        let client_tls = Arc::new(
            ReloadableGrpcClientTls::load(GrpcClientTlsFiles {
                ca_cert_path: ca_path,
                client_cert_path: Some(cert_path.clone()),
                client_key_path: Some(key_path.clone()),
                domain_name: Some("localhost".to_string()),
            })
            .expect("load initial client tls"),
        );
        let router = StatelessRouterNode::with_client_tls(
            StatelessRouterConfig {
                node_id: "router-mtls-kill".into(),
                seed_peers: vec![ClusterPeerInfo::data("node-mtls-kill", &https_addr, "", "")],
                shared_secret: Some(secret.to_string()),
                inventory_id: None,
                region: None,
                http_bind_addr: "127.0.0.1:0".into(),
                wire_bind_addr: "127.0.0.1:0".into(),
                pg_bind_addr: None,
                topology_poll_interval: Duration::from_secs(10),
                rpc_timeout: Duration::from_secs(5),
            },
            Arc::clone(&client_tls),
        )
        .expect("build kill-test mTLS router");

        router
            .refresh_topology()
            .await
            .expect("initial mTLS topology refresh succeeds");
        assert_eq!(router.cached_channel_count(), 1);

        // Simulate crash/kill mid-rotation leaving truncated corrupted PEMs on disk.
        std::fs::write(&cert_path, b"-----BEGIN CERTIFICATE-----\ntruncated")
            .expect("corrupt cert");
        std::fs::write(&key_path, b"-----BEGIN PRIVATE KEY-----\ntruncated").expect("corrupt key");

        let failed_report = trigger_global_tls_reload();
        let expected_hook = router_tls_reload_hook_name("router-mtls-kill");
        assert!(
            failed_report
                .failed
                .iter()
                .any(|(name, _)| name == &expected_hook),
            "corrupted PEM reload must report hook failure: {failed_report:?}"
        );
        assert_eq!(client_tls.generation(), 1);
        assert_eq!(client_tls.reload_failures_total(), 1);
        assert_eq!(
            router.cached_channel_count(),
            1,
            "failed TLS reload must preserve active cached peer channels"
        );

        let metrics_corrupt = router.render_prometheus_metrics();
        assert!(metrics_corrupt.contains("reddb_router_tls_reload_generation 1\n"));
        assert!(metrics_corrupt.contains("reddb_router_tls_reload_failures_total 1\n"));

        // Live queries continue succeeding over the preserved channel + active cert1.
        router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders WHERE id = 7",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"7"),
                false,
                None,
                true,
            )
            .await
            .expect("forward continues working after failed TLS reload");
        assert_eq!(
            observed_certs.lock().last().map(Vec::as_slice),
            Some(cert1_der.as_slice())
        );

        // Atomic recovery with valid rotated cert2 succeeds, bumps generation, and evicts channel.
        let (cert2_pem, key2_pem, cert2_der) = pki.issue_client("router-mtls-kill");
        std::fs::write(&cert_path, &cert2_pem).expect("write valid cert2");
        std::fs::write(&key_path, &key2_pem).expect("write valid key2");

        let recovered_report = trigger_global_tls_reload();
        assert!(
            recovered_report.succeeded.contains(&expected_hook),
            "recovery reload must succeed: {recovered_report:?}"
        );
        assert_eq!(client_tls.generation(), 2);
        assert_eq!(client_tls.reload_failures_total(), 1);
        assert_eq!(router.cached_channel_count(), 0);

        let metrics_recovered = router.render_prometheus_metrics();
        assert!(metrics_recovered.contains("reddb_router_tls_reload_generation 2\n"));
        assert!(metrics_recovered.contains("reddb_router_tls_reload_failures_total 1\n"));

        router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders WHERE id = 8",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"8"),
                false,
                None,
                true,
            )
            .await
            .expect("forward succeeds with rotated cert2 after recovery");
        assert_eq!(
            observed_certs.lock().last().map(Vec::as_slice),
            Some(cert2_der.as_slice())
        );

        server_task.abort();
    }

    async fn spawn_moved_override_mock_data_node(
        node_id: &str,
        secret: &str,
        topology: Arc<RwLock<ClusterTopologyReply>>,
        moved_override: Option<MovedRedirect>,
    ) -> (String, Arc<Mutex<Vec<ClusterForwardRequest>>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind moved mock node");
        let addr = format!("http://{}", listener.local_addr().expect("mock local addr"));
        let forwards = Arc::new(Mutex::new(Vec::new()));
        let svc = MockDataNode {
            node_id: node_id.to_string(),
            expected_secret: secret.to_string(),
            expected_inventory: None,
            topology,
            recorded_forwards: Arc::clone(&forwards),
            recorded_forward_inventories: Arc::new(Mutex::new(Vec::new())),
            observed_client_certs: Arc::new(Mutex::new(Vec::new())),
            discover_calls: Arc::new(AtomicUsize::new(0)),
            moved_reason: None,
            moved_override,
            killed: Arc::new(AtomicBool::new(false)),
        };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(RedDbSupervisorServer::new(svc))
                .serve_with_incoming(incoming)
                .await;
        });
        (addr, forwards)
    }

    pub(super) fn build_test_router(
        node_id: &str,
        seed_id: &str,
        seed_addr: &str,
        secret: &str,
    ) -> Arc<StatelessRouterNode> {
        StatelessRouterNode::new(StatelessRouterConfig {
            node_id: node_id.into(),
            seed_peers: vec![ClusterPeerInfo::data(seed_id, seed_addr, "", "")],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_secs(10),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct test stateless router")
    }

    fn geo_list_partition_map(
        collection: &str,
        default_partition: &str,
    ) -> TopologyListPartitionMap {
        let mut value_to_partition = HashMap::new();
        value_to_partition.insert("eu-west".to_string(), "eu".to_string());
        value_to_partition.insert("eu-central".to_string(), "eu".to_string());
        value_to_partition.insert("us-east".to_string(), "us".to_string());
        TopologyListPartitionMap {
            collection: collection.into(),
            column: "region".into(),
            value_to_partition,
            default_partition: default_partition.into(),
        }
    }

    fn peer_endpoint(node_id: &str, grpc_addr: &str, region: &str) -> ClusterPeerEndpoint {
        ClusterPeerEndpoint {
            node_id: node_id.into(),
            grpc_addr: grpc_addr.into(),
            region_id: region.into(),
            ..Default::default()
        }
    }

    fn list_topology_range(
        collection: &str,
        range_id: u64,
        partition: &str,
        owner_id: &str,
        owner_grpc_addr: &str,
    ) -> ClusterTopologyRange {
        ClusterTopologyRange {
            collection: collection.into(),
            range_id,
            shard_key_mode: "list".into(),
            shard_column: "region".into(),
            logical_partition_id: partition.into(),
            owner_id: owner_id.into(),
            owner_grpc_addr: owner_grpc_addr.into(),
            ownership_epoch: 1,
            catalog_version: 3,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn list_partition_1hop_routing_maps_raw_value_and_default_partition() {
        let secret = "list-1hop-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (node1_addr, node1_forwards) =
            spawn_mock_data_node("node-1", secret, Arc::clone(&shared_topo), None).await;
        let (node2_addr, node2_forwards) =
            spawn_mock_data_node("node-2", secret, Arc::clone(&shared_topo), None).await;
        let (node3_addr, node3_forwards) =
            spawn_mock_data_node("node-3", secret, Arc::clone(&shared_topo), None).await;

        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "list-cluster".into(),
            supervisor_term: 1,
            catalog_version: 3,
            supervisor_leader_id: "node-1".into(),
            supervisor_leader_addr: node1_addr.clone(),
            peers: vec![
                peer_endpoint("node-1", &node1_addr, "us"),
                peer_endpoint("node-2", &node2_addr, "eu"),
                peer_endpoint("node-3", &node3_addr, "ap"),
            ],
            ranges: vec![
                list_topology_range("geo_users", 1, "us", "node-1", &node1_addr),
                list_topology_range("geo_users", 2, "eu", "node-2", &node2_addr),
                list_topology_range("geo_users", 3, "other", "node-3", &node3_addr),
            ],
        };

        let router = build_test_router("router-list", "node-1", &node1_addr, secret);
        router
            .refresh_topology()
            .await
            .expect("refresh list topology");
        router
            .install_list_partition_map(geo_list_partition_map("geo_users", "other"))
            .expect("install list partition map");

        assert_eq!(
            router.resolve_list_partition("geo_users", "eu-west"),
            Some("eu".to_string())
        );
        let eu_route = router
            .route_range_for_key("geo_users", b"eu-west")
            .expect("eu-west must resolve directly to eu range");
        assert_eq!(
            (eu_route.range_id, eu_route.owner_id.as_str()),
            (2, "node-2")
        );

        let insert_reply = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO geo_users (id, region) VALUES (1, 'eu-west')",
                Vec::new(),
                None,
                None,
                None,
                false,
                None,
                true,
            )
            .await
            .expect("1-hop LIST insert must succeed directly on node-2");
        assert_eq!(insert_reply["rows"][0]["served_by"], "node-2");
        assert_eq!(node1_forwards.lock().len(), 0);
        assert_eq!(node2_forwards.lock().len(), 1);
        assert_eq!(node2_forwards.lock()[0].expected_range_id, 2);
        assert_eq!(node3_forwards.lock().len(), 0);

        let default_reply = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM geo_users WHERE region = 'ap-south'",
                Vec::new(),
                None,
                None,
                None,
                false,
                None,
                true,
            )
            .await
            .expect("unmapped LIST value must route to default partition on node-3");
        assert_eq!(default_reply["rows"][0]["served_by"], "node-3");
        assert_eq!(node3_forwards.lock().len(), 1);
        assert_eq!(node3_forwards.lock()[0].expected_range_id, 3);
    }

    #[test]
    fn list_partition_1hop_routing_matches_tagged_ordered_bounds() {
        use crate::cluster::partitioning::encode_partition_key_prefix;

        let router =
            build_test_router("router-list-ord", "node-2", "http://127.0.0.1:59002", "sec");
        let mut eu_lo = vec![0x01];
        eu_lo.extend_from_slice(&encode_partition_key_prefix(Some("eu"), None, Some(0)));
        let mut eu_hi = vec![0x01];
        eu_hi.extend_from_slice(&encode_partition_key_prefix(
            Some("eu"),
            None,
            Some(HASH_SLOT_COUNT),
        ));
        router
            .install_collection_routes(
                "geo_ordered",
                vec![CachedRouterRange {
                    collection: "geo_ordered".into(),
                    range_id: 22,
                    shard_key_mode: "ordered".into(),
                    slot_start: 0,
                    slot_end: u32::from(HASH_SLOT_COUNT),
                    lower_bound: Some(eu_lo),
                    upper_bound: Some(eu_hi),
                    logical_partition_id: None,
                    owner_id: "node-2".into(),
                    owner_grpc_addr: "http://127.0.0.1:59002".into(),
                    hot_mirror_replicas: Vec::new(),
                    hot_mirror_states: Vec::new(),
                    owner_applied_lsn: 0,
                    ownership_epoch: 1,
                    catalog_version: 3,
                    shard_column: "region".into(),
                }],
            )
            .expect("install tagged ordered list route");
        router
            .install_list_partition_map(geo_list_partition_map("geo_ordered", ""))
            .expect("install ordered list map");
        let route = router
            .route_range_for_key("geo_ordered", b"eu-central")
            .expect("eu-central must match tagged_list_group_probe(eu) range");
        assert_eq!((route.range_id, route.owner_id.as_str()), (22, "node-2"));
    }

    fn hash_topology_range(
        collection: &str,
        range_id: u64,
        slot_start: u32,
        slot_end: u32,
        owner_id: &str,
        owner_grpc_addr: &str,
    ) -> ClusterTopologyRange {
        ClusterTopologyRange {
            collection: collection.into(),
            range_id,
            shard_key_mode: "hash".into(),
            slot_start,
            slot_end,
            owner_id: owner_id.into(),
            owner_grpc_addr: owner_grpc_addr.into(),
            ownership_epoch: 1,
            catalog_version: 1,
            shard_column: "id".into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn moved_redirect_follows_owner_addr_and_id_hints() {
        let secret = "moved-retry-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (new_owner_addr, new_owner_forwards) =
            spawn_mock_data_node("node-new", secret, Arc::clone(&shared_topo), None).await;
        let (stale_addr_node, stale_addr_forwards) = spawn_moved_override_mock_data_node(
            "node-stale-addr",
            secret,
            Arc::clone(&shared_topo),
            Some(MovedRedirect {
                slot: Some(5554),
                collection: "orders".into(),
                range_id: 1,
                owner_addr: new_owner_addr.clone(),
                ownership_epoch: 2,
                catalog_version: 4,
                reason: "not_owner".into(),
            }),
        )
        .await;
        let (stale_id_node, stale_id_forwards) = spawn_moved_override_mock_data_node(
            "node-stale-id",
            secret,
            Arc::clone(&shared_topo),
            Some(MovedRedirect {
                slot: Some(14328),
                collection: "orders".into(),
                range_id: 2,
                owner_addr: "node-new".into(),
                ownership_epoch: 3,
                catalog_version: 5,
                reason: "not_owner".into(),
            }),
        )
        .await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "moved-cluster".into(),
            supervisor_term: 2,
            catalog_version: 1,
            supervisor_leader_id: "node-stale-addr".into(),
            supervisor_leader_addr: stale_addr_node.clone(),
            peers: vec![
                peer_endpoint("node-stale-addr", &stale_addr_node, ""),
                peer_endpoint("node-stale-id", &stale_id_node, ""),
                peer_endpoint("node-new", &new_owner_addr, ""),
            ],
            ranges: vec![
                hash_topology_range("orders", 1, 0, 8_192, "node-stale-addr", &stale_addr_node),
                hash_topology_range(
                    "orders",
                    2,
                    8_192,
                    u32::from(HASH_SLOT_COUNT),
                    "node-stale-id",
                    &stale_id_node,
                ),
            ],
        };

        let router = build_test_router("router-moved", "node-stale-addr", &stale_addr_node, secret);
        router
            .refresh_topology()
            .await
            .expect("refresh stale topology");

        // Key "orders:1001" hashes to slot 5554 (< 8192 -> range 1 on node-stale-addr).
        let write_ok = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO orders (id) VALUES ('orders:1001')",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"orders:1001"),
                false,
                None,
                true,
            )
            .await
            .expect("direct MOVED owner_grpc_addr hint retry must succeed");
        assert_eq!(write_ok["rows"][0]["served_by"], "node-new");
        assert_eq!(stale_addr_forwards.lock().len(), 1);
        assert_eq!(new_owner_forwards.lock().len(), 1);
        assert_eq!(new_owner_forwards.lock()[0].expected_epoch, 2);
        let updated_r1 = router
            .route_range_for_key("orders", b"orders:1001")
            .expect("r1");
        assert_eq!(
            (updated_r1.owner_id.as_str(), updated_r1.ownership_epoch),
            ("node-new", 2)
        );

        // Key "tenant-1" hashes to slot 14328 (>= 8192 -> range 2 on node-stale-id).
        let id_hint_ok = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM orders WHERE id = 'tenant-1'",
                Vec::new(),
                None,
                Some("orders"),
                Some(b"tenant-1"),
                false,
                None,
                true,
            )
            .await
            .expect("MOVED owner_id hint resolved via cached peers must succeed");
        assert_eq!(id_hint_ok["rows"][0]["served_by"], "node-new");
        assert_eq!(stale_id_forwards.lock().len(), 1);
        assert_eq!(new_owner_forwards.lock().len(), 2);
        assert_eq!(new_owner_forwards.lock()[1].expected_epoch, 3);
        assert!(router
            .render_prometheus_metrics()
            .contains("reddb_router_moved_retries_total 2\n"));
    }

    #[tokio::test]
    async fn moved_redirect_bounds_retry_on_kill_loop() {
        let secret = "moved-loop-secret";
        let shared_topo = Arc::new(RwLock::new(ClusterTopologyReply::default()));
        let (loop_a_addr, loop_a_forwards) = spawn_moved_override_mock_data_node(
            "node-loop-a",
            secret,
            Arc::clone(&shared_topo),
            Some(MovedRedirect {
                slot: Some(1),
                collection: "churn".into(),
                range_id: 9,
                owner_addr: "node-loop-b".into(),
                ownership_epoch: 2,
                catalog_version: 6,
                reason: "not_owner".into(),
            }),
        )
        .await;
        let (loop_b_addr, loop_b_forwards) = spawn_moved_override_mock_data_node(
            "node-loop-b",
            secret,
            Arc::clone(&shared_topo),
            Some(MovedRedirect {
                slot: Some(1),
                collection: "churn".into(),
                range_id: 9,
                owner_addr: "node-loop-a".into(),
                ownership_epoch: 3,
                catalog_version: 7,
                reason: "not_owner".into(),
            }),
        )
        .await;
        *shared_topo.write() = ClusterTopologyReply {
            cluster_id: "loop-cluster".into(),
            supervisor_term: 1,
            catalog_version: 1,
            supervisor_leader_id: "node-loop-a".into(),
            supervisor_leader_addr: loop_a_addr.clone(),
            peers: vec![
                peer_endpoint("node-loop-a", &loop_a_addr, ""),
                peer_endpoint("node-loop-b", &loop_b_addr, ""),
            ],
            ranges: vec![hash_topology_range(
                "churn",
                9,
                0,
                u32::from(HASH_SLOT_COUNT),
                "node-loop-a",
                &loop_a_addr,
            )],
        };
        let router = build_test_router("router-loop", "node-loop-a", &loop_a_addr, secret);
        router
            .refresh_topology()
            .await
            .expect("refresh loop topology");

        let loop_err = router
            .forward_sql(
                &Caller::default(),
                "SELECT * FROM churn WHERE id = 1",
                Vec::new(),
                None,
                Some("churn"),
                Some(b"1"),
                false,
                None,
                true,
            )
            .await
            .expect_err("double MOVED must terminate after bounded 1 retry");
        assert!(matches!(loop_err, StatelessRouterError::Moved(_)));
        assert_eq!(loop_a_forwards.lock().len(), 1);
        assert_eq!(loop_b_forwards.lock().len(), 1);
        assert!(router
            .render_prometheus_metrics()
            .contains("reddb_router_moved_retries_total 1\n"));
    }

    fn delta_peer(node_id: &str, grpc_addr: &str, region: &str) -> TopologyPeerEntry {
        TopologyPeerEntry {
            node_id: node_id.into(),
            grpc_addr: grpc_addr.into(),
            http_addr: String::new(),
            redwire_addr: String::new(),
            is_witness: false,
            region: region.into(),
            draining: false,
        }
    }

    fn delta_list_range(
        collection: &str,
        range_id: u64,
        partition: &str,
        owner_id: &str,
        owner_grpc_addr: &str,
        version: u64,
    ) -> TopologyRangeEntry {
        TopologyRangeEntry {
            collection: collection.into(),
            range_id,
            shard_key_mode: "list".into(),
            shard_column: "region".into(),
            slot_start: 0,
            slot_end: u32::from(HASH_SLOT_COUNT),
            has_lower_bound: false,
            lower_bound: Vec::new(),
            has_upper_bound: false,
            upper_bound: Vec::new(),
            logical_partition_id: partition.into(),
            owner_id: owner_id.into(),
            owner_grpc_addr: owner_grpc_addr.into(),
            hot_mirror_replicas: Vec::new(),
            ownership_epoch: version,
            catalog_version: version,
        }
    }

    #[test]
    fn apply_topology_delta_updates_peers_ranges_and_list_partitions() {
        use reddb_grpc_proto::topology::TopologyRangeKey;

        let router = build_test_router("router-delta", "node-1", "http://127.0.0.1:59101", "sec");
        let snap_v1 = TopologyDeltaEvent {
            catalog_version: 1,
            cluster_id: "delta-cluster".into(),
            inventory_id: String::new(),
            supervisor_term: 1,
            supervisor_leader_id: "node-1".into(),
            is_full_snapshot: true,
            upserted_peers: vec![
                delta_peer("node-1", "http://127.0.0.1:59101", "eu"),
                delta_peer("node-2", "http://127.0.0.1:59102", "eu"),
            ],
            removed_peer_ids: Vec::new(),
            upserted_ranges: vec![
                delta_list_range("geo_users", 1, "eu", "node-1", "http://127.0.0.1:59101", 1),
                delta_list_range(
                    "temp_table",
                    99,
                    "tmp",
                    "node-1",
                    "http://127.0.0.1:59101",
                    1,
                ),
            ],
            removed_ranges: Vec::new(),
            list_partitions: vec![geo_list_partition_map("geo_users", "")],
        };
        assert_eq!(router.apply_topology_delta(&snap_v1), Ok(true));
        assert!(router.is_ready());
        assert_eq!(
            router
                .route_range_for_key("geo_users", b"eu-west")
                .expect("eu")
                .owner_id,
            "node-1"
        );
        let stale = TopologyDeltaEvent {
            is_full_snapshot: false,
            catalog_version: 1,
            ..Default::default()
        };
        assert_eq!(router.apply_topology_delta(&stale), Ok(false));

        let delta_v2 = TopologyDeltaEvent {
            catalog_version: 2,
            cluster_id: "delta-cluster".into(),
            inventory_id: String::new(),
            supervisor_term: 2,
            supervisor_leader_id: "node-2".into(),
            is_full_snapshot: false,
            upserted_peers: vec![delta_peer("node-3", "http://127.0.0.1:59103", "ap")],
            removed_peer_ids: vec!["node-1".into()],
            upserted_ranges: vec![delta_list_range(
                "geo_users",
                1,
                "eu",
                "node-2",
                "http://127.0.0.1:59102",
                2,
            )],
            removed_ranges: vec![TopologyRangeKey {
                collection: "temp_table".into(),
                range_id: 99,
            }],
            list_partitions: vec![geo_list_partition_map("geo_users", "eu")],
        };
        assert_eq!(router.apply_topology_delta(&delta_v2), Ok(true));
        assert_eq!(
            router
                .route_range_for_key("geo_users", b"eu-west")
                .expect("eu")
                .owner_id,
            "node-2"
        );
        assert_eq!(
            router
                .route_range_for_key("geo_users", b"ap-south")
                .expect("def")
                .owner_id,
            "node-2"
        );
        assert!(router.cached_ranges_for_collection("temp_table").is_empty());
        let snap = router.topology_snapshot().expect("snapshot present");
        assert!(!snap.peers.iter().any(|p| p.node_id == "node-1"));
        assert!(snap.peers.iter().any(|p| p.node_id == "node-3"));
        assert!(router
            .render_prometheus_metrics()
            .contains("reddb_router_topology_watch_deltas_total 2\n"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watch_topology_streams_live_deltas_and_falls_back_on_unimplemented() {
        use crate::cluster::topology_stream::{TopologyBroadcaster, TopologySnapshotState};
        use crate::grpc::GrpcTopologyService;

        let secret = "watch-delta-secret";
        let broadcaster = Arc::new(TopologyBroadcaster::new());
        let mut live_v1 = TopologySnapshotState {
            catalog_version: 1,
            cluster_id: "watch-live".into(),
            supervisor_term: 1,
            supervisor_leader_id: "node-1".into(),
            ..Default::default()
        };
        live_v1.peers.insert(
            "node-1".into(),
            delta_peer("node-1", "http://127.0.0.1:59101", "eu"),
        );
        live_v1.peers.insert(
            "node-2".into(),
            delta_peer("node-2", "http://127.0.0.1:59102", "eu"),
        );
        live_v1.ranges.insert(
            ("geo_users".into(), 1),
            delta_list_range("geo_users", 1, "eu", "node-1", "http://127.0.0.1:59101", 1),
        );
        live_v1
            .list_partitions
            .insert("geo_users".into(), geo_list_partition_map("geo_users", ""));
        broadcaster.publish_snapshot(live_v1.clone());

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind watch server");
        let topo_addr = format!("http://{}", listener.local_addr().expect("topo addr"));
        let svc = GrpcTopologyService::with_shared_secret(Arc::clone(&broadcaster), secret, None);
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc.into_server())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });

        let live_router = build_test_router("router-live-watch", "node-1", &topo_addr, secret);
        let watch_router = Arc::clone(&live_router);
        let watch_addr = topo_addr.clone();
        let watch_task = tokio::spawn(async move {
            let _ = watch_router.run_watch_topology_once(&watch_addr).await;
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while live_router
                .route_range_for_key("geo_users", b"eu-west")
                .map(|r| r.owner_id)
                .as_deref()
                != Some("node-1")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("live watch router must receive initial snapshot");

        let mut live_v2 = live_v1;
        live_v2.catalog_version = 2;
        live_v2.ranges.insert(
            ("geo_users".into(), 1),
            delta_list_range("geo_users", 1, "eu", "node-2", "http://127.0.0.1:59102", 2),
        );
        broadcaster.publish_snapshot(live_v2);
        tokio::time::timeout(Duration::from_secs(3), async {
            while live_router
                .route_range_for_key("geo_users", b"eu-west")
                .map(|r| r.owner_id)
                .as_deref()
                != Some("node-2")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("live watch router must apply streamed delta");
        assert!(live_router
            .render_prometheus_metrics()
            .contains("reddb_router_topology_watch_deltas_total 2\n"));
        watch_task.abort();
        server_task.abort();

        let legacy_topo = Arc::new(RwLock::new(ClusterTopologyReply {
            cluster_id: "legacy-poll-cluster".into(),
            supervisor_term: 1,
            catalog_version: 5,
            supervisor_leader_id: "node-legacy".into(),
            peers: vec![peer_endpoint("node-legacy", "", "")],
            ranges: Vec::new(),
            ..Default::default()
        }));
        let (legacy_addr, _) =
            spawn_mock_data_node("node-legacy", secret, Arc::clone(&legacy_topo), None).await;
        legacy_topo.write().peers[0].grpc_addr = legacy_addr.clone();
        legacy_topo.write().supervisor_leader_addr = legacy_addr.clone();

        let fallback_router =
            build_test_router("router-fallback", "node-legacy", &legacy_addr, secret);
        let outcome = fallback_router
            .run_watch_topology_once(&legacy_addr)
            .await
            .expect("Unimplemented WatchTopology must fall back to GetClusterTopology");
        assert_eq!(outcome, WatchTopologyOutcome::FallbackPolled);
        assert!(fallback_router.is_ready());
        assert_eq!(
            fallback_router
                .topology_snapshot()
                .expect("snap")
                .cluster_id,
            "legacy-poll-cluster"
        );
    }

    #[test]
    fn routing_key_for_cached_prefers_list_partition_column_over_shard_column() {
        let reply = ClusterTopologyReply {
            cluster_id: "list-col-precedence".into(),
            supervisor_term: 1,
            catalog_version: 2,
            supervisor_leader_id: "node-1".into(),
            supervisor_leader_addr: "http://127.0.0.1:59201".into(),
            peers: vec![
                peer_endpoint("node-1", "http://127.0.0.1:59201", "us-east"),
                peer_endpoint("node-2", "http://127.0.0.1:59202", "eu-west"),
            ],
            ranges: vec![
                ClusterTopologyRange {
                    collection: "geo_orders".into(),
                    range_id: 1,
                    shard_key_mode: "ordered".into(),
                    shard_column: "id".into(),
                    logical_partition_id: "us".into(),
                    owner_id: "node-1".into(),
                    owner_grpc_addr: "http://127.0.0.1:59201".into(),
                    ownership_epoch: 1,
                    catalog_version: 2,
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "geo_orders".into(),
                    range_id: 2,
                    shard_key_mode: "ordered".into(),
                    shard_column: "id".into(),
                    logical_partition_id: "eu".into(),
                    owner_id: "node-2".into(),
                    owner_grpc_addr: "http://127.0.0.1:59202".into(),
                    ownership_epoch: 1,
                    catalog_version: 2,
                    ..Default::default()
                },
            ],
        };
        let mut cached = CachedTopology::from_reply(reply, None);
        cached
            .list_partitions
            .upsert_from_proto(&geo_list_partition_map("geo_orders", ""))
            .expect("install geo_orders list map");

        let insert_expr = parse_routing_statement(
            "INSERT INTO geo_orders (id, region, amount) VALUES (42, 'eu-west', 777)",
            b"",
        )
        .expect("parse LIST insert");
        assert_eq!(
            routing_key_for_cached(&insert_expr, &cached),
            Some(("geo_orders".into(), b"eu-west".to_vec()))
        );
        let eu_range = cached
            .find_range_for_key("geo_orders", b"eu-west")
            .expect("resolve eu-west range");
        assert_eq!(
            (eu_range.range_id, eu_range.owner_id.as_str()),
            (2, "node-2")
        );

        let select_expr =
            parse_routing_statement("SELECT * FROM geo_orders WHERE region = 'eu-west'", b"")
                .expect("parse LIST select");
        assert_eq!(
            routing_key_for_cached(&select_expr, &cached),
            Some(("geo_orders".into(), b"eu-west".to_vec()))
        );

        let compound_select = parse_routing_statement(
            "SELECT * FROM geo_orders WHERE id = 42 AND region = 'us-east'",
            b"",
        )
        .expect("parse compound LIST select");
        assert_eq!(
            routing_key_for_cached(&compound_select, &cached),
            Some(("geo_orders".into(), b"us-east".to_vec()))
        );
        let us_range = cached
            .find_range_for_key("geo_orders", b"us-east")
            .expect("resolve us-east range");
        assert_eq!(
            (us_range.range_id, us_range.owner_id.as_str()),
            (1, "node-1")
        );
    }

    #[test]
    fn store_topology_reply_monotonic_guard_merges_mirror_states_without_regressing() {
        let router = build_test_router("router-mono", "node-1", "http://127.0.0.1:59301", "sec");
        let mut geo_entry =
            delta_list_range("geo_users", 1, "eu", "node-2", "http://127.0.0.1:59302", 3);
        geo_entry.hot_mirror_replicas = vec!["node-3".into()];
        geo_entry.catalog_version = 5;

        let orders_entry = TopologyRangeEntry {
            collection: "orders".into(),
            range_id: 2,
            shard_key_mode: "hash".into(),
            shard_column: "id".into(),
            slot_start: 0,
            slot_end: u32::from(HASH_SLOT_COUNT),
            has_lower_bound: false,
            lower_bound: Vec::new(),
            has_upper_bound: false,
            upper_bound: Vec::new(),
            logical_partition_id: String::new(),
            owner_id: "node-2".into(),
            owner_grpc_addr: "http://127.0.0.1:59302".into(),
            hot_mirror_replicas: vec!["node-3".into()],
            ownership_epoch: 4,
            catalog_version: 5,
        };
        let snap_v5 = TopologyDeltaEvent {
            catalog_version: 5,
            cluster_id: "mono-cluster".into(),
            inventory_id: String::new(),
            supervisor_term: 2,
            supervisor_leader_id: "node-2".into(),
            is_full_snapshot: true,
            upserted_peers: vec![
                delta_peer("node-1", "http://127.0.0.1:59301", "us"),
                delta_peer("node-2", "http://127.0.0.1:59302", "eu"),
                delta_peer("node-3", "http://127.0.0.1:59303", "eu"),
            ],
            removed_peer_ids: Vec::new(),
            upserted_ranges: vec![geo_entry, orders_entry],
            removed_ranges: Vec::new(),
            list_partitions: vec![geo_list_partition_map("geo_users", "")],
        };
        assert_eq!(router.apply_topology_delta(&snap_v5), Ok(true));

        let older_reply = ClusterTopologyReply {
            cluster_id: "mono-cluster".into(),
            supervisor_term: 1,
            catalog_version: 3,
            supervisor_leader_id: "node-1".into(),
            supervisor_leader_addr: "http://127.0.0.1:59301".into(),
            peers: vec![peer_endpoint("node-1", "http://127.0.0.1:59301", "us")],
            ranges: vec![
                ClusterTopologyRange {
                    collection: "geo_users".into(),
                    range_id: 1,
                    shard_key_mode: "list".into(),
                    shard_column: "region".into(),
                    logical_partition_id: "eu".into(),
                    owner_id: "node-2".into(),
                    owner_grpc_addr: "http://127.0.0.1:59302".into(),
                    hot_mirror_replicas: vec!["node-3".into()],
                    ownership_epoch: 3,
                    catalog_version: 3,
                    owner_applied_lsn: 777,
                    hot_mirror_states: vec![ClusterTopologyMirror {
                        node_id: "node-3".into(),
                        grpc_addr: "http://127.0.0.1:59303".into(),
                        applied_lsn: 775,
                        lag_ms: 4,
                        healthy: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                ClusterTopologyRange {
                    collection: "orders".into(),
                    range_id: 2,
                    shard_key_mode: "hash".into(),
                    shard_column: "id".into(),
                    owner_id: "node-1".into(),
                    owner_grpc_addr: "http://127.0.0.1:59301".into(),
                    ownership_epoch: 2,
                    catalog_version: 3,
                    owner_applied_lsn: 99,
                    hot_mirror_states: vec![ClusterTopologyMirror {
                        node_id: "node-3".into(),
                        grpc_addr: "http://127.0.0.1:59303".into(),
                        applied_lsn: 95,
                        lag_ms: 1,
                        healthy: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            ],
        };
        let kept = router.store_topology_reply(older_reply);
        assert_eq!(kept.catalog_version, 5);
        assert_eq!(kept.peers.len(), 3);
        assert_eq!(
            router.resolve_list_partition("geo_users", "eu-west"),
            Some("eu".into())
        );

        let geo_routes = router.cached_ranges_for_collection("geo_users");
        assert_eq!(geo_routes.len(), 1);
        assert_eq!(geo_routes[0].owner_id, "node-2");
        assert_eq!(geo_routes[0].owner_applied_lsn, 777);
        assert_eq!(geo_routes[0].hot_mirror_states.len(), 1);
        assert_eq!(geo_routes[0].hot_mirror_states[0].node_id, "node-3");
        assert_eq!(geo_routes[0].hot_mirror_states[0].applied_lsn, 775);
        assert_eq!(geo_routes[0].hot_mirror_states[0].lag_ms, 4);
        assert!(geo_routes[0].hot_mirror_states[0].healthy);

        let orders_routes = router.cached_ranges_for_collection("orders");
        assert_eq!(orders_routes.len(), 1);
        assert_eq!(orders_routes[0].owner_id, "node-2");
        assert_eq!(orders_routes[0].ownership_epoch, 4);
        assert_eq!(orders_routes[0].owner_applied_lsn, 0);
        assert!(orders_routes[0].hot_mirror_states.is_empty());

        let snap_after = router.topology_snapshot().expect("snapshot present");
        let proto_geo = snap_after
            .ranges
            .iter()
            .find(|r| r.collection == "geo_users" && r.range_id == 1)
            .expect("geo_users proto range");
        assert_eq!(proto_geo.owner_applied_lsn, 777);
        assert_eq!(proto_geo.hot_mirror_states.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_watch_topology_streams_list_routing_and_handles_seed_kill() {
        use crate::cluster::failure_domain::FailureDomainMap;
        use crate::cluster::ownership::CollectionId;
        use crate::cluster::{ClusterConfig, LiveClusterCoordinator};
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::{CommitPolicy, FailoverProfile};
        use crate::runtime::RedDBRuntime;

        let secret = "live-watch-e2e-secret";
        // Keep `node_a` lexically lower than `node_b` so `node_a` boots as initial seed leader.
        let node_a = "watch-e2e-a-us".to_string();
        let node_b = "watch-e2e-b-eu".to_string();
        let node_ids = [node_a.clone(), node_b.clone()];
        let listeners: Vec<std::net::TcpListener> = (0..2)
            .map(|_| {
                std::net::TcpListener::bind("127.0.0.1:0")
                    .expect("invariant: bind ephemeral loopback port")
            })
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().expect("invariant: local addr").to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let domain_spec =
            format!("{node_a}=region=us-east:host=h1;{node_b}=region=eu-west:host=h2");

        let mut runtimes = Vec::with_capacity(2);
        let mut sups = Vec::with_capacity(2);
        let mut coords = Vec::with_capacity(2);
        let mut servers = Vec::with_capacity(2);

        for (idx, listener) in listeners.into_iter().enumerate() {
            let rt = RedDBRuntime::in_memory().expect("invariant: in-memory runtime");
            let mut sup_cfg = SupervisorConfig::from_failover_profile(
                &node_ids[idx],
                &urls[idx],
                vec![
                    SupervisorPeer::data(&node_a, &urls[0]),
                    SupervisorPeer::data(&node_b, &urls[1]),
                ],
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_shared_secret(secret);
            sup_cfg.lease_window_ms = 30_000;
            sup_cfg.lease_safety_margin_ms = 30_000;
            sup_cfg.heartbeat_interval_ms = 3_600_000;
            sup_cfg.election_timeout_base_ms = 3_600_000;
            let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
            let domains = FailureDomainMap::parse_cluster_env(&domain_spec)
                .expect("invariant: parse test failure domains");
            let peers = vec![
                ClusterPeerInfo::data(&node_a, &urls[0], "", ""),
                ClusterPeerInfo::data(&node_b, &urls[1], "", ""),
            ];
            let coord = LiveClusterCoordinator::new(
                ClusterConfig::new(
                    "watch-e2e-cluster",
                    &node_ids[idx],
                    &urls[idx],
                    "",
                    "",
                    peers,
                )
                .with_failure_domains(domains)
                .with_replication_factor(1)
                .with_default_commit_policy(CommitPolicy::Local)
                .with_failover_unreachable_ms(30_000),
                Arc::clone(&sup),
            );
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("invariant: attach test runtime");
            // Intentionally do NOT call `.with_topology_broadcaster(...)` so `RedDBGrpcServer`
            // derives `TopologyBroadcaster` automatically from `supervisor.cluster_coordinator()`.
            let server = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[idx].clone(),
                    tls: None,
                },
                Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
                    require_auth: false,
                    ..crate::auth::AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            servers.push(tokio::spawn(async move {
                let _ = server.serve_on(listener).await;
            }));
            runtimes.push(rt);
            sups.push(sup);
            coords.push(coord);
        }

        tokio::task::yield_now().await;
        let _ = sups[0].run_election_round().await;
        assert!(sups[0].is_control_leader());
        for _ in 0..3 {
            sups[0].broadcast_heartbeat_once().await;
        }
        assert!(sups[0].has_valid_cluster_lease());
        assert!(sups[1].has_valid_cluster_lease());

        let router = StatelessRouterNode::new(StatelessRouterConfig {
            node_id: "router-watch-e2e".into(),
            seed_peers: vec![
                ClusterPeerInfo::data(&node_a, &urls[0], "", ""),
                ClusterPeerInfo::data(&node_b, &urls[1], "", ""),
            ],
            shared_secret: Some(secret.to_string()),
            inventory_id: None,
            region: None,
            http_bind_addr: "127.0.0.1:0".into(),
            wire_bind_addr: "127.0.0.1:0".into(),
            pg_bind_addr: None,
            topology_poll_interval: Duration::from_millis(250),
            rpc_timeout: Duration::from_secs(3),
        })
        .expect("construct live watch router");
        let watcher = router.spawn_topology_watcher();

        tokio::time::timeout(Duration::from_secs(5), async {
            while !router.is_ready()
                || router
                    .metrics
                    .topology_watch_deltas_total
                    .load(Ordering::Acquire)
                    == 0
            {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("router must receive initial WatchTopology snapshot automatically");

        let leader_rt = runtimes[0].clone();
        tokio::task::spawn_blocking(move || {
            leader_rt.execute_client_query(
                "CREATE TABLE geo_orders (id INT PRIMARY KEY, region TEXT, amount INT) \
                 PARTITION BY LIST (region) ( \
                   PARTITION us VALUES ('us-east') WITH (PRIMARY_REGION = 'us-east'), \
                   PARTITION eu VALUES ('eu-west') WITH (PRIMARY_REGION = 'eu-west') \
                 )",
            )
        })
        .await
        .expect("join create table task")
        .expect("CREATE TABLE geo_orders must succeed");
        sups[0].broadcast_heartbeat_once().await;

        let coll_id = CollectionId::new("geo_orders").expect("valid collection id");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                coords[1].sync_from_supervisor_log();
                let b_synced = coords[1].catalog_snapshot().ranges_for(&coll_id).count() == 2;
                let eu_owner = router
                    .route_range_for_key("geo_orders", b"eu-west")
                    .map(|r| r.owner_id);
                let us_owner = router
                    .route_range_for_key("geo_orders", b"us-east")
                    .map(|r| r.owner_id);
                if b_synced
                    && router.resolve_list_partition("geo_orders", "eu-west")
                        == Some("eu".to_string())
                    && eu_owner.as_deref() == Some(node_b.as_str())
                    && us_owner.as_deref() == Some(node_a.as_str())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("router must receive streamed LIST partition delta and route to exact owners");

        let watch_deltas = router
            .metrics
            .topology_watch_deltas_total
            .load(Ordering::Acquire);
        assert!(
            watch_deltas >= 2,
            "expected initial snapshot + LIST table delta, got {watch_deltas}"
        );
        assert!(router.render_prometheus_metrics().contains(&format!(
            "reddb_router_topology_watch_deltas_total {watch_deltas}\n"
        )));

        let a_fwd_before = coords[0].forwarded_requests_total();
        let b_fwd_before = coords[1].forwarded_requests_total();

        let insert_reply = router
            .forward_sql(
                &Caller::default(),
                "INSERT INTO geo_orders (id, region, amount) VALUES (42, 'eu-west', 777)",
                Vec::new(),
                None,
                None,
                None,
                false,
                None,
                true,
            )
            .await
            .expect("1-hop LIST insert must succeed directly on eu owner");
        assert_eq!(insert_reply["ok"], true);

        let select_reply = router
            .forward_sql(
                &Caller::default(),
                "SELECT id, region, amount FROM geo_orders WHERE region = 'eu-west'",
                Vec::new(),
                None,
                None,
                None,
                false,
                None,
                true,
            )
            .await
            .expect("1-hop LIST select must succeed directly on eu owner");
        assert_eq!(select_reply["ok"], true);
        assert_eq!(select_reply["rows"][0]["id"], 42);
        assert_eq!(select_reply["rows"][0]["region"], "eu-west");
        assert_eq!(select_reply["rows"][0]["amount"], 777);
        assert_eq!(
            coords[0].forwarded_requests_total(),
            a_fwd_before,
            "node_a must not forward EU traffic"
        );
        assert_eq!(
            coords[1].forwarded_requests_total(),
            b_fwd_before,
            "node_b must handle EU traffic locally in 1 hop"
        );
        assert_eq!(
            router.metrics.moved_retries_total.load(Ordering::Relaxed),
            0,
            "1-hop LIST routing must hit exact owner with zero MOVED redirects"
        );

        // Kill seed `node_a` and verify router continues serving 1-hop EU reads directly from `node_b`.
        let node_a_server = servers.remove(0);
        node_a_server.abort();
        let _ = node_a_server.await;

        let post_kill_select = router
            .forward_sql(
                &Caller::default(),
                "SELECT id, region, amount FROM geo_orders WHERE region = 'eu-west'",
                Vec::new(),
                None,
                None,
                None,
                false,
                None,
                true,
            )
            .await
            .expect("1-hop LIST select to surviving eu owner must succeed after seed kill");
        assert_eq!(post_kill_select["ok"], true);
        assert_eq!(post_kill_select["rows"][0]["amount"], 777);

        watcher.abort();
        let _ = watcher.await;
        for server in servers {
            server.abort();
            let _ = server.await;
        }
    }

    #[test]
    fn router_follower_read_rewrite_and_validation_handles_all_syntax_forms() {
        let target_ms = 1_700_000_123_456u64;
        assert_eq!(
            rewrite_as_of_system_time_sql(
                "SELECT id, amount FROM orders WHERE region = 'eu-west' AS OF SYSTEM TIME '-2s'",
                target_ms,
            ),
            "SELECT id, amount FROM orders WHERE region = 'eu-west' AS OF SYSTEM TIME 1700000123456"
        );
        assert_eq!(
            rewrite_as_of_system_time_sql(
                "SELECT * FROM orders AS OF SYSTEM TIME follower_read_timestamp() WHERE region = 'eu-west'",
                target_ms,
            ),
            "SELECT * FROM orders AS OF SYSTEM TIME 1700000123456 WHERE region = 'eu-west'"
        );
        // Must ignore quoted literal containing AS OF SYSTEM TIME and rewrite only the real clause.
        assert_eq!(
            rewrite_as_of_system_time_sql(
                "SELECT * FROM orders WHERE note = 'AS OF SYSTEM TIME ''-1s''' AS OF SYSTEM TIME '-5s'",
                target_ms,
            ),
            "SELECT * FROM orders WHERE note = 'AS OF SYSTEM TIME ''-1s''' AS OF SYSTEM TIME 1700000123456"
        );

        let stale_sql = "SELECT * FROM orders AS OF SYSTEM TIME '-120s'";
        let stale_stmt = parse_routing_statement(stale_sql, &[]);
        assert!(matches!(
            resolve_router_follower_read(stale_sql, stale_stmt.as_ref()),
            Err(StatelessRouterError::InvalidRequest(_))
        ));

        let future_sql = "SELECT * FROM orders AS OF SYSTEM TIME 9999999999999";
        let future_stmt = parse_routing_statement(future_sql, &[]);
        assert!(matches!(
            resolve_router_follower_read(future_sql, future_stmt.as_ref()),
            Err(StatelessRouterError::InvalidRequest(_))
        ));

        let valid_sql = "SELECT * FROM orders WHERE region = 'eu-west' AS OF SYSTEM TIME '-2s'";
        let valid_stmt = parse_routing_statement(valid_sql, &[]);
        let rewritten = resolve_router_follower_read(valid_sql, valid_stmt.as_ref())
            .expect("valid -2s follower read must resolve")
            .expect("must return rewritten SQL");
        assert!(
            rewritten.contains("AS OF SYSTEM TIME ") && !rewritten.contains("'-2s'"),
            "expected resolved epoch ms rewrite, got: {rewritten}"
        );
    }

    #[test]
    fn topology_candidate_addrs_prefers_local_region_then_supervisor_leader() {
        let build_router = |region: Option<&str>| {
            StatelessRouterNode::new(StatelessRouterConfig {
                node_id: "router-locality".into(),
                seed_peers: vec![
                    ClusterPeerInfo::data("node-ap", "http://10.0.0.1:5000", "", ""),
                    ClusterPeerInfo::data("node-eu", "http://10.0.0.2:5000", "", ""),
                    ClusterPeerInfo::data("node-us", "http://10.0.0.3:5000", "", ""),
                ],
                shared_secret: Some("locality-secret".into()),
                inventory_id: None,
                region: region.map(str::to_string),
                http_bind_addr: "127.0.0.1:0".into(),
                wire_bind_addr: "127.0.0.1:0".into(),
                pg_bind_addr: None,
                topology_poll_interval: Duration::from_secs(2),
                rpc_timeout: Duration::from_secs(5),
            })
            .expect("construct locality router")
        };

        // 1. us-east router with alphabetical peers [node-ap, node-eu, node-us] and remote leader node-eu:
        //    must prefer local-region node-us first, then leader node-eu, then node-ap.
        let us_router = build_router(Some("us-east"));
        us_router.store_topology_reply(ClusterTopologyReply {
            cluster_id: "geo".into(),
            supervisor_term: 1,
            catalog_version: 2,
            supervisor_leader_id: "node-eu".into(),
            supervisor_leader_addr: "http://10.0.0.2:5000".into(),
            peers: vec![
                peer_endpoint("node-ap", "http://10.0.0.1:5000", "ap-south"),
                peer_endpoint("node-eu", "http://10.0.0.2:5000", "eu-west"),
                peer_endpoint("node-us", "http://10.0.0.3:5000", "us-east"),
            ],
            ranges: Vec::new(),
            ..Default::default()
        });
        assert_eq!(
            us_router.topology_candidate_addrs(),
            vec![
                "http://10.0.0.3:5000",
                "http://10.0.0.2:5000",
                "http://10.0.0.1:5000",
            ]
        );

        // 2. Multiple local-region peers: local supervisor leader comes before non-leader local peer.
        us_router.store_topology_reply(ClusterTopologyReply {
            cluster_id: "geo".into(),
            supervisor_term: 2,
            catalog_version: 3,
            supervisor_leader_id: "node-us-b".into(),
            supervisor_leader_addr: "http://10.0.0.4:5000".into(),
            peers: vec![
                peer_endpoint("node-ap", "http://10.0.0.1:5000", "ap-south"),
                peer_endpoint("node-us-a", "http://10.0.0.3:5000", "us-east"),
                peer_endpoint("node-us-b", "http://10.0.0.4:5000", "us-east"),
            ],
            ranges: Vec::new(),
            ..Default::default()
        });
        assert_eq!(
            us_router.topology_candidate_addrs(),
            vec![
                "http://10.0.0.4:5000",
                "http://10.0.0.3:5000",
                "http://10.0.0.1:5000",
                "http://10.0.0.2:5000",
            ]
        );

        // 3. Region-less router prefers non-witness supervisor leader first.
        let global_router = build_router(None);
        global_router.store_topology_reply(ClusterTopologyReply {
            cluster_id: "geo".into(),
            supervisor_term: 1,
            catalog_version: 2,
            supervisor_leader_id: "node-us".into(),
            supervisor_leader_addr: "http://10.0.0.3:5000".into(),
            peers: vec![
                peer_endpoint("node-ap", "http://10.0.0.1:5000", "ap-south"),
                peer_endpoint("node-eu", "http://10.0.0.2:5000", "eu-west"),
                peer_endpoint("node-us", "http://10.0.0.3:5000", "us-east"),
            ],
            ranges: Vec::new(),
            ..Default::default()
        });
        assert_eq!(
            global_router.topology_candidate_addrs(),
            vec![
                "http://10.0.0.3:5000",
                "http://10.0.0.1:5000",
                "http://10.0.0.2:5000",
            ]
        );

        // 4. Witness supervisor leader is never promoted into data-peer topology candidates.
        let mut witness_leader = peer_endpoint("witness-1", "http://10.0.0.9:5000", "us-east");
        witness_leader.is_witness = true;
        global_router.store_topology_reply(ClusterTopologyReply {
            cluster_id: "geo".into(),
            supervisor_term: 3,
            catalog_version: 4,
            supervisor_leader_id: "witness-1".into(),
            supervisor_leader_addr: "http://10.0.0.9:5000".into(),
            peers: vec![
                witness_leader,
                peer_endpoint("node-ap", "http://10.0.0.1:5000", "ap-south"),
                peer_endpoint("node-us", "http://10.0.0.3:5000", "us-east"),
            ],
            ranges: Vec::new(),
            ..Default::default()
        });
        assert!(
            !global_router
                .topology_candidate_addrs()
                .iter()
                .any(|addr| addr == "http://10.0.0.9:5000"),
            "witness supervisor leader must not be included in data topology candidates"
        );
    }
}
