#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Bounded, advisory-only gossip self-healing loop over `RedDbSupervisor::ExchangeSignals`.
//!
//! # Safety Invariant
//!
//! Gossip signals are **100% advisory**. This loop NEVER mutates range ownership, NEVER elects a
//! leader, and NEVER grants write authority. Raft / [`SupervisorNode`] remains the sole
//! control-plane authority; gossip only propagates bounded hints so peers discover fresher catalog
//! versions, changed endpoints/regions, liveness observations, load samples, and health inputs
//! across asymmetric partitions.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use reddb_grpc_proto::supervisor::{
    SupervisorSignalFrame, SupervisorSignalMessage, SupervisorSignalReply,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use crate::replication::request_auth::ReplicaRequestAuth;
use crate::replication::signal_plane::{
    CatalogVersionHint, LivenessObservation, LivenessStatus, LoadBucket, LoadMetricSample,
    MemberHealthInput, ReceivedSignal, SignalPlaneMessage, TopologyHint,
};
use crate::replication::supervisor::{encode_signal_message, supervisor_client, SupervisorNode};
use crate::server::tls_reload::ReloadableGrpcClientTls;

pub const ENV_CLUSTER_GOSSIP_ENABLED: &str = "REDDB_CLUSTER_GOSSIP_ENABLED";
pub const ENV_CLUSTER_GOSSIP_INTERVAL_MS: &str = "REDDB_CLUSTER_GOSSIP_INTERVAL_MS";
pub const ENV_CLUSTER_GOSSIP_FANOUT: &str = "REDDB_CLUSTER_GOSSIP_FANOUT";
pub const ENV_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES: &str =
    "REDDB_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES";
pub const ENV_CLUSTER_GOSSIP_RPC_TIMEOUT_MS: &str = "REDDB_CLUSTER_GOSSIP_RPC_TIMEOUT_MS";
pub const ENV_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS: &str = "REDDB_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS";

pub const DEFAULT_GOSSIP_ENABLED: bool = true;
pub const DEFAULT_GOSSIP_INTERVAL_MS: u64 = 2_000;
pub const MIN_GOSSIP_INTERVAL_MS: u64 = 200;
pub const MAX_GOSSIP_INTERVAL_MS: u64 = 60_000;
pub const DEFAULT_GOSSIP_FANOUT: usize = 2;
pub const MIN_GOSSIP_FANOUT: usize = 1;
pub const MAX_GOSSIP_FANOUT: usize = 8;
pub const DEFAULT_GOSSIP_MAX_PAYLOAD_MESSAGES: usize = 16;
pub const MIN_GOSSIP_MAX_PAYLOAD_MESSAGES: usize = 1;
pub const MAX_GOSSIP_MAX_PAYLOAD_MESSAGES: usize = 64;
pub const DEFAULT_GOSSIP_RPC_TIMEOUT_MS: u64 = 1_000;
pub const MIN_GOSSIP_RPC_TIMEOUT_MS: u64 = 100;
pub const MAX_GOSSIP_RPC_TIMEOUT_MS: u64 = 10_000;
pub const DEFAULT_GOSSIP_MAX_TRACKED_MEMBERS: usize = 256;
pub const MIN_GOSSIP_MAX_TRACKED_MEMBERS: usize = 1;
pub const MAX_GOSSIP_MAX_TRACKED_MEMBERS: usize = 4_096;

const MAX_CACHED_GOSSIP_CHANNELS: usize = 512;
const SHUTDOWN_POLL_SLICE_MS: u64 = 100;

const _: () = assert!(DEFAULT_GOSSIP_ENABLED);
const _: () = assert!(MIN_GOSSIP_INTERVAL_MS == 200);
const _: () = assert!(MAX_GOSSIP_INTERVAL_MS == 60_000);
const _: () = assert!(
    DEFAULT_GOSSIP_INTERVAL_MS >= MIN_GOSSIP_INTERVAL_MS
        && DEFAULT_GOSSIP_INTERVAL_MS <= MAX_GOSSIP_INTERVAL_MS
);
const _: () = assert!(MIN_GOSSIP_FANOUT == 1);
const _: () = assert!(MAX_GOSSIP_FANOUT == 8);
const _: () = assert!(
    DEFAULT_GOSSIP_FANOUT >= MIN_GOSSIP_FANOUT && DEFAULT_GOSSIP_FANOUT <= MAX_GOSSIP_FANOUT
);
const _: () = assert!(MIN_GOSSIP_MAX_PAYLOAD_MESSAGES == 1);
const _: () = assert!(MAX_GOSSIP_MAX_PAYLOAD_MESSAGES == 64);
const _: () = assert!(
    DEFAULT_GOSSIP_MAX_PAYLOAD_MESSAGES >= MIN_GOSSIP_MAX_PAYLOAD_MESSAGES
        && DEFAULT_GOSSIP_MAX_PAYLOAD_MESSAGES <= MAX_GOSSIP_MAX_PAYLOAD_MESSAGES
);
const _: () = assert!(MIN_GOSSIP_RPC_TIMEOUT_MS == 100);
const _: () = assert!(MAX_GOSSIP_RPC_TIMEOUT_MS == 10_000);
const _: () = assert!(
    DEFAULT_GOSSIP_RPC_TIMEOUT_MS >= MIN_GOSSIP_RPC_TIMEOUT_MS
        && DEFAULT_GOSSIP_RPC_TIMEOUT_MS <= MAX_GOSSIP_RPC_TIMEOUT_MS
);
const _: () = assert!(MIN_GOSSIP_MAX_TRACKED_MEMBERS == 1);
const _: () = assert!(MAX_GOSSIP_MAX_TRACKED_MEMBERS == 4_096);
const _: () = assert!(
    DEFAULT_GOSSIP_MAX_TRACKED_MEMBERS >= MIN_GOSSIP_MAX_TRACKED_MEMBERS
        && DEFAULT_GOSSIP_MAX_TRACKED_MEMBERS <= MAX_GOSSIP_MAX_TRACKED_MEMBERS
);

type ChannelCacheKey = (String, u64);
type LivenessKey = (String, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GossipLoopConfig {
    pub enabled: bool,
    pub interval_ms: u64,
    pub fanout: usize,
    pub max_payload_messages: usize,
    pub rpc_timeout_ms: u64,
    pub max_tracked_members: usize,
}

impl Default for GossipLoopConfig {
    fn default() -> Self {
        Self {
            enabled: DEFAULT_GOSSIP_ENABLED,
            interval_ms: DEFAULT_GOSSIP_INTERVAL_MS,
            fanout: DEFAULT_GOSSIP_FANOUT,
            max_payload_messages: DEFAULT_GOSSIP_MAX_PAYLOAD_MESSAGES,
            rpc_timeout_ms: DEFAULT_GOSSIP_RPC_TIMEOUT_MS,
            max_tracked_members: DEFAULT_GOSSIP_MAX_TRACKED_MEMBERS,
        }
    }
}

impl GossipLoopConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut config = Self::default();
        if let Some(raw) = lookup(ENV_CLUSTER_GOSSIP_ENABLED) {
            config.enabled = parse_bool_env(ENV_CLUSTER_GOSSIP_ENABLED, &raw)?;
        }
        if let Some(raw) = lookup(ENV_CLUSTER_GOSSIP_INTERVAL_MS) {
            config.interval_ms = parse_u64_env(ENV_CLUSTER_GOSSIP_INTERVAL_MS, &raw)?;
        }
        if let Some(raw) = lookup(ENV_CLUSTER_GOSSIP_FANOUT) {
            config.fanout = parse_usize_env(ENV_CLUSTER_GOSSIP_FANOUT, &raw)?;
        }
        if let Some(raw) = lookup(ENV_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES) {
            config.max_payload_messages =
                parse_usize_env(ENV_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES, &raw)?;
        }
        if let Some(raw) = lookup(ENV_CLUSTER_GOSSIP_RPC_TIMEOUT_MS) {
            config.rpc_timeout_ms = parse_u64_env(ENV_CLUSTER_GOSSIP_RPC_TIMEOUT_MS, &raw)?;
        }
        if let Some(raw) = lookup(ENV_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS) {
            config.max_tracked_members =
                parse_usize_env(ENV_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS, &raw)?;
        }
        Ok(config.normalized())
    }

    pub fn normalized(self) -> Self {
        let normalized = Self {
            enabled: self.enabled,
            interval_ms: self
                .interval_ms
                .clamp(MIN_GOSSIP_INTERVAL_MS, MAX_GOSSIP_INTERVAL_MS),
            fanout: self.fanout.clamp(MIN_GOSSIP_FANOUT, MAX_GOSSIP_FANOUT),
            max_payload_messages: self.max_payload_messages.clamp(
                MIN_GOSSIP_MAX_PAYLOAD_MESSAGES,
                MAX_GOSSIP_MAX_PAYLOAD_MESSAGES,
            ),
            rpc_timeout_ms: self
                .rpc_timeout_ms
                .clamp(MIN_GOSSIP_RPC_TIMEOUT_MS, MAX_GOSSIP_RPC_TIMEOUT_MS),
            max_tracked_members: self.max_tracked_members.clamp(
                MIN_GOSSIP_MAX_TRACKED_MEMBERS,
                MAX_GOSSIP_MAX_TRACKED_MEMBERS,
            ),
        };
        assert_gossip_config_bounds(&normalized);
        normalized
    }

    pub fn rpc_timeout(self) -> Duration {
        Duration::from_millis(self.rpc_timeout_ms)
    }

    pub fn liveness_window_ms(self) -> u64 {
        self.interval_ms.saturating_mul(3).max(1_000)
    }
}

fn assert_gossip_config_bounds(config: &GossipLoopConfig) {
    assert!(
        (MIN_GOSSIP_INTERVAL_MS..=MAX_GOSSIP_INTERVAL_MS).contains(&config.interval_ms),
        "invariant: gossip interval_ms must remain within bounded range"
    );
    assert!(
        (MIN_GOSSIP_FANOUT..=MAX_GOSSIP_FANOUT).contains(&config.fanout),
        "invariant: gossip fanout must remain within bounded range"
    );
    assert!(
        (MIN_GOSSIP_MAX_PAYLOAD_MESSAGES..=MAX_GOSSIP_MAX_PAYLOAD_MESSAGES)
            .contains(&config.max_payload_messages),
        "invariant: gossip max_payload_messages must remain within bounded range"
    );
    assert!(
        (MIN_GOSSIP_RPC_TIMEOUT_MS..=MAX_GOSSIP_RPC_TIMEOUT_MS).contains(&config.rpc_timeout_ms),
        "invariant: gossip rpc_timeout_ms must remain within bounded range"
    );
    assert!(
        (MIN_GOSSIP_MAX_TRACKED_MEMBERS..=MAX_GOSSIP_MAX_TRACKED_MEMBERS)
            .contains(&config.max_tracked_members),
        "invariant: gossip max_tracked_members must remain within bounded range"
    );
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisoryTopologyEntry {
    pub member: String,
    pub endpoint: String,
    pub region: String,
    pub failure_domain: String,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisoryCatalogEntry {
    pub member: String,
    pub ownership_catalog_version: u64,
    pub topology_generation: u64,
    pub placement_generation: u64,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdvisoryLivenessEntry {
    pub observer: String,
    pub observed: String,
    pub incarnation: u64,
    #[serde(serialize_with = "serialize_liveness_status")]
    pub status: LivenessStatus,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdvisoryLoadEntry {
    pub member: String,
    #[serde(serialize_with = "serialize_load_bucket")]
    pub disk_pressure: LoadBucket,
    #[serde(serialize_with = "serialize_load_bucket")]
    pub cpu_pressure: LoadBucket,
    #[serde(serialize_with = "serialize_load_bucket")]
    pub range_hotness: LoadBucket,
    pub write_throughput_bucket: u16,
    pub read_throughput_bucket: u16,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisoryHealthEntry {
    pub member: String,
    pub error_count: u32,
    pub replication_lag_records: u64,
    pub read_only: bool,
    pub self_fenced: bool,
    pub observed_at_ms: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GossipMetricsSnapshot {
    pub rounds_total: u64,
    pub frames_sent_total: u64,
    pub frames_failed_total: u64,
    pub messages_sent_total: u64,
    pub signals_received_total: u64,
    pub catalog_sync_triggers_total: u64,
    pub topology_hints_applied_total: u64,
}

#[derive(Debug, Default)]
struct GossipAdvisoryMaps {
    topology_hints: BTreeMap<String, AdvisoryTopologyEntry>,
    catalog_hints: BTreeMap<String, AdvisoryCatalogEntry>,
    liveness: BTreeMap<LivenessKey, AdvisoryLivenessEntry>,
    load_samples: BTreeMap<String, AdvisoryLoadEntry>,
    health_inputs: BTreeMap<String, AdvisoryHealthEntry>,
}

#[derive(Debug, Default)]
struct GossipTelemetryCounters {
    rounds_total: AtomicU64,
    frames_sent_total: AtomicU64,
    frames_failed_total: AtomicU64,
    messages_sent_total: AtomicU64,
    signals_received_total: AtomicU64,
    catalog_sync_triggers_total: AtomicU64,
    topology_hints_applied_total: AtomicU64,
}

impl GossipTelemetryCounters {
    fn snapshot(&self) -> GossipMetricsSnapshot {
        GossipMetricsSnapshot {
            rounds_total: self.rounds_total.load(Ordering::Relaxed),
            frames_sent_total: self.frames_sent_total.load(Ordering::Relaxed),
            frames_failed_total: self.frames_failed_total.load(Ordering::Relaxed),
            messages_sent_total: self.messages_sent_total.load(Ordering::Relaxed),
            signals_received_total: self.signals_received_total.load(Ordering::Relaxed),
            catalog_sync_triggers_total: self.catalog_sync_triggers_total.load(Ordering::Relaxed),
            topology_hints_applied_total: self.topology_hints_applied_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Default)]
struct SignalIngestOutcome {
    catalog_version_observed: Option<u64>,
    changed_topology_hint: Option<TopologyHint>,
}

#[derive(Debug)]
pub struct GossipAdvisoryState {
    config: GossipLoopConfig,
    maps: Mutex<GossipAdvisoryMaps>,
    telemetry: GossipTelemetryCounters,
}

impl Default for GossipAdvisoryState {
    fn default() -> Self {
        Self::new(GossipLoopConfig::default())
    }
}

impl GossipAdvisoryState {
    pub fn new(config: GossipLoopConfig) -> Self {
        let normalized = config.normalized();
        Self {
            config: normalized,
            maps: Mutex::new(GossipAdvisoryMaps::default()),
            telemetry: GossipTelemetryCounters::default(),
        }
    }

    pub fn from_env() -> Result<Self, String> {
        GossipLoopConfig::from_env().map(Self::new)
    }

    pub fn config(&self) -> GossipLoopConfig {
        self.config
    }

    pub fn metrics_snapshot(&self) -> GossipMetricsSnapshot {
        self.telemetry.snapshot()
    }

    pub fn ingest_signal(&self, signal: &ReceivedSignal, now_ms: u64) {
        let _ = self.ingest_signal_for_round(signal, "", &[], now_ms);
    }

    fn ingest_signal_for_round(
        &self,
        signal: &ReceivedSignal,
        local_node_id: &str,
        known_peers: &[GossipPeerTarget],
        now_ms: u64,
    ) -> SignalIngestOutcome {
        self.telemetry
            .signals_received_total
            .fetch_add(1, Ordering::Relaxed);
        let cap = self.config.max_tracked_members;
        let mut maps = self.maps.lock();
        match &signal.message {
            SignalPlaneMessage::TopologyHint(hint) => {
                ingest_topology_hint(&mut maps, hint, local_node_id, known_peers, now_ms, cap)
            }
            SignalPlaneMessage::CatalogVersionHint(hint) => {
                ingest_catalog_hint(&mut maps, hint, local_node_id, now_ms, cap)
            }
            SignalPlaneMessage::LivenessObservation(obs) => {
                ingest_liveness_observation(&mut maps, obs, now_ms, cap);
                SignalIngestOutcome::default()
            }
            SignalPlaneMessage::LoadMetricSample(sample) => {
                ingest_load_sample(&mut maps, sample, now_ms, cap);
                SignalIngestOutcome::default()
            }
            SignalPlaneMessage::MemberHealthInput(health) => {
                ingest_health_input(&mut maps, health, now_ms, cap);
                SignalIngestOutcome::default()
            }
        }
    }

    pub fn record_round_completed(&self) {
        self.telemetry.rounds_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_frame_sent(&self, message_count: u64) {
        self.telemetry
            .frames_sent_total
            .fetch_add(1, Ordering::Relaxed);
        self.telemetry
            .messages_sent_total
            .fetch_add(message_count, Ordering::Relaxed);
    }

    pub fn record_frame_failed(&self) {
        self.telemetry
            .frames_failed_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_catalog_sync_trigger(&self) {
        self.telemetry
            .catalog_sync_triggers_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_topology_hint_applied(&self) {
        self.telemetry
            .topology_hints_applied_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn topology_hints_snapshot(&self) -> BTreeMap<String, AdvisoryTopologyEntry> {
        self.maps.lock().topology_hints.clone()
    }

    pub fn catalog_hints_snapshot(&self) -> BTreeMap<String, AdvisoryCatalogEntry> {
        self.maps.lock().catalog_hints.clone()
    }

    pub fn liveness_snapshot(&self) -> Vec<AdvisoryLivenessEntry> {
        self.maps.lock().liveness.values().cloned().collect()
    }

    pub fn load_samples_snapshot(&self) -> BTreeMap<String, AdvisoryLoadEntry> {
        self.maps.lock().load_samples.clone()
    }

    pub fn health_inputs_snapshot(&self) -> BTreeMap<String, AdvisoryHealthEntry> {
        self.maps.lock().health_inputs.clone()
    }

    pub fn recent_relay_hints(
        &self,
        local_node_id: &str,
        now_ms: u64,
        max_age_ms: u64,
        limit: usize,
    ) -> Vec<SignalPlaneMessage> {
        if limit == 0 {
            return Vec::new();
        }
        let (mut catalog_candidates, mut topology_candidates) = {
            let maps = self.maps.lock();
            let catalog: Vec<AdvisoryCatalogEntry> = maps
                .catalog_hints
                .values()
                .filter(|entry| {
                    entry.member != local_node_id
                        && now_ms.saturating_sub(entry.observed_at_ms) <= max_age_ms
                })
                .cloned()
                .collect();
            let topology: Vec<AdvisoryTopologyEntry> = maps
                .topology_hints
                .values()
                .filter(|entry| {
                    entry.member != local_node_id
                        && now_ms.saturating_sub(entry.observed_at_ms) <= max_age_ms
                })
                .cloned()
                .collect();
            (catalog, topology)
        };
        catalog_candidates.sort_by(|a, b| {
            b.ownership_catalog_version
                .cmp(&a.ownership_catalog_version)
                .then_with(|| b.observed_at_ms.cmp(&a.observed_at_ms))
                .then_with(|| a.member.cmp(&b.member))
        });
        topology_candidates.sort_by(|a, b| {
            b.observed_at_ms
                .cmp(&a.observed_at_ms)
                .then_with(|| a.member.cmp(&b.member))
        });
        interleave_relay_hints(catalog_candidates, topology_candidates, limit)
    }

    pub fn status_json(&self, now_ms: u64) -> serde_json::Value {
        let (topology_hints, catalog_hints, liveness, load_samples, health_inputs) = {
            let maps = self.maps.lock();
            (
                maps.topology_hints.clone(),
                maps.catalog_hints.clone(),
                maps.liveness.values().cloned().collect::<Vec<_>>(),
                maps.load_samples.clone(),
                maps.health_inputs.clone(),
            )
        };
        let snapshot = GossipStatusSnapshot {
            ok: true,
            advisory_only: true,
            observed_at_ms: now_ms,
            config: self.config,
            telemetry: self.metrics_snapshot(),
            topology_hints,
            catalog_hints,
            liveness,
            load_samples,
            health_inputs,
        };
        let payload = serde_json::to_value(&snapshot)
            .expect("invariant: GossipStatusSnapshot always serializes to JSON");
        assert_eq!(
            payload.get("ok").and_then(serde_json::Value::as_bool),
            Some(true),
            "invariant: gossip status JSON must set ok == true"
        );
        assert_eq!(
            payload
                .get("advisory_only")
                .and_then(serde_json::Value::as_bool),
            Some(true),
            "invariant: gossip status JSON must assert advisory_only == true"
        );
        payload
    }
}

#[derive(Debug, Clone, Serialize)]
struct GossipStatusSnapshot {
    ok: bool,
    advisory_only: bool,
    observed_at_ms: u64,
    config: GossipLoopConfig,
    telemetry: GossipMetricsSnapshot,
    topology_hints: BTreeMap<String, AdvisoryTopologyEntry>,
    catalog_hints: BTreeMap<String, AdvisoryCatalogEntry>,
    liveness: Vec<AdvisoryLivenessEntry>,
    load_samples: BTreeMap<String, AdvisoryLoadEntry>,
    health_inputs: BTreeMap<String, AdvisoryHealthEntry>,
}

fn ingest_topology_hint(
    maps: &mut GossipAdvisoryMaps,
    hint: &TopologyHint,
    local_node_id: &str,
    known_peers: &[GossipPeerTarget],
    now_ms: u64,
    cap: usize,
) -> SignalIngestOutcome {
    if hint.member.trim().is_empty() || hint.endpoint.trim().is_empty() {
        return SignalIngestOutcome::default();
    }
    if !local_node_id.is_empty() && hint.member == local_node_id {
        return SignalIngestOutcome::default();
    }
    let changed = if local_node_id.is_empty() {
        false
    } else {
        match maps.topology_hints.get(&hint.member) {
            Some(existing) => {
                existing.endpoint != hint.endpoint
                    || existing.region != hint.region
                    || existing.failure_domain != hint.failure_domain
            }
            None => {
                let matches_known_endpoint = known_peers.iter().any(|peer| {
                    peer.node_id == hint.member
                        && endpoints_equivalent(&peer.grpc_addr, &hint.endpoint)
                });
                !matches_known_endpoint
                    || !hint.region.is_empty()
                    || !hint.failure_domain.is_empty()
            }
        }
    };
    if !maps.topology_hints.contains_key(&hint.member) {
        evict_oldest_if_at_cap(&mut maps.topology_hints, cap, |entry| entry.observed_at_ms);
    }
    maps.topology_hints.insert(
        hint.member.clone(),
        AdvisoryTopologyEntry {
            member: hint.member.clone(),
            endpoint: hint.endpoint.clone(),
            region: hint.region.clone(),
            failure_domain: hint.failure_domain.clone(),
            observed_at_ms: now_ms,
        },
    );
    assert!(
        maps.topology_hints.len() <= cap,
        "invariant: topology_hints map must remain <= max_tracked_members"
    );
    SignalIngestOutcome {
        catalog_version_observed: None,
        changed_topology_hint: changed.then(|| hint.clone()),
    }
}

fn ingest_catalog_hint(
    maps: &mut GossipAdvisoryMaps,
    hint: &CatalogVersionHint,
    local_node_id: &str,
    now_ms: u64,
    cap: usize,
) -> SignalIngestOutcome {
    if hint.member.trim().is_empty() {
        return SignalIngestOutcome::default();
    }
    if !local_node_id.is_empty() && hint.member == local_node_id {
        return SignalIngestOutcome::default();
    }
    let incoming_rank = (
        hint.ownership_catalog_version,
        hint.topology_generation,
        hint.placement_generation,
    );
    if let Some(existing) = maps.catalog_hints.get(&hint.member) {
        let existing_rank = (
            existing.ownership_catalog_version,
            existing.topology_generation,
            existing.placement_generation,
        );
        if incoming_rank < existing_rank {
            return SignalIngestOutcome::default();
        }
    } else {
        evict_oldest_if_at_cap(&mut maps.catalog_hints, cap, |entry| entry.observed_at_ms);
    }
    maps.catalog_hints.insert(
        hint.member.clone(),
        AdvisoryCatalogEntry {
            member: hint.member.clone(),
            ownership_catalog_version: hint.ownership_catalog_version,
            topology_generation: hint.topology_generation,
            placement_generation: hint.placement_generation,
            observed_at_ms: now_ms,
        },
    );
    assert!(
        maps.catalog_hints.len() <= cap,
        "invariant: catalog_hints map must remain <= max_tracked_members"
    );
    SignalIngestOutcome {
        catalog_version_observed: Some(hint.ownership_catalog_version),
        changed_topology_hint: None,
    }
}

fn ingest_liveness_observation(
    maps: &mut GossipAdvisoryMaps,
    obs: &LivenessObservation,
    now_ms: u64,
    cap: usize,
) {
    if obs.observer.trim().is_empty() || obs.observed.trim().is_empty() {
        return;
    }
    let key = (obs.observer.clone(), obs.observed.clone());
    if let Some(existing) = maps.liveness.get(&key) {
        if obs.incarnation < existing.incarnation {
            return;
        }
        if obs.incarnation == existing.incarnation && obs.status < existing.status {
            return;
        }
    } else {
        evict_oldest_if_at_cap(&mut maps.liveness, cap, |entry| entry.observed_at_ms);
    }
    maps.liveness.insert(
        key,
        AdvisoryLivenessEntry {
            observer: obs.observer.clone(),
            observed: obs.observed.clone(),
            incarnation: obs.incarnation,
            status: obs.status,
            observed_at_ms: now_ms,
        },
    );
    assert!(
        maps.liveness.len() <= cap,
        "invariant: liveness map must remain <= max_tracked_members"
    );
}

fn ingest_load_sample(
    maps: &mut GossipAdvisoryMaps,
    sample: &LoadMetricSample,
    now_ms: u64,
    cap: usize,
) {
    if sample.member.trim().is_empty() {
        return;
    }
    if !maps.load_samples.contains_key(&sample.member) {
        evict_oldest_if_at_cap(&mut maps.load_samples, cap, |entry| entry.observed_at_ms);
    }
    maps.load_samples.insert(
        sample.member.clone(),
        AdvisoryLoadEntry {
            member: sample.member.clone(),
            disk_pressure: sample.disk_pressure,
            cpu_pressure: sample.cpu_pressure,
            range_hotness: sample.range_hotness,
            write_throughput_bucket: sample.write_throughput_bucket,
            read_throughput_bucket: sample.read_throughput_bucket,
            observed_at_ms: now_ms,
        },
    );
    assert!(
        maps.load_samples.len() <= cap,
        "invariant: load_samples map must remain <= max_tracked_members"
    );
}

fn ingest_health_input(
    maps: &mut GossipAdvisoryMaps,
    health: &MemberHealthInput,
    now_ms: u64,
    cap: usize,
) {
    if health.member.trim().is_empty() {
        return;
    }
    if !maps.health_inputs.contains_key(&health.member) {
        evict_oldest_if_at_cap(&mut maps.health_inputs, cap, |entry| entry.observed_at_ms);
    }
    maps.health_inputs.insert(
        health.member.clone(),
        AdvisoryHealthEntry {
            member: health.member.clone(),
            error_count: health.error_count,
            replication_lag_records: health.replication_lag_records,
            read_only: health.read_only,
            self_fenced: health.self_fenced,
            observed_at_ms: now_ms,
        },
    );
    assert!(
        maps.health_inputs.len() <= cap,
        "invariant: health_inputs map must remain <= max_tracked_members"
    );
}

fn evict_oldest_if_at_cap<K, V, F>(map: &mut BTreeMap<K, V>, cap: usize, observed_at: F)
where
    K: Ord + Clone,
    F: Fn(&V) -> u64,
{
    assert!(cap >= 1, "invariant: advisory map capacity must be >= 1");
    while map.len() >= cap {
        let oldest_key = map
            .iter()
            .min_by_key(|(_, entry)| observed_at(entry))
            .map(|(key, _)| key.clone());
        let Some(key) = oldest_key else {
            break;
        };
        map.remove(&key);
    }
}

fn interleave_relay_hints(
    catalog_candidates: Vec<AdvisoryCatalogEntry>,
    topology_candidates: Vec<AdvisoryTopologyEntry>,
    limit: usize,
) -> Vec<SignalPlaneMessage> {
    let capacity = limit.min(
        catalog_candidates
            .len()
            .saturating_add(topology_candidates.len()),
    );
    let mut relayed = Vec::with_capacity(capacity);
    let mut catalog_iter = catalog_candidates.into_iter();
    let mut topology_iter = topology_candidates.into_iter();
    while relayed.len() < limit {
        let mut progressed = false;
        if let Some(entry) = catalog_iter.next() {
            relayed.push(SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                member: entry.member,
                ownership_catalog_version: entry.ownership_catalog_version,
                topology_generation: entry.topology_generation,
                placement_generation: entry.placement_generation,
            }));
            progressed = true;
            if relayed.len() >= limit {
                break;
            }
        }
        if let Some(entry) = topology_iter.next() {
            relayed.push(SignalPlaneMessage::TopologyHint(TopologyHint {
                member: entry.member,
                endpoint: entry.endpoint,
                region: entry.region,
                failure_domain: entry.failure_domain,
            }));
            progressed = true;
        }
        if !progressed {
            break;
        }
    }
    assert!(
        relayed.len() <= limit,
        "invariant: relayed gossip hints must not exceed budget"
    );
    relayed
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GossipPeerTarget {
    pub node_id: String,
    pub grpc_addr: String,
    pub is_witness: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalGossipSnapshot {
    pub local_node_id: String,
    pub local_grpc_addr: String,
    pub local_region: String,
    pub local_failure_domain: String,
    pub catalog_version: u64,
    pub topology_generation: u64,
    pub placement_generation: u64,
    pub disk_pressure: LoadBucket,
    pub read_only: bool,
    pub self_fenced: bool,
    pub peers: Vec<GossipPeerTarget>,
}

pub trait GossipHost {
    fn supervisor(&self) -> &Arc<SupervisorNode>;
    fn gossip_state(&self) -> &Arc<GossipAdvisoryState>;
    fn local_gossip_snapshot(&self) -> LocalGossipSnapshot;
    fn on_newer_catalog_hint(&self, hinted_version: u64);
    fn on_topology_hint_change(&self, hint: &TopologyHint);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GossipRpcError {
    InvalidEndpoint(String),
    Tls(String),
    Connect(String),
    Timeout(String),
    Rpc(String),
    Rejected(String),
}

impl fmt::Display for GossipRpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(msg) => write!(f, "invalid gossip peer endpoint: {msg}"),
            Self::Tls(msg) => write!(f, "gossip peer TLS configuration failed: {msg}"),
            Self::Connect(msg) => write!(f, "gossip peer connect failed: {msg}"),
            Self::Timeout(msg) => write!(f, "gossip ExchangeSignals RPC timed out: {msg}"),
            Self::Rpc(msg) => write!(f, "gossip ExchangeSignals RPC error: {msg}"),
            Self::Rejected(msg) => write!(f, "gossip frame rejected by peer: {msg}"),
        }
    }
}

impl std::error::Error for GossipRpcError {}

#[derive(Clone)]
pub struct GossipRpcClient {
    node_id: String,
    shared_secret: Option<String>,
    inventory_id: Option<String>,
    fallback_auth: ReplicaRequestAuth,
    client_tls: Option<Arc<ReloadableGrpcClientTls>>,
    channels: Arc<Mutex<HashMap<ChannelCacheKey, Channel>>>,
}

impl GossipRpcClient {
    pub fn from_supervisor(supervisor: &SupervisorNode) -> Self {
        Self::new(
            supervisor.node_id().to_owned(),
            supervisor.config().shared_secret.clone(),
            supervisor.inventory_id().map(ToOwned::to_owned),
        )
    }

    pub fn new(
        node_id: impl Into<String>,
        shared_secret: Option<String>,
        inventory_id: Option<String>,
    ) -> Self {
        let client_tls = match ReloadableGrpcClientTls::from_env() {
            Ok(tls) => tls.map(Arc::new),
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster::gossip",
                    error = %err,
                    "failed to load outbound gRPC client TLS for gossip; continuing without custom TLS"
                );
                None
            }
        };
        Self {
            node_id: node_id.into(),
            shared_secret,
            inventory_id,
            fallback_auth: ReplicaRequestAuth::from_env().unwrap_or_default(),
            client_tls,
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_client_tls(mut self, client_tls: Option<Arc<ReloadableGrpcClientTls>>) -> Self {
        self.client_tls = client_tls;
        self
    }

    pub fn evict_peer_channel(&self, addr: &str) {
        if let Ok(normalized) = normalize_gossip_endpoint(addr) {
            self.channels
                .lock()
                .retain(|(cached_addr, _), _| cached_addr != &normalized);
        }
    }

    pub fn cached_channel_count(&self) -> usize {
        self.channels.lock().len()
    }

    pub fn decorate_outbound<T>(&self, message: T) -> Request<T> {
        let mut req = self.fallback_auth.request(message);
        if let Some(val) = self
            .inventory_id
            .as_deref()
            .and_then(|id| MetadataValue::try_from(id).ok())
        {
            req.metadata_mut().insert("x-reddb-inventory", val);
        }
        if let Some(mut value) = self
            .shared_secret
            .as_deref()
            .and_then(|secret| MetadataValue::try_from(format!("Bearer {secret}")).ok())
        {
            value.set_sensitive(true);
            req.metadata_mut().insert("authorization", value);
        }
        if let Ok(node_val) = MetadataValue::try_from(self.node_id.as_str()) {
            req.metadata_mut().insert("x-reddb-node-id", node_val);
        }
        req
    }

    pub async fn send_signals(
        &self,
        peer_addr: &str,
        from_member: &str,
        to_member: &str,
        messages: &[SignalPlaneMessage],
        timeout: Duration,
    ) -> Result<SupervisorSignalReply, GossipRpcError> {
        let encoded: Vec<SupervisorSignalMessage> =
            messages.iter().map(encode_signal_message).collect();
        let frame = SupervisorSignalFrame {
            from_member: from_member.to_owned(),
            to_member: to_member.to_owned(),
            messages: encoded,
        };
        self.send_frame(peer_addr, frame, timeout).await
    }

    pub async fn send_frame(
        &self,
        peer_addr: &str,
        frame: SupervisorSignalFrame,
        timeout: Duration,
    ) -> Result<SupervisorSignalReply, GossipRpcError> {
        let channel = self.peer_channel(peer_addr, timeout).await?;
        let mut client = supervisor_client(channel);
        let req = self.decorate_outbound(frame);
        match tokio::time::timeout(timeout, client.exchange_signals(req)).await {
            Ok(Ok(response)) => {
                let reply = response.into_inner();
                if !reply.accepted {
                    return Err(GossipRpcError::Rejected(reply.reject_reason));
                }
                Ok(reply)
            }
            Ok(Err(status)) => {
                self.evict_peer_channel(peer_addr);
                Err(GossipRpcError::Rpc(status.to_string()))
            }
            Err(_) => {
                self.evict_peer_channel(peer_addr);
                Err(GossipRpcError::Timeout(format!(
                    "exchange_signals timeout to {peer_addr}"
                )))
            }
        }
    }

    async fn peer_channel(&self, addr: &str, timeout: Duration) -> Result<Channel, GossipRpcError> {
        let normalized = normalize_gossip_endpoint(addr)?;
        let tls_gen = self
            .client_tls
            .as_deref()
            .map_or(0, ReloadableGrpcClientTls::generation);
        let cached = {
            let cache = self.channels.lock();
            cache.get(&(normalized.clone(), tls_gen)).cloned()
        };
        if let Some(existing) = cached {
            return Ok(existing);
        }
        let mut endpoint = Endpoint::from_shared(normalized.clone())
            .map_err(|err| GossipRpcError::InvalidEndpoint(err.to_string()))?
            .connect_timeout(timeout)
            .timeout(timeout)
            .tcp_nodelay(true);
        if let Some(tls) = self
            .client_tls
            .as_ref()
            .filter(|_| normalized.starts_with("https://"))
        {
            endpoint = endpoint
                .tls_config(tls.current_config())
                .map_err(|err| GossipRpcError::Tls(err.to_string()))?;
        }
        let channel = tokio::time::timeout(timeout, endpoint.connect())
            .await
            .map_err(|_| GossipRpcError::Timeout(format!("connect timeout to {normalized}")))?
            .map_err(|err| GossipRpcError::Connect(err.to_string()))?;
        let current_tls_gen = self
            .client_tls
            .as_deref()
            .map_or(0, ReloadableGrpcClientTls::generation);
        if current_tls_gen == tls_gen {
            let mut cache = self.channels.lock();
            cache.retain(|(cached_addr, cached_gen), _| {
                cached_addr != &normalized || *cached_gen == tls_gen
            });
            if cache.len() >= MAX_CACHED_GOSSIP_CHANNELS {
                cache.clear();
            }
            cache.insert((normalized, tls_gen), channel.clone());
        }
        Ok(channel)
    }
}

pub fn normalize_gossip_endpoint(raw: &str) -> Result<String, GossipRpcError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(GossipRpcError::InvalidEndpoint(
            "peer gRPC endpoint must not be empty".to_owned(),
        ));
    }
    if trimmed
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(GossipRpcError::InvalidEndpoint(format!(
            "peer gRPC endpoint '{trimmed}' contains invalid characters"
        )));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("http://{trimmed}"))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GossipRoundOutcome {
    pub round: u64,
    pub signals_received: usize,
    pub catalog_sync_triggered: bool,
    pub hinted_catalog_version: Option<u64>,
    pub topology_hints_applied: usize,
    pub targets_attempted: usize,
    pub frames_sent: usize,
    pub frames_failed: usize,
    pub messages_sent: usize,
}

pub async fn run_gossip_round<H: GossipHost>(
    host: &H,
    client: &GossipRpcClient,
    round: u64,
    now_ms: u64,
) -> GossipRoundOutcome {
    let state = host.gossip_state();
    let config = state.config();
    let snap = host.local_gossip_snapshot();
    let drained = host.supervisor().drain_received_signals();
    let signals_received = drained.len();

    let (max_newer_catalog_version, changed_topology_hints) =
        ingest_drained_signals(state, &snap, &drained, now_ms);

    let mut catalog_sync_triggered = false;
    if let Some(hinted_version) = max_newer_catalog_version {
        host.on_newer_catalog_hint(hinted_version);
        state.record_catalog_sync_trigger();
        catalog_sync_triggered = true;
    }
    for hint in &changed_topology_hints {
        host.on_topology_hint_change(hint);
        state.record_topology_hint_applied();
    }

    let remote_peers = sorted_remote_peers(&snap.local_node_id, &snap.peers);
    let messages = build_outbound_messages(host, &snap, &remote_peers, config, round, now_ms);
    let targets = select_gossip_targets(&snap.local_node_id, &remote_peers, config.fanout, round);

    let (frames_sent, frames_failed, messages_sent) = if targets.is_empty() || messages.is_empty() {
        (0, 0, 0)
    } else {
        dispatch_gossip_frames(
            client,
            state,
            &snap.local_node_id,
            &targets,
            &messages,
            config.rpc_timeout(),
        )
        .await
    };

    state.record_round_completed();
    GossipRoundOutcome {
        round,
        signals_received,
        catalog_sync_triggered,
        hinted_catalog_version: max_newer_catalog_version,
        topology_hints_applied: changed_topology_hints.len(),
        targets_attempted: targets.len(),
        frames_sent,
        frames_failed,
        messages_sent,
    }
}

pub fn spawn_gossip_loop_on<H: GossipHost + Send + Sync + 'static>(
    handle: &tokio::runtime::Handle,
    host: Weak<H>,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(run_gossip_background_loop(host, None))
}

pub fn spawn_gossip_loop_with_client_on<H: GossipHost + Send + Sync + 'static>(
    handle: &tokio::runtime::Handle,
    host: Weak<H>,
    client: Arc<GossipRpcClient>,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(run_gossip_background_loop(host, Some(client)))
}

async fn run_gossip_background_loop<H: GossipHost + Send + Sync + 'static>(
    host: Weak<H>,
    provided_client: Option<Arc<GossipRpcClient>>,
) {
    let client = match provided_client {
        Some(client) => client,
        None => {
            let Some(live) = host.upgrade() else {
                return;
            };
            if live.supervisor().is_stopped() || !live.gossip_state().config().enabled {
                return;
            }
            Arc::new(GossipRpcClient::from_supervisor(live.supervisor()))
        }
    };
    let mut round: u64 = 0;
    loop {
        let interval_ms = {
            let Some(live) = host.upgrade() else {
                break;
            };
            if live.supervisor().is_stopped() {
                break;
            }
            let config = live.gossip_state().config();
            if !config.enabled {
                break;
            }
            config.interval_ms
        };
        if !sleep_until_next_round(&host, interval_ms).await {
            break;
        }
        let Some(live) = host.upgrade() else {
            break;
        };
        if live.supervisor().is_stopped() || !live.gossip_state().config().enabled {
            break;
        }
        let now_ms = current_unix_time_ms();
        let _ = run_gossip_round(live.as_ref(), &client, round, now_ms).await;
        round = round.wrapping_add(1);
    }
}

async fn sleep_until_next_round<H: GossipHost>(host: &Weak<H>, total_ms: u64) -> bool {
    let mut remaining_ms = total_ms;
    while remaining_ms > 0 {
        let slice_ms = remaining_ms.min(SHUTDOWN_POLL_SLICE_MS);
        tokio::time::sleep(Duration::from_millis(slice_ms)).await;
        remaining_ms = remaining_ms.saturating_sub(slice_ms);
        let Some(live) = host.upgrade() else {
            return false;
        };
        if live.supervisor().is_stopped() || !live.gossip_state().config().enabled {
            return false;
        }
    }
    true
}

fn ingest_drained_signals(
    state: &GossipAdvisoryState,
    snap: &LocalGossipSnapshot,
    drained: &[ReceivedSignal],
    now_ms: u64,
) -> (Option<u64>, Vec<TopologyHint>) {
    let mut max_newer_catalog_version: Option<u64> = None;
    let mut changed_by_member: BTreeMap<String, TopologyHint> = BTreeMap::new();
    for signal in drained {
        let outcome =
            state.ingest_signal_for_round(signal, &snap.local_node_id, &snap.peers, now_ms);
        if let Some(version) = outcome
            .catalog_version_observed
            .filter(|&v| v > snap.catalog_version)
        {
            max_newer_catalog_version =
                Some(max_newer_catalog_version.map_or(version, |best| best.max(version)));
        }
        if let Some(hint) = outcome.changed_topology_hint {
            changed_by_member.insert(hint.member.clone(), hint);
        }
    }
    (
        max_newer_catalog_version,
        changed_by_member.into_values().collect(),
    )
}

fn build_outbound_messages<H: GossipHost>(
    host: &H,
    snap: &LocalGossipSnapshot,
    remote_peers: &[GossipPeerTarget],
    config: GossipLoopConfig,
    round: u64,
    now_ms: u64,
) -> Vec<SignalPlaneMessage> {
    let cap = config.max_payload_messages;
    let mut messages = Vec::with_capacity(cap);
    if !snap.local_node_id.trim().is_empty() {
        messages.push(SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
            member: snap.local_node_id.clone(),
            ownership_catalog_version: snap.catalog_version,
            topology_generation: snap.topology_generation,
            placement_generation: snap.placement_generation,
        }));
        if !snap.local_grpc_addr.trim().is_empty() {
            messages.push(SignalPlaneMessage::TopologyHint(TopologyHint {
                member: snap.local_node_id.clone(),
                endpoint: snap.local_grpc_addr.clone(),
                region: snap.local_region.clone(),
                failure_domain: snap.local_failure_domain.clone(),
            }));
        }
        messages.push(SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
            member: snap.local_node_id.clone(),
            disk_pressure: snap.disk_pressure,
            cpu_pressure: LoadBucket::Low,
            range_hotness: LoadBucket::Low,
            write_throughput_bucket: 0,
            read_throughput_bucket: 0,
        }));
        messages.push(SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
            member: snap.local_node_id.clone(),
            error_count: 0,
            replication_lag_records: 0,
            read_only: snap.read_only,
            self_fenced: snap.self_fenced,
        }));
    }
    messages.truncate(cap);

    let remaining_after_self = cap.saturating_sub(messages.len());
    if remaining_after_self > 0 {
        let relay_max_age_ms = config.interval_ms.saturating_mul(6).max(10_000);
        let relay_budget = if remote_peers.is_empty() {
            remaining_after_self
        } else {
            remaining_after_self.div_ceil(2)
        };
        let relayed = host.gossip_state().recent_relay_hints(
            &snap.local_node_id,
            now_ms,
            relay_max_age_ms,
            relay_budget,
        );
        messages.extend(relayed);
    }

    let liveness_budget = cap.saturating_sub(messages.len());
    if liveness_budget > 0 && !remote_peers.is_empty() && !snap.local_node_id.trim().is_empty() {
        let liveness_window = Duration::from_millis(config.liveness_window_ms());
        let recently_seen = host.supervisor().recently_seen_peers(liveness_window);
        let peer_count =
            u64::try_from(remote_peers.len()).expect("invariant: remote peer count fits in u64");
        let start = usize::try_from(round % peer_count)
            .expect("invariant: modulo remote peer count fits in usize");
        let observation_count = liveness_budget.min(remote_peers.len());
        let incarnation = round.saturating_add(1);
        for offset in 0..observation_count {
            let peer = &remote_peers[(start + offset) % remote_peers.len()];
            let status = if recently_seen.contains(&peer.node_id) {
                LivenessStatus::Alive
            } else {
                LivenessStatus::Suspect
            };
            messages.push(SignalPlaneMessage::LivenessObservation(
                LivenessObservation {
                    observer: snap.local_node_id.clone(),
                    observed: peer.node_id.clone(),
                    incarnation,
                    status,
                },
            ));
        }
    }

    assert!(
        messages.len() <= cap,
        "invariant: outbound gossip payload must not exceed max_payload_messages"
    );
    messages
}

async fn dispatch_gossip_frames(
    client: &GossipRpcClient,
    state: &GossipAdvisoryState,
    local_node_id: &str,
    targets: &[GossipPeerTarget],
    messages: &[SignalPlaneMessage],
    rpc_timeout: Duration,
) -> (usize, usize, usize) {
    let encoded = Arc::new(
        messages
            .iter()
            .map(encode_signal_message)
            .collect::<Vec<SupervisorSignalMessage>>(),
    );
    let per_frame_message_count = messages.len();
    let per_frame_message_count_u64 = u64::try_from(per_frame_message_count).unwrap_or(u64::MAX);
    let mut join_set = JoinSet::new();
    for target in targets {
        let rpc_client = client.clone();
        let from_member = local_node_id.to_owned();
        let to_member = target.node_id.clone();
        let peer_addr = target.grpc_addr.clone();
        let payload = Arc::clone(&encoded);
        join_set.spawn(async move {
            let frame = SupervisorSignalFrame {
                from_member,
                to_member: to_member.clone(),
                messages: (*payload).clone(),
            };
            let result = rpc_client.send_frame(&peer_addr, frame, rpc_timeout).await;
            (to_member, result)
        });
    }

    let mut frames_sent = 0usize;
    let mut frames_failed = 0usize;
    let mut messages_sent = 0usize;
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok((_peer_id, Ok(_reply))) => {
                frames_sent = frames_sent.saturating_add(1);
                messages_sent = messages_sent.saturating_add(per_frame_message_count);
                state.record_frame_sent(per_frame_message_count_u64);
            }
            Ok((peer_id, Err(err))) => {
                frames_failed = frames_failed.saturating_add(1);
                state.record_frame_failed();
                tracing::debug!(
                    target: "reddb::cluster::gossip",
                    peer = %peer_id,
                    error = %err,
                    "advisory gossip ExchangeSignals frame failed"
                );
            }
            Err(join_err) => {
                frames_failed = frames_failed.saturating_add(1);
                state.record_frame_failed();
                tracing::warn!(
                    target: "reddb::cluster::gossip",
                    error = %join_err,
                    "advisory gossip send task aborted"
                );
            }
        }
    }
    (frames_sent, frames_failed, messages_sent)
}

fn sorted_remote_peers(local_node_id: &str, peers: &[GossipPeerTarget]) -> Vec<GossipPeerTarget> {
    let mut unique: BTreeMap<&str, GossipPeerTarget> = BTreeMap::new();
    for peer in peers {
        if peer.node_id == local_node_id
            || peer.node_id.trim().is_empty()
            || peer.grpc_addr.trim().is_empty()
        {
            continue;
        }
        unique
            .entry(peer.node_id.as_str())
            .or_insert_with(|| peer.clone());
    }
    unique.into_values().collect()
}

pub fn select_gossip_targets(
    local_node_id: &str,
    remote_peers: &[GossipPeerTarget],
    fanout: usize,
    round: u64,
) -> Vec<GossipPeerTarget> {
    if remote_peers.is_empty() || fanout == 0 {
        return Vec::new();
    }
    let count = fanout.min(remote_peers.len());
    let peer_count =
        u64::try_from(remote_peers.len()).expect("invariant: remote peer count fits in u64");
    let start_u64 = round.wrapping_add(stable_hash(local_node_id)) % peer_count;
    let start =
        usize::try_from(start_u64).expect("invariant: modulo remote peer count fits in usize");
    let selected: Vec<GossipPeerTarget> = (0..count)
        .map(|offset| remote_peers[(start + offset) % remote_peers.len()].clone())
        .collect();
    assert!(
        selected.len() <= fanout && selected.len() <= remote_peers.len(),
        "invariant: selected gossip targets must respect fanout and peer count"
    );
    selected
}

fn stable_hash(input: &str) -> u64 {
    input.bytes().fold(0_u64, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(u64::from(byte))
    })
}

fn endpoints_equivalent(a: &str, b: &str) -> bool {
    let norm_a = normalize_gossip_endpoint(a)
        .map(|s| s.trim_end_matches('/').to_owned())
        .unwrap_or_else(|_| a.trim().trim_end_matches('/').to_owned());
    let norm_b = normalize_gossip_endpoint(b)
        .map(|s| s.trim_end_matches('/').to_owned())
        .unwrap_or_else(|_| b.trim().trim_end_matches('/').to_owned());
    norm_a == norm_b
}

fn current_unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
}

fn liveness_status_as_str(status: LivenessStatus) -> &'static str {
    match status {
        LivenessStatus::Alive => "alive",
        LivenessStatus::Suspect => "suspect",
        LivenessStatus::Unreachable => "unreachable",
    }
}

fn load_bucket_as_str(bucket: LoadBucket) -> &'static str {
    match bucket {
        LoadBucket::Low => "low",
        LoadBucket::Medium => "medium",
        LoadBucket::High => "high",
        LoadBucket::Saturated => "saturated",
    }
}

fn serialize_liveness_status<S: serde::Serializer>(
    status: &LivenessStatus,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(liveness_status_as_str(*status))
}

fn serialize_load_bucket<S: serde::Serializer>(
    bucket: &LoadBucket,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(load_bucket_as_str(*bucket))
}

fn parse_bool_env(name: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(format!(
            "invalid boolean value {raw:?} for {name}: expected true/false/1/0/yes/no/on/off"
        )),
    }
}

fn parse_u64_env(name: &str, raw: &str) -> Result<u64, String> {
    raw.trim()
        .parse::<u64>()
        .map_err(|err| format!("invalid u64 value {raw:?} for {name}: {err}"))
}

fn parse_usize_env(name: &str, raw: &str) -> Result<usize, String> {
    raw.trim()
        .parse::<usize>()
        .map_err(|err| format!("invalid usize value {raw:?} for {name}: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::grpc::GrpcSupervisorService;
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode};
    use crate::replication::FailoverProfile;
    use crate::runtime::RedDBRuntime;
    use tokio_stream::wrappers::TcpListenerStream;

    fn signal_from(from: &str, to: &str, message: SignalPlaneMessage) -> ReceivedSignal {
        ReceivedSignal {
            from: from.to_owned(),
            to: to.to_owned(),
            message,
        }
    }

    fn peer_target(node_id: &str, grpc_addr: &str) -> GossipPeerTarget {
        GossipPeerTarget {
            node_id: node_id.to_owned(),
            grpc_addr: grpc_addr.to_owned(),
            is_witness: false,
        }
    }

    fn make_test_snapshot(
        node_id: &str,
        grpc_addr: &str,
        region: &str,
        failure_domain: &str,
        catalog_version: u64,
        peers: Vec<GossipPeerTarget>,
    ) -> LocalGossipSnapshot {
        LocalGossipSnapshot {
            local_node_id: node_id.to_owned(),
            local_grpc_addr: grpc_addr.to_owned(),
            local_region: region.to_owned(),
            local_failure_domain: failure_domain.to_owned(),
            catalog_version,
            topology_generation: 1,
            placement_generation: 1,
            disk_pressure: LoadBucket::Low,
            read_only: false,
            self_fenced: false,
            peers,
        }
    }

    #[test]
    fn gossip_config_defaults_env_parsing_and_bounds_clamping() {
        let default_cfg = GossipLoopConfig::default();
        assert!(default_cfg.enabled);
        assert_eq!(default_cfg.interval_ms, 2_000);
        assert_eq!(default_cfg.fanout, 2);
        assert_eq!(default_cfg.max_payload_messages, 16);
        assert_eq!(default_cfg.rpc_timeout_ms, 1_000);
        assert_eq!(default_cfg.max_tracked_members, 256);

        let parsed = GossipLoopConfig::from_lookup(|key| match key {
            ENV_CLUSTER_GOSSIP_ENABLED => Some("false".to_owned()),
            ENV_CLUSTER_GOSSIP_INTERVAL_MS => Some("5000".to_owned()),
            ENV_CLUSTER_GOSSIP_FANOUT => Some("4".to_owned()),
            ENV_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES => Some("32".to_owned()),
            ENV_CLUSTER_GOSSIP_RPC_TIMEOUT_MS => Some("2500".to_owned()),
            ENV_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS => Some("128".to_owned()),
            _ => None,
        })
        .expect("valid env lookup");
        assert!(!parsed.enabled);
        assert_eq!(parsed.interval_ms, 5_000);
        assert_eq!(parsed.fanout, 4);
        assert_eq!(parsed.max_payload_messages, 32);
        assert_eq!(parsed.rpc_timeout_ms, 2_500);
        assert_eq!(parsed.max_tracked_members, 128);

        let low = GossipLoopConfig::from_lookup(|key| match key {
            ENV_CLUSTER_GOSSIP_INTERVAL_MS => Some("1".to_owned()),
            ENV_CLUSTER_GOSSIP_FANOUT => Some("0".to_owned()),
            ENV_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES => Some("0".to_owned()),
            ENV_CLUSTER_GOSSIP_RPC_TIMEOUT_MS => Some("10".to_owned()),
            ENV_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS => Some("0".to_owned()),
            _ => None,
        })
        .expect("low bounds clamped");
        assert_eq!(low.interval_ms, MIN_GOSSIP_INTERVAL_MS);
        assert_eq!(low.fanout, MIN_GOSSIP_FANOUT);
        assert_eq!(low.max_payload_messages, MIN_GOSSIP_MAX_PAYLOAD_MESSAGES);
        assert_eq!(low.rpc_timeout_ms, MIN_GOSSIP_RPC_TIMEOUT_MS);
        assert_eq!(low.max_tracked_members, MIN_GOSSIP_MAX_TRACKED_MEMBERS);

        let high = GossipLoopConfig::from_lookup(|key| match key {
            ENV_CLUSTER_GOSSIP_INTERVAL_MS => Some("999999".to_owned()),
            ENV_CLUSTER_GOSSIP_FANOUT => Some("99".to_owned()),
            ENV_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES => Some("500".to_owned()),
            ENV_CLUSTER_GOSSIP_RPC_TIMEOUT_MS => Some("999999".to_owned()),
            ENV_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS => Some("99999".to_owned()),
            _ => None,
        })
        .expect("high bounds clamped");
        assert_eq!(high.interval_ms, MAX_GOSSIP_INTERVAL_MS);
        assert_eq!(high.fanout, MAX_GOSSIP_FANOUT);
        assert_eq!(high.max_payload_messages, MAX_GOSSIP_MAX_PAYLOAD_MESSAGES);
        assert_eq!(high.rpc_timeout_ms, MAX_GOSSIP_RPC_TIMEOUT_MS);
        assert_eq!(high.max_tracked_members, MAX_GOSSIP_MAX_TRACKED_MEMBERS);

        assert!(GossipLoopConfig::from_lookup(|key| {
            (key == ENV_CLUSTER_GOSSIP_ENABLED).then(|| "maybe".to_owned())
        })
        .is_err());
        assert!(GossipLoopConfig::from_lookup(|key| {
            (key == ENV_CLUSTER_GOSSIP_INTERVAL_MS).then(|| "not-a-number".to_owned())
        })
        .is_err());
        assert!(GossipLoopConfig::from_lookup(|key| {
            (key == ENV_CLUSTER_GOSSIP_FANOUT).then(|| "-1".to_owned())
        })
        .is_err());
    }

    #[test]
    fn advisory_state_enforces_bounded_eviction_by_oldest_timestamp() {
        let state = GossipAdvisoryState::new(GossipLoopConfig {
            max_tracked_members: 2,
            ..GossipLoopConfig::default()
        });
        for (member, endpoint, ts) in [
            ("node-a", "http://a:5050", 100),
            ("node-b", "http://b:5050", 200),
            // Refresh node-a at t=300 so node-b (t=200) becomes the oldest entry.
            ("node-a", "http://a-v2:5050", 300),
            ("node-c", "http://c:5050", 400),
        ] {
            state.ingest_signal(
                &signal_from(
                    member,
                    "self",
                    SignalPlaneMessage::TopologyHint(TopologyHint {
                        member: member.to_owned(),
                        endpoint: endpoint.to_owned(),
                        region: "us-east".to_owned(),
                        failure_domain: "rack-1".to_owned(),
                    }),
                ),
                ts,
            );
            state.ingest_signal(
                &signal_from(
                    member,
                    "self",
                    SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
                        member: member.to_owned(),
                        disk_pressure: LoadBucket::Low,
                        cpu_pressure: LoadBucket::Low,
                        range_hotness: LoadBucket::Low,
                        write_throughput_bucket: 1,
                        read_throughput_bucket: 2,
                    }),
                ),
                ts,
            );
            state.ingest_signal(
                &signal_from(
                    member,
                    "self",
                    SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
                        member: member.to_owned(),
                        error_count: 0,
                        replication_lag_records: 0,
                        read_only: false,
                        self_fenced: false,
                    }),
                ),
                ts,
            );
        }
        let topo = state.topology_hints_snapshot();
        assert_eq!(topo.len(), 2);
        assert!(topo.contains_key("node-a") && topo.contains_key("node-c"));
        assert!(!topo.contains_key("node-b"));
        assert_eq!(state.load_samples_snapshot().len(), 2);
        assert_eq!(state.health_inputs_snapshot().len(), 2);
    }

    #[test]
    fn advisory_state_enforces_incarnation_and_catalog_monotonicity() {
        let state = GossipAdvisoryState::new(GossipLoopConfig::default());
        let push_liveness = |incarnation, status, ts| {
            state.ingest_signal(
                &signal_from(
                    "node-a",
                    "self",
                    SignalPlaneMessage::LivenessObservation(LivenessObservation {
                        observer: "node-a".to_owned(),
                        observed: "node-b".to_owned(),
                        incarnation,
                        status,
                    }),
                ),
                ts,
            );
        };
        push_liveness(2, LivenessStatus::Alive, 500);
        push_liveness(1, LivenessStatus::Unreachable, 600);
        let live = state.liveness_snapshot();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].incarnation, 2);
        assert_eq!(live[0].status, LivenessStatus::Alive);

        // Same incarnation escalates Alive -> Suspect, ignores Suspect -> Alive downgrade.
        push_liveness(2, LivenessStatus::Suspect, 650);
        push_liveness(2, LivenessStatus::Alive, 660);
        let live = state.liveness_snapshot();
        assert_eq!(live[0].incarnation, 2);
        assert_eq!(live[0].status, LivenessStatus::Suspect);

        // Higher incarnation refutes Suspect back to Alive.
        push_liveness(3, LivenessStatus::Alive, 700);
        let live = state.liveness_snapshot();
        assert_eq!(live[0].incarnation, 3);
        assert_eq!(live[0].status, LivenessStatus::Alive);

        // Stale catalog hint does not regress newer version for the same member.
        state.ingest_signal(
            &signal_from(
                "node-c",
                "self",
                SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                    member: "node-c".to_owned(),
                    ownership_catalog_version: 42,
                    topology_generation: 5,
                    placement_generation: 2,
                }),
            ),
            750,
        );
        state.ingest_signal(
            &signal_from(
                "node-c",
                "self",
                SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                    member: "node-c".to_owned(),
                    ownership_catalog_version: 10,
                    topology_generation: 1,
                    placement_generation: 1,
                }),
            ),
            800,
        );
        assert_eq!(
            state
                .catalog_hints_snapshot()
                .get("node-c")
                .expect("node-c catalog entry")
                .ownership_catalog_version,
            42
        );
    }

    #[test]
    fn status_json_schema_serializes_all_advisory_maps_and_telemetry() {
        let state = GossipAdvisoryState::new(GossipLoopConfig::default());
        let samples = [
            SignalPlaneMessage::TopologyHint(TopologyHint {
                member: "node-b".to_owned(),
                endpoint: "http://127.0.0.1:5052".to_owned(),
                region: "eu-west".to_owned(),
                failure_domain: "rack-2".to_owned(),
            }),
            SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                member: "node-b".to_owned(),
                ownership_catalog_version: 15,
                topology_generation: 4,
                placement_generation: 2,
            }),
            SignalPlaneMessage::LivenessObservation(LivenessObservation {
                observer: "node-b".to_owned(),
                observed: "node-c".to_owned(),
                incarnation: 3,
                status: LivenessStatus::Alive,
            }),
            SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
                member: "node-b".to_owned(),
                disk_pressure: LoadBucket::High,
                cpu_pressure: LoadBucket::Medium,
                range_hotness: LoadBucket::Low,
                write_throughput_bucket: 12,
                read_throughput_bucket: 34,
            }),
            SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
                member: "node-b".to_owned(),
                error_count: 1,
                replication_lag_records: 25,
                read_only: false,
                self_fenced: false,
            }),
        ];
        for msg in samples {
            state.ingest_signal(&signal_from("node-b", "node-a", msg), 1_000);
        }
        state.record_round_completed();
        state.record_frame_sent(5);
        state.record_catalog_sync_trigger();
        state.record_topology_hint_applied();

        let status = state.status_json(2_000);
        assert_eq!(status["ok"], true);
        assert_eq!(status["advisory_only"], true);
        assert_eq!(status["observed_at_ms"], 2_000);
        assert_eq!(status["config"]["fanout"], DEFAULT_GOSSIP_FANOUT);
        assert_eq!(status["telemetry"]["rounds_total"], 1);
        assert_eq!(status["telemetry"]["frames_sent_total"], 1);
        assert_eq!(status["telemetry"]["messages_sent_total"], 5);
        assert_eq!(status["telemetry"]["signals_received_total"], 5);
        assert_eq!(status["telemetry"]["catalog_sync_triggers_total"], 1);
        assert_eq!(status["telemetry"]["topology_hints_applied_total"], 1);
        assert_eq!(
            status["topology_hints"]["node-b"]["endpoint"],
            "http://127.0.0.1:5052"
        );
        assert_eq!(
            status["catalog_hints"]["node-b"]["ownership_catalog_version"],
            15
        );
        assert_eq!(status["liveness"][0]["status"], "alive");
        assert_eq!(status["load_samples"]["node-b"]["disk_pressure"], "high");
        assert_eq!(
            status["health_inputs"]["node-b"]["replication_lag_records"],
            25
        );
    }

    #[test]
    fn decorate_outbound_and_endpoint_normalization_and_target_rotation() {
        let client = GossipRpcClient::new(
            "node-7",
            Some("gossip-secret".to_owned()),
            Some("fedcba9876543210".to_owned()),
        )
        .with_client_tls(None);
        let req = client.decorate_outbound(());
        let md = req.metadata();
        assert_eq!(
            md.get("x-reddb-inventory")
                .expect("inventory header")
                .to_str()
                .expect("ascii"),
            "fedcba9876543210"
        );
        let auth = md.get("authorization").expect("authorization header");
        assert!(auth.is_sensitive());
        assert_eq!(auth.to_str().expect("ascii"), "Bearer gossip-secret");
        assert_eq!(
            md.get("x-reddb-node-id")
                .expect("node id header")
                .to_str()
                .expect("ascii"),
            "node-7"
        );

        let no_inventory = GossipRpcClient::new("node-8", Some("gossip-secret".to_owned()), None);
        assert!(no_inventory
            .decorate_outbound(())
            .metadata()
            .get("x-reddb-inventory")
            .is_none());

        assert_eq!(
            normalize_gossip_endpoint("127.0.0.1:5050").expect("bare host:port"),
            "http://127.0.0.1:5050"
        );
        assert_eq!(
            normalize_gossip_endpoint("https://node-2:5050").expect("https endpoint"),
            "https://node-2:5050"
        );
        assert!(normalize_gossip_endpoint("   ").is_err());
        assert!(normalize_gossip_endpoint("http://bad host:5050").is_err());

        let peers = vec![
            peer_target("node-1", "http://127.0.0.1:5001"),
            peer_target("node-2", "http://127.0.0.1:5002"),
            peer_target("node-3", "http://127.0.0.1:5003"),
            peer_target("node-4", "http://127.0.0.1:5004"),
        ];
        let r0 = select_gossip_targets("node-0", &peers, 2, 0);
        let r1 = select_gossip_targets("node-0", &peers, 2, 1);
        assert_eq!(r0.len(), 2);
        assert_ne!(r0[0].node_id, r0[1].node_id);
        assert_ne!(r0[0].node_id, r1[0].node_id);
        assert!(select_gossip_targets("node-0", &[], 2, 0).is_empty());
    }

    struct TestGossipHost {
        supervisor: Arc<SupervisorNode>,
        state: Arc<GossipAdvisoryState>,
        snapshot: Mutex<LocalGossipSnapshot>,
        catalog_hints_triggered: Mutex<Vec<u64>>,
        topology_hints_triggered: Mutex<Vec<TopologyHint>>,
    }

    impl TestGossipHost {
        fn new(
            supervisor: Arc<SupervisorNode>,
            config: GossipLoopConfig,
            snapshot: LocalGossipSnapshot,
        ) -> Arc<Self> {
            Arc::new(Self {
                supervisor,
                state: Arc::new(GossipAdvisoryState::new(config)),
                snapshot: Mutex::new(snapshot),
                catalog_hints_triggered: Mutex::new(Vec::new()),
                topology_hints_triggered: Mutex::new(Vec::new()),
            })
        }

        fn catalog_hints_triggered(&self) -> Vec<u64> {
            self.catalog_hints_triggered.lock().clone()
        }

        fn topology_hints_triggered(&self) -> Vec<TopologyHint> {
            self.topology_hints_triggered.lock().clone()
        }
    }

    impl GossipHost for TestGossipHost {
        fn supervisor(&self) -> &Arc<SupervisorNode> {
            &self.supervisor
        }

        fn gossip_state(&self) -> &Arc<GossipAdvisoryState> {
            &self.state
        }

        fn local_gossip_snapshot(&self) -> LocalGossipSnapshot {
            self.snapshot.lock().clone()
        }

        fn on_newer_catalog_hint(&self, hinted_version: u64) {
            self.catalog_hints_triggered.lock().push(hinted_version);
        }

        fn on_topology_hint_change(&self, hint: &TopologyHint) {
            self.topology_hints_triggered.lock().push(hint.clone());
        }
    }

    async fn spawn_loopback_supervisor(
        dir: &tempfile::TempDir,
        node_id: &str,
        shared_secret: &str,
    ) -> (String, Arc<SupervisorNode>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let local_addr = listener.local_addr().expect("listener local addr");
        let endpoint = format!("http://{local_addr}");
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join(format!("{node_id}.rdb")),
        ))
        .expect("open supervisor runtime");
        let mut cfg = SupervisorConfig::from_failover_profile(
            node_id,
            endpoint.as_str(),
            Vec::new(),
            FailoverProfile::AGGRESSIVE,
        );
        cfg.mode = SupervisorMode::ShardedCluster;
        cfg.shared_secret = Some(shared_secret.to_owned());
        let supervisor = SupervisorNode::new_data(runtime, cfg);
        let server_supervisor = Arc::clone(&supervisor);
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(GrpcSupervisorService::new(server_supervisor).into_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (endpoint, supervisor, server_task)
    }

    async fn assert_rogue_auth_rejected(
        sup_sender: &Arc<SupervisorNode>,
        sup_target: &Arc<SupervisorNode>,
        target_endpoint: &str,
        gossip_cfg: GossipLoopConfig,
    ) {
        let _ = sup_target.drain_received_signals();
        let rogue_client =
            GossipRpcClient::new("rogue-node", Some("wrong-secret".to_owned()), None);
        let rogue_host = TestGossipHost::new(
            Arc::clone(sup_sender),
            gossip_cfg,
            make_test_snapshot(
                "rogue-node",
                "http://rogue:5059",
                "rogue",
                "rogue",
                9_999,
                vec![peer_target("node-b", target_endpoint)],
            ),
        );
        let outcome = run_gossip_round(rogue_host.as_ref(), &rogue_client, 0, 4_000).await;
        assert_eq!(outcome.frames_sent, 0);
        assert_eq!(outcome.frames_failed, 1);
        assert_eq!(
            rogue_host
                .gossip_state()
                .metrics_snapshot()
                .frames_failed_total,
            1
        );
        assert!(
            sup_target.drain_received_signals().is_empty(),
            "rejected rogue frame must not enqueue any advisory signal"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gossip_round_exchanges_signals_across_asymmetric_partition_and_triggers_catalog_sync()
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let secret = "gossip-secret";
        let (endpoint_a, sup_a, srv_a) = spawn_loopback_supervisor(&dir, "node-a", secret).await;
        let (endpoint_b, sup_b, srv_b) = spawn_loopback_supervisor(&dir, "node-b", secret).await;
        let (endpoint_c, sup_c, srv_c) = spawn_loopback_supervisor(&dir, "node-c", secret).await;
        let new_endpoint_c = "http://node-c-migrated.internal:5053";

        let gossip_cfg = GossipLoopConfig {
            enabled: true,
            interval_ms: 200,
            fanout: 2,
            max_payload_messages: 16,
            rpc_timeout_ms: 2_000,
            max_tracked_members: 64,
        };

        // Asymmetric partition: A <-> B <-> C (node-a has ZERO direct link to node-c).
        let host_a = TestGossipHost::new(
            Arc::clone(&sup_a),
            gossip_cfg,
            make_test_snapshot(
                "node-a",
                &endpoint_a,
                "us-east",
                "rack-a",
                10,
                vec![peer_target("node-b", &endpoint_b)],
            ),
        );
        let host_b = TestGossipHost::new(
            Arc::clone(&sup_b),
            gossip_cfg,
            make_test_snapshot(
                "node-b",
                &endpoint_b,
                "us-west",
                "rack-b",
                10,
                vec![
                    peer_target("node-a", &endpoint_a),
                    peer_target("node-c", &endpoint_c),
                ],
            ),
        );
        let host_c = TestGossipHost::new(
            Arc::clone(&sup_c),
            gossip_cfg,
            make_test_snapshot(
                "node-c",
                new_endpoint_c,
                "eu-west",
                "rack-c",
                42,
                vec![peer_target("node-b", &endpoint_b)],
            ),
        );

        let client_a = GossipRpcClient::from_supervisor(&sup_a);
        let client_b = GossipRpcClient::from_supervisor(&sup_b);
        let client_c = GossipRpcClient::from_supervisor(&sup_c);

        // Round 1: node-c gossips CatalogVersionHint(42) + TopologyHint(node-c) to node-b.
        let outcome_c = run_gossip_round(host_c.as_ref(), &client_c, 0, 1_000).await;
        assert_eq!(outcome_c.frames_sent, 1);
        assert_eq!(outcome_c.frames_failed, 0);
        assert_eq!(client_c.cached_channel_count(), 1);

        // Round 2: node-b drains node-c's signals, triggers catalog sync (42), and relays to node-a.
        let outcome_b = run_gossip_round(host_b.as_ref(), &client_b, 0, 2_000).await;
        assert!(outcome_b.catalog_sync_triggered);
        assert_eq!(outcome_b.hinted_catalog_version, Some(42));
        assert_eq!(outcome_b.topology_hints_applied, 1);
        assert_eq!(outcome_b.frames_sent, 2);
        assert_eq!(outcome_b.frames_failed, 0);
        assert_eq!(host_b.catalog_hints_triggered(), vec![42]);

        // node-a drains relayed signals and discovers node-c's TopologyHint + CatalogVersionHint(42)
        // in 2 hops despite having zero direct link to node-c.
        let outcome_a = run_gossip_round(host_a.as_ref(), &client_a, 0, 3_000).await;
        assert!(outcome_a.catalog_sync_triggered);
        assert_eq!(outcome_a.hinted_catalog_version, Some(42));
        assert!(outcome_a.topology_hints_applied >= 1);
        assert_eq!(host_a.catalog_hints_triggered(), vec![42]);
        assert!(host_a
            .topology_hints_triggered()
            .iter()
            .any(|hint| hint.member == "node-c" && hint.endpoint == new_endpoint_c));
        let topo_c = host_a
            .gossip_state()
            .topology_hints_snapshot()
            .get("node-c")
            .cloned()
            .expect("node-a discovered node-c TopologyHint via node-b");
        assert_eq!(topo_c.endpoint, new_endpoint_c);
        assert_eq!(topo_c.region, "eu-west");
        assert_eq!(topo_c.failure_domain, "rack-c");
        assert_eq!(
            host_a
                .gossip_state()
                .catalog_hints_snapshot()
                .get("node-c")
                .expect("node-a discovered node-c CatalogVersionHint via node-b")
                .ownership_catalog_version,
            42
        );

        // Verify direct send_signals + channel cache eviction and rogue auth rejection.
        let direct_reply = client_c
            .send_signals(
                &endpoint_b,
                "node-c",
                "node-b",
                &[SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                    member: "node-c".to_owned(),
                    ownership_catalog_version: 42,
                    topology_generation: 7,
                    placement_generation: 3,
                })],
                Duration::from_secs(2),
            )
            .await
            .expect("direct send_signals succeeds");
        assert!(direct_reply.accepted);
        client_c.evict_peer_channel(&endpoint_b);
        assert_eq!(client_c.cached_channel_count(), 0);
        assert_rogue_auth_rejected(&sup_a, &sup_b, &endpoint_b, gossip_cfg).await;

        // Background loop advances and exits cleanly on supervisor.stop().
        let loop_handle =
            spawn_gossip_loop_on(&tokio::runtime::Handle::current(), Arc::downgrade(&host_a));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while host_a.gossip_state().metrics_snapshot().rounds_total < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "background gossip loop did not advance within deadline"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        sup_a.stop();
        tokio::time::timeout(Duration::from_secs(2), loop_handle)
            .await
            .expect("gossip background loop must exit promptly on supervisor.stop()")
            .expect("gossip background loop task exited cleanly");

        srv_a.abort();
        srv_b.abort();
        srv_c.abort();
    }
}
