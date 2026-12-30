use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_file::DurableControlPlaneKind;
use reddb_grpc_proto::supervisor::{
    ClusterFetchRangeWalTailRequest, ClusterRangeBatchRequest, ClusterRangeCursorProbeReply,
    ClusterRangeCursorProbeRequest,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use super::{
    node_id_from_identity, node_identity_for_id, parse_durability_class, ClusterCatalogEvent,
    LiveClusterCoordinator, WireRangeOwnership, CATALOG_SYNC_WAIT_MS, CLUSTER_RPC_TIMEOUT_MS,
    MIRROR_DELIVERY_TIMEOUT,
};
use crate::cluster::manual_recovery::{
    plan_manual_strict_recovery, ManualRecoveryRejection, RecoveryProbeClient, ReplicaCursorProbe,
    TailCopyDirective,
};
use crate::cluster::ownership::{CollectionId, RangeId, RangeOwnership};
use crate::cluster::strict_durability::{
    ReplicaDescriptor, ReplicaDurabilityClass, StrictQuorumSpec,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrictRecoveryRequest {
    pub collection: String,
    pub range_id: u64,
    #[serde(default)]
    pub allow_data_loss_override: bool,
    #[serde(default)]
    pub target_node_id: Option<String>,
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrictRecoveryReplicaView {
    pub node_id: String,
    pub reachable: bool,
    pub durability_class: String,
    pub committed_lsn: u64,
    pub last_lsn: u64,
    pub gap_free: bool,
    pub head_hash_hex: Option<String>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrictRecoveryResponse {
    pub ok: bool,
    pub collection: String,
    pub range_id: u64,
    pub status: String,
    pub promoted_node_id: Option<String>,
    pub new_epoch: Option<u64>,
    pub highest_committed_lsn: u64,
    pub requires_data_loss_override: bool,
    pub data_loss_override_used: bool,
    pub reason: String,
    pub replicas: Vec<StrictRecoveryReplicaView>,
}

#[derive(Debug, Clone)]
pub enum StrictRecoveryError {
    InvalidInput(String),
    NotFound(String),
    RequiresOverride(StrictRecoveryResponse),
    Unavailable(String),
    Internal(String),
}

impl fmt::Display for StrictRecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(msg) => write!(f, "invalid strict recovery request: {msg}"),
            Self::NotFound(msg) => write!(f, "strict recovery target not found: {msg}"),
            Self::RequiresOverride(resp) => write!(
                f,
                "strict recovery requires explicit data-loss override for {}/{}: {}",
                resp.collection, resp.range_id, resp.reason
            ),
            Self::Unavailable(msg) => write!(f, "strict recovery unavailable: {msg}"),
            Self::Internal(msg) => write!(f, "strict recovery internal error: {msg}"),
        }
    }
}

impl std::error::Error for StrictRecoveryError {}

struct LiveProbeClient {
    responses: BTreeMap<String, Result<ReplicaCursorProbe, String>>,
}

impl RecoveryProbeClient for LiveProbeClient {
    fn probe_replica(&self, node_id: &str, _range_id: u64) -> Result<ReplicaCursorProbe, String> {
        self.responses
            .get(node_id)
            .cloned()
            .unwrap_or_else(|| Err(format!("replica {node_id:?} was not probed")))
    }
}

pub(super) fn execute_manual_strict_recovery_impl(
    coord: &LiveClusterCoordinator,
    req: StrictRecoveryRequest,
) -> Result<StrictRecoveryResponse, StrictRecoveryError> {
    let collection = req.collection.trim().to_owned();
    if collection.is_empty() {
        return Err(StrictRecoveryError::InvalidInput(
            "collection must not be empty".to_owned(),
        ));
    }
    let coll_id = CollectionId::new(&collection)
        .map_err(|err| StrictRecoveryError::InvalidInput(err.to_string()))?;
    if req.range_id == 0 {
        return Err(StrictRecoveryError::InvalidInput(
            "range_id must be > 0".to_owned(),
        ));
    }
    let reason_trimmed = req.reason.trim().to_owned();
    if req.allow_data_loss_override && reason_trimmed.is_empty() {
        return Err(StrictRecoveryError::InvalidInput(
            "allow_data_loss_override requires a non-empty reason".to_owned(),
        ));
    }
    let target_node_id = req
        .target_node_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    if let Some(ref target) = target_node_id {
        if coord.peer_info(target).is_some_and(|peer| peer.is_witness) {
            return Err(StrictRecoveryError::InvalidInput(format!(
                "target_node_id {target:?} is a witness and cannot be promoted to range owner"
            )));
        }
    }

    coord.sync_from_supervisor_log();
    let current_range = coord
        .catalog
        .read()
        .range(&coll_id, RangeId::new(req.range_id))
        .cloned()
        .ok_or_else(|| {
            StrictRecoveryError::NotFound(format!(
                "range {collection}/{} not found in cluster catalog",
                req.range_id
            ))
        })?;
    let old_epoch = current_range.epoch().value();
    let current_owner_id = node_id_from_identity(current_range.owner());

    let (spec_opt, joint_new_spec) =
        match coord.strict_writes.range_config(&collection, req.range_id) {
            Some(cfg) => (Some(cfg.spec), cfg.joint_new_spec),
            None => (
                synthesize_fallback_strict_spec(coord, &current_range, &current_owner_id),
                None,
            ),
        };

    let mut probe_node_ids = BTreeSet::new();
    probe_node_ids.insert(current_owner_id.clone());
    for replica in current_range.hot_mirror_replicas() {
        probe_node_ids.insert(node_id_from_identity(replica));
    }
    if let Some(ref spec) = spec_opt {
        collect_spec_node_ids(spec, &mut probe_node_ids);
    }
    if let Some(ref new_spec) = joint_new_spec {
        collect_spec_node_ids(new_spec, &mut probe_node_ids);
    }
    if let Some(ref target) = target_node_id {
        probe_node_ids.insert(target.clone());
    }

    let raw_probes =
        probe_all_replicas(coord, &collection, req.range_id, old_epoch, &probe_node_ids)?;
    let mut replicas = Vec::with_capacity(probe_node_ids.len());
    let mut probed_map: BTreeMap<String, Result<ReplicaCursorProbe, String>> = BTreeMap::new();

    for node_id in probe_node_ids {
        let outcome = raw_probes
            .get(&node_id)
            .cloned()
            .unwrap_or_else(|| Err(format!("replica {node_id:?} probe did not complete")));
        let (view, probe_res) = convert_probe_outcome(
            coord,
            &node_id,
            outcome,
            spec_opt.as_ref(),
            joint_new_spec.as_ref(),
        );
        replicas.push(view);
        probed_map.insert(node_id, probe_res);
    }

    let observed_highest_lsn = replicas
        .iter()
        .filter(|view| view.reachable)
        .map(|view| view.committed_lsn.max(view.last_lsn))
        .max()
        .unwrap_or(0);

    let probe_client = LiveProbeClient {
        responses: probed_map.clone(),
    };

    let Some(ref active_spec) = spec_opt else {
        let reason = format!(
            "no strict cross-region quorum spec is available for {collection}/{} to prove zero-loss recovery",
            req.range_id
        );
        if !req.allow_data_loss_override {
            return Err(StrictRecoveryError::RequiresOverride(
                StrictRecoveryResponse {
                    ok: false,
                    collection,
                    range_id: req.range_id,
                    status: "requires_override".to_owned(),
                    promoted_node_id: None,
                    new_epoch: None,
                    highest_committed_lsn: observed_highest_lsn,
                    requires_data_loss_override: true,
                    data_loss_override_used: false,
                    reason,
                    replicas,
                },
            ));
        }
        let chosen = select_override_successor(
            coord,
            &current_range,
            target_node_id.as_deref(),
            &replicas,
            &probed_map,
        )?;
        let new_epoch = promote_range_via_failover_entry(coord, &current_range, &chosen)?;
        coord.strict_writes.clear_halt(&collection, req.range_id);
        coord.retarget_strict_config_owner(&collection, req.range_id, &chosen);
        return Ok(StrictRecoveryResponse {
            ok: true,
            collection,
            range_id: req.range_id,
            status: "promoted_with_override".to_owned(),
            promoted_node_id: Some(chosen),
            new_epoch: Some(new_epoch),
            highest_committed_lsn: observed_highest_lsn,
            requires_data_loss_override: true,
            data_loss_override_used: true,
            reason: format!("data-loss override ({reason_trimmed}): {reason}"),
            replicas,
        });
    };

    match plan_manual_strict_recovery(
        req.range_id,
        old_epoch,
        active_spec,
        joint_new_spec.as_ref(),
        target_node_id.as_deref(),
        &probe_client,
    ) {
        Ok(plan) => {
            let sealed_lsn = plan.epoch_seal.sealed_lsn.max(observed_highest_lsn);
            let mut override_used = false;
            let mut final_reason = if reason_trimmed.is_empty() {
                format!(
                    "strict recovery quorum satisfied ({}/{} remote replicas); sealed LSN {}",
                    plan.evidence.old_quorum_reached,
                    plan.evidence.old_quorum_required,
                    plan.epoch_seal.sealed_lsn
                )
            } else {
                reason_trimmed.clone()
            };

            if let Some(ref directive) = plan.tail_copy_needed {
                if let Err(tail_err) = execute_sibling_tail_copy(
                    coord,
                    &collection,
                    req.range_id,
                    old_epoch,
                    &current_owner_id,
                    plan.epoch_seal.sealed_term,
                    plan.epoch_seal.sealed_tail_hash_blake3,
                    directive,
                ) {
                    if !req.allow_data_loss_override {
                        return Err(StrictRecoveryError::RequiresOverride(
                            StrictRecoveryResponse {
                                ok: false,
                                collection,
                                range_id: req.range_id,
                                status: "requires_override".to_owned(),
                                promoted_node_id: None,
                                new_epoch: None,
                                highest_committed_lsn: sealed_lsn,
                                requires_data_loss_override: true,
                                data_loss_override_used: false,
                                reason: format!(
                                    "tail copy from {} to {} failed: {tail_err}",
                                    directive.from_node_id, directive.to_node_id
                                ),
                                replicas,
                            },
                        ));
                    }
                    override_used = true;
                    final_reason = format!(
                        "data-loss override ({reason_trimmed}): tail copy from {} to {} failed: {tail_err}",
                        directive.from_node_id, directive.to_node_id
                    );
                }
            }

            let promoted_node_id = plan.epoch_seal.successor_node_id;
            let new_epoch =
                promote_range_via_failover_entry(coord, &current_range, &promoted_node_id)?;
            coord.strict_writes.clear_halt(&collection, req.range_id);
            coord.retarget_strict_config_owner(&collection, req.range_id, &promoted_node_id);
            Ok(StrictRecoveryResponse {
                ok: true,
                collection,
                range_id: req.range_id,
                status: if override_used {
                    "promoted_with_override".to_owned()
                } else {
                    "promoted".to_owned()
                },
                promoted_node_id: Some(promoted_node_id),
                new_epoch: Some(new_epoch),
                highest_committed_lsn: sealed_lsn,
                requires_data_loss_override: override_used,
                data_loss_override_used: override_used,
                reason: final_reason,
                replicas,
            })
        }
        Err(rejection) => {
            if matches!(
                rejection,
                ManualRecoveryRejection::InvalidQuorumSpec { .. }
                    | ManualRecoveryRejection::EpochOverflow { .. }
            ) {
                return Err(StrictRecoveryError::Internal(rejection.to_string()));
            }
            if let ManualRecoveryRejection::IneligibleSuccessor {
                ref node_id,
                ref reason,
            } = rejection
            {
                if target_node_id.as_deref() == Some(node_id.as_str()) && reason.contains("witness")
                {
                    return Err(StrictRecoveryError::InvalidInput(rejection.to_string()));
                }
            }

            if !req.allow_data_loss_override {
                return Err(StrictRecoveryError::RequiresOverride(
                    StrictRecoveryResponse {
                        ok: false,
                        collection,
                        range_id: req.range_id,
                        status: "requires_override".to_owned(),
                        promoted_node_id: None,
                        new_epoch: None,
                        highest_committed_lsn: observed_highest_lsn,
                        requires_data_loss_override: true,
                        data_loss_override_used: false,
                        reason: rejection.to_string(),
                        replicas,
                    },
                ));
            }

            let chosen = select_override_successor(
                coord,
                &current_range,
                target_node_id.as_deref(),
                &replicas,
                &probed_map,
            )?;
            let new_epoch = promote_range_via_failover_entry(coord, &current_range, &chosen)?;
            coord.strict_writes.clear_halt(&collection, req.range_id);
            coord.retarget_strict_config_owner(&collection, req.range_id, &chosen);
            Ok(StrictRecoveryResponse {
                ok: true,
                collection,
                range_id: req.range_id,
                status: "promoted_with_override".to_owned(),
                promoted_node_id: Some(chosen),
                new_epoch: Some(new_epoch),
                highest_committed_lsn: observed_highest_lsn,
                requires_data_loss_override: true,
                data_loss_override_used: true,
                reason: format!("data-loss override ({reason_trimmed}): {rejection}"),
                replicas,
            })
        }
    }
}

fn collect_spec_node_ids(spec: &StrictQuorumSpec, out: &mut BTreeSet<String>) {
    out.insert(spec.owner_id.clone());
    for replica in spec
        .local_replicas
        .iter()
        .chain(spec.remote_replicas.iter())
    {
        out.insert(replica.node_id.clone());
    }
}

fn synthesize_fallback_strict_spec(
    coord: &LiveClusterCoordinator,
    current_range: &RangeOwnership,
    owner_id: &str,
) -> Option<StrictQuorumSpec> {
    let domains = coord.failure_domains.read();
    let peers = coord.peers.read();
    let owner_region = domains
        .domain_value(owner_id, "region")
        .map(str::to_owned)
        .unwrap_or_else(|| format!("region-{owner_id}"));

    let mut local_replicas = Vec::new();
    let mut remote_replicas = Vec::new();
    for replica_id in current_range.hot_mirror_replicas() {
        let node_id = node_id_from_identity(replica_id);
        if node_id == owner_id {
            continue;
        }
        let durability_class = if peers.get(&node_id).is_some_and(|peer| peer.is_witness) {
            ReplicaDurabilityClass::Witness
        } else {
            ReplicaDurabilityClass::FullDurable
        };
        let region = domains
            .domain_value(&node_id, "region")
            .map(str::to_owned)
            .unwrap_or_else(|| format!("region-{node_id}"));
        let desc = ReplicaDescriptor::new(node_id, region.clone(), durability_class);
        if region == owner_region {
            local_replicas.push(desc);
        } else {
            remote_replicas.push(desc);
        }
    }
    let eligible_remote_count = remote_replicas
        .iter()
        .filter(|replica| replica.is_strict_data_eligible())
        .count();
    if eligible_remote_count == 0 {
        return None;
    }
    let spec = StrictQuorumSpec {
        owner_id: owner_id.to_owned(),
        owner_region,
        local_replicas,
        remote_replicas,
        local_write_quorum: 1,
        remote_write_regions_min: 1,
        remote_recovery_quorum_min: eligible_remote_count,
    };
    spec.validate().ok().map(|()| spec)
}

fn probe_all_replicas(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
    expected_epoch: u64,
    node_ids: &BTreeSet<String>,
) -> Result<BTreeMap<String, Result<ClusterRangeCursorProbeReply, String>>, StrictRecoveryError> {
    let mut results: BTreeMap<String, Result<ClusterRangeCursorProbeReply, String>> =
        BTreeMap::new();
    let mut remote_targets: Vec<(String, String)> = Vec::new();

    for node_id in node_ids {
        if node_id == &coord.config.node_id {
            let reply = coord.handle_probe_range_cursor(ClusterRangeCursorProbeRequest {
                collection: collection.to_owned(),
                range_id,
                expected_epoch,
            });
            results.insert(node_id.clone(), Ok(reply));
            continue;
        }
        match coord.peer_info(node_id) {
            Some(peer) if !peer.grpc_addr.is_empty() => {
                remote_targets.push((node_id.clone(), peer.grpc_addr));
            }
            _ => {
                results.insert(
                    node_id.clone(),
                    Err(format!("peer {node_id:?} endpoint unavailable")),
                );
            }
        }
    }

    if remote_targets.is_empty() {
        return Ok(results);
    }

    let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
    let remote_outcomes = coord
        .block_on_cluster(async {
            let mut set = JoinSet::new();
            for (node_id, grpc_addr) in remote_targets {
                let supervisor = Arc::clone(&coord.supervisor);
                let req = ClusterRangeCursorProbeRequest {
                    collection: collection.to_owned(),
                    range_id,
                    expected_epoch,
                };
                set.spawn(async move {
                    let res = supervisor
                        .send_probe_range_cursor_rpc(&grpc_addr, req, timeout)
                        .await;
                    (node_id, res)
                });
            }
            let mut out = Vec::new();
            while let Some(joined) = set.join_next().await {
                match joined {
                    Ok(item) => out.push(item),
                    Err(err) => out.push((String::new(), Err(format!("probe task failed: {err}")))),
                }
            }
            out
        })
        .map_err(|err| StrictRecoveryError::Internal(err.to_string()))?;

    for (node_id, outcome) in remote_outcomes {
        if !node_id.is_empty() {
            results.insert(node_id, outcome);
        }
    }
    Ok(results)
}

fn spec_region_lookup(spec: &StrictQuorumSpec, node_id: &str) -> Option<String> {
    if spec.owner_id == node_id {
        return Some(spec.owner_region.clone());
    }
    spec.local_replicas
        .iter()
        .chain(spec.remote_replicas.iter())
        .find(|replica| replica.node_id == node_id)
        .map(|replica| replica.region.clone())
}

fn convert_probe_outcome(
    coord: &LiveClusterCoordinator,
    expected_node_id: &str,
    outcome: Result<ClusterRangeCursorProbeReply, String>,
    spec: Option<&StrictQuorumSpec>,
    joint_new_spec: Option<&StrictQuorumSpec>,
) -> (
    StrictRecoveryReplicaView,
    Result<ReplicaCursorProbe, String>,
) {
    match outcome {
        Err(err) => (
            StrictRecoveryReplicaView {
                node_id: expected_node_id.to_owned(),
                reachable: false,
                durability_class: String::new(),
                committed_lsn: 0,
                last_lsn: 0,
                gap_free: false,
                head_hash_hex: None,
                reason: Some(err.clone()),
            },
            Err(err),
        ),
        Ok(reply) if !reply.ok => {
            let reason = if reply.error.trim().is_empty() {
                "replica probe returned ok=false".to_owned()
            } else {
                reply.error
            };
            (
                StrictRecoveryReplicaView {
                    node_id: expected_node_id.to_owned(),
                    reachable: false,
                    durability_class: reply.durability_class,
                    committed_lsn: 0,
                    last_lsn: 0,
                    gap_free: false,
                    head_hash_hex: None,
                    reason: Some(reason.clone()),
                },
                Err(reason),
            )
        }
        Ok(reply) => {
            let parsed_class = parse_durability_class(&reply.durability_class);
            let mut note: Option<String> = None;
            let durability_class = match parsed_class {
                Some(class) => class,
                None => {
                    note = Some(format!(
                        "unrecognized durability_class {:?}",
                        reply.durability_class
                    ));
                    ReplicaDurabilityClass::InMemory
                }
            };

            let tail_hash_res: Result<([u8; 32], Option<String>), String> =
                if reply.tail_hash_blake3.is_empty() {
                    Ok(([0u8; 32], None))
                } else if let Ok(arr) = <[u8; 32]>::try_from(reply.tail_hash_blake3.as_slice()) {
                    let hex = blake3::Hash::from(arr).to_hex().to_string();
                    Ok((arr, Some(hex)))
                } else {
                    Err(format!(
                        "invalid tail_hash_blake3 length {} (expected 0 or 32 bytes)",
                        reply.tail_hash_blake3.len()
                    ))
                };

            let (head_hash_hex, probe_res) = match tail_hash_res {
                Err(hash_err) => {
                    note = Some(hash_err.clone());
                    (None, Err(hash_err))
                }
                Ok((tail_hash_blake3, hex)) => {
                    let region = if !reply.region.trim().is_empty() {
                        reply.region.trim().to_owned()
                    } else if let Some(r) = coord
                        .failure_domains
                        .read()
                        .domain_value(expected_node_id, "region")
                    {
                        r.to_owned()
                    } else if let Some(r) =
                        spec.and_then(|s| spec_region_lookup(s, expected_node_id))
                    {
                        r
                    } else if let Some(r) =
                        joint_new_spec.and_then(|s| spec_region_lookup(s, expected_node_id))
                    {
                        r
                    } else {
                        String::new()
                    };
                    let observed_node_id = if reply.node_id.trim().is_empty() {
                        expected_node_id.to_owned()
                    } else {
                        reply.node_id.trim().to_owned()
                    };
                    (
                        hex,
                        Ok(ReplicaCursorProbe {
                            node_id: observed_node_id,
                            region,
                            durability_class,
                            epoch: reply.epoch,
                            term: reply.term,
                            durable_lsn: reply.durable_lsn,
                            applied_lsn: reply.applied_lsn,
                            known_committed_lsn: reply.known_committed_lsn,
                            tail_hash_blake3,
                            gap_free: reply.gap_free,
                        }),
                    )
                }
            };

            let view = StrictRecoveryReplicaView {
                node_id: expected_node_id.to_owned(),
                reachable: true,
                durability_class: reply.durability_class,
                committed_lsn: reply.known_committed_lsn,
                last_lsn: reply.durable_lsn,
                gap_free: reply.gap_free,
                head_hash_hex,
                reason: note,
            };
            (view, probe_res)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_sibling_tail_copy(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
    old_epoch: u64,
    current_owner_id: &str,
    sealed_term: u64,
    sealed_tail_hash: [u8; 32],
    directive: &TailCopyDirective,
) -> Result<(), String> {
    if directive.through_lsn <= directive.after_lsn
        || directive.from_node_id == directive.to_node_id
    {
        return Ok(());
    }
    let expected_tail_hash = if sealed_tail_hash == [0u8; 32] {
        Vec::new()
    } else {
        sealed_tail_hash.to_vec()
    };
    let tail_req = ClusterFetchRangeWalTailRequest {
        collection: collection.to_owned(),
        range_id,
        ownership_epoch: old_epoch,
        after_lsn: directive.after_lsn,
        through_lsn: directive.through_lsn,
        expected_tail_hash,
    };

    let tail_reply = if directive.from_node_id == coord.config.node_id {
        coord.handle_fetch_range_wal_tail(tail_req)
    } else {
        let donor = coord
            .peer_info(&directive.from_node_id)
            .filter(|p| !p.grpc_addr.is_empty())
            .ok_or_else(|| format!("donor peer {:?} endpoint unknown", directive.from_node_id))?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        coord
            .block_on_cluster(coord.supervisor.send_fetch_range_wal_tail_rpc(
                &donor.grpc_addr,
                tail_req,
                timeout,
            ))
            .map_err(|err| err.to_string())??
    };

    if !tail_reply.ok {
        return Err(if tail_reply.error.is_empty() {
            "donor rejected sibling WAL tail fetch".to_owned()
        } else {
            tail_reply.error
        });
    }
    if tail_reply.needs_snapshot {
        return Err(format!(
            "donor {:?} does not retain contiguous WAL tail ({}..={}]; snapshot required",
            directive.from_node_id, directive.after_lsn, directive.through_lsn
        ));
    }
    if tail_reply.wal.is_empty() {
        return Err(format!(
            "donor {:?} returned empty WAL tail for ({}..={}]",
            directive.from_node_id, directive.after_lsn, directive.through_lsn
        ));
    }

    let batch_req = ClusterRangeBatchRequest {
        collection: collection.to_owned(),
        range_id,
        term: sealed_term.max(1),
        ownership_epoch: old_epoch,
        owner_id: current_owner_id.to_owned(),
        change_records_binary: tail_reply.wal,
        known_committed_lsn: directive.through_lsn,
        ..Default::default()
    };

    let batch_reply = if directive.to_node_id == coord.config.node_id {
        coord.handle_replicate_range_batch(batch_req)
    } else {
        let target = coord
            .peer_info(&directive.to_node_id)
            .filter(|p| !p.grpc_addr.is_empty())
            .ok_or_else(|| format!("target peer {:?} endpoint unknown", directive.to_node_id))?;
        coord
            .block_on_cluster(coord.supervisor.send_replicate_range_batch_rpc(
                &target.grpc_addr,
                batch_req,
                MIRROR_DELIVERY_TIMEOUT,
            ))
            .map_err(|err| err.to_string())??
    };

    if !batch_reply.accepted {
        return Err(if batch_reply.error.is_empty() {
            format!(
                "successor {:?} rejected WAL tail batch",
                directive.to_node_id
            )
        } else {
            batch_reply.error
        });
    }
    if batch_reply.range_applied_lsn < directive.through_lsn {
        return Err(format!(
            "successor {:?} applied through LSN {}, below required sealed LSN {}",
            directive.to_node_id, batch_reply.range_applied_lsn, directive.through_lsn
        ));
    }
    Ok(())
}

fn is_non_data_class(class: ReplicaDurabilityClass) -> bool {
    matches!(
        class,
        ReplicaDurabilityClass::Witness
            | ReplicaDurabilityClass::Archive
            | ReplicaDurabilityClass::Relay
    )
}

fn select_override_successor(
    coord: &LiveClusterCoordinator,
    current_range: &RangeOwnership,
    target_node_id: Option<&str>,
    replicas: &[StrictRecoveryReplicaView],
    probed_map: &BTreeMap<String, Result<ReplicaCursorProbe, String>>,
) -> Result<String, StrictRecoveryError> {
    let current_owner_id = node_id_from_identity(current_range.owner());
    let range_member_ids: BTreeSet<String> = std::iter::once(current_owner_id.clone())
        .chain(
            current_range
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity),
        )
        .collect();

    if let Some(target) = target_node_id {
        if coord.peer_info(target).is_some_and(|p| p.is_witness) {
            return Err(StrictRecoveryError::InvalidInput(format!(
                "target_node_id {target:?} is a witness and cannot be promoted"
            )));
        }
        let Some(view) = replicas.iter().find(|r| r.node_id == target) else {
            return Err(StrictRecoveryError::Unavailable(format!(
                "target_node_id {target:?} was not found among probed replicas"
            )));
        };
        if !view.reachable {
            return Err(StrictRecoveryError::Unavailable(format!(
                "target_node_id {target:?} is unreachable: {}",
                view.reason.as_deref().unwrap_or("unreachable")
            )));
        }
        if let Some(class) = parse_durability_class(&view.durability_class) {
            if is_non_data_class(class) {
                return Err(StrictRecoveryError::InvalidInput(format!(
                    "target_node_id {target:?} has non-data durability class {class}"
                )));
            }
        }
        return Ok(target.to_owned());
    }

    let mut candidates: Vec<(bool, bool, bool, u64, u64, u64, String)> = Vec::new();
    for view in replicas {
        if !view.reachable {
            continue;
        }
        if coord.peer_info(&view.node_id).is_some_and(|p| p.is_witness) {
            continue;
        }
        let parsed = parse_durability_class(&view.durability_class);
        if parsed.is_some_and(is_non_data_class) {
            continue;
        }
        let is_range_member = range_member_ids.contains(&view.node_id);
        let is_full_durable = parsed == Some(ReplicaDurabilityClass::FullDurable);
        let is_not_current_owner = view.node_id != current_owner_id;
        let term = probed_map
            .get(&view.node_id)
            .and_then(|res| res.as_ref().ok())
            .map_or(0, |probe| probe.term);
        candidates.push((
            is_range_member,
            is_not_current_owner,
            is_full_durable,
            term,
            view.last_lsn,
            view.committed_lsn,
            view.node_id.clone(),
        ));
    }

    candidates
        .into_iter()
        .max_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.cmp(&right.1))
                .then_with(|| left.2.cmp(&right.2))
                .then_with(|| left.3.cmp(&right.3))
                .then_with(|| left.4.cmp(&right.4))
                .then_with(|| left.5.cmp(&right.5))
                .then_with(|| right.6.cmp(&left.6))
        })
        .map(|(_, _, _, _, _, _, node_id)| node_id)
        .ok_or_else(|| {
            StrictRecoveryError::Unavailable(
                "no reachable data replica available for data-loss override promotion".to_owned(),
            )
        })
}

fn promote_range_via_failover_entry(
    coord: &LiveClusterCoordinator,
    current_range: &RangeOwnership,
    promoted_node_id: &str,
) -> Result<u64, StrictRecoveryError> {
    let new_owner_identity = node_identity_for_id(promoted_node_id);
    let mut new_replicas = Vec::with_capacity(current_range.hot_mirror_replicas().len());
    if current_range.owner() != &new_owner_identity {
        new_replicas.push(current_range.owner().clone());
    }
    for replica in current_range.hot_mirror_replicas() {
        if replica != &new_owner_identity && !new_replicas.contains(replica) {
            new_replicas.push(replica.clone());
        }
    }
    let updated = current_range.transfer_to(new_owner_identity, new_replicas);
    let new_epoch = updated.epoch().value();
    let wire = WireRangeOwnership::from_range(&updated);
    let event = ClusterCatalogEvent::FailoverRanges { ranges: vec![wire] };
    let payload = serde_json::to_vec(&event)
        .map_err(|err| StrictRecoveryError::Internal(format!("serialize FailoverRanges: {err}")))?;

    let reply = coord
        .block_on_cluster(
            coord
                .supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload),
        )
        .map_err(|err| StrictRecoveryError::Internal(err.to_string()))?
        .map_err(StrictRecoveryError::Unavailable)?;

    if !reply.committed {
        return Err(StrictRecoveryError::Unavailable(format!(
            "manual strict recovery FailoverRanges not committed by supervisor quorum: {}",
            reply.error
        )));
    }

    let coll_id = current_range.collection().clone();
    let rid = current_range.range_id();
    let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
    while Instant::now() < deadline {
        coord.sync_from_supervisor_log();
        if coord
            .catalog
            .read()
            .range(&coll_id, rid)
            .is_some_and(|range| range.epoch().value() >= new_epoch)
        {
            return Ok(new_epoch);
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    coord.apply_catalog_event(event);
    Ok(new_epoch)
}
