//! Pure automatic regional failover decision engine and seeded multi-region
//! deterministic fault simulator (ADR 0089 Step 5 Increment 2).
//!
//! Free of filesystem, clock, and network I/O so opt-in failover gating,
//! Supervisor voting quorum checks, intersecting recovery planning, post-loss
//! strict durability capacity checks, stale epoch fencing, and returning-owner
//! rejoin policies execute deterministically.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use super::failure_domain::MemberLayoutView;
use super::manual_recovery::{
    plan_manual_strict_recovery, ManualRecoveryPlan, ManualRecoveryRejection, RecoveryProbeClient,
    ReplicaCursorProbe,
};
use super::strict_durability::{ReplicaDescriptor, StrictQuorumError, StrictQuorumSpec};

/// Minimum surviving `FullDurable` non-witness data regions required to resume
/// strict cross-region writes after a regional outage.
pub const MIN_SURVIVING_STRICT_DATA_REGIONS: usize = 2;

const _: () = assert!(MIN_SURVIVING_STRICT_DATA_REGIONS == 2);

/// Opt-in configuration governing automatic regional failover and rejoin.
///
/// Defaults are fail-closed per ADR 0089 and `qualification.md`: automatic
/// regional failover is disabled outside Step 5 topologies, returning former
/// owners never steal authority back, and post-loss strict capacity is enforced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionalFailoverConfig {
    pub automatic_regional_failover_enabled: bool,
    pub allow_auto_failback_on_return: bool,
    pub require_surviving_strict_post_loss_capacity: bool,
}

impl Default for RegionalFailoverConfig {
    fn default() -> Self {
        Self {
            automatic_regional_failover_enabled: false,
            allow_auto_failback_on_return: false,
            require_surviving_strict_post_loss_capacity: true,
        }
    }
}

impl RegionalFailoverConfig {
    /// Explicit opt-in config for ADR 0089 Step 5 qualification topologies.
    pub fn enabled_for_qualification() -> Self {
        Self {
            automatic_regional_failover_enabled: true,
            ..Self::default()
        }
    }
}

/// Builds the `region -> Vec<(node_id, is_witness)>` Supervisor voter map from
/// [`MemberLayoutView`] entries (reusing [`super::failure_domain`]).
pub fn supervisor_voters_by_region_from_members(
    members: &[MemberLayoutView],
) -> BTreeMap<String, Vec<(String, bool)>> {
    let mut by_region: BTreeMap<String, Vec<(String, bool)>> = BTreeMap::new();
    for member in members {
        if !member.is_active_voter() {
            continue;
        }
        let Some(region) = member.failure_domains.region() else {
            continue;
        };
        by_region
            .entry(region.to_owned())
            .or_default()
            .push((member.node_id.clone(), member.is_witness));
    }
    for voters in by_region.values_mut() {
        voters.sort();
    }
    by_region
}

/// Outcome of evaluating automatic regional failover for one range.
pub type RegionalFailoverVerdict = Result<RegionalFailoverDecision, FailoverBlocked>;

/// Actionable decision emitted when automatic regional failover passes gates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegionalFailoverDecision {
    /// Owner region failed, recovery quorum proved across surviving `FullDurable`
    /// replicas, and post-loss strict capacity holds (`>= 2` data regions and
    /// Supervisor voting quorum). Promote in `old_epoch + 1` and resume strict.
    PromoteAndResumeStrict {
        plan: ManualRecoveryPlan,
        new_spec_regions: BTreeSet<String>,
        fenced_old_epoch: u64,
    },
    /// Surviving `FullDurable` non-witness data capacity fell below policy (e.g.,
    /// 2 data regions + 1 witness after losing 1 data region). Never silently
    /// downgrade to single-region local commits.
    HaltStrictWrites {
        reason: StrictWriteHaltReason,
        sealed_read_only_plan: Option<ManualRecoveryPlan>,
    },
    /// Current owner region survived and enough `FullDurable` data regions remain
    /// reachable to keep confirming strict writes without changing ownership.
    RetainOwnerAndContinueStrict {
        owner_id: String,
        owner_region: String,
        surviving_data_regions: BTreeSet<String>,
    },
}

/// Typed reason explaining why strict cross-region writes must halt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StrictWriteHaltReason {
    InsufficientSurvivingDataRegions {
        required_data_regions: usize,
        surviving_data_regions: BTreeSet<String>,
    },
}

impl fmt::Display for StrictWriteHaltReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InsufficientSurvivingDataRegions {
                required_data_regions,
                surviving_data_regions,
            } => write!(
                f,
                "insufficient surviving FullDurable data regions: required \
                 {required_data_regions}, surviving {} ([{}])",
                surviving_data_regions.len(),
                join_region_set(surviving_data_regions),
            ),
        }
    }
}

/// Fail-closed reason why automatic regional failover is blocked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailoverBlocked {
    DisabledByConfig,
    InvalidSupervisorVoters {
        reason: String,
    },
    NoSupervisorQuorum {
        total_voters: usize,
        surviving_voters: usize,
        required_quorum: usize,
        surviving_electable_non_witness_voters: usize,
    },
    NoPermittedSuccessor {
        permitted_owner_regions: BTreeSet<String>,
        surviving_candidate_regions: BTreeSet<String>,
    },
    RecoveryRejected(ManualRecoveryRejection),
}

impl fmt::Display for FailoverBlocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DisabledByConfig => {
                write!(
                    f,
                    "automatic regional failover is disabled by configuration"
                )
            }
            Self::InvalidSupervisorVoters { reason } => {
                write!(f, "invalid supervisor voter topology: {reason}")
            }
            Self::NoSupervisorQuorum {
                total_voters,
                surviving_voters,
                required_quorum,
                surviving_electable_non_witness_voters,
            } => write!(
                f,
                "no supervisor quorum: {surviving_voters}/{total_voters} voters survive \
                 (need {required_quorum}), {surviving_electable_non_witness_voters} non-witness"
            ),
            Self::NoPermittedSuccessor {
                permitted_owner_regions,
                surviving_candidate_regions,
            } => write!(
                f,
                "no surviving FullDurable successor in permitted regions [{}]; \
                 surviving candidates in [{}]",
                join_region_set(permitted_owner_regions),
                join_region_set(surviving_candidate_regions),
            ),
            Self::RecoveryRejected(err) => write!(f, "strict recovery rejected failover: {err}"),
        }
    }
}

impl std::error::Error for FailoverBlocked {}

/// Evaluates automatic regional failover under all ADR 0089 Step 5 gates:
/// 1. Opt-in guard (`config.automatic_regional_failover_enabled`).
/// 2. Supervisor voting quorum over non-removed regions with `>= 1` surviving
///    non-witness electable leader.
/// 3. Intersecting strict recovery via [`plan_manual_strict_recovery`] (across
///    both `current_spec` and `joint_new_spec` during membership changes)
///    restricted to `permitted_owner_regions`.
/// 4. Post-loss strict data-region capacity (`>= 1 + remote_write_regions_min`,
///    at least 2 surviving `FullDurable` non-witness data regions).
pub fn evaluate_automatic_regional_failover(
    config: &RegionalFailoverConfig,
    range_id: u64,
    old_epoch: u64,
    current_spec: &StrictQuorumSpec,
    joint_new_spec: Option<&StrictQuorumSpec>,
    permitted_owner_regions: &BTreeSet<String>,
    supervisor_voters_by_region: &BTreeMap<String, Vec<(String, bool)>>,
    removed_regions: &BTreeSet<String>,
    probe_client: &dyn RecoveryProbeClient,
) -> RegionalFailoverVerdict {
    if !config.automatic_regional_failover_enabled {
        return Err(FailoverBlocked::DisabledByConfig);
    }
    check_supervisor_quorum(supervisor_voters_by_region, removed_regions)?;
    validate_input_specs(current_spec, joint_new_spec)?;

    let target_spec = joint_new_spec.unwrap_or(current_spec);
    let required_data_regions = 1usize.saturating_add(target_spec.remote_write_regions_min);
    assert!(
        required_data_regions >= MIN_SURVIVING_STRICT_DATA_REGIONS,
        "invariant: strict cross-region durability requires >= 2 distinct data regions"
    );

    let cached_client = CachingFilteredProbeClient::new(
        current_spec,
        joint_new_spec,
        removed_regions,
        probe_client,
    );
    if !removed_regions.contains(&current_spec.owner_region) {
        return evaluate_surviving_owner_capacity(
            config,
            range_id,
            target_spec,
            required_data_regions,
            removed_regions,
            &cached_client,
        );
    }

    let plan = plan_permitted_recovery(
        range_id,
        old_epoch,
        current_spec,
        joint_new_spec,
        target_spec,
        permitted_owner_regions,
        removed_regions,
        &cached_client,
    )?;

    let target_eligible_ids: BTreeSet<&str> = target_spec
        .eligible_remote_replicas()
        .into_iter()
        .map(|r| r.node_id.as_str())
        .collect();
    let surviving_data_regions: BTreeSet<String> = plan
        .evidence
        .probed_nodes
        .iter()
        .filter(|p| {
            target_eligible_ids.contains(p.node_id.as_str())
                && p.durability_class.is_strict_data_eligible()
                && !removed_regions.contains(&p.region)
        })
        .map(|p| p.region.clone())
        .collect();

    assert!(
        !surviving_data_regions.is_empty(),
        "invariant: recovery successor belongs to a surviving FullDurable data region"
    );
    assert_eq!(
        plan.epoch_seal.old_epoch, old_epoch,
        "invariant: fence old_epoch"
    );
    assert_eq!(
        plan.epoch_seal.new_epoch,
        old_epoch + 1,
        "invariant: bump epoch by 1"
    );

    if config.require_surviving_strict_post_loss_capacity
        && surviving_data_regions.len() < required_data_regions
    {
        return Ok(RegionalFailoverDecision::HaltStrictWrites {
            reason: StrictWriteHaltReason::InsufficientSurvivingDataRegions {
                required_data_regions,
                surviving_data_regions,
            },
            sealed_read_only_plan: Some(plan),
        });
    }

    Ok(RegionalFailoverDecision::PromoteAndResumeStrict {
        plan,
        new_spec_regions: surviving_data_regions,
        fenced_old_epoch: old_epoch,
    })
}

/// Builds a validated post-failover [`StrictQuorumSpec`] for `promoted_node_id`
/// preserving `remote_write_regions_min` and recomputing safe recovery quorum.
pub fn build_post_failover_spec(
    previous_spec: &StrictQuorumSpec,
    promoted_node_id: &str,
    surviving_replicas: &[ReplicaDescriptor],
) -> Result<StrictQuorumSpec, StrictQuorumError> {
    let Some(promoted) = surviving_replicas
        .iter()
        .find(|r| r.node_id == promoted_node_id)
    else {
        return Err(StrictQuorumError::EmptyIdentifier {
            field: "promoted_node_id",
        });
    };
    if !promoted.is_strict_data_eligible() {
        return Err(StrictQuorumError::InsufficientLocalReplicas {
            required: 1,
            available: 0,
            excluded_ineligible_count: 1,
        });
    }

    let mut local_replicas = Vec::new();
    let mut remote_replicas = Vec::new();
    for replica in surviving_replicas {
        if replica.node_id == promoted.node_id {
            continue;
        }
        if replica.region == promoted.region {
            local_replicas.push(replica.clone());
        } else {
            remote_replicas.push(replica.clone());
        }
    }
    let eligible_local = local_replicas
        .iter()
        .filter(|r| r.is_strict_data_eligible())
        .count();
    let local_write_quorum = previous_spec
        .local_write_quorum
        .clamp(1, 1usize.saturating_add(eligible_local));

    let mut spec = StrictQuorumSpec {
        owner_id: promoted.node_id.clone(),
        owner_region: promoted.region.clone(),
        local_replicas,
        remote_replicas,
        local_write_quorum,
        remote_write_regions_min: previous_spec.remote_write_regions_min,
        remote_recovery_quorum_min: 1,
    };
    spec.remote_recovery_quorum_min = spec.minimum_safe_remote_recovery_quorum()?;
    spec.validate()?;
    Ok(spec)
}

/// Checks owner write admission against `request_epoch`, `local_epoch`, and
/// the highest known cluster epoch `observed_cluster_epoch`.
pub fn check_owner_write_epoch_fence(
    request_epoch: u64,
    local_epoch: u64,
    observed_cluster_epoch: u64,
) -> Result<(), &'static str> {
    if observed_cluster_epoch > local_epoch {
        return Err("local owner epoch has been superseded by a higher cluster epoch");
    }
    if request_epoch != local_epoch {
        return Err("client request epoch does not match active owner epoch");
    }
    Ok(())
}

/// Disk state presented by a returning former owner when reconnecting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReturningDiskMode {
    OriginalDisk,
    BlankDisk,
}

/// Local durable state reported by a returning former owner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturningOwnerState {
    pub node_id: String,
    pub region: String,
    pub old_epoch: u64,
    pub disk_mode: ReturningDiskMode,
    pub local_lsn: u64,
    pub tail_hash_blake3: [u8; 32],
    pub prefix_matches_active_history: bool,
}

/// Authoritative state of the active successor currently owning the range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveSuccessorState {
    pub node_id: String,
    pub region: String,
    pub current_epoch: u64,
    pub current_lsn: u64,
    pub tail_hash_blake3: [u8; 32],
}

/// Reason a returning former owner requires snapshot reseed instead of WAL catch-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReseedReason {
    BlankDisk,
    UncommittedTailAheadOfSuccessor,
    DivergedTailHash,
}

/// Sync step required before a returning replica may verify parity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReturningReplicaSyncAction {
    VerifyParityOnly {
        expected_lsn: u64,
        expected_tail_hash_blake3: [u8; 32],
    },
    CatchUpWal {
        from_node_id: String,
        after_lsn: u64,
        through_lsn: u64,
    },
    ReseedSnapshot {
        from_node_id: String,
        target_lsn: u64,
        target_tail_hash_blake3: [u8; 32],
        reason: ReseedReason,
    },
}

/// Authority disposition for a returning former owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReturnAuthorityAction {
    RemainReplica,
    EligibleForExplicitFailbackAfterVerification,
}

/// Complete rejoin verdict produced by [`evaluate_returning_owner_rejoin`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturningOwnerRejoinPlan {
    pub returning_node_id: String,
    pub active_owner_id: String,
    pub fenced_old_epoch: u64,
    pub adopted_epoch: u64,
    pub stale_epoch_fenced: bool,
    pub sync_action: ReturningReplicaSyncAction,
    pub require_parity_verification_before_quorum: bool,
    pub counts_toward_strict_quorum_immediately: bool,
    pub authority_action: ReturnAuthorityAction,
}

/// Validation error returned by [`evaluate_returning_owner_rejoin`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturningOwnerRejoinError {
    SameNodeIdentity {
        node_id: String,
    },
    InvalidEpochOrdering {
        returning_old_epoch: u64,
        active_current_epoch: u64,
    },
    BlankDiskWithNonZeroLsn {
        node_id: String,
        local_lsn: u64,
    },
}

impl fmt::Display for ReturningOwnerRejoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SameNodeIdentity { node_id } => {
                write!(f, "returning node {node_id:?} matches active successor id")
            }
            Self::InvalidEpochOrdering {
                returning_old_epoch,
                active_current_epoch,
            } => write!(
                f,
                "returning epoch {returning_old_epoch} must be strictly below \
                 active epoch {active_current_epoch}"
            ),
            Self::BlankDiskWithNonZeroLsn { node_id, local_lsn } => write!(
                f,
                "blank-disk returning node {node_id:?} reported non-zero LSN {local_lsn}"
            ),
        }
    }
}

impl std::error::Error for ReturningOwnerRejoinError {}

/// Evaluates how a returning former owner rejoins under ADR 0089 Step 5.
///
/// Always fences the stale epoch, chooses `CatchUpWal` or `ReseedSnapshot`,
/// requires parity verification before counting toward strict data quorum, and
/// returns [`ReturnAuthorityAction::RemainReplica`] unless
/// `config.allow_auto_failback_on_return` is explicitly forced `true`.
pub fn evaluate_returning_owner_rejoin(
    config: &RegionalFailoverConfig,
    returning: &ReturningOwnerState,
    active: &ActiveSuccessorState,
) -> Result<ReturningOwnerRejoinPlan, ReturningOwnerRejoinError> {
    if returning.node_id == active.node_id {
        return Err(ReturningOwnerRejoinError::SameNodeIdentity {
            node_id: returning.node_id.clone(),
        });
    }
    if returning.old_epoch >= active.current_epoch {
        return Err(ReturningOwnerRejoinError::InvalidEpochOrdering {
            returning_old_epoch: returning.old_epoch,
            active_current_epoch: active.current_epoch,
        });
    }
    if returning.disk_mode == ReturningDiskMode::BlankDisk && returning.local_lsn != 0 {
        return Err(ReturningOwnerRejoinError::BlankDiskWithNonZeroLsn {
            node_id: returning.node_id.clone(),
            local_lsn: returning.local_lsn,
        });
    }

    let sync_action = select_returning_sync_action(returning, active);
    let authority_action = if config.allow_auto_failback_on_return {
        ReturnAuthorityAction::EligibleForExplicitFailbackAfterVerification
    } else {
        ReturnAuthorityAction::RemainReplica
    };
    let plan = ReturningOwnerRejoinPlan {
        returning_node_id: returning.node_id.clone(),
        active_owner_id: active.node_id.clone(),
        fenced_old_epoch: returning.old_epoch,
        adopted_epoch: active.current_epoch,
        stale_epoch_fenced: true,
        sync_action,
        require_parity_verification_before_quorum: true,
        counts_toward_strict_quorum_immediately: false,
        authority_action,
    };

    assert!(plan.stale_epoch_fenced, "invariant: returning owner fenced");
    assert!(
        plan.adopted_epoch > plan.fenced_old_epoch,
        "invariant: adopted epoch strictly exceeds fenced epoch"
    );
    assert!(
        plan.require_parity_verification_before_quorum
            && !plan.counts_toward_strict_quorum_immediately,
        "invariant: parity verification precedes strict quorum admission"
    );
    if !config.allow_auto_failback_on_return {
        assert_eq!(
            plan.authority_action,
            ReturnAuthorityAction::RemainReplica,
            "invariant: return alone never transfers authority back"
        );
    }
    Ok(plan)
}

/// Verifies a rejoined replica matches active epoch, LSN, BLAKE3 tail hash,
/// gap-free WAL invariant, and monotonic op-dedup floor before quorum admission.
pub fn verify_rejoined_replica_parity(
    rejoined_epoch: u64,
    rejoined_lsn: u64,
    rejoined_tail_hash: [u8; 32],
    rejoined_gap_free: bool,
    rejoined_dedup_floor_ts_ms: u64,
    active_epoch: u64,
    active_lsn: u64,
    active_tail_hash: [u8; 32],
    active_dedup_floor_ts_ms: u64,
) -> Result<(), String> {
    if !rejoined_gap_free {
        return Err("rejoined replica WAL is not gap-free".to_owned());
    }
    if rejoined_epoch != active_epoch {
        return Err(format!(
            "rejoined epoch {rejoined_epoch} != active epoch {active_epoch}"
        ));
    }
    if rejoined_lsn != active_lsn {
        return Err(format!(
            "rejoined LSN {rejoined_lsn} != active LSN {active_lsn}"
        ));
    }
    if rejoined_tail_hash != active_tail_hash {
        return Err("rejoined BLAKE3 tail hash differs from active successor".to_owned());
    }
    if rejoined_dedup_floor_ts_ms < active_dedup_floor_ts_ms {
        return Err(format!(
            "rejoined dedup floor {rejoined_dedup_floor_ts_ms} < active floor \
             {active_dedup_floor_ts_ms}"
        ));
    }
    Ok(())
}

fn select_returning_sync_action(
    returning: &ReturningOwnerState,
    active: &ActiveSuccessorState,
) -> ReturningReplicaSyncAction {
    let reseed = |reason| ReturningReplicaSyncAction::ReseedSnapshot {
        from_node_id: active.node_id.clone(),
        target_lsn: active.current_lsn,
        target_tail_hash_blake3: active.tail_hash_blake3,
        reason,
    };
    if returning.disk_mode == ReturningDiskMode::BlankDisk {
        return reseed(ReseedReason::BlankDisk);
    }
    if returning.local_lsn > active.current_lsn {
        return reseed(ReseedReason::UncommittedTailAheadOfSuccessor);
    }
    if !returning.prefix_matches_active_history
        || (returning.local_lsn == active.current_lsn
            && returning.tail_hash_blake3 != active.tail_hash_blake3)
    {
        return reseed(ReseedReason::DivergedTailHash);
    }
    if returning.local_lsn < active.current_lsn {
        return ReturningReplicaSyncAction::CatchUpWal {
            from_node_id: active.node_id.clone(),
            after_lsn: returning.local_lsn,
            through_lsn: active.current_lsn,
        };
    }
    ReturningReplicaSyncAction::VerifyParityOnly {
        expected_lsn: active.current_lsn,
        expected_tail_hash_blake3: active.tail_hash_blake3,
    }
}

fn check_supervisor_quorum(
    supervisor_voters_by_region: &BTreeMap<String, Vec<(String, bool)>>,
    removed_regions: &BTreeSet<String>,
) -> Result<(), FailoverBlocked> {
    let mut seen_voters: BTreeSet<&str> = BTreeSet::new();
    let mut total_voters = 0usize;
    let mut surviving_voters = 0usize;
    let mut surviving_non_witness = 0usize;

    for (region, voters) in supervisor_voters_by_region {
        if region.trim().is_empty() {
            return Err(FailoverBlocked::InvalidSupervisorVoters {
                reason: "supervisor voter map contains empty region key".to_owned(),
            });
        }
        let region_removed = removed_regions.contains(region);
        for (node_id, is_witness) in voters {
            if node_id.trim().is_empty() {
                return Err(FailoverBlocked::InvalidSupervisorVoters {
                    reason: format!("region {region:?} contains empty voter node_id"),
                });
            }
            if !seen_voters.insert(node_id.as_str()) {
                return Err(FailoverBlocked::InvalidSupervisorVoters {
                    reason: format!("duplicate supervisor voter node_id {node_id:?}"),
                });
            }
            total_voters += 1;
            if !region_removed {
                surviving_voters += 1;
                if !is_witness {
                    surviving_non_witness += 1;
                }
            }
        }
    }

    let required_quorum = if total_voters == 0 {
        1
    } else {
        let req = total_voters.saturating_add(1).div_ceil(2);
        assert!(
            req.saturating_mul(2) > total_voters,
            "invariant: strict majority"
        );
        assert!(
            (req - 1).saturating_mul(2) <= total_voters,
            "invariant: minimal majority"
        );
        req
    };

    if total_voters == 0 || surviving_voters < required_quorum || surviving_non_witness == 0 {
        return Err(FailoverBlocked::NoSupervisorQuorum {
            total_voters,
            surviving_voters,
            required_quorum,
            surviving_electable_non_witness_voters: surviving_non_witness,
        });
    }
    Ok(())
}

fn validate_input_specs(
    current_spec: &StrictQuorumSpec,
    joint_new_spec: Option<&StrictQuorumSpec>,
) -> Result<(), FailoverBlocked> {
    current_spec.validate().map_err(|error| {
        FailoverBlocked::RecoveryRejected(ManualRecoveryRejection::InvalidQuorumSpec {
            spec_label: "old_spec",
            error,
        })
    })?;
    if let Some(new_spec) = joint_new_spec {
        new_spec.validate().map_err(|error| {
            FailoverBlocked::RecoveryRejected(ManualRecoveryRejection::InvalidQuorumSpec {
                spec_label: "joint_new_spec",
                error,
            })
        })?;
    }
    Ok(())
}

fn evaluate_surviving_owner_capacity(
    config: &RegionalFailoverConfig,
    range_id: u64,
    target_spec: &StrictQuorumSpec,
    required_data_regions: usize,
    removed_regions: &BTreeSet<String>,
    probe_client: &dyn RecoveryProbeClient,
) -> RegionalFailoverVerdict {
    let mut surviving_data_regions = BTreeSet::new();
    if !removed_regions.contains(&target_spec.owner_region) {
        surviving_data_regions.insert(target_spec.owner_region.clone());
    }
    for replica in target_spec.eligible_remote_replicas() {
        if removed_regions.contains(&replica.region) {
            continue;
        }
        let Ok(probe) = probe_client.probe_replica(&replica.node_id, range_id) else {
            continue;
        };
        if probe.node_id == replica.node_id
            && probe.region == replica.region
            && probe.durability_class.is_strict_data_eligible()
            && probe.gap_free
        {
            surviving_data_regions.insert(probe.region);
        }
    }
    if config.require_surviving_strict_post_loss_capacity
        && surviving_data_regions.len() < required_data_regions
    {
        return Ok(RegionalFailoverDecision::HaltStrictWrites {
            reason: StrictWriteHaltReason::InsufficientSurvivingDataRegions {
                required_data_regions,
                surviving_data_regions,
            },
            sealed_read_only_plan: None,
        });
    }
    Ok(RegionalFailoverDecision::RetainOwnerAndContinueStrict {
        owner_id: target_spec.owner_id.clone(),
        owner_region: target_spec.owner_region.clone(),
        surviving_data_regions,
    })
}

fn plan_permitted_recovery(
    range_id: u64,
    old_epoch: u64,
    current_spec: &StrictQuorumSpec,
    joint_new_spec: Option<&StrictQuorumSpec>,
    target_spec: &StrictQuorumSpec,
    permitted_owner_regions: &BTreeSet<String>,
    removed_regions: &BTreeSet<String>,
    cached_client: &CachingFilteredProbeClient<'_>,
) -> Result<ManualRecoveryPlan, FailoverBlocked> {
    let initial = plan_manual_strict_recovery(
        range_id,
        old_epoch,
        current_spec,
        joint_new_spec,
        None,
        cached_client,
    )
    .map_err(FailoverBlocked::RecoveryRejected)?;

    let initial_succ = initial
        .evidence
        .probed_nodes
        .iter()
        .find(|p| p.node_id == initial.epoch_seal.successor_node_id)
        .expect("invariant: selected successor must appear in probed evidence");
    if permitted_owner_regions.contains(&initial_succ.region)
        && !removed_regions.contains(&initial_succ.region)
    {
        return Ok(initial);
    }

    let eligible_ids: BTreeSet<&str> = target_spec
        .eligible_remote_replicas()
        .into_iter()
        .map(|r| r.node_id.as_str())
        .collect();
    let candidates: Vec<&ReplicaCursorProbe> = initial
        .evidence
        .probed_nodes
        .iter()
        .filter(|p| {
            eligible_ids.contains(p.node_id.as_str()) && !removed_regions.contains(&p.region)
        })
        .collect();
    let surviving_candidate_regions = candidates.iter().map(|p| p.region.clone()).collect();

    let Some(best) = candidates
        .into_iter()
        .filter(|p| permitted_owner_regions.contains(&p.region))
        .max_by(|l, r| {
            l.term
                .cmp(&r.term)
                .then_with(|| l.durable_lsn.cmp(&r.durable_lsn))
                .then_with(|| l.applied_lsn.cmp(&r.applied_lsn))
                .then_with(|| r.node_id.cmp(&l.node_id))
        })
    else {
        return Err(FailoverBlocked::NoPermittedSuccessor {
            permitted_owner_regions: permitted_owner_regions.clone(),
            surviving_candidate_regions,
        });
    };

    plan_manual_strict_recovery(
        range_id,
        old_epoch,
        current_spec,
        joint_new_spec,
        Some(&best.node_id),
        cached_client,
    )
    .map_err(FailoverBlocked::RecoveryRejected)
}

struct CachingFilteredProbeClient<'a> {
    node_regions: BTreeMap<String, String>,
    removed_regions: &'a BTreeSet<String>,
    inner: &'a dyn RecoveryProbeClient,
    cache: RefCell<BTreeMap<String, Result<ReplicaCursorProbe, String>>>,
}

impl<'a> CachingFilteredProbeClient<'a> {
    fn new(
        current_spec: &StrictQuorumSpec,
        joint_new_spec: Option<&StrictQuorumSpec>,
        removed_regions: &'a BTreeSet<String>,
        inner: &'a dyn RecoveryProbeClient,
    ) -> Self {
        let mut node_regions = BTreeMap::new();
        for spec in std::iter::once(current_spec).chain(joint_new_spec) {
            node_regions.insert(spec.owner_id.clone(), spec.owner_region.clone());
            for r in spec
                .local_replicas
                .iter()
                .chain(spec.remote_replicas.iter())
            {
                node_regions.insert(r.node_id.clone(), r.region.clone());
            }
        }
        Self {
            node_regions,
            removed_regions,
            inner,
            cache: RefCell::new(BTreeMap::new()),
        }
    }
}

impl RecoveryProbeClient for CachingFilteredProbeClient<'_> {
    fn probe_replica(&self, node_id: &str, range_id: u64) -> Result<ReplicaCursorProbe, String> {
        if let Some(region) = self
            .node_regions
            .get(node_id)
            .filter(|r| self.removed_regions.contains(r.as_str()))
        {
            return Err(format!("region {region:?} is removed"));
        }
        if let Some(cached) = self.cache.borrow().get(node_id) {
            return cached.clone();
        }
        let result = self.inner.probe_replica(node_id, range_id);
        self.cache
            .borrow_mut()
            .insert(node_id.to_owned(), result.clone());
        result
    }
}

fn join_region_set(regions: &BTreeSet<String>) -> String {
    regions
        .iter()
        .map(String::as_str)
        .collect::<Vec<&str>>()
        .join(", ")
}

#[cfg(test)]
mod tests;
