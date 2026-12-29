//! Safe control-plane voter reconfiguration state machine and regional
//! voting-vs-data survival evaluator (ADR 0052, ADR 0089 Step 5).
//!
//! Pure deterministic state machine (no I/O, clock, or network) enforcing:
//! - Single-server voter changes (`+/- 1`) gated by learner catch-up and commit
//!   serialization;
//! - Two-phase Raft Joint Consensus (`C_old -> C_old,new -> C_new`) for atomic
//!   replacements without split-brain;
//! - Witness exclusion from leader election and `FullDurable` data capacity;
//! - Post-loss two-condition regional survival evaluation (voting quorum AND
//!   `>= 2` surviving `FullDurable` non-witness data regions).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use super::failure_domain::{FailureDomainMap, FAILURE_DOMAIN_KEY_REGION};
use crate::replication::election::{
    quorum_threshold as election_quorum_threshold, Member as ElectionMember,
    MemberKind as ElectionMemberKind, VotingState as ElectionVotingState,
};

/// Minimum surviving regions holding active `FullDurable` non-witness data
/// copies required to continue strict cross-region writes (ADR 0089).
pub const MIN_STRICT_DATA_REGIONS: usize = 2;

/// Minimum distinct regions required to survive any single-region outage while
/// retaining both Supervisor voting quorum and strict data capacity (ADR 0089).
pub const MIN_SINGLE_REGION_SURVIVAL_REGIONS: usize = 3;

const _: () = assert!(MIN_STRICT_DATA_REGIONS == 2);
const _: () = assert!(MIN_SINGLE_REGION_SURVIVAL_REGIONS == 3);
const _: () = assert!(MIN_SINGLE_REGION_SURVIVAL_REGIONS > MIN_STRICT_DATA_REGIONS);

// --- Voter membership & active configuration ---

/// One member in a Supervisor control-plane voter configuration.
///
/// - `is_witness == true`: Supervisor voting ONLY (never leader or data).
/// - `catching_up == true`: non-voting learner catching up before promotion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterMember {
    pub node_id: String,
    pub region: String,
    pub is_witness: bool,
    pub catching_up: bool,
}

impl VoterMember {
    pub fn data_voter(node_id: impl Into<String>, region: impl Into<String>) -> Self {
        Self::make(node_id.into(), region.into(), false, false)
    }

    pub fn witness_voter(node_id: impl Into<String>, region: impl Into<String>) -> Self {
        Self::make(node_id.into(), region.into(), true, false)
    }

    pub fn learner(
        node_id: impl Into<String>,
        region: impl Into<String>,
        is_witness: bool,
    ) -> Self {
        Self::make(node_id.into(), region.into(), is_witness, true)
    }

    /// Build from a [`FailureDomainMap`], failing closed if `region` is absent.
    pub fn from_failure_domains(
        node_id: impl Into<String>,
        domains: &FailureDomainMap,
        is_witness: bool,
        catching_up: bool,
    ) -> Result<Self, VoterReconfigError> {
        let node_id = node_id.into();
        let region = extract_region_from_domains(&node_id, domains)?;
        Ok(Self::make(node_id, region, is_witness, catching_up))
    }

    fn make(node_id: String, region: String, is_witness: bool, catching_up: bool) -> Self {
        Self {
            node_id,
            region,
            is_witness,
            catching_up,
        }
    }

    pub fn is_active_voter(&self) -> bool {
        !self.catching_up
    }

    /// Witnesses and `catching_up` learners can NEVER become leaders.
    pub fn is_electable_leader(&self) -> bool {
        !self.is_witness && !self.catching_up
    }

    pub fn to_election_member(&self) -> ElectionMember {
        let kind = if self.is_witness {
            ElectionMemberKind::Witness
        } else {
            ElectionMemberKind::Data
        };
        let state = if self.catching_up {
            ElectionVotingState::CatchingUp
        } else {
            ElectionVotingState::Voting
        };
        ElectionMember {
            id: self.node_id.clone(),
            kind,
            state,
        }
    }
}

/// Active control-plane voter configuration (`Single` or Raft `Joint` `C_{old,new}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoterConfig {
    Single(BTreeMap<String, VoterMember>),
    Joint {
        old_voters: BTreeMap<String, VoterMember>,
        new_voters: BTreeMap<String, VoterMember>,
    },
}

impl VoterConfig {
    pub fn single_from_members(
        members: impl IntoIterator<Item = VoterMember>,
    ) -> Result<Self, VoterReconfigError> {
        let mut voters = BTreeMap::new();
        for member in members {
            validate_member_fields(&member.node_id, &member)?;
            if voters.contains_key(&member.node_id) {
                return Err(invalid_member(member.node_id, "duplicate voter node_id"));
            }
            voters.insert(member.node_id.clone(), member);
        }
        let config = Self::Single(voters);
        config.verify_quorum_intersection()?;
        Ok(config)
    }

    /// Strict majority `> voters / 2` (excluding `catching_up` learners); for
    /// `Joint`, requires **BOTH** strict majority of `old_voters` AND `new_voters`.
    pub fn has_voting_quorum(&self, acked_node_ids: &BTreeSet<String>) -> bool {
        self.all_sets(|voters| voter_set_has_majority(voters, acked_node_ids))
    }

    /// Prove every pair of voting quorums intersects (and during `Joint`, every
    /// joint quorum intersects both `old` and `new` quorums).
    pub fn verify_quorum_intersection(&self) -> Result<(), VoterReconfigError> {
        match self {
            Self::Single(voters) => {
                validate_voter_set(voters)?;
                verify_single_set_quorum_intersection(voters);
            }
            Self::Joint {
                old_voters,
                new_voters,
            } => {
                validate_voter_set(old_voters)?;
                validate_voter_set(new_voters)?;
                verify_joint_set_quorum_intersection(self, old_voters, new_voters);
            }
        }
        Ok(())
    }

    /// Witnesses and `catching_up` learners can NEVER become proposal leaders.
    pub fn is_electable_leader(&self, node_id: &str) -> bool {
        !self.is_witness(node_id) && self.any_member(node_id, VoterMember::is_electable_leader)
    }

    pub fn is_witness(&self, node_id: &str) -> bool {
        self.any_member(node_id, |m| m.is_witness)
    }

    pub fn active_voter_ids(&self) -> BTreeSet<String> {
        self.collect_union(active_voter_ids_in_set)
    }

    pub fn surviving_voters_after_region_loss(
        &self,
        removed_regions: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        self.collect_union(|voters| surviving_voter_ids_in_set(voters, removed_regions))
    }

    pub fn has_surviving_voting_quorum(&self, removed_regions: &BTreeSet<String>) -> bool {
        let quorum_holds = self.all_sets(|voters| {
            voter_set_has_majority(voters, &surviving_voter_ids_in_set(voters, removed_regions))
        });
        quorum_holds
            && self
                .surviving_voters_after_region_loss(removed_regions)
                .iter()
                .any(|id| self.is_electable_leader(id))
    }

    fn all_sets(&self, pred: impl Fn(&BTreeMap<String, VoterMember>) -> bool) -> bool {
        match self {
            Self::Single(voters) => pred(voters),
            Self::Joint {
                old_voters,
                new_voters,
            } => pred(old_voters) && pred(new_voters),
        }
    }

    fn any_member(&self, node_id: &str, pred: impl Fn(&VoterMember) -> bool) -> bool {
        match self {
            Self::Single(voters) => voters.get(node_id).is_some_and(pred),
            Self::Joint {
                old_voters,
                new_voters,
            } => {
                old_voters.get(node_id).is_some_and(&pred)
                    || new_voters.get(node_id).is_some_and(pred)
            }
        }
    }

    fn collect_union(
        &self,
        extract: impl Fn(&BTreeMap<String, VoterMember>) -> BTreeSet<String>,
    ) -> BTreeSet<String> {
        match self {
            Self::Single(voters) => extract(voters),
            Self::Joint {
                old_voters,
                new_voters,
            } => extract(old_voters)
                .union(&extract(new_voters))
                .cloned()
                .collect(),
        }
    }
}

// --- Reconfiguration state machine ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoterReconfigPhase {
    Stable,
    JointPendingCommit,
    JointCommitted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct VoterReconfigPolicy {
    pub require_odd_voters: bool,
    pub require_single_region_survival: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoterReconfigTransition {
    AddSingleVoter {
        node_id: String,
    },
    RemoveSingleVoter {
        node_id: String,
    },
    ReplaceJoint {
        new_voters: BTreeMap<String, VoterMember>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoterReconfigWarning {
    EvenVoterCountWarning { voter_count: usize },
}

impl fmt::Display for VoterReconfigWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EvenVoterCountWarning { voter_count } => {
                write!(
                    f,
                    "even active voter count ({voter_count}); prefer odd steady state"
                )
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoterReconfigError {
    ConcurrentReconfigInFlight {
        config_index: u64,
        committed_index: u64,
        phase: VoterReconfigPhase,
    },
    LearnerNotCaughtUp {
        node_id: String,
    },
    ZeroVoters,
    WitnessOnlyCluster,
    EvenVoterCount {
        voter_count: usize,
    },
    LeaderNotInNewConfig {
        leader_id: String,
        config_index: u64,
    },
    CannotSurviveSingleRegionLoss {
        voter_regions: usize,
        failing_region: Option<String>,
    },
    InvalidMember {
        node_id: String,
        reason: String,
    },
    MissingRegion {
        node_id: String,
    },
    InsufficientQuorum,
    CandidateNotElectable {
        node_id: String,
    },
    InvalidTransition {
        reason: String,
    },
}

impl fmt::Display for VoterReconfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConcurrentReconfigInFlight {
                config_index,
                committed_index,
                phase,
            } => write!(
                f,
                "reconfig in flight (cfg={config_index}, committed={committed_index}, {phase:?})"
            ),
            Self::LearnerNotCaughtUp { node_id } => {
                write!(f, "learner {node_id:?} not caught up before promotion")
            }
            Self::ZeroVoters => write!(f, "voter config has zero active voters"),
            Self::WitnessOnlyCluster => write!(f, "voter config cannot be witness-only"),
            Self::EvenVoterCount { voter_count } => {
                write!(f, "even voter count ({voter_count}) rejected by policy")
            }
            Self::LeaderNotInNewConfig {
                leader_id,
                config_index,
            } => {
                write!(
                    f,
                    "leader {leader_id:?} excluded from config {config_index}"
                )
            }
            Self::CannotSurviveSingleRegionLoss {
                voter_regions,
                failing_region: Some(r),
            } => {
                write!(f, "{voter_regions}-region voters lose quorum without {r:?}")
            }
            Self::CannotSurviveSingleRegionLoss {
                voter_regions,
                failing_region: None,
            } => write!(
                f,
                "single-region survival requires >= {MIN_SINGLE_REGION_SURVIVAL_REGIONS} \
                 voter regions (found {voter_regions})"
            ),
            Self::InvalidMember { node_id, reason } => write!(f, "invalid {node_id:?}: {reason}"),
            Self::MissingRegion { node_id } => {
                write!(f, "{node_id:?} missing label {FAILURE_DOMAIN_KEY_REGION:?}")
            }
            Self::InsufficientQuorum => write!(f, "acks do not satisfy voting quorum"),
            Self::CandidateNotElectable { node_id } => {
                write!(f, "candidate {node_id:?} is not electable")
            }
            Self::InvalidTransition { reason } => write!(f, "invalid transition: {reason}"),
        }
    }
}

impl std::error::Error for VoterReconfigError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconfigProposalOutcome {
    pub config_index: u64,
    pub phase: VoterReconfigPhase,
    pub active_config: VoterConfig,
    pub warnings: Vec<VoterReconfigWarning>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconfigCommitOutcome {
    pub committed_index: u64,
    pub phase: VoterReconfigPhase,
    pub leader_step_down: Option<String>,
}

/// Pure Raft-style control-plane voter reconfiguration state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterReconfigMachine {
    active_config: VoterConfig,
    last_committed_config: VoterConfig,
    config_index: u64,
    committed_index: u64,
    last_committed_config_index: u64,
    phase: VoterReconfigPhase,
    pending_learners: BTreeMap<String, VoterMember>,
    current_leader: Option<String>,
    policy: VoterReconfigPolicy,
}

impl VoterReconfigMachine {
    pub fn new(
        initial_voters: BTreeMap<String, VoterMember>,
        initial_index: u64,
        policy: VoterReconfigPolicy,
    ) -> Result<Self, VoterReconfigError> {
        validate_target_voter_set(&initial_voters, policy)?;
        let cfg = VoterConfig::Single(initial_voters);
        Self::recover_from_durable_state(cfg, initial_index, None, policy)
    }

    pub fn recover_from_durable_state(
        committed_config: VoterConfig,
        committed_index: u64,
        uncommitted_entry: Option<(u64, VoterConfig)>,
        policy: VoterReconfigPolicy,
    ) -> Result<Self, VoterReconfigError> {
        committed_config.verify_quorum_intersection()?;
        let (active_config, config_index, committed) = match uncommitted_entry {
            Some((idx, cfg)) => {
                if idx <= committed_index {
                    return Err(invalid_transition(
                        "uncommitted index must exceed committed",
                    ));
                }
                cfg.verify_quorum_intersection()?;
                (cfg, idx, false)
            }
            None => (committed_config.clone(), committed_index, true),
        };
        let phase = phase_for_config(&active_config, committed);
        Ok(Self {
            active_config,
            last_committed_config: committed_config,
            config_index,
            committed_index,
            last_committed_config_index: committed_index,
            phase,
            pending_learners: BTreeMap::new(),
            current_leader: None,
            policy,
        })
    }

    pub fn active_config(&self) -> &VoterConfig {
        &self.active_config
    }

    pub fn config_index(&self) -> u64 {
        self.config_index
    }

    pub fn committed_index(&self) -> u64 {
        self.committed_index
    }

    pub fn phase(&self) -> VoterReconfigPhase {
        self.phase
    }

    pub fn pending_learners(&self) -> &BTreeMap<String, VoterMember> {
        &self.pending_learners
    }

    pub fn current_leader(&self) -> Option<&str> {
        self.current_leader.as_deref()
    }

    pub fn has_in_flight_reconfig(&self) -> bool {
        self.committed_index < self.config_index || self.phase != VoterReconfigPhase::Stable
    }

    pub fn elect_leader(
        &mut self,
        candidate_id: &str,
        vote_acks: &BTreeSet<String>,
    ) -> Result<(), VoterReconfigError> {
        if !self.active_config.is_electable_leader(candidate_id) {
            return Err(VoterReconfigError::CandidateNotElectable {
                node_id: candidate_id.to_owned(),
            });
        }
        if !self.active_config.has_voting_quorum(vote_acks) {
            return Err(VoterReconfigError::InsufficientQuorum);
        }
        self.current_leader = Some(candidate_id.to_owned());
        Ok(())
    }

    pub fn verify_leader_in_config(&self, leader_id: &str) -> Result<(), VoterReconfigError> {
        if !self.active_config.is_electable_leader(leader_id) {
            return Err(VoterReconfigError::LeaderNotInNewConfig {
                leader_id: leader_id.to_owned(),
                config_index: self.config_index,
            });
        }
        Ok(())
    }

    pub fn register_learner(&mut self, learner: VoterMember) -> Result<(), VoterReconfigError> {
        validate_member_fields(&learner.node_id, &learner)?;
        if self
            .active_config
            .active_voter_ids()
            .contains(&learner.node_id)
        {
            return Err(invalid_member(learner.node_id, "already an active voter"));
        }
        self.pending_learners
            .insert(learner.node_id.clone(), learner);
        Ok(())
    }

    pub fn mark_learner_caught_up(&mut self, node_id: &str) -> Result<(), VoterReconfigError> {
        let Some(learner) = self.pending_learners.get_mut(node_id) else {
            return Err(invalid_member(node_id.to_owned(), "learner not registered"));
        };
        learner.catching_up = false;
        Ok(())
    }

    pub fn propose_as_leader(
        &mut self,
        leader_id: &str,
        transition: VoterReconfigTransition,
    ) -> Result<ReconfigProposalOutcome, VoterReconfigError> {
        self.verify_leader_in_config(leader_id)?;
        self.propose(transition)
    }

    pub fn propose(
        &mut self,
        transition: VoterReconfigTransition,
    ) -> Result<ReconfigProposalOutcome, VoterReconfigError> {
        let VoterConfig::Single(old_voters) = &self.active_config else {
            return Err(self.in_flight_err());
        };
        if self.has_in_flight_reconfig() {
            return Err(self.in_flight_err());
        }
        let old_voters = old_voters.clone();
        let next = match transition {
            VoterReconfigTransition::ReplaceJoint { new_voters } => {
                return self.propose_replace_joint(old_voters, new_voters);
            }
            VoterReconfigTransition::AddSingleVoter { node_id } => {
                if old_voters
                    .get(&node_id)
                    .is_some_and(VoterMember::is_active_voter)
                {
                    return Err(invalid_member(node_id, "already an active voter"));
                }
                let learner = self.require_caught_up_learner(&node_id)?.clone();
                let mut next = old_voters.clone();
                next.insert(learner.node_id.clone(), learner);
                next
            }
            VoterReconfigTransition::RemoveSingleVoter { node_id } => {
                if !old_voters.contains_key(&node_id) {
                    return Err(invalid_member(node_id, "voter not in active config"));
                }
                let mut next = old_voters.clone();
                next.remove(&node_id);
                next
            }
        };
        let warnings = validate_target_voter_set(&next, self.policy)?;
        assert_single_step_cross_quorum_intersection(&old_voters, &next);
        self.append_config(
            VoterConfig::Single(next),
            VoterReconfigPhase::Stable,
            warnings,
        )
    }

    pub fn commit_config(
        &mut self,
        index: u64,
        acked_node_ids: &BTreeSet<String>,
    ) -> Result<ReconfigCommitOutcome, VoterReconfigError> {
        if index < self.committed_index {
            return Err(invalid_transition("commit index regressed below committed"));
        }
        if index == self.committed_index {
            return Ok(ReconfigCommitOutcome {
                committed_index: self.committed_index,
                phase: self.phase,
                leader_step_down: None,
            });
        }
        if index > self.config_index {
            return Err(invalid_transition(
                "commit index exceeds active config index",
            ));
        }
        if !self.active_config.has_voting_quorum(acked_node_ids) {
            return Err(VoterReconfigError::InsufficientQuorum);
        }

        self.committed_index = index;
        let mut leader_step_down = None;
        if self.committed_index == self.config_index {
            self.last_committed_config = self.active_config.clone();
            self.last_committed_config_index = self.config_index;
            if self.phase == VoterReconfigPhase::JointPendingCommit {
                self.phase = VoterReconfigPhase::JointCommitted;
            } else {
                let active = self.active_config.active_voter_ids();
                self.pending_learners.retain(|id, _| !active.contains(id));
                leader_step_down = self.step_down_if_excluded();
            }
        }
        Ok(ReconfigCommitOutcome {
            committed_index: self.committed_index,
            phase: self.phase,
            leader_step_down,
        })
    }

    pub fn finalize_joint_to_new(&mut self) -> Result<ReconfigProposalOutcome, VoterReconfigError> {
        if self.phase == VoterReconfigPhase::JointPendingCommit
            || self.committed_index < self.config_index
        {
            return Err(self.in_flight_err());
        }
        let VoterConfig::Joint { new_voters, .. } = &self.active_config else {
            return Err(invalid_transition("no committed joint config to finalize"));
        };
        let new_voters = new_voters.clone();
        let warnings = validate_target_voter_set(&new_voters, self.policy)?;
        self.append_config(
            VoterConfig::Single(new_voters),
            VoterReconfigPhase::Stable,
            warnings,
        )
    }

    pub fn rollback_uncommitted(&mut self) -> Result<VoterConfig, VoterReconfigError> {
        if self.committed_index >= self.config_index {
            return Err(invalid_transition("cannot roll back committed config"));
        }
        self.active_config = self.last_committed_config.clone();
        self.config_index = self.last_committed_config_index;
        self.phase = phase_for_config(&self.active_config, true);
        self.active_config
            .verify_quorum_intersection()
            .expect("invariant: committed config preserves quorum intersection");
        self.step_down_if_excluded();
        Ok(self.active_config.clone())
    }

    fn step_down_if_excluded(&mut self) -> Option<String> {
        let excluded = self
            .current_leader
            .as_deref()
            .is_some_and(|id| !self.active_config.is_electable_leader(id));
        if excluded {
            self.current_leader.take()
        } else {
            None
        }
    }

    fn in_flight_err(&self) -> VoterReconfigError {
        VoterReconfigError::ConcurrentReconfigInFlight {
            config_index: self.config_index,
            committed_index: self.committed_index,
            phase: self.phase,
        }
    }

    fn require_caught_up_learner(&self, node_id: &str) -> Result<&VoterMember, VoterReconfigError> {
        match self.pending_learners.get(node_id) {
            Some(learner) if !learner.catching_up => Ok(learner),
            _ => Err(VoterReconfigError::LearnerNotCaughtUp {
                node_id: node_id.to_owned(),
            }),
        }
    }

    fn propose_replace_joint(
        &mut self,
        old_voters: BTreeMap<String, VoterMember>,
        new_voters: BTreeMap<String, VoterMember>,
    ) -> Result<ReconfigProposalOutcome, VoterReconfigError> {
        for (key, member) in &new_voters {
            validate_member_fields(key, member)?;
            if member.catching_up {
                return Err(VoterReconfigError::LearnerNotCaughtUp {
                    node_id: member.node_id.clone(),
                });
            }
            if !old_voters
                .get(key)
                .is_some_and(VoterMember::is_active_voter)
            {
                let learner = self.require_caught_up_learner(key)?;
                if learner.region != member.region || learner.is_witness != member.is_witness {
                    return Err(invalid_member(
                        member.node_id.clone(),
                        "promoted member must match learner region and role",
                    ));
                }
            }
        }
        let warnings = validate_target_voter_set(&new_voters, self.policy)?;
        let joint = VoterConfig::Joint {
            old_voters,
            new_voters,
        };
        self.append_config(joint, VoterReconfigPhase::JointPendingCommit, warnings)
    }

    fn append_config(
        &mut self,
        next_config: VoterConfig,
        phase: VoterReconfigPhase,
        warnings: Vec<VoterReconfigWarning>,
    ) -> Result<ReconfigProposalOutcome, VoterReconfigError> {
        next_config.verify_quorum_intersection()?;
        self.config_index = self
            .config_index
            .max(self.committed_index)
            .checked_add(1)
            .expect("invariant: config_index must not overflow u64");
        self.active_config = next_config.clone();
        self.phase = phase;
        Ok(ReconfigProposalOutcome {
            config_index: self.config_index,
            phase,
            active_config: next_config,
            warnings,
        })
    }
}

// --- Regional post-loss voting vs. data capacity evaluator (ADR 0089) ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataReplicaDurability {
    FullDurable,
    Witness,
    Archive,
    Relay,
    InMemory,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionalDataMember {
    pub node_id: String,
    pub region: String,
    pub durability: DataReplicaDurability,
    pub is_witness: bool,
    pub is_active: bool,
}

impl RegionalDataMember {
    pub fn full_durable(node_id: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            region: region.into(),
            durability: DataReplicaDurability::FullDurable,
            is_witness: false,
            is_active: true,
        }
    }

    pub fn from_failure_domains(
        node_id: impl Into<String>,
        domains: &FailureDomainMap,
        durability: DataReplicaDurability,
        is_witness: bool,
        is_active: bool,
    ) -> Result<Self, VoterReconfigError> {
        let node_id = node_id.into();
        let region = extract_region_from_domains(&node_id, domains)?;
        Ok(Self {
            node_id,
            region,
            durability,
            is_witness,
            is_active,
        })
    }

    pub fn is_eligible_strict_data_copy(&self) -> bool {
        self.is_active
            && !self.is_witness
            && matches!(self.durability, DataReplicaDurability::FullDurable)
            && !self.region.trim().is_empty()
    }
}

pub fn group_regional_data_members(
    members: &[RegionalDataMember],
) -> BTreeMap<String, Vec<RegionalDataMember>> {
    let mut by_region: BTreeMap<String, Vec<RegionalDataMember>> = BTreeMap::new();
    for member in members {
        by_region
            .entry(member.region.clone())
            .or_default()
            .push(member.clone());
    }
    by_region
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StrictHaltReason {
    NoVotingQuorum,
    InsufficientDataRegions { surviving_data_regions: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StrictWritesVerdict {
    ResumeStrict,
    HaltStrictWrites { reason: StrictHaltReason },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionalSurvivalAssessment {
    pub voting_quorum_available: bool,
    pub surviving_voter_ids: BTreeSet<String>,
    pub surviving_data_regions: BTreeSet<String>,
    pub strict_data_regions_available: usize,
    pub strict_writes_verdict: StrictWritesVerdict,
}

/// Evaluate ADR 0089's two-condition post-loss survival rule: strict writes
/// resume ONLY when BOTH `voting_quorum_available` AND
/// `strict_data_regions_available >= 2` (`FullDurable`, active, non-witness).
pub fn evaluate_regional_survival(
    voter_config: &VoterConfig,
    data_members_by_region: &BTreeMap<String, Vec<RegionalDataMember>>,
    removed_regions: &BTreeSet<String>,
) -> RegionalSurvivalAssessment {
    let surviving_voter_ids = voter_config.surviving_voters_after_region_loss(removed_regions);
    let voting_quorum_available = voter_config.has_surviving_voting_quorum(removed_regions);
    let surviving_data_regions: BTreeSet<String> = data_members_by_region
        .iter()
        .filter(|(region, members)| {
            !removed_regions.contains(region.as_str())
                && members.iter().any(|m| {
                    m.region.as_str() == region.as_str()
                        && m.is_eligible_strict_data_copy()
                        && !voter_config.is_witness(&m.node_id)
                })
        })
        .map(|(region, _)| region.clone())
        .collect();

    let strict_data_regions_available = surviving_data_regions.len();
    let strict_writes_verdict = if !voting_quorum_available {
        StrictWritesVerdict::HaltStrictWrites {
            reason: StrictHaltReason::NoVotingQuorum,
        }
    } else if strict_data_regions_available < MIN_STRICT_DATA_REGIONS {
        let reason = StrictHaltReason::InsufficientDataRegions {
            surviving_data_regions: strict_data_regions_available,
        };
        StrictWritesVerdict::HaltStrictWrites { reason }
    } else {
        StrictWritesVerdict::ResumeStrict
    };

    assert_eq!(
        strict_writes_verdict == StrictWritesVerdict::ResumeStrict,
        voting_quorum_available && strict_data_regions_available >= MIN_STRICT_DATA_REGIONS,
        "invariant: strict writes resume iff voting quorum and >= 2 data regions survive"
    );
    RegionalSurvivalAssessment {
        voting_quorum_available,
        surviving_voter_ids,
        surviving_data_regions,
        strict_data_regions_available,
        strict_writes_verdict,
    }
}

// --- Internal pure helpers ---

fn phase_for_config(cfg: &VoterConfig, committed: bool) -> VoterReconfigPhase {
    match (cfg, committed) {
        (VoterConfig::Single(_), _) => VoterReconfigPhase::Stable,
        (VoterConfig::Joint { .. }, true) => VoterReconfigPhase::JointCommitted,
        (VoterConfig::Joint { .. }, false) => VoterReconfigPhase::JointPendingCommit,
    }
}

fn invalid_member(node_id: String, reason: impl Into<String>) -> VoterReconfigError {
    VoterReconfigError::InvalidMember {
        node_id,
        reason: reason.into(),
    }
}

fn invalid_transition(reason: &str) -> VoterReconfigError {
    VoterReconfigError::InvalidTransition {
        reason: reason.to_owned(),
    }
}

fn extract_region_from_domains(
    node_id: &str,
    domains: &FailureDomainMap,
) -> Result<String, VoterReconfigError> {
    if node_id.trim().is_empty() {
        return Err(invalid_member(
            node_id.to_owned(),
            "node_id must be non-empty",
        ));
    }
    domains
        .region()
        .map(str::to_owned)
        .ok_or_else(|| VoterReconfigError::MissingRegion {
            node_id: node_id.to_owned(),
        })
}

fn validate_member_fields(key: &str, member: &VoterMember) -> Result<(), VoterReconfigError> {
    if key.trim().is_empty() || member.node_id.trim().is_empty() {
        return Err(invalid_member(
            member.node_id.clone(),
            "node_id must be non-empty",
        ));
    }
    if key != member.node_id {
        return Err(invalid_member(
            member.node_id.clone(),
            format!("map key {key:?} does not match member.node_id"),
        ));
    }
    if member.region.trim().is_empty() {
        return Err(VoterReconfigError::MissingRegion {
            node_id: member.node_id.clone(),
        });
    }
    Ok(())
}

fn validate_voter_set(voters: &BTreeMap<String, VoterMember>) -> Result<(), VoterReconfigError> {
    for (key, member) in voters {
        validate_member_fields(key, member)?;
    }
    if !voters.values().any(VoterMember::is_active_voter) {
        return Err(VoterReconfigError::ZeroVoters);
    }
    if !voters.values().any(VoterMember::is_electable_leader) {
        return Err(VoterReconfigError::WitnessOnlyCluster);
    }
    Ok(())
}

fn validate_target_voter_set(
    voters: &BTreeMap<String, VoterMember>,
    policy: VoterReconfigPolicy,
) -> Result<Vec<VoterReconfigWarning>, VoterReconfigError> {
    validate_voter_set(voters)?;
    let mut warnings = Vec::new();
    let active_count = voters.values().filter(|m| m.is_active_voter()).count();
    if active_count.is_multiple_of(2) {
        if policy.require_odd_voters {
            return Err(VoterReconfigError::EvenVoterCount {
                voter_count: active_count,
            });
        }
        warnings.push(VoterReconfigWarning::EvenVoterCountWarning {
            voter_count: active_count,
        });
    }
    if policy.require_single_region_survival {
        validate_single_region_voting_survival(voters)?;
    }
    Ok(warnings)
}

fn validate_single_region_voting_survival(
    voters: &BTreeMap<String, VoterMember>,
) -> Result<(), VoterReconfigError> {
    let regions: BTreeSet<String> = voters
        .values()
        .filter(|m| m.is_active_voter())
        .map(|m| m.region.clone())
        .collect();
    if regions.len() < MIN_SINGLE_REGION_SURVIVAL_REGIONS {
        return Err(VoterReconfigError::CannotSurviveSingleRegionLoss {
            voter_regions: regions.len(),
            failing_region: None,
        });
    }
    for region in &regions {
        let removed = BTreeSet::from([region.clone()]);
        let surviving = surviving_voter_ids_in_set(voters, &removed);
        let ok = voter_set_has_majority(voters, &surviving)
            && surviving
                .iter()
                .any(|id| voters.get(id).is_some_and(VoterMember::is_electable_leader));
        if !ok {
            return Err(VoterReconfigError::CannotSurviveSingleRegionLoss {
                voter_regions: regions.len(),
                failing_region: Some(region.clone()),
            });
        }
    }
    Ok(())
}

fn strict_majority_threshold(voters: &BTreeMap<String, VoterMember>) -> usize {
    let members: Vec<ElectionMember> = voters
        .values()
        .map(VoterMember::to_election_member)
        .collect();
    let active_count = members.iter().filter(|m| m.is_voter()).count();
    let threshold = election_quorum_threshold(&members);
    if active_count > 0 {
        assert!(
            threshold.saturating_mul(2) > active_count
                && threshold.saturating_sub(1).saturating_mul(2) <= active_count,
            "invariant: voting threshold must be minimal strict majority of active voters"
        );
    }
    threshold
}

fn voter_set_has_majority(
    voters: &BTreeMap<String, VoterMember>,
    acked_node_ids: &BTreeSet<String>,
) -> bool {
    if !voters.values().any(VoterMember::is_active_voter) {
        return false;
    }
    let threshold = strict_majority_threshold(voters);
    voters
        .iter()
        .filter(|(id, m)| m.is_active_voter() && acked_node_ids.contains(id.as_str()))
        .count()
        >= threshold
}

fn verify_single_set_quorum_intersection(voters: &BTreeMap<String, VoterMember>) {
    let active_ids: Vec<String> = active_voter_ids_in_set(voters).into_iter().collect();
    let threshold = strict_majority_threshold(voters);
    let first: BTreeSet<String> = active_ids.iter().take(threshold).cloned().collect();
    let rest: BTreeSet<String> = active_ids.iter().skip(threshold).cloned().collect();
    assert!(
        voter_set_has_majority(voters, &first),
        "invariant: minimal quorum holds"
    );
    assert!(
        !voter_set_has_majority(voters, &rest),
        "invariant: complement fails"
    );
    assert!(
        !voter_set_has_majority(voters, &BTreeSet::new()),
        "invariant: empty fails"
    );
}

fn verify_joint_set_quorum_intersection(
    joint: &VoterConfig,
    old_voters: &BTreeMap<String, VoterMember>,
    new_voters: &BTreeMap<String, VoterMember>,
) {
    let all_active = joint.active_voter_ids();
    assert!(
        joint.has_voting_quorum(&all_active),
        "invariant: union satisfies joint"
    );
    for half in [old_voters, new_voters] {
        verify_single_set_quorum_intersection(half);
        let ids: Vec<String> = active_voter_ids_in_set(half).into_iter().collect();
        let quorum: BTreeSet<String> = ids
            .iter()
            .take(strict_majority_threshold(half))
            .cloned()
            .collect();
        let disjoint: BTreeSet<String> = all_active.difference(&quorum).cloned().collect();
        assert!(
            !joint.has_voting_quorum(&disjoint),
            "invariant: no set disjoint from old/new quorum may form a joint quorum"
        );
    }
}

fn assert_single_step_cross_quorum_intersection(
    old_voters: &BTreeMap<String, VoterMember>,
    new_voters: &BTreeMap<String, VoterMember>,
) {
    let union_count = active_voter_ids_in_set(old_voters)
        .union(&active_voter_ids_in_set(new_voters))
        .count();
    let sum =
        strict_majority_threshold(old_voters).saturating_add(strict_majority_threshold(new_voters));
    assert!(
        sum > union_count,
        "invariant: single-step old and new quorums intersect"
    );
}

fn active_voter_ids_in_set(voters: &BTreeMap<String, VoterMember>) -> BTreeSet<String> {
    surviving_voter_ids_in_set(voters, &BTreeSet::new())
}

fn surviving_voter_ids_in_set(
    voters: &BTreeMap<String, VoterMember>,
    removed_regions: &BTreeSet<String>,
) -> BTreeSet<String> {
    voters
        .iter()
        .filter(|(_, m)| m.is_active_voter() && !removed_regions.contains(m.region.as_str()))
        .map(|(id, _)| id.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id_set(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|&id| id.to_owned()).collect()
    }

    fn data_voters(pairs: &[(&str, &str)]) -> BTreeMap<String, VoterMember> {
        pairs
            .iter()
            .map(|&(id, reg)| (id.to_owned(), VoterMember::data_voter(id, reg)))
            .collect()
    }

    fn dom(spec: &str) -> FailureDomainMap {
        FailureDomainMap::parse_member_spec(spec).expect("invariant: valid test domain spec")
    }

    fn add_voter(id: &str) -> VoterReconfigTransition {
        VoterReconfigTransition::AddSingleVoter { node_id: id.into() }
    }

    fn rm_voter(id: &str) -> VoterReconfigTransition {
        VoterReconfigTransition::RemoveSingleVoter { node_id: id.into() }
    }

    fn three_region_voters() -> BTreeMap<String, VoterMember> {
        data_voters(&[("a", "us-east"), ("b", "eu-west"), ("c", "ap-south")])
    }

    fn strict_policy() -> VoterReconfigPolicy {
        VoterReconfigPolicy {
            require_odd_voters: true,
            require_single_region_survival: true,
        }
    }

    fn register_caught_up(machine: &mut VoterReconfigMachine, learners: &[(&str, &str, bool)]) {
        for &(id, region, is_witness) in learners {
            machine
                .register_learner(VoterMember::learner(id, region, is_witness))
                .expect("invariant: register learner");
            machine
                .mark_learner_caught_up(id)
                .expect("invariant: learner caught up");
        }
    }

    fn quorum_masks(nodes: &[String], config: &VoterConfig) -> Vec<usize> {
        assert!(nodes.len() <= 8, "invariant: exhaustive sweep <= 8 voters");
        let shift = u32::try_from(nodes.len()).expect("invariant: node count fits in u32");
        let count = 1usize.checked_shl(shift).expect("invariant: 2^nodes fits");
        (0..count)
            .filter(|&mask| {
                let subset: BTreeSet<String> = nodes
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| (mask & (1usize << i)) != 0)
                    .map(|(_, id)| id.clone())
                    .collect();
                config.has_voting_quorum(&subset)
            })
            .collect()
    }

    fn assert_no_disjoint_quorums(config: &VoterConfig) {
        let nodes: Vec<String> = config.active_voter_ids().into_iter().collect();
        assert!(
            !quorum_masks(&nodes, config).is_empty(),
            "invariant: has quorums"
        );
        assert!(!has_disjoint_cross_quorum_pair(config, config));
    }

    fn has_disjoint_cross_quorum_pair(left: &VoterConfig, right: &VoterConfig) -> bool {
        let nodes: Vec<String> = left
            .active_voter_ids()
            .union(&right.active_voter_ids())
            .cloned()
            .collect();
        let (lq, rq) = (quorum_masks(&nodes, left), quorum_masks(&nodes, right));
        lq.iter().any(|&l| rq.iter().any(|&r| (l & r) == 0))
    }

    fn assert_no_quorum<T: fmt::Debug + PartialEq>(res: Result<T, VoterReconfigError>) {
        assert_eq!(res, Err(VoterReconfigError::InsufficientQuorum));
    }

    fn assert_halt_insufficient_data(res: &RegionalSurvivalAssessment, surviving: usize) {
        assert!(res.voting_quorum_available);
        assert_eq!(res.strict_data_regions_available, surviving);
        let reason = StrictHaltReason::InsufficientDataRegions {
            surviving_data_regions: surviving,
        };
        assert_eq!(
            res.strict_writes_verdict,
            StrictWritesVerdict::HaltStrictWrites { reason }
        );
    }

    fn voters_from_specs(specs: &[(&str, &str, bool)]) -> VoterConfig {
        let members: Vec<VoterMember> = specs
            .iter()
            .map(|&(id, spec, is_witness)| {
                VoterMember::from_failure_domains(id, &dom(spec), is_witness, false)
                    .expect("invariant: valid test voter spec")
            })
            .collect();
        VoterConfig::single_from_members(members).expect("invariant: valid voter config")
    }

    fn two_data_plus_witness_fixture() -> (VoterConfig, BTreeMap<String, Vec<RegionalDataMember>>) {
        let voters = voters_from_specs(&[
            ("us-1", "region=us-east,zone=us-a", false),
            ("eu-1", "region=eu-west,zone=eu-a", false),
            ("ap-w", "region=ap-south,zone=ap-a", true),
        ]);
        let members: Vec<RegionalDataMember> = [
            (
                "us-1",
                "region=us-east,zone=us-a",
                DataReplicaDurability::FullDurable,
                false,
            ),
            (
                "eu-1",
                "region=eu-west,zone=eu-a",
                DataReplicaDurability::FullDurable,
                false,
            ),
            (
                "ap-w",
                "region=ap-south,zone=ap-a",
                DataReplicaDurability::Witness,
                true,
            ),
            (
                "ap-ar",
                "region=ap-south,zone=ap-a",
                DataReplicaDurability::Archive,
                false,
            ),
            (
                "ap-rl",
                "region=ap-south,zone=ap-a",
                DataReplicaDurability::Relay,
                false,
            ),
        ]
        .into_iter()
        .map(|(id, spec, dur, w)| {
            RegionalDataMember::from_failure_domains(id, &dom(spec), dur, w, true)
                .expect("invariant: regional data member")
        })
        .collect();
        (voters, group_regional_data_members(&members))
    }

    #[test]
    fn single_server_add_and_remove_require_catchup_and_commit_serialization() {
        let mut m =
            VoterReconfigMachine::new(three_region_voters(), 1, VoterReconfigPolicy::default())
                .expect("invariant: valid 3-region cluster");
        m.elect_leader("a", &id_set(&["a", "b"]))
            .expect("invariant: a");

        assert!(matches!(
            m.propose(add_voter("d")),
            Err(VoterReconfigError::LearnerNotCaughtUp { .. })
        ));
        m.register_learner(VoterMember::learner("d", "us-west", false))
            .expect("invariant: reg");
        assert!(matches!(
            m.propose(add_voter("d")),
            Err(VoterReconfigError::LearnerNotCaughtUp { .. })
        ));
        m.mark_learner_caught_up("d").expect("invariant: caught up");

        let old_cfg = m.active_config().clone();
        let added = m.propose(add_voter("d")).expect("invariant: add learner");
        assert_eq!(
            added.warnings,
            vec![VoterReconfigWarning::EvenVoterCountWarning { voter_count: 4 }]
        );
        assert!(!has_disjoint_cross_quorum_pair(
            &old_cfg,
            &added.active_config
        ));
        assert_no_disjoint_quorums(&added.active_config);
        assert!(matches!(
            m.propose(rm_voter("c")),
            Err(VoterReconfigError::ConcurrentReconfigInFlight {
                config_index: 2,
                ..
            })
        ));
        assert_no_quorum(m.commit_config(2, &id_set(&["a", "b"])));
        m.commit_config(2, &id_set(&["a", "b", "d"]))
            .expect("invariant: 3 of 4");
        assert!(m.pending_learners().is_empty());

        let rm = m
            .propose_as_leader("a", rm_voter("a"))
            .expect("invariant: remove a");
        assert!(!has_disjoint_cross_quorum_pair(
            &added.active_config,
            &rm.active_config
        ));
        assert_no_quorum(m.commit_config(3, &id_set(&["a", "b"])));
        let done = m
            .commit_config(3, &id_set(&["b", "d"]))
            .expect("invariant: commit");
        assert_eq!(done.leader_step_down, Some("a".to_owned()));
        assert_eq!(m.current_leader(), None);
        assert_eq!(
            m.verify_leader_in_config("a"),
            Err(VoterReconfigError::LeaderNotInNewConfig {
                leader_id: "a".into(),
                config_index: 3,
            })
        );
    }

    #[test]
    fn joint_consensus_replaces_dead_voter_atomically_without_split_brain() {
        let initial = three_region_voters();
        let mut m =
            VoterReconfigMachine::new(initial.clone(), 1, strict_policy()).expect("invariant: ok");
        m.elect_leader("a", &id_set(&["a", "b"]))
            .expect("invariant: a");
        register_caught_up(&mut m, &[("d", "ap-south", false)]);

        assert_eq!(
            m.propose(add_voter("d")),
            Err(VoterReconfigError::EvenVoterCount { voter_count: 4 })
        );
        assert_eq!(
            m.propose(rm_voter("c")),
            Err(VoterReconfigError::EvenVoterCount { voter_count: 2 })
        );

        let target = data_voters(&[("a", "us-east"), ("b", "eu-west"), ("d", "ap-south")]);
        let joint = m
            .propose(VoterReconfigTransition::ReplaceJoint {
                new_voters: target.clone(),
            })
            .expect("invariant: joint proposed");
        assert_eq!(joint.phase, VoterReconfigPhase::JointPendingCommit);
        assert_no_disjoint_quorums(&joint.active_config);
        let (c_old, c_new) = (VoterConfig::Single(initial), VoterConfig::Single(target));
        assert!(!has_disjoint_cross_quorum_pair(
            &c_old,
            &joint.active_config
        ));
        assert!(!has_disjoint_cross_quorum_pair(
            &joint.active_config,
            &c_new
        ));

        assert!(matches!(
            m.finalize_joint_to_new(),
            Err(VoterReconfigError::ConcurrentReconfigInFlight {
                phase: VoterReconfigPhase::JointPendingCommit,
                ..
            })
        ));
        assert_no_quorum(m.commit_config(2, &id_set(&["b", "d"])));
        let cj = m
            .commit_config(2, &id_set(&["a", "b"]))
            .expect("invariant: joint");
        assert_eq!(cj.phase, VoterReconfigPhase::JointCommitted);
        assert_eq!(
            m.finalize_joint_to_new()
                .expect("invariant: finalize")
                .active_config,
            c_new
        );
        let done = m
            .commit_config(3, &id_set(&["b", "d"]))
            .expect("invariant: C_new");
        assert_eq!(done.phase, VoterReconfigPhase::Stable);
        assert_eq!(done.leader_step_down, None);
    }

    #[test]
    fn witness_cannot_become_leader_and_never_counts_as_data_capacity() {
        let (cfg, _) = two_data_plus_witness_fixture();
        assert!(cfg.is_electable_leader("us-1") && !cfg.is_electable_leader("ap-w"));
        assert!(cfg.has_voting_quorum(&id_set(&["us-1", "ap-w"])));
        assert_eq!(
            VoterMember::from_failure_domains("n9", &dom("zone=z1,host=h1"), false, false),
            Err(VoterReconfigError::MissingRegion {
                node_id: "n9".into(),
            })
        );

        let mut members = data_voters(&[("us-1", "us-east"), ("eu-1", "eu-west")]);
        members.insert(
            "ap-w".into(),
            VoterMember::witness_voter("ap-w", "ap-south"),
        );
        members.insert("l1".into(), VoterMember::learner("l1", "us-west", false));
        let cfg_learner = VoterConfig::Single(members.clone());
        assert!(!cfg_learner.is_electable_leader("l1"));
        assert!(!cfg_learner.has_voting_quorum(&id_set(&["us-1", "l1"])));

        members.remove("l1");
        let mut m = VoterReconfigMachine::new(members, 1, VoterReconfigPolicy::default())
            .expect("invariant: valid 2 data + 1 witness");
        assert_eq!(
            m.elect_leader("ap-w", &id_set(&["us-1", "eu-1", "ap-w"])),
            Err(VoterReconfigError::CandidateNotElectable {
                node_id: "ap-w".into(),
            })
        );
        assert_eq!(
            VoterConfig::single_from_members([VoterMember::witness_voter("w1", "us-east")]),
            Err(VoterReconfigError::WitnessOnlyCluster)
        );
        assert_eq!(
            VoterConfig::single_from_members(std::iter::empty()),
            Err(VoterReconfigError::ZeroVoters)
        );

        // Mislabelled FullDurable witness is still excluded from data capacity.
        let data = group_regional_data_members(&[
            RegionalDataMember::full_durable("us-1", "us-east"),
            RegionalDataMember::full_durable("eu-1", "eu-west"),
            RegionalDataMember::full_durable("ap-w", "ap-south"),
        ]);
        let res = evaluate_regional_survival(&cfg, &data, &id_set(&["us-east"]));
        assert_halt_insufficient_data(&res, 1);
    }

    #[test]
    fn regional_survival_policy_rejects_two_region_and_skewed_voter_layouts() {
        let two_region = data_voters(&[("n1", "us-east"), ("n2", "us-east"), ("n3", "eu-west")]);
        assert_eq!(
            VoterReconfigMachine::new(two_region, 1, strict_policy()),
            Err(VoterReconfigError::CannotSurviveSingleRegionLoss {
                voter_regions: 2,
                failing_region: None,
            })
        );
        let skewed = data_voters(&[
            ("n1", "us-east"),
            ("n2", "us-east"),
            ("n3", "us-east"),
            ("n4", "eu-west"),
            ("n5", "ap-south"),
        ]);
        let mut one_data = data_voters(&[("n1", "us-east")]);
        one_data.insert("w1".into(), VoterMember::witness_voter("w1", "eu-west"));
        one_data.insert("w2".into(), VoterMember::witness_voter("w2", "ap-south"));
        for bad in [skewed, one_data] {
            assert_eq!(
                VoterReconfigMachine::new(bad, 1, strict_policy()),
                Err(VoterReconfigError::CannotSurviveSingleRegionLoss {
                    voter_regions: 3,
                    failing_region: Some("us-east".to_owned()),
                })
            );
        }
    }

    #[test]
    fn voter_reconfig_two_region_plus_witness_halts_on_region_kill_while_three_region_resumes() {
        // (a) 2-data-region + 1-witness keeps voting quorum YET halts on either data-region kill.
        let (two_voters, two_data) = two_data_plus_witness_fixture();
        for killed in ["us-east", "eu-west"] {
            let res = evaluate_regional_survival(&two_voters, &two_data, &id_set(&[killed]));
            assert_halt_insufficient_data(&res, 1);
        }
        let w_killed = evaluate_regional_survival(&two_voters, &two_data, &id_set(&["ap-south"]));
        assert_eq!(
            w_killed.strict_writes_verdict,
            StrictWritesVerdict::ResumeStrict
        );

        // (b) 3-data-region resumes after losing A, B, or C; halts if any 2 regions die.
        let three_voters = voters_from_specs(&[
            ("us-1", "region=us-east,zone=us-a", false),
            ("eu-1", "region=eu-west,zone=eu-a", false),
            ("ap-1", "region=ap-south,zone=ap-a", false),
        ]);
        let three_data = group_regional_data_members(&[
            RegionalDataMember::full_durable("us-1", "us-east"),
            RegionalDataMember::full_durable("eu-1", "eu-west"),
            RegionalDataMember::full_durable("ap-1", "ap-south"),
        ]);
        for killed in ["us-east", "eu-west", "ap-south"] {
            let res = evaluate_regional_survival(&three_voters, &three_data, &id_set(&[killed]));
            assert!(res.voting_quorum_available);
            assert_eq!(res.strict_data_regions_available, 2);
            assert_eq!(res.strict_writes_verdict, StrictWritesVerdict::ResumeStrict);
        }
        for pair in [
            ["us-east", "eu-west"],
            ["us-east", "ap-south"],
            ["eu-west", "ap-south"],
        ] {
            let res = evaluate_regional_survival(&three_voters, &three_data, &id_set(&pair));
            assert!(!res.voting_quorum_available);
            assert_eq!(
                res.strict_writes_verdict,
                StrictWritesVerdict::HaltStrictWrites {
                    reason: StrictHaltReason::NoVotingQuorum,
                }
            );
        }
    }

    #[test]
    fn voter_reconfig_survives_crash_mid_joint_consensus_without_split_brain() {
        let old_voters = three_region_voters();
        let new_voters = data_voters(&[("d", "us-east"), ("e", "eu-west"), ("f", "ap-south")]);
        let c_old = VoterConfig::Single(old_voters.clone());
        let c_new = VoterConfig::Single(new_voters.clone());
        assert!(has_disjoint_cross_quorum_pair(&c_old, &c_new));

        let policy = strict_policy();
        let mut leader = VoterReconfigMachine::new(old_voters, 1, policy).expect("invariant: init");
        leader
            .elect_leader("a", &id_set(&["a", "b"]))
            .expect("invariant: a");
        register_caught_up(
            &mut leader,
            &[
                ("d", "us-east", false),
                ("e", "eu-west", false),
                ("f", "ap-south", false),
            ],
        );
        let c_joint = leader
            .propose_as_leader("a", VoterReconfigTransition::ReplaceJoint { new_voters })
            .expect("invariant: joint appended")
            .active_config;
        assert_no_disjoint_quorums(&c_joint);
        assert!(!has_disjoint_cross_quorum_pair(&c_old, &c_joint));
        assert!(!has_disjoint_cross_quorum_pair(&c_joint, &c_new));

        // Crash Path 1: leader crashes after C_old,new @ 2 before commit.
        let mut rec = VoterReconfigMachine::recover_from_durable_state(
            c_old.clone(),
            1,
            Some((2, c_joint.clone())),
            policy,
        )
        .expect("invariant: recover uncommitted joint");
        assert_no_quorum(rec.elect_leader("b", &id_set(&["a", "b"])));
        assert_no_quorum(rec.elect_leader("d", &id_set(&["d", "e"])));
        let jq = id_set(&["b", "c", "d", "e"]);
        rec.elect_leader("b", &jq)
            .expect("invariant: joint elects b");
        let cj = rec.commit_config(2, &jq).expect("invariant: joint");
        assert_eq!(cj.phase, VoterReconfigPhase::JointCommitted);
        rec.finalize_joint_to_new()
            .expect("invariant: append C_new");

        // Crash Path 2: crash after C_new @ 3 before commit -> rollback to JointCommitted.
        let mut at_new = VoterReconfigMachine::recover_from_durable_state(
            c_joint.clone(),
            2,
            Some((3, c_new)),
            policy,
        )
        .expect("invariant: recover uncommitted C_new");
        assert_eq!(
            at_new.rollback_uncommitted().expect("invariant: rollback"),
            c_joint
        );
        assert_eq!(at_new.phase(), VoterReconfigPhase::JointCommitted);
        assert!(at_new.rollback_uncommitted().is_err());
        at_new
            .finalize_joint_to_new()
            .expect("invariant: re-finalize");

        // Commit C_new @ 3 on `rec`: former leader `b` cleanly steps down.
        let done = rec
            .commit_config(3, &id_set(&["d", "e"]))
            .expect("invariant: commit C_new");
        assert_eq!(done.leader_step_down, Some("b".to_owned()));
        assert!(matches!(
            rec.verify_leader_in_config("b"),
            Err(VoterReconfigError::LeaderNotInNewConfig {
                config_index: 3,
                ..
            })
        ));

        // Crash Path 3: uncommitted C_old,new @ 2 lost -> clean rollback to C_old @ 1;
        // partial commit @ 3 before rollback still preserves monotonic next config_index.
        assert_eq!(
            leader.rollback_uncommitted().expect("invariant: rollback"),
            c_old
        );
        assert_eq!(leader.config_index(), 1);
        assert_eq!(leader.phase(), VoterReconfigPhase::Stable);
        let mut partial = VoterReconfigMachine::recover_from_durable_state(
            c_old,
            1,
            Some((5, c_joint)),
            VoterReconfigPolicy::default(),
        )
        .expect("invariant: recover gap");
        partial
            .commit_config(3, &jq)
            .expect("invariant: advance commit to 3");
        partial
            .rollback_uncommitted()
            .expect("invariant: rollback uncommitted @ 5");
        let idem = partial
            .commit_config(3, &BTreeSet::new())
            .expect("invariant: idempotent");
        assert_eq!(idem.committed_index, 3);
        let after = partial
            .propose(rm_voter("c"))
            .expect("invariant: re-propose after rollback");
        assert_eq!(after.config_index, 4);
    }
}
