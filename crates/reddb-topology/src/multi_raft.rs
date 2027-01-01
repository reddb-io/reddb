#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Pure, zero-IO per-range Multi-Raft consensus state machine.
//!
//! Each shard range (`RangeGroupId`) runs an independent Raft group supporting:
//! - Term monotonicity, election safety, up-to-date log checks, and Pre-Vote
//! - Log matching and Figure 8 commit-index safety (only committing current-term entries)
//! - Exact Raft joint consensus (`C_old,new`) for zero-downtime voter reconfiguration
//! - Graceful leadership transfer (`TransferLeadership`)
//! - Online range splitting (`SplitGroup`) preserving exact contiguous `[Min, Max)` coverage

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

/// Stable identifier for an independent per-range Raft consensus group.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RangeGroupId {
    pub collection: String,
    pub range_id: u64,
}

impl RangeGroupId {
    pub fn new(collection: impl Into<String>, range_id: u64) -> Self {
        Self {
            collection: collection.into(),
            range_id,
        }
    }
}

impl fmt::Display for RangeGroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.collection, self.range_id)
    }
}

/// Raft role of a single replica in a range group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// Raft single or joint (`C_old,new`) voter configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JointVoterSet {
    pub current: BTreeSet<String>,
    pub next: Option<BTreeSet<String>>,
}

impl JointVoterSet {
    pub fn single(voters: impl IntoIterator<Item = String>) -> Self {
        Self {
            current: voters.into_iter().collect(),
            next: None,
        }
    }

    pub fn joint(
        current: impl IntoIterator<Item = String>,
        next: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            current: current.into_iter().collect(),
            next: Some(next.into_iter().collect()),
        }
    }

    pub fn is_joint(&self) -> bool {
        self.next.is_some()
    }

    pub fn is_in_current(&self, node_id: &str) -> bool {
        self.current.contains(node_id)
    }

    pub fn contains(&self, node_id: &str) -> bool {
        self.current.contains(node_id)
            || self
                .next
                .as_ref()
                .is_some_and(|next| next.contains(node_id))
    }

    /// Returns the union of `current` and `next` (if in joint consensus).
    pub fn all_voters(&self) -> BTreeSet<String> {
        let mut all = self.current.clone();
        if let Some(next) = &self.next {
            all.extend(next.iter().cloned());
        }
        all
    }

    /// Exact Raft quorum check: requires a strict majority of `current`, AND when `next` is
    /// `Some`, also requires a strict majority of `next`.
    pub fn has_quorum(&self, votes: &BTreeSet<String>) -> bool {
        let current_ok = set_has_strict_majority(&self.current, votes);
        let next_ok = self
            .next
            .as_ref()
            .is_none_or(|next| set_has_strict_majority(next, votes));
        current_ok && next_ok
    }

    /// Returns the highest log index replicated on a quorum of `current` (and `next` if joint).
    pub fn quorum_match_index(&self, match_indices: &BTreeMap<String, u64>) -> u64 {
        let current_idx = set_quorum_match_index(&self.current, match_indices);
        match &self.next {
            Some(next) => current_idx.min(set_quorum_match_index(next, match_indices)),
            None => current_idx,
        }
    }
}

fn set_has_strict_majority(members: &BTreeSet<String>, votes: &BTreeSet<String>) -> bool {
    if members.is_empty() {
        return false;
    }
    let count = members.iter().filter(|id| votes.contains(*id)).count();
    count.saturating_mul(2) > members.len()
}

fn set_quorum_match_index(
    members: &BTreeSet<String>,
    match_indices: &BTreeMap<String, u64>,
) -> u64 {
    if members.is_empty() {
        return 0;
    }
    let mut indices: Vec<u64> = members
        .iter()
        .map(|id| match_indices.get(id).copied().unwrap_or(0))
        .collect();
    indices.sort_unstable_by(|a, b| b.cmp(a));
    let majority_pos = members.len() / 2;
    indices[majority_pos]
}

/// Replicated command committed through a per-range Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeRaftCommand {
    WriteBatch {
        key: Vec<u8>,
        payload_hash: [u8; 32],
    },
    EnterJointConfig {
        next_voters: BTreeSet<String>,
    },
    LeaveJointConfig,
    SplitGroup {
        split_key: Vec<u8>,
        right_range_id: u64,
        new_epoch: u64,
    },
    Noop,
}

/// Single 1-indexed entry in a range group's Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeLogEntry {
    pub term: u64,
    pub index: u64,
    pub command: RangeRaftCommand,
}

/// Plan emitted when a committed `SplitGroup` command carves a right-hand sibling range group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeGroupSplitPlan {
    pub parent_group_id: RangeGroupId,
    pub right_group_id: RangeGroupId,
    pub split_key: Vec<u8>,
    pub right_key_upper: Option<Vec<u8>>,
    pub new_epoch: u64,
    pub voters: JointVoterSet,
    pub term: u64,
}

/// Wire-agnostic RPC messages exchanged between `RangeRaftReplica` instances.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeRaftMessage {
    RequestVote {
        group: RangeGroupId,
        term: u64,
        candidate_id: String,
        last_log_index: u64,
        last_log_term: u64,
        pre_vote: bool,
    },
    RequestVoteResponse {
        group: RangeGroupId,
        term: u64,
        voter_id: String,
        vote_granted: bool,
        pre_vote: bool,
    },
    AppendEntries {
        group: RangeGroupId,
        term: u64,
        leader_id: String,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RangeLogEntry>,
        leader_commit: u64,
    },
    AppendEntriesResponse {
        group: RangeGroupId,
        term: u64,
        follower_id: String,
        success: bool,
        match_index: u64,
        conflict_index: u64,
    },
    TransferLeadership {
        group: RangeGroupId,
        term: u64,
        from_leader: String,
        target_id: String,
    },
}

impl RangeRaftMessage {
    pub fn group(&self) -> &RangeGroupId {
        match self {
            Self::RequestVote { group, .. }
            | Self::RequestVoteResponse { group, .. }
            | Self::AppendEntries { group, .. }
            | Self::AppendEntriesResponse { group, .. }
            | Self::TransferLeadership { group, .. } => group,
        }
    }

    pub fn term(&self) -> u64 {
        match self {
            Self::RequestVote { term, .. }
            | Self::RequestVoteResponse { term, .. }
            | Self::AppendEntries { term, .. }
            | Self::AppendEntriesResponse { term, .. }
            | Self::TransferLeadership { term, .. } => *term,
        }
    }
}

/// Side-effect outbox returned by every pure state-machine step.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeRaftOutbox {
    pub messages: Vec<(String, RangeRaftMessage)>,
    pub committed: Vec<RangeLogEntry>,
    pub split_spawned: Option<RangeGroupSplitPlan>,
    pub additional_splits: Vec<RangeGroupSplitPlan>,
}

impl RangeRaftOutbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_message(&mut self, target: impl Into<String>, message: RangeRaftMessage) {
        self.messages.push((target.into(), message));
    }

    pub fn push_split(&mut self, plan: RangeGroupSplitPlan) {
        if self.split_spawned.is_none() {
            self.split_spawned = Some(plan);
        } else {
            self.additional_splits.push(plan);
        }
    }

    /// Returns all split plans emitted during this step in commit order.
    pub fn all_splits(&self) -> Vec<RangeGroupSplitPlan> {
        let mut splits = Vec::with_capacity(
            usize::from(self.split_spawned.is_some()) + self.additional_splits.len(),
        );
        if let Some(first) = &self.split_spawned {
            splits.push(first.clone());
        }
        splits.extend(self.additional_splits.iter().cloned());
        splits
    }

    pub fn extend(&mut self, other: Self) {
        self.messages.extend(other.messages);
        self.committed.extend(other.committed);
        if let Some(first) = other.split_spawned {
            self.push_split(first);
        }
        for split in other.additional_splits {
            self.push_split(split);
        }
    }
}

/// Errors returned when validating local proposals or routing on a Multi-Raft replica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultiRaftError {
    NotLeader {
        group: RangeGroupId,
        role: RaftRole,
        leader_hint: Option<String>,
    },
    UnknownGroup {
        group: RangeGroupId,
    },
    LeadershipTransferInProgress {
        group: RangeGroupId,
        target_id: String,
    },
    KeyOutOfRange {
        group: RangeGroupId,
    },
    InvalidSplitKey {
        group: RangeGroupId,
    },
    SplitRangeIdCollision {
        group: RangeGroupId,
        right_range_id: u64,
    },
    EmptyVoterSet,
    ConfigChangeInFlight {
        group: RangeGroupId,
    },
    NotInJointConfig {
        group: RangeGroupId,
    },
    InvalidTransferTarget {
        group: RangeGroupId,
        target_id: String,
    },
}

impl fmt::Display for MultiRaftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeader {
                group,
                role,
                leader_hint,
            } => write!(
                f,
                "replica for {group} is {role:?}, not Leader (leader_hint={leader_hint:?})"
            ),
            Self::UnknownGroup { group } => write!(f, "unknown range group {group}"),
            Self::LeadershipTransferInProgress { group, target_id } => write!(
                f,
                "leadership transfer to {target_id} already in progress for {group}"
            ),
            Self::KeyOutOfRange { group } => write!(f, "key lies outside range bounds of {group}"),
            Self::InvalidSplitKey { group } => {
                write!(f, "split key must lie strictly inside bounds of {group}")
            }
            Self::SplitRangeIdCollision {
                group,
                right_range_id,
            } => write!(
                f,
                "split right_range_id {right_range_id} collides with existing range on {group}"
            ),
            Self::EmptyVoterSet => write!(f, "voter set must contain at least one member"),
            Self::ConfigChangeInFlight { group } => {
                write!(f, "configuration change already in flight for {group}")
            }
            Self::NotInJointConfig { group } => {
                write!(f, "range group {group} is not currently in joint consensus")
            }
            Self::InvalidTransferTarget { group, target_id } => write!(
                f,
                "invalid leadership transfer target {target_id:?} for {group}"
            ),
        }
    }
}

impl std::error::Error for MultiRaftError {}

/// Durable state persisted across simulated or real node restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeRaftPersistentState {
    pub group_id: RangeGroupId,
    pub node_id: String,
    pub current_term: u64,
    pub voted_for: Option<String>,
    pub log: Vec<RangeLogEntry>,
    pub initial_voters: JointVoterSet,
    pub key_lower: Option<Vec<u8>>,
    pub key_upper: Option<Vec<u8>>,
    pub epoch: u64,
    pub split_children: Vec<u64>,
    pub election_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
}

/// Single node's deterministic Raft replica state for one `RangeGroupId`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeRaftReplica {
    pub group_id: RangeGroupId,
    pub node_id: String,
    pub role: RaftRole,
    pub current_term: u64,
    pub voted_for: Option<String>,
    pub log: Vec<RangeLogEntry>,
    pub commit_index: u64,
    pub last_applied: u64,
    pub voters: JointVoterSet,
    pub next_index: BTreeMap<String, u64>,
    pub match_index: BTreeMap<String, u64>,
    pub votes_granted: BTreeSet<String>,
    pub election_elapsed_ms: u64,
    pub heartbeat_elapsed_ms: u64,
    pub election_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub key_lower: Option<Vec<u8>>,
    pub key_upper: Option<Vec<u8>>,
    pub epoch: u64,
    pub split_children: Vec<u64>,
    initial_voters: JointVoterSet,
    leader_id: Option<String>,
    pre_votes_granted: BTreeSet<String>,
    transfer_target: Option<String>,
}

impl RangeRaftReplica {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        group_id: RangeGroupId,
        node_id: impl Into<String>,
        voters: JointVoterSet,
        key_lower: Option<Vec<u8>>,
        key_upper: Option<Vec<u8>>,
        epoch: u64,
        election_timeout_ms: u64,
        heartbeat_interval_ms: u64,
    ) -> Self {
        assert!(
            !voters.current.is_empty(),
            "invariant: RangeRaftReplica requires non-empty initial current voters"
        );
        assert!(
            heartbeat_interval_ms > 0 && election_timeout_ms > heartbeat_interval_ms,
            "invariant: election_timeout_ms ({election_timeout_ms}) must exceed \
             heartbeat_interval_ms ({heartbeat_interval_ms}) > 0"
        );
        if let (Some(lo), Some(hi)) = (&key_lower, &key_upper) {
            assert!(
                lo < hi,
                "invariant: range key_lower must be strictly less than key_upper"
            );
        }
        Self {
            group_id,
            node_id: node_id.into(),
            role: RaftRole::Follower,
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
            initial_voters: voters.clone(),
            voters,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            votes_granted: BTreeSet::new(),
            election_elapsed_ms: 0,
            heartbeat_elapsed_ms: 0,
            election_timeout_ms,
            heartbeat_interval_ms,
            key_lower,
            key_upper,
            epoch,
            split_children: Vec::new(),
            leader_id: None,
            pre_votes_granted: BTreeSet::new(),
            transfer_target: None,
        }
    }

    /// Snapshots durable state so a crash/restart preserves term, vote, log, and applied bounds.
    pub fn snapshot_persistent_state(&self) -> RangeRaftPersistentState {
        RangeRaftPersistentState {
            group_id: self.group_id.clone(),
            node_id: self.node_id.clone(),
            current_term: self.current_term,
            voted_for: self.voted_for.clone(),
            log: self.log.clone(),
            initial_voters: self.initial_voters.clone(),
            key_lower: self.key_lower.clone(),
            key_upper: self.key_upper.clone(),
            epoch: self.epoch,
            split_children: self.split_children.clone(),
            election_timeout_ms: self.election_timeout_ms,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
        }
    }

    /// Restores a replica after crash/restart from durable state with volatile state reset.
    pub fn restart_from_persistent_state(state: RangeRaftPersistentState) -> Self {
        let mut replica = Self::new(
            state.group_id,
            state.node_id,
            state.initial_voters,
            state.key_lower,
            state.key_upper,
            state.epoch,
            state.election_timeout_ms,
            state.heartbeat_interval_ms,
        );
        replica.current_term = state.current_term;
        replica.voted_for = state.voted_for;
        replica.log = state.log;
        replica.split_children = state.split_children;
        replica.recompute_active_voters();
        replica
    }

    pub fn leader_id(&self) -> Option<&str> {
        self.leader_id.as_deref()
    }

    pub fn last_log_index(&self) -> u64 {
        u64::try_from(self.log.len()).expect("invariant: raft log length fits u64")
    }

    pub fn last_log_term(&self) -> u64 {
        self.log.last().map_or(0, |entry| entry.term)
    }

    pub fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            return 0;
        }
        usize::try_from(index - 1)
            .ok()
            .and_then(|pos| self.log.get(pos))
            .map_or(0, |entry| entry.term)
    }

    pub fn entry_at(&self, index: u64) -> Option<&RangeLogEntry> {
        if index == 0 {
            return None;
        }
        usize::try_from(index - 1)
            .ok()
            .and_then(|pos| self.log.get(pos))
    }

    pub fn key_contains(&self, key: &[u8]) -> bool {
        let ge_lower = self.key_lower.as_deref().is_none_or(|lower| key >= lower);
        let lt_upper = self.key_upper.as_deref().is_none_or(|upper| key < upper);
        ge_lower && lt_upper
    }

    /// Advances virtual time on this replica, triggering heartbeats or election timeouts.
    pub fn tick(&mut self, elapsed_ms: u64) -> RangeRaftOutbox {
        let mut outbox = RangeRaftOutbox::new();
        match self.role {
            RaftRole::Leader => {
                self.heartbeat_elapsed_ms = self.heartbeat_elapsed_ms.saturating_add(elapsed_ms);
                if self.heartbeat_elapsed_ms >= self.heartbeat_interval_ms {
                    self.heartbeat_elapsed_ms = 0;
                    self.broadcast_append_entries(&mut outbox);
                }
            }
            RaftRole::Follower | RaftRole::Candidate => {
                if !self.voters.contains(&self.node_id) {
                    return outbox;
                }
                self.election_elapsed_ms = self.election_elapsed_ms.saturating_add(elapsed_ms);
                if self.election_elapsed_ms >= self.election_timeout_ms {
                    self.election_elapsed_ms = 0;
                    self.leader_id = None;
                    if self.role == RaftRole::Follower && self.voters.all_voters().len() > 1 {
                        self.start_pre_vote(&mut outbox);
                    } else {
                        self.start_election(&mut outbox);
                    }
                }
            }
        }
        outbox
    }

    /// Dispatches a single incoming `RangeRaftMessage` to this replica.
    pub fn handle_message(&mut self, msg: RangeRaftMessage) -> RangeRaftOutbox {
        let mut outbox = RangeRaftOutbox::new();
        if msg.group() != &self.group_id {
            return outbox;
        }
        match msg {
            RangeRaftMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                pre_vote,
                ..
            } => {
                self.handle_request_vote(
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                    pre_vote,
                    &mut outbox,
                );
            }
            RangeRaftMessage::RequestVoteResponse {
                term,
                voter_id,
                vote_granted,
                pre_vote,
                ..
            } => {
                self.handle_request_vote_response(
                    term,
                    voter_id,
                    vote_granted,
                    pre_vote,
                    &mut outbox,
                );
            }
            RangeRaftMessage::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                ..
            } => {
                self.handle_append_entries(
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    &mut outbox,
                );
            }
            RangeRaftMessage::AppendEntriesResponse {
                term,
                follower_id,
                success,
                match_index,
                conflict_index,
                ..
            } => {
                self.handle_append_entries_response(
                    term,
                    follower_id,
                    success,
                    match_index,
                    conflict_index,
                    &mut outbox,
                );
            }
            RangeRaftMessage::TransferLeadership {
                term, target_id, ..
            } => {
                self.handle_transfer_leadership(term, target_id, &mut outbox);
            }
        }
        outbox
    }

    /// Proposes a key write batch on the range leader.
    pub fn propose_write(
        &mut self,
        key: Vec<u8>,
        payload_hash: [u8; 32],
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        self.require_writable_leader()?;
        let (eff_lower, eff_upper) = self.effective_pending_bounds();
        if !key_in_bounds(&eff_lower, &eff_upper, &key) {
            return Err(MultiRaftError::KeyOutOfRange {
                group: self.group_id.clone(),
            });
        }
        Ok(self.append_and_replicate(RangeRaftCommand::WriteBatch { key, payload_hash }))
    }

    /// Proposes entering Raft joint consensus (`C_old,new`) with `next_voters`.
    pub fn propose_joint_reconfig(
        &mut self,
        next_voters: BTreeSet<String>,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        self.require_writable_leader()?;
        if next_voters.is_empty() {
            return Err(MultiRaftError::EmptyVoterSet);
        }
        if self.voters.is_joint() || self.has_uncommitted_config_change() {
            return Err(MultiRaftError::ConfigChangeInFlight {
                group: self.group_id.clone(),
            });
        }
        Ok(self.append_and_replicate(RangeRaftCommand::EnterJointConfig { next_voters }))
    }

    /// Finalizes a committed joint configuration into `C_new`.
    pub fn propose_leave_joint(&mut self) -> Result<RangeRaftOutbox, MultiRaftError> {
        self.require_writable_leader()?;
        if !self.voters.is_joint() {
            return Err(MultiRaftError::NotInJointConfig {
                group: self.group_id.clone(),
            });
        }
        if self.has_uncommitted_config_change() {
            return Err(MultiRaftError::ConfigChangeInFlight {
                group: self.group_id.clone(),
            });
        }
        Ok(self.append_and_replicate(RangeRaftCommand::LeaveJointConfig))
    }

    /// Proposes an online range split at `split_key`, spawning sibling `right_range_id`.
    pub fn propose_split(
        &mut self,
        split_key: Vec<u8>,
        right_range_id: u64,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        self.require_writable_leader()?;
        if self.voters.is_joint() || self.has_uncommitted_config_change() {
            return Err(MultiRaftError::ConfigChangeInFlight {
                group: self.group_id.clone(),
            });
        }
        if right_range_id == self.group_id.range_id
            || self.split_children.contains(&right_range_id)
            || self.has_pending_split_id(right_range_id)
        {
            return Err(MultiRaftError::SplitRangeIdCollision {
                group: self.group_id.clone(),
                right_range_id,
            });
        }
        let (eff_lower, eff_upper) = self.effective_pending_bounds();
        if !key_strictly_inside(&eff_lower, &eff_upper, &split_key) {
            return Err(MultiRaftError::InvalidSplitKey {
                group: self.group_id.clone(),
            });
        }
        let new_epoch = self.pending_max_epoch().saturating_add(1);
        Ok(self.append_and_replicate(RangeRaftCommand::SplitGroup {
            split_key,
            right_range_id,
            new_epoch,
        }))
    }

    /// Initiates graceful leadership transfer to `target_id`.
    pub fn transfer_leadership(
        &mut self,
        target_id: &str,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        if self.role != RaftRole::Leader {
            return Err(MultiRaftError::NotLeader {
                group: self.group_id.clone(),
                role: self.role,
                leader_hint: self.leader_id.clone(),
            });
        }
        if target_id == self.node_id || !self.voters.contains(target_id) {
            return Err(MultiRaftError::InvalidTransferTarget {
                group: self.group_id.clone(),
                target_id: target_id.to_owned(),
            });
        }
        let mut outbox = RangeRaftOutbox::new();
        let target_match = self.match_index.get(target_id).copied().unwrap_or(0);
        if target_match >= self.last_log_index() {
            self.finish_leadership_transfer(target_id, &mut outbox);
        } else {
            self.transfer_target = Some(target_id.to_owned());
            self.send_append_entries_to(target_id, &mut outbox);
        }
        Ok(outbox)
    }

    /// Forces an immediate real election (used in tests or leadership transfer).
    pub fn start_election_now(&mut self) -> RangeRaftOutbox {
        let mut outbox = RangeRaftOutbox::new();
        if self.voters.contains(&self.node_id) {
            self.start_election(&mut outbox);
        }
        outbox
    }

    fn require_writable_leader(&self) -> Result<(), MultiRaftError> {
        if self.role != RaftRole::Leader {
            return Err(MultiRaftError::NotLeader {
                group: self.group_id.clone(),
                role: self.role,
                leader_hint: self.leader_id.clone(),
            });
        }
        if let Some(target_id) = &self.transfer_target {
            return Err(MultiRaftError::LeadershipTransferInProgress {
                group: self.group_id.clone(),
                target_id: target_id.clone(),
            });
        }
        Ok(())
    }

    fn become_follower(&mut self, term: u64, leader_id: Option<String>) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
        }
        self.role = RaftRole::Follower;
        self.leader_id = leader_id;
        self.votes_granted.clear();
        self.pre_votes_granted.clear();
        self.transfer_target = None;
        self.heartbeat_elapsed_ms = 0;
    }

    fn start_pre_vote(&mut self, outbox: &mut RangeRaftOutbox) {
        self.pre_votes_granted.clear();
        self.pre_votes_granted.insert(self.node_id.clone());
        let next_term = self.current_term.saturating_add(1);
        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        for peer in self.voters.all_voters() {
            if peer == self.node_id {
                continue;
            }
            outbox.push_message(
                peer,
                RangeRaftMessage::RequestVote {
                    group: self.group_id.clone(),
                    term: next_term,
                    candidate_id: self.node_id.clone(),
                    last_log_index,
                    last_log_term,
                    pre_vote: true,
                },
            );
        }
        if self.voters.has_quorum(&self.pre_votes_granted) {
            self.start_election(outbox);
        }
    }

    fn start_election(&mut self, outbox: &mut RangeRaftOutbox) {
        self.current_term = self.current_term.saturating_add(1);
        self.role = RaftRole::Candidate;
        self.leader_id = None;
        self.voted_for = Some(self.node_id.clone());
        self.election_elapsed_ms = 0;
        self.votes_granted.clear();
        self.pre_votes_granted.clear();
        self.transfer_target = None;
        self.votes_granted.insert(self.node_id.clone());

        if self.voters.has_quorum(&self.votes_granted) {
            self.become_leader(outbox);
            return;
        }
        let last_log_index = self.last_log_index();
        let last_log_term = self.last_log_term();
        for peer in self.voters.all_voters() {
            if peer == self.node_id {
                continue;
            }
            outbox.push_message(
                peer,
                RangeRaftMessage::RequestVote {
                    group: self.group_id.clone(),
                    term: self.current_term,
                    candidate_id: self.node_id.clone(),
                    last_log_index,
                    last_log_term,
                    pre_vote: false,
                },
            );
        }
    }

    fn become_leader(&mut self, outbox: &mut RangeRaftOutbox) {
        self.role = RaftRole::Leader;
        self.leader_id = Some(self.node_id.clone());
        self.heartbeat_elapsed_ms = 0;
        self.transfer_target = None;
        let next_idx = self.last_log_index().saturating_add(1);
        self.next_index.clear();
        self.match_index.clear();
        for peer in self.voters.all_voters() {
            self.next_index.insert(peer.clone(), next_idx);
            self.match_index.insert(peer, 0);
        }
        let noop_outbox = self.append_and_replicate(RangeRaftCommand::Noop);
        outbox.extend(noop_outbox);
    }

    fn append_and_replicate(&mut self, command: RangeRaftCommand) -> RangeRaftOutbox {
        let mut outbox = RangeRaftOutbox::new();
        let index = self.last_log_index().saturating_add(1);
        let entry = RangeLogEntry {
            term: self.current_term,
            index,
            command,
        };
        self.log.push(entry);
        self.recompute_active_voters();
        for peer in self.voters.all_voters() {
            self.next_index.entry(peer.clone()).or_insert(index);
            self.match_index.entry(peer).or_insert(0);
        }
        self.match_index.insert(self.node_id.clone(), index);
        self.next_index
            .insert(self.node_id.clone(), index.saturating_add(1));
        self.advance_commit_index(&mut outbox);
        if self.role == RaftRole::Leader {
            self.broadcast_append_entries(&mut outbox);
        }
        outbox
    }

    fn handle_request_vote(
        &mut self,
        term: u64,
        candidate_id: String,
        last_log_index: u64,
        last_log_term: u64,
        pre_vote: bool,
        outbox: &mut RangeRaftOutbox,
    ) {
        if pre_vote {
            let leader_active =
                self.leader_id.is_some() && self.election_elapsed_ms < self.election_timeout_ms;
            let grant = !leader_active
                && self.role != RaftRole::Leader
                && term >= self.current_term
                && self.is_candidate_log_up_to_date(last_log_term, last_log_index);
            outbox.push_message(
                candidate_id,
                RangeRaftMessage::RequestVoteResponse {
                    group: self.group_id.clone(),
                    term: self.current_term,
                    voter_id: self.node_id.clone(),
                    vote_granted: grant,
                    pre_vote: true,
                },
            );
            return;
        }
        if term > self.current_term {
            self.become_follower(term, None);
        }
        let vote_granted = if term < self.current_term {
            false
        } else {
            let can_vote = self
                .voted_for
                .as_deref()
                .is_none_or(|voted| voted == candidate_id.as_str());
            if can_vote && self.is_candidate_log_up_to_date(last_log_term, last_log_index) {
                self.voted_for = Some(candidate_id.clone());
                self.election_elapsed_ms = 0;
                true
            } else {
                false
            }
        };
        outbox.push_message(
            candidate_id,
            RangeRaftMessage::RequestVoteResponse {
                group: self.group_id.clone(),
                term: self.current_term,
                voter_id: self.node_id.clone(),
                vote_granted,
                pre_vote: false,
            },
        );
    }

    fn handle_request_vote_response(
        &mut self,
        term: u64,
        voter_id: String,
        vote_granted: bool,
        pre_vote: bool,
        outbox: &mut RangeRaftOutbox,
    ) {
        if term > self.current_term {
            self.become_follower(term, None);
            return;
        }
        if pre_vote {
            if self.role == RaftRole::Follower && vote_granted {
                self.pre_votes_granted.insert(voter_id);
                if self.voters.has_quorum(&self.pre_votes_granted) {
                    self.start_election(outbox);
                }
            }
            return;
        }
        if self.role != RaftRole::Candidate || term != self.current_term || !vote_granted {
            return;
        }
        self.votes_granted.insert(voter_id);
        if self.voters.has_quorum(&self.votes_granted) {
            self.become_leader(outbox);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries(
        &mut self,
        term: u64,
        leader_id: String,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RangeLogEntry>,
        leader_commit: u64,
        outbox: &mut RangeRaftOutbox,
    ) {
        if term < self.current_term {
            outbox.push_message(
                leader_id,
                RangeRaftMessage::AppendEntriesResponse {
                    group: self.group_id.clone(),
                    term: self.current_term,
                    follower_id: self.node_id.clone(),
                    success: false,
                    match_index: 0,
                    conflict_index: self.last_log_index().saturating_add(1),
                },
            );
            return;
        }
        self.become_follower(term, Some(leader_id.clone()));
        self.election_elapsed_ms = 0;

        if prev_log_index > self.last_log_index() {
            outbox.push_message(
                leader_id,
                RangeRaftMessage::AppendEntriesResponse {
                    group: self.group_id.clone(),
                    term: self.current_term,
                    follower_id: self.node_id.clone(),
                    success: false,
                    match_index: 0,
                    conflict_index: self.last_log_index().saturating_add(1),
                },
            );
            return;
        }
        if prev_log_index > 0 && self.term_at(prev_log_index) != prev_log_term {
            let conflict_term = self.term_at(prev_log_index);
            let conflict_index = self.first_index_of_term(conflict_term).max(1);
            outbox.push_message(
                leader_id,
                RangeRaftMessage::AppendEntriesResponse {
                    group: self.group_id.clone(),
                    term: self.current_term,
                    follower_id: self.node_id.clone(),
                    success: false,
                    match_index: 0,
                    conflict_index,
                },
            );
            return;
        }

        let entries_len = u64::try_from(entries.len()).expect("invariant: entries len fits u64");
        let last_matched_index = prev_log_index.saturating_add(entries_len);
        self.splice_log_entries(prev_log_index, entries);
        if leader_commit > self.commit_index {
            let next_commit = leader_commit.min(last_matched_index);
            if next_commit > self.commit_index {
                self.commit_index = next_commit;
            }
        }
        self.apply_committed(outbox);
        outbox.push_message(
            leader_id,
            RangeRaftMessage::AppendEntriesResponse {
                group: self.group_id.clone(),
                term: self.current_term,
                follower_id: self.node_id.clone(),
                success: true,
                match_index: last_matched_index,
                conflict_index: 0,
            },
        );
    }

    fn splice_log_entries(&mut self, prev_log_index: u64, entries: Vec<RangeLogEntry>) {
        let mut expected_index = prev_log_index;
        for entry in entries {
            expected_index = expected_index.saturating_add(1);
            assert_eq!(
                entry.index, expected_index,
                "invariant: AppendEntries entries must be contiguous from prev_log_index + 1"
            );
            if let Some(existing) = self.entry_at(entry.index) {
                if existing.term == entry.term {
                    continue;
                }
                assert!(
                    entry.index > self.commit_index,
                    "invariant: Raft cannot truncate committed log entry {} <= {}",
                    entry.index,
                    self.commit_index
                );
                let keep_len = usize::try_from(entry.index - 1)
                    .expect("invariant: log truncation index fits usize");
                self.log.truncate(keep_len);
            }
            self.log.push(entry);
        }
        self.recompute_active_voters();
    }

    fn handle_append_entries_response(
        &mut self,
        term: u64,
        follower_id: String,
        success: bool,
        match_index: u64,
        conflict_index: u64,
        outbox: &mut RangeRaftOutbox,
    ) {
        if term > self.current_term {
            self.become_follower(term, None);
            return;
        }
        if self.role != RaftRole::Leader || term != self.current_term {
            return;
        }
        if !self.voters.contains(&follower_id) {
            return;
        }
        if success {
            let prev_match = self.match_index.get(&follower_id).copied().unwrap_or(0);
            let next_match = prev_match.max(match_index);
            self.match_index.insert(follower_id.clone(), next_match);
            let prev_next = self.next_index.get(&follower_id).copied().unwrap_or(1);
            self.next_index.insert(
                follower_id.clone(),
                prev_next.max(next_match.saturating_add(1)),
            );
            self.advance_commit_index(outbox);
            if self.role == RaftRole::Leader
                && self.transfer_target.as_deref() == Some(follower_id.as_str())
                && next_match >= self.last_log_index()
            {
                self.finish_leadership_transfer(&follower_id, outbox);
            }
        } else {
            let cur_next = self.next_index.get(&follower_id).copied().unwrap_or(1);
            let decremented = cur_next.saturating_sub(1).max(1);
            let updated_next = if conflict_index > 0 {
                conflict_index.min(decremented).max(1)
            } else {
                decremented
            };
            self.next_index.insert(follower_id.clone(), updated_next);
            self.send_append_entries_to(&follower_id, outbox);
        }
    }

    fn handle_transfer_leadership(
        &mut self,
        term: u64,
        target_id: String,
        outbox: &mut RangeRaftOutbox,
    ) {
        if term < self.current_term {
            return;
        }
        if term > self.current_term {
            self.become_follower(term, None);
        }
        if target_id == self.node_id && self.voters.contains(&self.node_id) {
            self.start_election(outbox);
        }
    }

    fn finish_leadership_transfer(&mut self, target_id: &str, outbox: &mut RangeRaftOutbox) {
        let term = self.current_term;
        outbox.push_message(
            target_id.to_owned(),
            RangeRaftMessage::TransferLeadership {
                group: self.group_id.clone(),
                term,
                from_leader: self.node_id.clone(),
                target_id: target_id.to_owned(),
            },
        );
        self.become_follower(term, None);
    }

    fn broadcast_append_entries(&mut self, outbox: &mut RangeRaftOutbox) {
        let peers: Vec<String> = self
            .voters
            .all_voters()
            .into_iter()
            .filter(|peer| peer != &self.node_id)
            .collect();
        for peer in peers {
            self.send_append_entries_to(&peer, outbox);
        }
    }

    fn send_append_entries_to(&mut self, peer: &str, outbox: &mut RangeRaftOutbox) {
        let next_idx = self
            .next_index
            .get(peer)
            .copied()
            .unwrap_or_else(|| self.last_log_index().saturating_add(1))
            .max(1);
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.term_at(prev_log_index);
        let start_pos = usize::try_from(prev_log_index).expect("invariant: log index fits usize");
        let entries = if start_pos < self.log.len() {
            self.log[start_pos..].to_vec()
        } else {
            Vec::new()
        };
        outbox.push_message(
            peer.to_owned(),
            RangeRaftMessage::AppendEntries {
                group: self.group_id.clone(),
                term: self.current_term,
                leader_id: self.node_id.clone(),
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            },
        );
    }

    fn advance_commit_index(&mut self, outbox: &mut RangeRaftOutbox) {
        if self.role != RaftRole::Leader {
            return;
        }
        self.match_index
            .insert(self.node_id.clone(), self.last_log_index());
        let quorum_idx = self.voters.quorum_match_index(&self.match_index);
        // Raft Figure 8 safety: a leader only advances commit_index for entries from its own term.
        if quorum_idx > self.commit_index && self.term_at(quorum_idx) == self.current_term {
            self.commit_index = quorum_idx;
            self.apply_committed(outbox);
        }
    }

    fn apply_committed(&mut self, outbox: &mut RangeRaftOutbox) {
        while self.last_applied < self.commit_index {
            let next_apply = self.last_applied.saturating_add(1);
            let entry = self
                .entry_at(next_apply)
                .expect("invariant: commit_index must not exceed log length")
                .clone();
            self.last_applied = next_apply;
            match &entry.command {
                RangeRaftCommand::LeaveJointConfig => {
                    if self.role == RaftRole::Leader && !self.voters.is_in_current(&self.node_id) {
                        self.become_follower(self.current_term, None);
                    }
                }
                RangeRaftCommand::SplitGroup {
                    split_key,
                    right_range_id,
                    new_epoch,
                } => {
                    if !self.split_children.contains(right_range_id)
                        && key_strictly_inside(&self.key_lower, &self.key_upper, split_key)
                    {
                        let old_upper = self.key_upper.clone();
                        self.key_upper = Some(split_key.clone());
                        self.epoch = self.epoch.max(*new_epoch);
                        self.split_children.push(*right_range_id);
                        let split_voters = self.voters_at_index(next_apply);
                        outbox.push_split(RangeGroupSplitPlan {
                            parent_group_id: self.group_id.clone(),
                            right_group_id: RangeGroupId::new(
                                self.group_id.collection.clone(),
                                *right_range_id,
                            ),
                            split_key: split_key.clone(),
                            right_key_upper: old_upper,
                            new_epoch: self.epoch,
                            voters: split_voters,
                            term: self.current_term,
                        });
                    }
                }
                RangeRaftCommand::WriteBatch { .. }
                | RangeRaftCommand::EnterJointConfig { .. }
                | RangeRaftCommand::Noop => {}
            }
            outbox.committed.push(entry);
        }
    }

    fn recompute_active_voters(&mut self) {
        self.voters = self.voters_at_index(self.last_log_index());
    }

    fn voters_at_index(&self, up_to_index: u64) -> JointVoterSet {
        let mut voters = self.initial_voters.clone();
        for entry in &self.log {
            if entry.index > up_to_index {
                break;
            }
            match &entry.command {
                RangeRaftCommand::EnterJointConfig { next_voters } => {
                    if !next_voters.is_empty() {
                        voters.next = Some(next_voters.clone());
                    }
                }
                RangeRaftCommand::LeaveJointConfig => {
                    if let Some(next) = voters.next.take() {
                        voters.current = next;
                    }
                }
                RangeRaftCommand::WriteBatch { .. }
                | RangeRaftCommand::SplitGroup { .. }
                | RangeRaftCommand::Noop => {}
            }
        }
        voters
    }

    fn has_uncommitted_config_change(&self) -> bool {
        self.log.iter().any(|entry| {
            entry.index > self.commit_index
                && matches!(
                    entry.command,
                    RangeRaftCommand::EnterJointConfig { .. } | RangeRaftCommand::LeaveJointConfig
                )
        })
    }

    fn has_pending_split_id(&self, right_range_id: u64) -> bool {
        self.log.iter().any(|entry| {
            matches!(
                entry.command,
                RangeRaftCommand::SplitGroup {
                    right_range_id: existing,
                    ..
                } if existing == right_range_id
            )
        })
    }

    fn effective_pending_bounds(&self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let lower = self.key_lower.clone();
        let mut upper = self.key_upper.clone();
        for entry in &self.log {
            if entry.index <= self.last_applied {
                continue;
            }
            if let RangeRaftCommand::SplitGroup { split_key, .. } = &entry.command {
                if key_strictly_inside(&lower, &upper, split_key) {
                    upper = Some(split_key.clone());
                }
            }
        }
        (lower, upper)
    }

    fn pending_max_epoch(&self) -> u64 {
        let mut max_epoch = self.epoch;
        for entry in &self.log {
            if let RangeRaftCommand::SplitGroup { new_epoch, .. } = entry.command {
                max_epoch = max_epoch.max(new_epoch);
            }
        }
        max_epoch
    }

    fn is_candidate_log_up_to_date(&self, last_log_term: u64, last_log_index: u64) -> bool {
        let my_last_term = self.last_log_term();
        let my_last_index = self.last_log_index();
        last_log_term > my_last_term
            || (last_log_term == my_last_term && last_log_index >= my_last_index)
    }

    fn first_index_of_term(&self, term: u64) -> u64 {
        self.log
            .iter()
            .find(|entry| entry.term == term)
            .map_or(1, |entry| entry.index)
    }
}

fn key_in_bounds(lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>, key: &[u8]) -> bool {
    let ge_lower = lower.as_deref().is_none_or(|lo| key >= lo);
    let lt_upper = upper.as_deref().is_none_or(|hi| key < hi);
    ge_lower && lt_upper
}

fn key_strictly_inside(lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>, key: &[u8]) -> bool {
    let gt_lower = lower.as_deref().is_none_or(|lo| key > lo);
    let lt_upper = upper.as_deref().is_none_or(|hi| key < hi);
    gt_lower && lt_upper
}

/// Per-node Multi-Raft group router managing multiple concurrent `RangeRaftReplica` instances.
#[derive(Debug, Clone)]
pub struct MultiRaftRouter {
    node_id: String,
    groups: BTreeMap<RangeGroupId, RangeRaftReplica>,
    default_election_timeout_ms: u64,
    default_heartbeat_interval_ms: u64,
}

impl MultiRaftRouter {
    pub fn new(
        node_id: impl Into<String>,
        default_election_timeout_ms: u64,
        default_heartbeat_interval_ms: u64,
    ) -> Self {
        assert!(
            default_heartbeat_interval_ms > 0
                && default_election_timeout_ms > default_heartbeat_interval_ms,
            "invariant: MultiRaftRouter election timeout must exceed heartbeat interval > 0"
        );
        Self {
            node_id: node_id.into(),
            groups: BTreeMap::new(),
            default_election_timeout_ms,
            default_heartbeat_interval_ms,
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn add_group(&mut self, replica: RangeRaftReplica) {
        assert_eq!(
            replica.node_id, self.node_id,
            "invariant: MultiRaftRouter replica node_id must match router node_id"
        );
        self.groups.insert(replica.group_id.clone(), replica);
    }

    pub fn group(&self, group_id: &RangeGroupId) -> Option<&RangeRaftReplica> {
        self.groups.get(group_id)
    }

    pub fn group_mut(&mut self, group_id: &RangeGroupId) -> Option<&mut RangeRaftReplica> {
        self.groups.get_mut(group_id)
    }

    pub fn groups(&self) -> &BTreeMap<RangeGroupId, RangeRaftReplica> {
        &self.groups
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    pub fn route_key(&self, collection: &str, key: &[u8]) -> Option<&RangeRaftReplica> {
        self.groups
            .values()
            .find(|replica| replica.group_id.collection == collection && replica.key_contains(key))
    }

    /// Dispatches an incoming RPC message to the target group and spawns any split children.
    pub fn handle_message(&mut self, msg: RangeRaftMessage) -> RangeRaftOutbox {
        let group_id = msg.group().clone();
        let Some(replica) = self.groups.get_mut(&group_id) else {
            return RangeRaftOutbox::new();
        };
        let outbox = replica.handle_message(msg);
        self.spawn_split_children(&outbox);
        outbox
    }

    /// Ticks every hosted range group and spawns any split children deterministically.
    pub fn tick_all(&mut self, elapsed_ms: u64) -> Vec<(RangeGroupId, RangeRaftOutbox)> {
        let ids: Vec<RangeGroupId> = self.groups.keys().cloned().collect();
        let mut results = Vec::with_capacity(ids.len());
        let mut spawned_plans = Vec::new();
        for id in ids {
            if let Some(replica) = self.groups.get_mut(&id) {
                let outbox = replica.tick(elapsed_ms);
                spawned_plans.extend(outbox.all_splits());
                if !outbox.messages.is_empty()
                    || !outbox.committed.is_empty()
                    || outbox.split_spawned.is_some()
                {
                    results.push((id, outbox));
                }
            }
        }
        for plan in spawned_plans {
            self.install_split_child(&plan);
        }
        results
    }

    pub fn propose_write(
        &mut self,
        group_id: &RangeGroupId,
        key: Vec<u8>,
        payload_hash: [u8; 32],
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        let replica =
            self.groups
                .get_mut(group_id)
                .ok_or_else(|| MultiRaftError::UnknownGroup {
                    group: group_id.clone(),
                })?;
        let outbox = replica.propose_write(key, payload_hash)?;
        self.spawn_split_children(&outbox);
        Ok(outbox)
    }

    pub fn propose_joint_reconfig(
        &mut self,
        group_id: &RangeGroupId,
        next_voters: BTreeSet<String>,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        let replica =
            self.groups
                .get_mut(group_id)
                .ok_or_else(|| MultiRaftError::UnknownGroup {
                    group: group_id.clone(),
                })?;
        let outbox = replica.propose_joint_reconfig(next_voters)?;
        self.spawn_split_children(&outbox);
        Ok(outbox)
    }

    pub fn propose_leave_joint(
        &mut self,
        group_id: &RangeGroupId,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        let replica =
            self.groups
                .get_mut(group_id)
                .ok_or_else(|| MultiRaftError::UnknownGroup {
                    group: group_id.clone(),
                })?;
        let outbox = replica.propose_leave_joint()?;
        self.spawn_split_children(&outbox);
        Ok(outbox)
    }

    pub fn propose_split(
        &mut self,
        group_id: &RangeGroupId,
        split_key: Vec<u8>,
        right_range_id: u64,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        let right_group = RangeGroupId::new(group_id.collection.clone(), right_range_id);
        if self.groups.contains_key(&right_group) {
            return Err(MultiRaftError::SplitRangeIdCollision {
                group: group_id.clone(),
                right_range_id,
            });
        }
        let replica =
            self.groups
                .get_mut(group_id)
                .ok_or_else(|| MultiRaftError::UnknownGroup {
                    group: group_id.clone(),
                })?;
        let outbox = replica.propose_split(split_key, right_range_id)?;
        self.spawn_split_children(&outbox);
        Ok(outbox)
    }

    pub fn transfer_leadership(
        &mut self,
        group_id: &RangeGroupId,
        target_id: &str,
    ) -> Result<RangeRaftOutbox, MultiRaftError> {
        let replica =
            self.groups
                .get_mut(group_id)
                .ok_or_else(|| MultiRaftError::UnknownGroup {
                    group: group_id.clone(),
                })?;
        replica.transfer_leadership(target_id)
    }

    /// Simulates crashing and restarting every hosted group from durable state.
    pub fn restart_all_from_persistent_state(&mut self) {
        let snapshots: Vec<RangeRaftPersistentState> = self
            .groups
            .values()
            .map(RangeRaftReplica::snapshot_persistent_state)
            .collect();
        self.groups.clear();
        for snap in snapshots {
            let restarted = RangeRaftReplica::restart_from_persistent_state(snap);
            self.groups.insert(restarted.group_id.clone(), restarted);
        }
    }

    /// Verifies that all ranges for `collection` tile `[Min, Max)` with zero gaps or overlaps.
    pub fn verify_keyspace_continuity(&self, collection: &str) -> Result<(), String> {
        let mut ranges: Vec<&RangeRaftReplica> = self
            .groups
            .values()
            .filter(|replica| replica.group_id.collection == collection)
            .collect();
        if ranges.is_empty() {
            return Err(format!("collection {collection:?} has no range groups"));
        }
        ranges.sort_by(|a, b| a.key_lower.cmp(&b.key_lower));
        if ranges[0].key_lower.is_some() {
            return Err(format!(
                "collection {collection:?} first range {} does not start at Min",
                ranges[0].group_id
            ));
        }
        for pair in ranges.windows(2) {
            let left = pair[0];
            let right = pair[1];
            match (&left.key_upper, &right.key_lower) {
                (Some(left_hi), Some(right_lo)) if left_hi == right_lo => {}
                (left_hi, right_lo) => {
                    return Err(format!(
                        "collection {collection:?} discontinuity between {} (upper={left_hi:?}) \
                         and {} (lower={right_lo:?})",
                        left.group_id, right.group_id
                    ));
                }
            }
        }
        let last = ranges[ranges.len() - 1];
        if last.key_upper.is_some() {
            return Err(format!(
                "collection {collection:?} last range {} does not end at Max",
                last.group_id
            ));
        }
        Ok(())
    }

    fn spawn_split_children(&mut self, outbox: &RangeRaftOutbox) {
        for plan in outbox.all_splits() {
            self.install_split_child(&plan);
        }
    }

    fn install_split_child(&mut self, plan: &RangeGroupSplitPlan) {
        if self.groups.contains_key(&plan.right_group_id) {
            return;
        }
        let staggered_timeout = deterministic_child_timeout(
            &self.node_id,
            plan.right_group_id.range_id,
            self.default_election_timeout_ms,
        );
        let child = RangeRaftReplica::new(
            plan.right_group_id.clone(),
            self.node_id.clone(),
            plan.voters.clone(),
            Some(plan.split_key.clone()),
            plan.right_key_upper.clone(),
            plan.new_epoch,
            staggered_timeout,
            self.default_heartbeat_interval_ms,
        );
        self.groups.insert(plan.right_group_id.clone(), child);
    }
}

fn deterministic_child_timeout(node_id: &str, range_id: u64, base_timeout_ms: u64) -> u64 {
    let hash = node_id.bytes().fold(range_id, |acc, byte| {
        acc.wrapping_mul(31).wrapping_add(u64::from(byte))
    });
    let jitter = hash % 90;
    base_timeout_ms.saturating_add(jitter)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn voter_set(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    fn make_three_node_routers(group_id: &RangeGroupId) -> BTreeMap<String, MultiRaftRouter> {
        let voters = JointVoterSet::single(voter_set(&["n1", "n2", "n3"]));
        let mut routers = BTreeMap::new();
        for (idx, name) in ["n1", "n2", "n3"].iter().enumerate() {
            let timeout = 150 + u64::try_from(idx).expect("idx fits u64") * 45;
            let mut router = MultiRaftRouter::new(*name, timeout, 40);
            router.add_group(RangeRaftReplica::new(
                group_id.clone(),
                *name,
                voters.clone(),
                None,
                None,
                1,
                timeout,
                40,
            ));
            routers.insert((*name).to_owned(), router);
        }
        routers
    }

    fn deliver_all(
        routers: &mut BTreeMap<String, MultiRaftRouter>,
        mut pending: Vec<(String, RangeRaftMessage)>,
    ) {
        let mut guard = 0usize;
        while !pending.is_empty() {
            guard += 1;
            assert!(guard < 5_000, "invariant: message delivery must terminate");
            let mut next = Vec::new();
            for (target, msg) in pending {
                if let Some(router) = routers.get_mut(&target) {
                    let outbox = router.handle_message(msg);
                    next.extend(outbox.messages);
                }
            }
            pending = next;
        }
    }

    fn elect_leader(
        routers: &mut BTreeMap<String, MultiRaftRouter>,
        group_id: &RangeGroupId,
    ) -> String {
        let out = routers
            .get_mut("n1")
            .expect("n1 present")
            .group_mut(group_id)
            .expect("group present")
            .start_election_now();
        deliver_all(routers, out.messages);
        let leader = routers
            .values()
            .find(|r| {
                r.group(group_id)
                    .is_some_and(|g| g.role == RaftRole::Leader)
            })
            .expect("leader must be elected")
            .node_id()
            .to_owned();
        leader
    }

    #[test]
    fn joint_voter_set_enforces_exact_joint_majority_quorum() {
        let single = JointVoterSet::single(voter_set(&["a", "b", "c"]));
        assert!(!single.has_quorum(&voter_set(&["a"])));
        assert!(single.has_quorum(&voter_set(&["a", "b"])));

        let joint = JointVoterSet::joint(voter_set(&["a", "b", "c"]), voter_set(&["c", "d", "e"]));
        // Majority of old only -> false.
        assert!(!joint.has_quorum(&voter_set(&["a", "b"])));
        // Majority of new only -> false.
        assert!(!joint.has_quorum(&voter_set(&["d", "e"])));
        // Majority of both (via shared member c) -> true.
        assert!(joint.has_quorum(&voter_set(&["a", "c", "d"])));
        assert_eq!(joint.all_voters(), voter_set(&["a", "b", "c", "d", "e"]));

        let mut match_idx = BTreeMap::new();
        match_idx.insert("a".to_owned(), 10);
        match_idx.insert("b".to_owned(), 9);
        match_idx.insert("c".to_owned(), 8);
        match_idx.insert("d".to_owned(), 4);
        match_idx.insert("e".to_owned(), 3);
        // Old majority >= 9, new majority >= 4 -> joint quorum match index == 4.
        assert_eq!(joint.quorum_match_index(&match_idx), 4);
    }

    #[test]
    fn election_log_replication_and_figure8_commit_safety() {
        let gid = RangeGroupId::new("orders", 1);
        let mut routers = make_three_node_routers(&gid);
        let leader = elect_leader(&mut routers, &gid);
        assert_eq!(leader, "n1");

        // Propose writes and replicate across all nodes.
        let out = routers
            .get_mut("n1")
            .expect("n1 present")
            .propose_write(&gid, b"k1".to_vec(), [0x11; 32])
            .expect("leader write succeeds");
        deliver_all(&mut routers, out.messages);
        // Heartbeat propagates updated leader_commit to followers.
        let hb = routers.get_mut("n1").expect("n1 present").tick_all(40);
        for (_, o) in hb {
            deliver_all(&mut routers, o.messages);
        }

        for name in ["n1", "n2", "n3"] {
            let rep = routers[name].group(&gid).expect("group present");
            assert_eq!(rep.commit_index, 2); // Noop at 1 + WriteBatch at 2
            assert_eq!(rep.last_applied, 2);
        }

        // Figure 8 check: a leader cannot commit a prior-term entry without a current-term entry.
        let mut r = RangeRaftReplica::new(
            gid.clone(),
            "n1",
            JointVoterSet::single(voter_set(&["n1", "n2", "n3"])),
            None,
            None,
            1,
            150,
            40,
        );
        r.current_term = 3;
        r.role = RaftRole::Leader;
        r.log.push(RangeLogEntry {
            term: 1,
            index: 1,
            command: RangeRaftCommand::Noop,
        });
        r.match_index.insert("n1".to_owned(), 1);
        r.match_index.insert("n2".to_owned(), 1);
        r.match_index.insert("n3".to_owned(), 0);
        let mut outbox = RangeRaftOutbox::new();
        r.advance_commit_index(&mut outbox);
        assert_eq!(
            r.commit_index, 0,
            "Figure 8: must NOT commit term-1 entry while in term 3"
        );
    }

    #[test]
    fn joint_consensus_reconfig_and_leader_stepdown() {
        let gid = RangeGroupId::new("orders", 1);
        let mut routers = make_three_node_routers(&gid);
        // Add n4 router hosting the same group.
        let mut r4 = MultiRaftRouter::new("n4", 260, 40);
        r4.add_group(RangeRaftReplica::new(
            gid.clone(),
            "n4",
            JointVoterSet::single(voter_set(&["n1", "n2", "n3"])),
            None,
            None,
            1,
            260,
            40,
        ));
        routers.insert("n4".to_owned(), r4);

        let leader = elect_leader(&mut routers, &gid);
        assert_eq!(leader, "n1");

        // Transition voters from {n1, n2, n3} -> {n2, n3, n4} (excluding current leader n1!).
        let next_voters = voter_set(&["n2", "n3", "n4"]);
        let out = routers
            .get_mut("n1")
            .expect("n1")
            .propose_joint_reconfig(&gid, next_voters.clone())
            .expect("enter joint config succeeds");
        deliver_all(&mut routers, out.messages);
        assert!(routers["n1"].group(&gid).expect("g").voters.is_joint());

        let out = routers
            .get_mut("n1")
            .expect("n1")
            .propose_leave_joint(&gid)
            .expect("leave joint config succeeds");
        deliver_all(&mut routers, out.messages);

        // Once LeaveJointConfig commits, n1 is no longer in current voters and must step down!
        let n1 = routers["n1"].group(&gid).expect("g");
        assert_eq!(n1.voters.current, next_voters);
        assert_eq!(n1.voters.next, None);
        assert_eq!(n1.role, RaftRole::Follower);
    }

    #[test]
    fn leadership_transfer_and_online_range_split_preserve_keyspace_continuity() {
        let gid = RangeGroupId::new("orders", 1);
        let mut routers = make_three_node_routers(&gid);
        elect_leader(&mut routers, &gid);

        // Transfer leadership from n1 to n2.
        let out = routers
            .get_mut("n1")
            .expect("n1")
            .transfer_leadership(&gid, "n2")
            .expect("transfer leadership succeeds");
        deliver_all(&mut routers, out.messages);
        assert_eq!(routers["n2"].group(&gid).expect("g").role, RaftRole::Leader);
        assert_eq!(
            routers["n1"].group(&gid).expect("g").role,
            RaftRole::Follower
        );

        // Split range 1 at key b"m" into range 1 [Min, "m") and range 2 ["m", Max).
        let out = routers
            .get_mut("n2")
            .expect("n2")
            .propose_split(&gid, b"m".to_vec(), 2)
            .expect("split proposal succeeds");
        deliver_all(&mut routers, out.messages);
        // Propagate commit index to followers via heartbeat.
        let hb = routers.get_mut("n2").expect("n2").tick_all(40);
        for (_, o) in hb {
            deliver_all(&mut routers, o.messages);
        }

        let right_gid = RangeGroupId::new("orders", 2);
        for name in ["n1", "n2", "n3"] {
            let router = &routers[name];
            assert!(
                router.verify_keyspace_continuity("orders").is_ok(),
                "node {name} must preserve exact contiguous [Min, Max) coverage"
            );
            assert_eq!(router.group_count(), 2);
            let left = router.group(&gid).expect("left range present");
            let right = router.group(&right_gid).expect("right range present");
            assert_eq!(left.key_lower, None);
            assert_eq!(left.key_upper.as_deref(), Some(b"m".as_slice()));
            assert_eq!(right.key_lower.as_deref(), Some(b"m".as_slice()));
            assert_eq!(right.key_upper, None);
            assert_eq!(left.epoch, 2);
            assert_eq!(right.epoch, 2);
            assert_eq!(
                router.route_key("orders", b"a").expect("route a").group_id,
                gid
            );
            assert_eq!(
                router.route_key("orders", b"z").expect("route z").group_id,
                right_gid
            );
        }
    }

    #[test]
    fn pre_vote_protects_healthy_leader_and_elects_successor_after_leader_loss() {
        let gid = RangeGroupId::new("orders", 1);
        let mut routers = make_three_node_routers(&gid);
        elect_leader(&mut routers, &gid);

        // Healthy cluster: a stale node sending pre_vote must be rejected by healthy followers.
        let rogue_prevote = RangeRaftMessage::RequestVote {
            group: gid.clone(),
            term: 5,
            candidate_id: "n3".to_owned(),
            last_log_index: 10,
            last_log_term: 5,
            pre_vote: true,
        };
        let resp = routers
            .get_mut("n2")
            .expect("n2")
            .handle_message(rogue_prevote);
        assert_eq!(resp.messages.len(), 1);
        assert!(matches!(
            &resp.messages[0].1,
            RangeRaftMessage::RequestVoteResponse {
                vote_granted: false,
                pre_vote: true,
                ..
            }
        ));

        // Now simulate leader n1 vanishing: tick only n2 and n3 until Pre-Vote elects a new leader.
        let mut new_leader = None;
        for _ in 0..20 {
            let mut msgs = Vec::new();
            for name in ["n2", "n3"] {
                for (_, out) in routers.get_mut(name).expect("peer").tick_all(30) {
                    msgs.extend(out.messages);
                }
            }
            // Drop any message addressed to dead n1.
            let live_msgs: Vec<_> = msgs.into_iter().filter(|(dst, _)| dst != "n1").collect();
            let mut pending = live_msgs;
            while !pending.is_empty() {
                let mut next = Vec::new();
                for (dst, msg) in pending {
                    if dst == "n1" {
                        continue;
                    }
                    let out = routers
                        .get_mut(&dst)
                        .expect("live peer")
                        .handle_message(msg);
                    next.extend(out.messages);
                }
                pending = next;
            }
            for name in ["n2", "n3"] {
                if routers[name].group(&gid).expect("g").role == RaftRole::Leader {
                    new_leader = Some(name);
                }
            }
            if new_leader.is_some() {
                break;
            }
        }
        assert!(
            new_leader.is_some(),
            "Pre-Vote must smoothly elect a successor among surviving quorum"
        );
    }
}
