//! Live control-plane voter reconfiguration coordinator methods
//! (Wave 2 — Step 2 PR 3, ADR 0052 / ADR 0089 Step 5).
//!
//! Orchestrates single-server voter add/remove (`+/- 1`), two-phase Raft Joint
//! Consensus (`C_old -> C_old,new -> C_new`), learner catch-up gating on
//! `FileControlPlaneLog`, and regional voting-vs-data survival reporting.

use super::*;
use crate::cluster::failure_domain::FailureDomainMap;
use crate::cluster::voter_reconfig::{
    evaluate_regional_survival, group_regional_data_members, DataReplicaDurability,
    RegionalDataMember, RegionalSurvivalAssessment, StrictWritesVerdict, VoterConfig, VoterMember,
    VoterReconfigError, VoterReconfigMachine, VoterReconfigPhase, VoterReconfigPolicy,
    VoterReconfigTransition, VoterReconfigWarning, MIN_SINGLE_REGION_SURVIVAL_REGIONS,
};
use crate::replication::supervisor::{
    format_voter_reconfig_error, VoterReconfigLogEntry, VoterReconfigSnapshot,
};

const VOTER_SYNC_WAIT_MS: u64 = 5_000;

/// Result of a live control-plane voter reconfiguration or status inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterStatusReport {
    pub active_config: VoterConfig,
    pub phase: VoterReconfigPhase,
    pub config_index: u64,
    pub committed_index: u64,
    pub policy: VoterReconfigPolicy,
    pub pending_learners: BTreeMap<String, VoterMember>,
    pub warnings: Vec<VoterReconfigWarning>,
}

fn voter_reconfig_err_to_reddb(err: VoterReconfigError) -> RedDBError {
    RedDBError::InvalidOperation(format_voter_reconfig_error(&err))
}

fn classify_voter_proposal_rejection(context: &str, reply_error: String) -> RedDBError {
    let lower = reply_error.to_ascii_lowercase();
    if lower.contains("quorum unavailable")
        || lower.contains("not leader")
        || lower.contains("leadership changed")
        || lower.contains("persist control-plane")
    {
        RedDBError::Internal(format!("{context}: {reply_error}"))
    } else {
        RedDBError::InvalidOperation(reply_error)
    }
}

impl LiveClusterCoordinator {
    /// Snapshot the current live control-plane voter state (active config,
    /// phase, indices, policy, and non-voting learners).
    pub fn voter_status_report(&self) -> VoterStatusReport {
        self.sync_from_supervisor_log();
        self.supervisor.sync_voter_config_from_log();

        if let Some(snap) = self.supervisor.voter_reconfig_snapshot() {
            let pending_learners = self.compute_pending_learners(&snap.active_config, snap.policy);
            return VoterStatusReport {
                active_config: snap.active_config,
                phase: snap.phase,
                config_index: snap.config_index,
                committed_index: snap.committed_index,
                policy: snap.policy,
                pending_learners,
                warnings: Vec::new(),
            };
        }

        let default_policy = VoterReconfigPolicy::default();
        let active_config = match self.bootstrap_voter_members(default_policy) {
            Ok((initial_voters, _)) => VoterConfig::Single(initial_voters),
            Err(_) => VoterConfig::Single(BTreeMap::new()),
        };
        let pending_learners = self.compute_pending_learners(&active_config, default_policy);
        VoterStatusReport {
            active_config,
            phase: VoterReconfigPhase::Stable,
            config_index: 0,
            committed_index: 0,
            policy: default_policy,
            pending_learners,
            warnings: Vec::new(),
        }
    }

    /// JSON representation of the cluster's control-plane voter configuration,
    /// reconfiguration phase, pending learners, and ADR 0089 regional survival
    /// assessment (when `region` failure-domain labels are present).
    pub fn voter_status_json(&self) -> serde_json::Value {
        let report = self.voter_status_report();
        let active_voter_ids: Vec<String> = report
            .active_config
            .active_voter_ids()
            .into_iter()
            .collect();
        let regional_survival = self.evaluate_live_regional_survival(&report.active_config);
        serde_json::json!({
            "active_config": report.active_config,
            "active_voter_ids": active_voter_ids,
            "phase": report.phase,
            "config_index": report.config_index,
            "committed_index": report.committed_index,
            "policy": report.policy,
            "pending_learners": report.pending_learners,
            "leader_id": self.supervisor.leader_id(),
            "supervisor_term": self.supervisor.current_term(),
            "control_plane_commit_index": self.supervisor.control_plane_commit_index(),
            "regional_survival": regional_survival,
        })
    }

    /// Promote a caught-up cluster member into the active control-plane voter
    /// set via single-server `AddSingleVoter` (`DurableControlPlaneKind::MembershipChange`).
    pub async fn add_voter(self: &Arc<Self>, node_id: &str) -> RedDBResult<VoterStatusReport> {
        let policy = self.current_voter_policy();
        self.add_voter_with_policy(node_id, policy).await
    }

    /// Promote a caught-up cluster member into the active control-plane voter
    /// set while enforcing an explicit [`VoterReconfigPolicy`].
    pub async fn add_voter_with_policy(
        self: &Arc<Self>,
        node_id: &str,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        let node_id = node_id.trim();
        if node_id.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "add_voter requires a non-empty `node_id`".into(),
            ));
        }
        self.sync_from_supervisor_log();
        self.supervisor.sync_voter_config_from_log();

        let peer = self.peer_info(node_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("member `{node_id}` is not a cluster member"))
        })?;
        let snapshot = self.ensure_voter_snapshot(policy)?;
        if snapshot.committed_index < snapshot.config_index
            || snapshot.phase != VoterReconfigPhase::Stable
        {
            return Err(voter_reconfig_err_to_reddb(
                VoterReconfigError::ConcurrentReconfigInFlight {
                    config_index: snapshot.config_index,
                    committed_index: snapshot.committed_index,
                    phase: snapshot.phase,
                },
            ));
        }
        self.verify_learner_caught_up_if_leader(node_id)?;

        let mut staged = self.staged_machine_from_snapshot(&snapshot, policy)?;
        let learner = self.voter_member_for_peer(&peer, policy, true)?;
        staged
            .register_learner(learner)
            .map_err(voter_reconfig_err_to_reddb)?;
        staged
            .mark_learner_caught_up(node_id)
            .map_err(voter_reconfig_err_to_reddb)?;
        let outcome = staged
            .propose(VoterReconfigTransition::AddSingleVoter {
                node_id: node_id.to_owned(),
            })
            .map_err(voter_reconfig_err_to_reddb)?;

        let log_entry = VoterReconfigLogEntry {
            peer_addrs: self.collect_voter_peer_addrs(&outcome.active_config, &snapshot.peer_addrs),
            config: outcome.active_config,
            phase: outcome.phase,
            policy,
        };
        let committed_index = self
            .propose_voter_log_entry("add_voter", &log_entry)
            .await?;
        self.wait_for_voter_cp_index(committed_index).await?;
        let mut report = self.voter_status_report();
        report.warnings = outcome.warnings;
        Ok(report)
    }

    /// Demote/remove one active control-plane voter via single-server
    /// `RemoveSingleVoter` (`DurableControlPlaneKind::MembershipChange`).
    pub async fn remove_voter(self: &Arc<Self>, node_id: &str) -> RedDBResult<VoterStatusReport> {
        let policy = self.current_voter_policy();
        self.remove_voter_with_policy(node_id, policy).await
    }

    /// Demote/remove one active control-plane voter while enforcing an explicit
    /// [`VoterReconfigPolicy`].
    pub async fn remove_voter_with_policy(
        self: &Arc<Self>,
        node_id: &str,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        let node_id = node_id.trim();
        if node_id.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "remove_voter requires a non-empty `node_id`".into(),
            ));
        }
        self.sync_from_supervisor_log();
        self.supervisor.sync_voter_config_from_log();

        let snapshot = self.ensure_voter_snapshot(policy)?;
        if snapshot.committed_index < snapshot.config_index
            || snapshot.phase != VoterReconfigPhase::Stable
        {
            return Err(voter_reconfig_err_to_reddb(
                VoterReconfigError::ConcurrentReconfigInFlight {
                    config_index: snapshot.config_index,
                    committed_index: snapshot.committed_index,
                    phase: snapshot.phase,
                },
            ));
        }

        let mut staged = self.staged_machine_from_snapshot(&snapshot, policy)?;
        let outcome = staged
            .propose(VoterReconfigTransition::RemoveSingleVoter {
                node_id: node_id.to_owned(),
            })
            .map_err(voter_reconfig_err_to_reddb)?;

        let log_entry = VoterReconfigLogEntry {
            peer_addrs: self.collect_voter_peer_addrs(&outcome.active_config, &snapshot.peer_addrs),
            config: outcome.active_config,
            phase: outcome.phase,
            policy,
        };
        let committed_index = self
            .propose_voter_log_entry("remove_voter", &log_entry)
            .await?;
        self.wait_for_voter_cp_index(committed_index).await?;
        let mut report = self.voter_status_report();
        report.warnings = outcome.warnings;
        Ok(report)
    }

    /// Phase 1 of two-phase Raft Joint Consensus (`C_old -> C_old,new`):
    /// validates every newly promoted peer is caught up on `FileControlPlaneLog`
    /// and commits `VoterConfig::Joint` (`phase == JointCommitted`) without yet
    /// proposing Phase 2 (`C_new`).
    pub async fn replace_voters_joint_phase1(
        self: &Arc<Self>,
        new_voter_ids: BTreeSet<String>,
    ) -> RedDBResult<VoterStatusReport> {
        let policy = self.current_voter_policy();
        self.replace_voters_joint_phase1_with_policy(new_voter_ids, policy)
            .await
    }

    /// Phase 1 of two-phase Raft Joint Consensus with an explicit
    /// [`VoterReconfigPolicy`].
    pub async fn replace_voters_joint_phase1_with_policy(
        self: &Arc<Self>,
        new_voter_ids: BTreeSet<String>,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        if new_voter_ids.is_empty() {
            return Err(voter_reconfig_err_to_reddb(VoterReconfigError::ZeroVoters));
        }
        self.sync_from_supervisor_log();
        self.supervisor.sync_voter_config_from_log();

        let snapshot = self.ensure_voter_snapshot(policy)?;
        if snapshot.committed_index < snapshot.config_index
            || snapshot.phase != VoterReconfigPhase::Stable
        {
            return Err(voter_reconfig_err_to_reddb(
                VoterReconfigError::ConcurrentReconfigInFlight {
                    config_index: snapshot.config_index,
                    committed_index: snapshot.committed_index,
                    phase: snapshot.phase,
                },
            ));
        }

        let old_active_ids = snapshot.active_config.active_voter_ids();
        let mut new_voters = BTreeMap::new();
        for id in &new_voter_ids {
            let trimmed = id.trim();
            if trimmed.is_empty() {
                return Err(voter_reconfig_err_to_reddb(
                    VoterReconfigError::InvalidMember {
                        node_id: id.clone(),
                        reason: "node_id must be non-empty".to_owned(),
                    },
                ));
            }
            if !old_active_ids.contains(trimmed) {
                self.verify_learner_caught_up_if_leader(trimmed)?;
            }
            let member = self.voter_member_for_id(trimmed, &snapshot.active_config, policy)?;
            new_voters.insert(trimmed.to_owned(), member);
        }

        let mut staged = self.staged_machine_from_snapshot(&snapshot, policy)?;
        for (id, member) in &new_voters {
            if !old_active_ids.contains(id) {
                staged
                    .register_learner(VoterMember::learner(
                        id.as_str(),
                        member.region.as_str(),
                        member.is_witness,
                    ))
                    .map_err(voter_reconfig_err_to_reddb)?;
                staged
                    .mark_learner_caught_up(id)
                    .map_err(voter_reconfig_err_to_reddb)?;
            }
        }
        let outcome = staged
            .propose(VoterReconfigTransition::ReplaceJoint { new_voters })
            .map_err(voter_reconfig_err_to_reddb)?;

        let log_entry = VoterReconfigLogEntry {
            peer_addrs: self.collect_voter_peer_addrs(&outcome.active_config, &snapshot.peer_addrs),
            config: outcome.active_config,
            phase: outcome.phase,
            policy,
        };
        let committed_index = self
            .propose_voter_log_entry("replace_voters_joint(phase1)", &log_entry)
            .await?;
        self.wait_for_voter_cp_index(committed_index).await?;
        let mut report = self.voter_status_report();
        report.warnings = outcome.warnings;
        Ok(report)
    }

    /// Phase 2 of two-phase Raft Joint Consensus (`C_old,new -> C_new`):
    /// commits the final single-config `C_new` once `C_old,new` is committed.
    pub async fn finalize_joint_voters(self: &Arc<Self>) -> RedDBResult<VoterStatusReport> {
        self.sync_from_supervisor_log();
        self.supervisor.sync_voter_config_from_log();

        let snapshot = self.supervisor.voter_reconfig_snapshot().ok_or_else(|| {
            voter_reconfig_err_to_reddb(VoterReconfigError::InvalidTransition {
                reason: "no committed joint config to finalize".to_owned(),
            })
        })?;
        let mut staged = self.staged_machine_from_snapshot(&snapshot, snapshot.policy)?;
        let outcome = staged
            .finalize_joint_to_new()
            .map_err(voter_reconfig_err_to_reddb)?;

        let log_entry = VoterReconfigLogEntry {
            peer_addrs: self.collect_voter_peer_addrs(&outcome.active_config, &snapshot.peer_addrs),
            config: outcome.active_config,
            phase: outcome.phase,
            policy: snapshot.policy,
        };
        let committed_index = self
            .propose_voter_log_entry("replace_voters_joint(phase2)", &log_entry)
            .await?;
        self.wait_for_voter_cp_index(committed_index).await?;
        let mut report = self.voter_status_report();
        report.warnings = outcome.warnings;
        Ok(report)
    }

    /// Atomically replace the active control-plane voter set via two-phase Raft
    /// Joint Consensus (`C_old -> C_old,new -> C_new`).
    pub async fn replace_voters_joint(
        self: &Arc<Self>,
        new_voter_ids: BTreeSet<String>,
    ) -> RedDBResult<VoterStatusReport> {
        let policy = self.current_voter_policy();
        self.replace_voters_joint_with_policy(new_voter_ids, policy)
            .await
    }

    /// Atomically replace the active control-plane voter set via two-phase Raft
    /// Joint Consensus while enforcing an explicit [`VoterReconfigPolicy`].
    pub async fn replace_voters_joint_with_policy(
        self: &Arc<Self>,
        new_voter_ids: BTreeSet<String>,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        let phase1 = self
            .replace_voters_joint_phase1_with_policy(new_voter_ids, policy)
            .await?;
        let mut phase2 = self.finalize_joint_voters().await?;
        if phase2.warnings.is_empty() {
            phase2.warnings = phase1.warnings;
        }
        Ok(phase2)
    }

    pub fn add_voter_blocking(self: &Arc<Self>, node_id: &str) -> RedDBResult<VoterStatusReport> {
        self.block_on_cluster(self.add_voter(node_id))?
    }

    pub fn add_voter_with_policy_blocking(
        self: &Arc<Self>,
        node_id: &str,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        self.block_on_cluster(self.add_voter_with_policy(node_id, policy))?
    }

    pub fn remove_voter_blocking(
        self: &Arc<Self>,
        node_id: &str,
    ) -> RedDBResult<VoterStatusReport> {
        self.block_on_cluster(self.remove_voter(node_id))?
    }

    pub fn remove_voter_with_policy_blocking(
        self: &Arc<Self>,
        node_id: &str,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        self.block_on_cluster(self.remove_voter_with_policy(node_id, policy))?
    }

    pub fn replace_voters_joint_blocking(
        self: &Arc<Self>,
        new_voter_ids: BTreeSet<String>,
    ) -> RedDBResult<VoterStatusReport> {
        self.block_on_cluster(self.replace_voters_joint(new_voter_ids))?
    }

    pub fn replace_voters_joint_with_policy_blocking(
        self: &Arc<Self>,
        new_voter_ids: BTreeSet<String>,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterStatusReport> {
        self.block_on_cluster(self.replace_voters_joint_with_policy(new_voter_ids, policy))?
    }

    // --- Internal helpers ---

    fn current_voter_policy(&self) -> VoterReconfigPolicy {
        self.supervisor
            .voter_reconfig_snapshot()
            .map(|snap| snap.policy)
            .unwrap_or_default()
    }

    fn verify_learner_caught_up_if_leader(&self, node_id: &str) -> RedDBResult<()> {
        if !self.supervisor.is_control_leader() {
            return Ok(());
        }
        let commit_idx = self.supervisor.control_plane_commit_index();
        let matched = self.supervisor.peer_control_match_index(node_id);
        if !matched.is_some_and(|idx| idx >= commit_idx) {
            return Err(voter_reconfig_err_to_reddb(
                VoterReconfigError::LearnerNotCaughtUp {
                    node_id: node_id.to_owned(),
                },
            ));
        }
        Ok(())
    }

    fn ensure_voter_snapshot(
        &self,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterReconfigSnapshot> {
        if let Some(snap) = self.supervisor.voter_reconfig_snapshot() {
            return Ok(snap);
        }
        let (initial_voters, initial_addrs) = self.bootstrap_voter_members(policy)?;
        self.supervisor
            .ensure_voter_machine_initialized(
                initial_voters,
                VoterReconfigPolicy::default(),
                initial_addrs,
            )
            .map_err(voter_reconfig_err_to_reddb)
    }

    fn staged_machine_from_snapshot(
        &self,
        snapshot: &VoterReconfigSnapshot,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterReconfigMachine> {
        if snapshot.committed_index < snapshot.config_index {
            return Err(voter_reconfig_err_to_reddb(
                VoterReconfigError::ConcurrentReconfigInFlight {
                    config_index: snapshot.config_index,
                    committed_index: snapshot.committed_index,
                    phase: snapshot.phase,
                },
            ));
        }
        VoterReconfigMachine::recover_from_durable_state(
            snapshot.active_config.clone(),
            snapshot.committed_index,
            None,
            policy,
        )
        .map_err(voter_reconfig_err_to_reddb)
    }

    fn bootstrap_voter_members(
        &self,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<(BTreeMap<String, VoterMember>, BTreeMap<String, String>)> {
        let peers_map = self.peers.read();
        let mut voters = BTreeMap::new();
        let mut addrs = BTreeMap::new();

        if !self.config.peers.is_empty() {
            for static_peer in &self.config.peers {
                let Some(live_peer) = peers_map.get(&static_peer.node_id) else {
                    continue;
                };
                let member = self.voter_member_for_peer(live_peer, policy, false)?;
                voters.insert(live_peer.node_id.clone(), member);
                if !live_peer.grpc_addr.is_empty() {
                    addrs.insert(live_peer.node_id.clone(), live_peer.grpc_addr.clone());
                }
            }
        }
        if voters.is_empty() {
            if let Some(self_peer) = peers_map.get(&self.config.node_id) {
                let member = self.voter_member_for_peer(self_peer, policy, false)?;
                voters.insert(self_peer.node_id.clone(), member);
                if !self_peer.grpc_addr.is_empty() {
                    addrs.insert(self_peer.node_id.clone(), self_peer.grpc_addr.clone());
                }
            }
        }
        Ok((voters, addrs))
    }

    fn voter_member_for_id(
        &self,
        node_id: &str,
        current_config: &VoterConfig,
        policy: VoterReconfigPolicy,
    ) -> RedDBResult<VoterMember> {
        if let Some(peer) = self.peer_info(node_id) {
            return self.voter_member_for_peer(&peer, policy, false);
        }
        let existing = match current_config {
            VoterConfig::Single(map) => map.get(node_id).cloned(),
            VoterConfig::Joint {
                old_voters,
                new_voters,
            } => old_voters
                .get(node_id)
                .or_else(|| new_voters.get(node_id))
                .cloned(),
        };
        existing.ok_or_else(|| {
            RedDBError::InvalidOperation(format!("member `{node_id}` is not a cluster member"))
        })
    }

    fn voter_member_for_peer(
        &self,
        peer: &ClusterPeerInfo,
        policy: VoterReconfigPolicy,
        catching_up: bool,
    ) -> RedDBResult<VoterMember> {
        let fd_opt = self
            .failure_domains
            .read()
            .get(&peer.node_id)
            .cloned()
            .or_else(|| FailureDomainMap::from_map(peer.failure_domains.clone()).ok());
        let region = match fd_opt.as_ref().and_then(FailureDomainMap::region) {
            Some(r) => r.to_owned(),
            None if policy.require_single_region_survival => {
                return Err(voter_reconfig_err_to_reddb(
                    VoterReconfigError::MissingRegion {
                        node_id: peer.node_id.clone(),
                    },
                ));
            }
            None => fd_opt
                .as_ref()
                .and_then(FailureDomainMap::zone)
                .unwrap_or("default")
                .to_owned(),
        };
        if catching_up {
            Ok(VoterMember::learner(
                peer.node_id.as_str(),
                region,
                peer.is_witness,
            ))
        } else if peer.is_witness {
            Ok(VoterMember::witness_voter(peer.node_id.as_str(), region))
        } else {
            Ok(VoterMember::data_voter(peer.node_id.as_str(), region))
        }
    }

    fn collect_voter_peer_addrs(
        &self,
        config: &VoterConfig,
        existing_addrs: &BTreeMap<String, String>,
    ) -> BTreeMap<String, String> {
        let peers = self.peers.read();
        let mut out = BTreeMap::new();
        for id in config.active_voter_ids() {
            let addr = peers
                .get(&id)
                .map(|p| p.grpc_addr.clone())
                .filter(|a| !a.is_empty())
                .or_else(|| existing_addrs.get(&id).cloned().filter(|a| !a.is_empty()))
                .or_else(|| {
                    (id == self.config.node_id && !self.config.grpc_advertise_addr.is_empty())
                        .then(|| self.config.grpc_advertise_addr.clone())
                });
            if let Some(addr) = addr {
                out.insert(id, addr);
            }
        }
        out
    }

    fn compute_pending_learners(
        &self,
        active_config: &VoterConfig,
        policy: VoterReconfigPolicy,
    ) -> BTreeMap<String, VoterMember> {
        let active_ids = active_config.active_voter_ids();
        let is_leader = self.supervisor.is_control_leader();
        let commit_idx = self.supervisor.control_plane_commit_index();
        let peers = self.peers.read();
        let mut learners = BTreeMap::new();
        for (id, peer) in peers.iter() {
            if active_ids.contains(id) {
                continue;
            }
            let caught_up = is_leader
                && self
                    .supervisor
                    .peer_control_match_index(id)
                    .is_some_and(|matched| matched >= commit_idx);
            if let Ok(mut member) = self.voter_member_for_peer(peer, policy, true) {
                member.catching_up = !caught_up;
                learners.insert(id.clone(), member);
            }
        }
        learners
    }

    fn evaluate_live_regional_survival(&self, active_config: &VoterConfig) -> serde_json::Value {
        let active_ids = active_config.active_voter_ids();
        if active_ids.is_empty() {
            return serde_json::Value::Null;
        }
        let domains = self.failure_domains.read();
        let peers = self.peers.read();
        let draining = self.draining_peers.read();

        // Only emit regional survival assessment when every active voter has an
        // explicit `region` failure-domain label.
        let mut regions = BTreeSet::new();
        for id in &active_ids {
            let explicit_region =
                domains
                    .get(id)
                    .and_then(FailureDomainMap::region)
                    .or_else(|| {
                        peers
                            .get(id)
                            .and_then(|p| p.failure_domains.get("region").map(String::as_str))
                    });
            let Some(region) = explicit_region.filter(|r| !r.trim().is_empty()) else {
                return serde_json::Value::Null;
            };
            regions.insert(region.to_owned());
        }

        let mut regional_members = Vec::new();
        for peer in peers.values() {
            let fd_opt = domains
                .get(&peer.node_id)
                .cloned()
                .or_else(|| FailureDomainMap::from_map(peer.failure_domains.clone()).ok());
            let Some(fd) = fd_opt else {
                continue;
            };
            let durability = if peer.is_witness {
                DataReplicaDurability::Witness
            } else {
                DataReplicaDurability::FullDurable
            };
            let is_active = !draining.contains(&peer.node_id);
            if let Ok(member) = RegionalDataMember::from_failure_domains(
                peer.node_id.as_str(),
                &fd,
                durability,
                peer.is_witness,
                is_active,
            ) {
                regions.insert(member.region.clone());
                regional_members.push(member);
            }
        }
        if regional_members.is_empty() {
            return serde_json::Value::Null;
        }

        let by_region = group_regional_data_members(&regional_members);
        let baseline = evaluate_regional_survival(active_config, &by_region, &BTreeSet::new());
        let mut single_region_loss: BTreeMap<String, RegionalSurvivalAssessment> = BTreeMap::new();
        for region in &regions {
            let removed = BTreeSet::from([region.clone()]);
            single_region_loss.insert(
                region.clone(),
                evaluate_regional_survival(active_config, &by_region, &removed),
            );
        }
        let can_survive_any_single_region_loss = regions.len()
            >= MIN_SINGLE_REGION_SURVIVAL_REGIONS
            && single_region_loss
                .values()
                .all(|a| a.strict_writes_verdict == StrictWritesVerdict::ResumeStrict);

        serde_json::json!({
            "regions": regions,
            "baseline": baseline,
            "single_region_loss": single_region_loss,
            "can_survive_any_single_region_loss": can_survive_any_single_region_loss,
        })
    }

    async fn propose_voter_log_entry(
        self: &Arc<Self>,
        context: &str,
        entry: &VoterReconfigLogEntry,
    ) -> RedDBResult<u64> {
        let payload = serde_json::to_vec(entry)
            .map_err(|err| RedDBError::Internal(format!("serialize {context}: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::MembershipChange, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(classify_voter_proposal_rejection(context, reply.error));
        }
        Ok(reply.index)
    }

    async fn wait_for_voter_cp_index(&self, target_index: u64) -> RedDBResult<()> {
        let deadline = Instant::now() + Duration::from_millis(VOTER_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            self.supervisor.sync_voter_config_from_log();
            if self.supervisor.control_plane_commit_index() >= target_index {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Internal(format!(
                    "voter MembershipChange entry {target_index} committed \
                     but local supervisor log did not catch up"
                )));
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
}
