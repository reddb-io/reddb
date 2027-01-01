#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{BTreeMap, BTreeSet};

use reddb_engine::hlc::DEFAULT_MAX_CLOCK_OFFSET_MS;
use reddb_topology::multi_raft::{
    JointVoterSet, MultiRaftRouter, RaftRole, RangeGroupId, RangeLogEntry, RangeRaftCommand,
    RangeRaftMessage, RangeRaftOutbox, RangeRaftReplica,
};

use crate::clock::SimClock;
use crate::network::{FaultProfile, SimNetwork};
use crate::rng::SimRng;
use crate::scenarios::DigestHasher;

const BASE_SIM_TIME_MS: u64 = 1_700_000_000_000;
const TICK_STEP_MS: u64 = 25;
const CHAOS_TICKS: usize = 56;
const SETTLE_TICKS: usize = 32;
const HEARTBEAT_INTERVAL_MS: u64 = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiRaftSimSummary {
    pub seed: u64,
    pub node_count: usize,
    pub elections_observed: u64,
    pub writes_committed: u64,
    pub splits_committed: u64,
    pub reconfigs_completed: u64,
    pub transfers_initiated: u64,
    pub restarts_injected: u64,
    pub final_group_count: usize,
    pub digest: u64,
}

struct MultiRaftClusterSim {
    seed: u64,
    node_count: usize,
    clock: SimClock,
    rng: SimRng,
    network: SimNetwork<RangeRaftMessage>,
    routers: Vec<MultiRaftRouter>,
    node_names: Vec<String>,
    leaders_seen: BTreeMap<(RangeGroupId, u64), String>,
    committed_oracle: BTreeMap<(RangeGroupId, u64), RangeLogEntry>,
    next_orders_range_id: u64,
    write_seq: u64,
    reconfig_stage: u8,
    writes_committed: u64,
    splits_committed: u64,
    reconfigs_completed: u64,
    transfers_initiated: u64,
    restarts_injected: u64,
    digest: DigestHasher,
}

pub fn sim_multi_raft_range_groups(seed: u64) -> MultiRaftSimSummary {
    let mut sim = MultiRaftClusterSim::new(seed);
    for tick in 0..CHAOS_TICKS {
        sim.step_chaos_tick(tick);
    }
    sim.network.heal_all();
    sim.network.set_profile(FaultProfile::ideal());
    for tick in 0..SETTLE_TICKS {
        sim.step_settle_tick(tick);
    }
    sim.finish()
}

impl MultiRaftClusterSim {
    fn new(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed);
        let node_count = rng.gen_usize(3..6);
        let clock = SimClock::new(BASE_SIM_TIME_MS, 0, DEFAULT_MAX_CLOCK_OFFSET_MS);
        let node_names: Vec<String> = (0..node_count).map(|idx| format!("mr-{idx}")).collect();
        let initial_voter_ids: BTreeSet<String> = node_names.iter().take(3).cloned().collect();
        let initial_voters = JointVoterSet::single(initial_voter_ids);

        let mut routers = Vec::with_capacity(node_count);
        for (idx, name) in node_names.iter().enumerate() {
            let base_timeout =
                130 + u64::try_from(idx).expect("fits u64") * 45 + rng.gen_range(0..25);
            let mut router =
                MultiRaftRouter::new(name.clone(), base_timeout, HEARTBEAT_INTERVAL_MS);
            for (coll_idx, coll) in ["orders", "events"].iter().enumerate() {
                let timeout = base_timeout + u64::try_from(coll_idx).expect("fits u64") * 20;
                let replica = RangeRaftReplica::new(
                    RangeGroupId::new(*coll, 1),
                    name.clone(),
                    initial_voters.clone(),
                    None,
                    None,
                    1,
                    timeout,
                    HEARTBEAT_INTERVAL_MS,
                );
                router.add_group(replica);
            }
            routers.push(router);
        }

        let profile = FaultProfile {
            delay_ms_min: 1,
            delay_ms_max: 16,
            drop_pct: 8,
            duplicate_pct: 8,
        };
        Self {
            seed,
            node_count,
            clock,
            rng,
            network: SimNetwork::new(node_count, profile),
            routers,
            node_names,
            leaders_seen: BTreeMap::new(),
            committed_oracle: BTreeMap::new(),
            next_orders_range_id: 2,
            write_seq: 0,
            reconfig_stage: 0,
            writes_committed: 0,
            splits_committed: 0,
            reconfigs_completed: 0,
            transfers_initiated: 0,
            restarts_injected: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn step_chaos_tick(&mut self, tick: usize) {
        self.clock.advance_by(TICK_STEP_MS);
        self.inject_chaos_faults(tick);
        self.deliver_due_messages();
        self.tick_all_routers();
        self.drive_client_operations(tick, true);
        self.deliver_due_messages();
        self.assert_all_five_raft_invariants();
    }

    fn step_settle_tick(&mut self, tick: usize) {
        self.clock.advance_by(TICK_STEP_MS);
        self.deliver_due_messages();
        self.tick_all_routers();
        if tick < SETTLE_TICKS / 2 {
            self.drive_client_operations(CHAOS_TICKS + tick, false);
        }
        self.deliver_due_messages();
        self.assert_all_five_raft_invariants();
    }

    fn inject_chaos_faults(&mut self, tick: usize) {
        if tick.is_multiple_of(14) {
            self.network.heal_all();
        } else if tick % 14 == 5 && self.rng.chance_pct(65) {
            let victim = self.rng.gen_usize(0..self.node_count);
            if self.rng.chance_pct(55) {
                self.network.isolate(victim);
            } else {
                let peer = (victim + 1) % self.node_count;
                self.network.partition_link(victim, peer);
            }
        }
        if tick > 6 && tick % 18 == 11 && self.rng.chance_pct(60) {
            let victim = self.rng.gen_usize(0..self.node_count);
            self.routers[victim].restart_all_from_persistent_state();
            self.restarts_injected += 1;
            self.digest
                .mix_u64(u64::try_from(victim).expect("fits u64") ^ 0xa5a5);
        }
    }

    fn tick_all_routers(&mut self) {
        for src in 0..self.node_count {
            let outputs = self.routers[src].tick_all(TICK_STEP_MS);
            for (_, outbox) in outputs {
                self.process_outbox(src, outbox);
            }
        }
    }

    fn deliver_due_messages(&mut self) {
        let now_ms = self.clock.now_ms();
        while let Some(env) = self.network.pop_due(now_ms) {
            let dst = env.to;
            let outbox = self.routers[dst].handle_message(env.payload);
            self.process_outbox(dst, outbox);
        }
    }

    fn process_outbox(&mut self, src: usize, outbox: RangeRaftOutbox) {
        let now_ms = self.clock.now_ms();
        for (target_name, msg) in outbox.messages {
            if let Some(dst) = self.node_index(&target_name) {
                self.network.send(src, dst, now_ms, msg, &mut self.rng);
            }
        }
    }

    fn drive_client_operations(&mut self, tick: usize, allow_transfer: bool) {
        // 1. Propose writes on active leaders across all collections.
        self.try_propose_write_on_any_leader();

        // 2. Drive online range split on "orders" up to 3 splits per seed.
        if tick >= 12 && self.next_orders_range_id <= 4 && tick % 10 == 2 {
            self.try_propose_orders_split();
        }

        // 3. Drive joint consensus voter reconfiguration on "events".
        self.try_advance_events_joint_reconfig(tick);

        // 4. Drive graceful leadership transfer during chaos.
        if allow_transfer && tick >= 14 && tick.is_multiple_of(17) {
            self.try_transfer_leadership();
        }
    }

    fn try_propose_write_on_any_leader(&mut self) {
        let candidates = self.find_active_leaders();
        if candidates.is_empty() {
            return;
        }
        let pick = self.rng.gen_usize(0..candidates.len());
        let (leader_idx, group_id) = candidates[pick].clone();
        let Some(key) = self.routers[leader_idx]
            .group(&group_id)
            .and_then(|rep| sample_key_in_replica_bounds(rep, &mut self.rng))
        else {
            return;
        };
        self.write_seq = self.write_seq.saturating_add(1);
        let mut payload_hash = [0u8; 32];
        payload_hash[..8].copy_from_slice(&self.write_seq.to_le_bytes());
        if let Ok(outbox) = self.routers[leader_idx].propose_write(&group_id, key, payload_hash) {
            self.process_outbox(leader_idx, outbox);
        }
    }

    fn try_propose_orders_split(&mut self) {
        let orders_leaders: Vec<(usize, RangeGroupId)> = self
            .find_active_leaders()
            .into_iter()
            .filter(|(_, gid)| gid.collection == "orders")
            .collect();
        if orders_leaders.is_empty() {
            return;
        }
        let pick = self.rng.gen_usize(0..orders_leaders.len());
        let (leader_idx, group_id) = orders_leaders[pick].clone();
        let split_key = self.routers[leader_idx]
            .group(&group_id)
            .and_then(midpoint_key_for_replica);
        let Some(split_key) = split_key else {
            return;
        };
        let right_id = self.next_orders_range_id;
        if let Ok(outbox) = self.routers[leader_idx].propose_split(&group_id, split_key, right_id) {
            self.next_orders_range_id = right_id.saturating_add(1);
            self.process_outbox(leader_idx, outbox);
        }
    }

    fn try_advance_events_joint_reconfig(&mut self, tick: usize) {
        let events_gid = RangeGroupId::new("events", 1);
        let Some((leader_idx, _)) = self
            .find_active_leaders()
            .into_iter()
            .find(|(_, gid)| gid == &events_gid)
        else {
            return;
        };
        let is_joint = self.routers[leader_idx]
            .group(&events_gid)
            .is_some_and(|rep| rep.voters.is_joint());

        if is_joint {
            if let Ok(outbox) = self.routers[leader_idx].propose_leave_joint(&events_gid) {
                self.process_outbox(leader_idx, outbox);
            }
            return;
        }

        if tick < 10 || self.reconfig_stage >= 2 {
            return;
        }
        let next_voters: BTreeSet<String> = if self.reconfig_stage == 0 {
            if self.node_count >= 4 {
                // Shift 3-voter set to include node 3 (and possibly scale to 5 if 5 nodes).
                if self.node_count == 5 && self.rng.chance_pct(50) {
                    self.node_names.iter().cloned().collect()
                } else {
                    self.node_names[1..4].iter().cloned().collect()
                }
            } else {
                // 3-node cluster: shrink cleanly to 2 voters, then expand back to 3.
                self.node_names[0..2].iter().cloned().collect()
            }
        } else {
            // Second stage: return to {mr-0, mr-1, mr-2}.
            self.node_names[0..3].iter().cloned().collect()
        };
        if let Ok(outbox) =
            self.routers[leader_idx].propose_joint_reconfig(&events_gid, next_voters)
        {
            self.reconfig_stage += 1;
            self.process_outbox(leader_idx, outbox);
        }
    }

    fn try_transfer_leadership(&mut self) {
        let leaders = self.find_active_leaders();
        if leaders.is_empty() {
            return;
        }
        let pick = self.rng.gen_usize(0..leaders.len());
        let (leader_idx, group_id) = leaders[pick].clone();
        let target = self.routers[leader_idx].group(&group_id).and_then(|rep| {
            rep.voters
                .current
                .iter()
                .find(|id| id.as_str() != rep.node_id.as_str())
                .cloned()
        });
        let Some(target_id) = target else {
            return;
        };
        if let Ok(outbox) = self.routers[leader_idx].transfer_leadership(&group_id, &target_id) {
            self.transfers_initiated += 1;
            self.process_outbox(leader_idx, outbox);
        }
    }

    fn find_active_leaders(&self) -> Vec<(usize, RangeGroupId)> {
        let mut leaders = Vec::new();
        for (idx, router) in self.routers.iter().enumerate() {
            for (gid, rep) in router.groups() {
                if rep.role == RaftRole::Leader {
                    leaders.push((idx, gid.clone()));
                }
            }
        }
        leaders
    }

    fn node_index(&self, name: &str) -> Option<usize> {
        self.node_names.iter().position(|n| n == name)
    }

    /// Asserts ALL 5 Raft & Sharding safety invariants across every replica and group.
    fn assert_all_five_raft_invariants(&mut self) {
        self.assert_election_and_state_machine_safety();
        self.assert_log_matching_and_leader_completeness();
        self.assert_keyspace_continuity();
    }

    fn assert_election_and_state_machine_safety(&mut self) {
        let seed = self.seed;
        for router in &self.routers {
            for (gid, rep) in router.groups() {
                // Invariant 1: Election Safety — at most 1 leader per (group_id, term).
                if rep.role == RaftRole::Leader {
                    let key = (gid.clone(), rep.current_term);
                    if let Some(existing) = self.leaders_seen.get(&key) {
                        assert_eq!(
                            existing, &rep.node_id,
                            "reproduce with SEED={seed}: Election Safety violated on {gid} term {}: \
                             both {existing} and {} were Leader",
                            rep.current_term, rep.node_id
                        );
                    } else {
                        self.leaders_seen.insert(key, rep.node_id.clone());
                        self.digest.mix_u64(rep.current_term);
                        self.digest.mix_u64(gid.range_id);
                    }
                }

                // Invariant 4: State Machine Safety — no two replicas ever commit different
                // entries at the same (group_id, index).
                for idx in 1..=rep.commit_index {
                    let entry = rep
                        .entry_at(idx)
                        .expect("invariant: commit_index must be within replica log");
                    let oracle_key = (gid.clone(), idx);
                    if let Some(recorded) = self.committed_oracle.get(&oracle_key) {
                        assert_eq!(
                            recorded, entry,
                            "reproduce with SEED={seed}: State Machine Safety violated on {gid} \
                             index {idx} on node {}",
                            rep.node_id
                        );
                    } else {
                        match &entry.command {
                            RangeRaftCommand::WriteBatch { .. } => self.writes_committed += 1,
                            RangeRaftCommand::SplitGroup { .. } => self.splits_committed += 1,
                            RangeRaftCommand::LeaveJointConfig => self.reconfigs_completed += 1,
                            RangeRaftCommand::EnterJointConfig { .. } | RangeRaftCommand::Noop => {}
                        }
                        self.committed_oracle.insert(oracle_key, entry.clone());
                        self.digest.mix_u64(idx);
                        self.digest.mix_u64(entry.term);
                    }
                }
            }
        }
    }

    fn assert_log_matching_and_leader_completeness(&self) {
        let seed = self.seed;
        let mut by_group: BTreeMap<RangeGroupId, Vec<&RangeRaftReplica>> = BTreeMap::new();
        for router in &self.routers {
            for (gid, rep) in router.groups() {
                by_group.entry(gid.clone()).or_default().push(rep);
            }
        }

        for (gid, replicas) in &by_group {
            // Invariant 2: Log Matching — if two replicas agree on (index, term), all prior
            // entries 1..=index must be identical.
            for (left_i, &left) in replicas.iter().enumerate() {
                for &right in &replicas[(left_i + 1)..] {
                    let common_len = left.last_log_index().min(right.last_log_index());
                    let mut highest_matching = 0u64;
                    for idx in (1..=common_len).rev() {
                        if left.term_at(idx) == right.term_at(idx) && left.term_at(idx) > 0 {
                            highest_matching = idx;
                            break;
                        }
                    }
                    for idx in 1..=highest_matching {
                        assert_eq!(
                            left.entry_at(idx),
                            right.entry_at(idx),
                            "reproduce with SEED={seed}: Log Matching violated on {gid} index {idx} \
                             between {} and {}",
                            left.node_id,
                            right.node_id
                        );
                    }
                }
            }

            // Invariant 3: Leader Completeness (Raft §5.4) — every committed entry MUST exist
            // in the log of every leader elected for that entry's term or any higher term
            // (`rep.current_term >= committed_entry.term`). A partitioned stale leader still in
            // an older term cannot yet observe entries committed in a strictly newer term.
            for rep in replicas {
                if rep.role != RaftRole::Leader {
                    continue;
                }
                for ((oracle_gid, idx), committed_entry) in &self.committed_oracle {
                    if oracle_gid != gid || rep.current_term < committed_entry.term {
                        continue;
                    }
                    assert_eq!(
                        rep.entry_at(*idx),
                        Some(committed_entry),
                        "reproduce with SEED={seed}: Leader Completeness violated on {gid} \
                         leader {} (term {}) missing committed entry at index {idx}",
                        rep.node_id,
                        rep.current_term
                    );
                }
            }
        }
    }

    fn assert_keyspace_continuity(&self) {
        let seed = self.seed;
        for router in &self.routers {
            for coll in ["orders", "events"] {
                if let Err(err) = router.verify_keyspace_continuity(coll) {
                    panic!(
                        "reproduce with SEED={seed}: Keyspace Continuity violated on node {}: {err}",
                        router.node_id()
                    );
                }
            }
        }
    }

    fn finish(mut self) -> MultiRaftSimSummary {
        let elections_observed =
            u64::try_from(self.leaders_seen.len()).expect("invariant: leader count fits u64");
        let final_group_count = self
            .routers
            .iter()
            .map(MultiRaftRouter::group_count)
            .max()
            .unwrap_or(0);
        self.digest.mix_u64(self.writes_committed);
        self.digest.mix_u64(self.splits_committed);
        self.digest.mix_u64(self.reconfigs_completed);
        MultiRaftSimSummary {
            seed: self.seed,
            node_count: self.node_count,
            elections_observed,
            writes_committed: self.writes_committed,
            splits_committed: self.splits_committed,
            reconfigs_completed: self.reconfigs_completed,
            transfers_initiated: self.transfers_initiated,
            restarts_injected: self.restarts_injected,
            final_group_count,
            digest: self.digest.finish(),
        }
    }
}

fn replica_u16_bounds(rep: &RangeRaftReplica) -> Option<(u32, u32)> {
    let lo: u32 = match rep.key_lower.as_deref() {
        None => 0,
        Some(bytes) if bytes.len() == 2 => u32::from(u16::from_be_bytes([bytes[0], bytes[1]])),
        _ => return None,
    };
    let hi: u32 = match rep.key_upper.as_deref() {
        None => 65_536,
        Some(bytes) if bytes.len() == 2 => u32::from(u16::from_be_bytes([bytes[0], bytes[1]])),
        _ => return None,
    };
    (hi > lo).then_some((lo, hi))
}

fn midpoint_key_for_replica(rep: &RangeRaftReplica) -> Option<Vec<u8>> {
    let (lo, hi) = replica_u16_bounds(rep)?;
    if hi <= lo + 2 {
        return None;
    }
    let mid = lo + (hi - lo) / 2;
    let mid_u16 = u16::try_from(mid).expect("invariant: midpoint fits u16");
    Some(mid_u16.to_be_bytes().to_vec())
}

fn sample_key_in_replica_bounds(rep: &RangeRaftReplica, rng: &mut SimRng) -> Option<Vec<u8>> {
    let (lo, hi) = replica_u16_bounds(rep)?;
    let chosen = rng.gen_range(u64::from(lo)..u64::from(hi));
    let key_u16 = u16::try_from(chosen).expect("invariant: chosen key fits u16");
    Some(key_u16.to_be_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dst_multi_raft_range_groups_200_seeds() {
        let mut total_elections = 0u64;
        let mut total_writes = 0u64;
        let mut total_splits = 0u64;
        let mut total_reconfigs = 0u64;
        let mut total_transfers = 0u64;
        let mut total_restarts = 0u64;

        for seed in 1..=200 {
            let summary = sim_multi_raft_range_groups(seed);
            assert!(
                summary.elections_observed > 0,
                "reproduce with SEED={seed}: expected Multi-Raft leader elections"
            );
            total_elections += summary.elections_observed;
            total_writes += summary.writes_committed;
            total_splits += summary.splits_committed;
            total_reconfigs += summary.reconfigs_completed;
            total_transfers += summary.transfers_initiated;
            total_restarts += summary.restarts_injected;
        }

        assert!(total_elections >= 200);
        assert!(total_writes > 0);
        assert!(total_splits > 0);
        assert!(total_reconfigs > 0);
        assert!(total_transfers > 0);
        assert!(total_restarts > 0);
    }

    #[test]
    fn dst_multi_raft_deterministic_replay_produces_identical_digests() {
        for seed in [7u64, 42, 1337, 99_999] {
            assert_eq!(
                sim_multi_raft_range_groups(seed),
                sim_multi_raft_range_groups(seed)
            );
        }
    }
}
