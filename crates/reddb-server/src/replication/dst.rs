//! Deterministic simulation testing helpers for the replication control plane.
//!
//! The simulator is intentionally in-process and single-threaded. It gives
//! control-plane tests a transport that can inject partition, delay, reorder,
//! and message loss without opening sockets or depending on Tokio scheduler
//! ordering.

use std::collections::BTreeSet;
use std::time::Duration;

use crate::replication::{VoteDecision, VoteRequest};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationControlMessage {
    ElectionVoteRequest(VoteRequest),
    ElectionVoteDecision(VoteDecision),
    LogicalCommit {
        term: u64,
        lsn: u64,
        payload_hash: String,
    },
    LeaseProbe {
        holder_id: String,
        term: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetworkFaults {
    pub loss_per_million: u32,
    pub max_delay_ms: u64,
    pub reorder: bool,
}

impl NetworkFaults {
    pub fn reliable() -> Self {
        Self {
            loss_per_million: 0,
            max_delay_ms: 0,
            reorder: false,
        }
    }

    pub fn lossy(loss_per_million: u32) -> Self {
        Self {
            loss_per_million,
            max_delay_ms: 0,
            reorder: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimulationClock {
    now_ms: u64,
}

impl SimulationClock {
    pub fn new() -> Self {
        Self { now_ms: 0 }
    }

    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    pub fn elapsed(&self) -> Duration {
        Duration::from_millis(self.now_ms)
    }

    pub fn advance(&mut self, by: Duration) {
        let millis = u64::try_from(by.as_millis()).unwrap_or(u64::MAX);
        self.now_ms = self.now_ms.saturating_add(millis);
    }

    fn advance_to(&mut self, now_ms: u64) {
        self.now_ms = self.now_ms.max(now_ms);
    }
}

impl Default for SimulationClock {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivered<M> {
    pub from: String,
    pub to: String,
    pub message: M,
    pub delivered_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
    Accepted { deliver_at_ms: u64 },
    Dropped(DropReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    Partition,
    Loss,
}

#[derive(Debug, Clone)]
struct Pending<M> {
    from: String,
    to: String,
    message: M,
    deliver_at_ms: u64,
    order: u64,
}

#[derive(Debug, Clone)]
pub struct InProcessReplicationNetwork<M> {
    clock: SimulationClock,
    rng: SeededRng,
    faults: NetworkFaults,
    partitions: BTreeSet<(String, String)>,
    pending: Vec<Pending<M>>,
    sequence: u64,
}

impl<M> InProcessReplicationNetwork<M> {
    pub fn new(seed: u64, faults: NetworkFaults) -> Self {
        Self {
            clock: SimulationClock::new(),
            rng: SeededRng::new(seed),
            faults,
            partitions: BTreeSet::new(),
            pending: Vec::new(),
            sequence: 0,
        }
    }

    pub fn clock(&self) -> SimulationClock {
        self.clock
    }

    pub fn advance(&mut self, by: Duration) {
        self.clock.advance(by);
    }

    pub fn partition(&mut self, a: impl Into<String>, b: impl Into<String>) {
        self.partitions.insert(partition_key(a.into(), b.into()));
    }

    pub fn heal(&mut self, a: &str, b: &str) {
        self.partitions
            .remove(&partition_key(a.to_string(), b.to_string()));
    }

    pub fn send(
        &mut self,
        from: impl Into<String>,
        to: impl Into<String>,
        message: M,
    ) -> SendOutcome {
        let from = from.into();
        let to = to.into();
        if self
            .partitions
            .contains(&partition_key(from.clone(), to.clone()))
        {
            return SendOutcome::Dropped(DropReason::Partition);
        }
        if self.faults.loss_per_million > 0
            && self.rng.next_bounded(1_000_000) < u64::from(self.faults.loss_per_million)
        {
            return SendOutcome::Dropped(DropReason::Loss);
        }

        self.sequence = self.sequence.saturating_add(1);
        let delay = if self.faults.max_delay_ms == 0 {
            0
        } else {
            self.rng
                .next_bounded(self.faults.max_delay_ms.saturating_add(1))
        };
        let deliver_at_ms = self.clock.now_ms().saturating_add(delay);
        let order = if self.faults.reorder {
            self.rng.next_u64()
        } else {
            self.sequence
        };
        self.pending.push(Pending {
            from,
            to,
            message,
            deliver_at_ms,
            order,
        });
        SendOutcome::Accepted { deliver_at_ms }
    }

    pub fn advance_to_next_delivery(&mut self) -> bool {
        let Some(next) = self.pending.iter().map(|p| p.deliver_at_ms).min() else {
            return false;
        };
        self.clock.advance_to(next);
        true
    }

    pub fn drain_ready_for(&mut self, recipient: &str) -> Vec<Delivered<M>> {
        let now = self.clock.now_ms();
        let (mut ready, pending): (Vec<_>, Vec<_>) = self
            .pending
            .drain(..)
            .partition(|msg| msg.to == recipient && msg.deliver_at_ms <= now);
        self.pending = pending;
        ready.sort_by_key(|msg| (msg.deliver_at_ms, msg.order));
        ready
            .into_iter()
            .map(|msg| Delivered {
                from: msg.from,
                to: msg.to,
                message: msg.message,
                delivered_at_ms: msg.deliver_at_ms,
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
struct SeededRng {
    state: u64,
}

impl SeededRng {
    fn new(seed: u64) -> Self {
        let state = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        Self { state }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    fn next_bounded(&mut self, upper_exclusive: u64) -> u64 {
        if upper_exclusive == 0 {
            0
        } else {
            self.next_u64() % upper_exclusive
        }
    }
}

fn partition_key(a: String, b: String) -> (String, String) {
    if a <= b {
        (a, b)
    } else {
        (b, a)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::rc::Rc;
    use std::sync::Arc;

    use super::*;
    use crate::replication::{
        ElectionCoordinator, ElectionOutcome, ElectionRequest, ElectionTransport, LastVote,
        LastVoteError, LastVoteStore, LeaseError, LeaseStore, Member, MemoryLastVoteStore,
        RefusalReason, Voter, WriterLease,
    };

    #[test]
    fn fault_injection_is_seed_reproducible() {
        let trace_a = delivery_trace(0xD57, 0);
        assert_eq!(
            trace_a,
            delivery_trace(0xD57, 0),
            "same seed reproduces trace"
        );
        assert_ne!(trace_a, delivery_trace(0xD58, 0), "different seed diverges");

        let mut partitioned = InProcessReplicationNetwork::new(1, NetworkFaults::reliable());
        partitioned.partition("a", "b");
        assert_eq!(
            partitioned.send("a", "b", 1u64),
            SendOutcome::Dropped(DropReason::Partition)
        );
        let mut lossy = InProcessReplicationNetwork::new(1, NetworkFaults::lossy(1_000_000));
        assert_eq!(
            lossy.send("a", "b", 1u64),
            SendOutcome::Dropped(DropReason::Loss)
        );
    }

    fn delivery_trace(seed: u64, loss_per_million: u32) -> Vec<(u64, u64)> {
        let faults = NetworkFaults {
            loss_per_million,
            max_delay_ms: 25,
            reorder: true,
        };
        let mut network = InProcessReplicationNetwork::new(seed, faults);
        for value in 0..12u64 {
            let _ = network.send("a", "b", value);
        }
        network.advance(Duration::from_millis(25));
        network
            .drain_ready_for("b")
            .into_iter()
            .map(|msg| (msg.delivered_at_ms, msg.message))
            .collect()
    }

    fn run_candidate_election(
        network: &mut InProcessReplicationNetwork<ReplicationControlMessage>,
        members: &[Member],
        stores: &BTreeMap<String, Rc<MemoryLastVoteStore>>,
        id: &str,
        current_term: u64,
        lsn: u64,
        watermark: u64,
    ) -> ElectionOutcome {
        let req = ElectionRequest {
            candidate: Member::data_voting(id),
            current_term,
            last_log_lsn: lsn,
            commit_watermark: watermark,
        };
        let mut tx = NetworkElectionTransport {
            network,
            members: members.to_vec(),
            stores: stores.clone(),
            candidate_id: id.to_string(),
            watermark,
            bumped_term: None,
            promoted_term: None,
        };
        ElectionCoordinator::run(&req, &mut tx, Duration::from_secs(60))
    }

    #[test]
    fn election_safety_under_partition_has_at_most_one_leader_per_term() {
        let members = voting_members(&["a", "b", "c", "d", "e"]);
        let stores = shared_vote_stores(&members);
        let mut network = partitioned_network(0x1358);

        let mut leaders = BTreeMap::new();
        for id in ["a", "d"] {
            if let ElectionOutcome::Elected { term, .. } =
                run_candidate_election(&mut network, &members, &stores, id, 4, 120, 100)
            {
                let previous = leaders.insert(term, id.to_string());
                assert_eq!(
                    previous, None,
                    "two leaders in term {term}: {previous:?} vs {id}"
                );
            }
        }
        assert_eq!(leaders.get(&5), Some(&"a".to_string()));
    }

    #[test]
    fn partitioned_elections_do_not_split_brain_or_lose_committed_writes() {
        let committed_watermark = 100;
        let committed_writes: BTreeSet<u64> = (1..=committed_watermark).collect();
        for seed in 1..=24 {
            let members = voting_members(&["a", "b", "c", "d", "e"]);
            let stores = shared_vote_stores(&members);
            let mut network = partitioned_network(seed);
            let candidates = if seed % 2 == 0 {
                [("a", 120), ("d", 80)]
            } else {
                [("d", 80), ("a", 120)]
            };
            let mut leaders_by_term = BTreeSet::new();
            for (id, lsn) in candidates {
                if let ElectionOutcome::Elected { term, .. } = run_candidate_election(
                    &mut network,
                    &members,
                    &stores,
                    id,
                    4,
                    lsn,
                    committed_watermark,
                ) {
                    assert!(
                        leaders_by_term.insert(term),
                        "split-brain term {term} seed {seed}"
                    );
                    assert!(lsn >= committed_watermark, "leader {id} below watermark");
                    assert!(committed_writes.iter().all(|w| *w <= lsn));
                }
            }
        }
    }

    #[test]
    fn lease_fencing_holds_when_a_partitioned_primary_returns_stale() {
        let members = voting_members(&["a", "b", "c", "d", "e"]);
        let stores = shared_vote_stores(&members);
        let mut network = partitioned_network(0x715);
        for peer in ["a", "b"] {
            network.partition("old-primary", peer);
        }
        let outcome = run_candidate_election(&mut network, &members, &stores, "a", 4, 150, 100);
        let ElectionOutcome::Elected { term: new_term, .. } = outcome else {
            panic!("expected a replacement primary, got {outcome:?}");
        };

        let store = lease_store("dst-fence");
        let lease = store
            .try_acquire_for_term("main", "new-primary", 60_000, new_term)
            .expect("new primary lease");
        assert_eq!(lease.term, new_term);

        let err = store
            .try_acquire_for_term("main", "old-primary", 60_000, new_term - 1)
            .expect_err("stale partitioned primary must be fenced");
        assert!(
            matches!(err, LeaseError::Fenced { current_term, .. } if current_term == new_term),
            "got {err:?}"
        );

        let stale_lease = WriterLease {
            database_key: "main".to_string(),
            holder_id: "old-primary".to_string(),
            term: new_term - 1,
            generation: 1,
            acquired_at_ms: 0,
            expires_at_ms: u64::MAX,
        };
        assert!(stale_lease.fenced_by_term(new_term));
    }

    #[test]
    fn partition_clock_skew_lease_expiry_preserves_ownership_and_sync_acks() {
        let report = run_partition_clock_skew_lease_expiry_scenario(0x1846);
        assert_eq!(
            (
                report.promoted_owner.as_str(),
                report.self_fenced_owner.as_str()
            ),
            ("replica-a", "old-primary")
        );
        assert!(report.old_owner_late_write_refused);
        assert!(report.local_policy_losses > 0);
        assert_eq!(report.sync_ack_loss_count, 0);
    }

    #[test]
    #[ignore = "heavy seed sweep runs nightly in CI"]
    fn dst_seed_sweep_election_safety_no_split_brain_no_lost_committed_writes() {
        for seed in 1..=256 {
            let members = voting_members(&["a", "b", "c", "d", "e"]);
            let stores = shared_vote_stores(&members);
            let mut network = partitioned_network(seed);
            let mut leaders = BTreeMap::new();
            for (id, lsn) in [("a", 125), ("b", 130), ("d", 90), ("e", 95)] {
                if let ElectionOutcome::Elected { term, .. } =
                    run_candidate_election(&mut network, &members, &stores, id, 7, lsn, 100)
                {
                    assert!(lsn >= 100, "seed {seed}: elected {id} below watermark");
                    assert_eq!(
                        leaders.insert(term, id.to_string()),
                        None,
                        "seed {seed}: more than one leader in term {term}"
                    );
                }
            }
        }
    }

    #[test]
    #[ignore = "heavy seed sweep runs nightly in CI"]
    fn dst_seed_sweep_partition_clock_skew_lease_expiry_oracles() {
        for seed in 1..=128 {
            let report = run_partition_clock_skew_lease_expiry_scenario(seed);
            assert_eq!(report.sync_ack_loss_count, 0, "seed {seed}: sync ack lost");
            assert!(
                report.old_owner_late_write_refused,
                "seed {seed}: stale owner not refused"
            );
        }
    }

    struct DstLeaseExpiryReport {
        promoted_owner: String,
        self_fenced_owner: String,
        old_owner_late_write_refused: bool,
        sync_ack_loss_count: usize,
        local_policy_losses: usize,
    }

    #[derive(Clone, Copy)]
    enum AckPolicy {
        Synchronous,
        Local,
    }

    struct SimAcceptedWrite {
        owner_id: &'static str,
        term: u64,
        epoch: u64,
        write_id: u64,
        policy: AckPolicy,
        accepted_at_ms: u64,
    }

    fn run_partition_clock_skew_lease_expiry_scenario(seed: u64) -> DstLeaseExpiryReport {
        const MEMBERS: [&str; 5] = [
            "old-primary",
            "replica-a",
            "replica-b",
            "replica-c",
            "replica-d",
        ];
        const OLD_TERM: u64 = 7;
        const LEASE_EXPIRES_LOCAL_MS: i64 = 100;
        const CLOCK_SKEW_MS: i64 = -25;

        struct Sim {
            network: InProcessReplicationNetwork<ReplicationControlMessage>,
            logs: BTreeMap<&'static str, BTreeSet<u64>>,
            accepted: Vec<SimAcceptedWrite>,
            next_write_id: u64,
        }
        impl Sim {
            fn record_write(
                &mut self,
                owner: &'static str,
                term: u64,
                epoch: u64,
                policy: AckPolicy,
            ) -> u64 {
                let id = self.next_write_id;
                self.next_write_id += 1;
                self.logs.get_mut(owner).unwrap().insert(id);
                self.accepted.push(SimAcceptedWrite {
                    owner_id: owner,
                    term,
                    epoch,
                    write_id: id,
                    policy,
                    accepted_at_ms: self.network.clock().now_ms(),
                });
                id
            }

            fn replicate(
                &mut self,
                owner: &str,
                term: u64,
                write_id: u64,
                peers: &[&'static str],
            ) -> usize {
                for peer in peers {
                    let _ = self.network.send(
                        owner,
                        *peer,
                        ReplicationControlMessage::LogicalCommit {
                            term,
                            lsn: write_id,
                            payload_hash: format!("write-{write_id}"),
                        },
                    );
                }
                self.network.advance(Duration::from_millis(25));
                let mut replicated = BTreeSet::new();
                for peer in peers {
                    for delivery in self.network.drain_ready_for(peer) {
                        if let ReplicationControlMessage::LogicalCommit { lsn, .. } =
                            delivery.message
                        {
                            self.logs.get_mut(peer).unwrap().insert(lsn);
                            replicated.insert(*peer);
                        }
                    }
                }
                replicated.len()
            }
        }

        let mut sim = Sim {
            network: InProcessReplicationNetwork::new(
                seed,
                NetworkFaults {
                    loss_per_million: 0,
                    max_delay_ms: 25,
                    reorder: true,
                },
            ),
            logs: MEMBERS.into_iter().map(|m| (m, BTreeSet::new())).collect(),
            accepted: Vec::new(),
            next_write_id: 1,
        };

        // 1. Bootstrap synchronous write replicated to covered quorum.
        let w1 = sim.record_write("old-primary", OLD_TERM, 1, AckPolicy::Synchronous);
        assert_eq!(
            sim.replicate("old-primary", OLD_TERM, w1, &["replica-a", "replica-b"]),
            2
        );
        let committed_watermark = w1;

        // 2. Partition old-primary; under negative clock skew it still accepts a local-only write.
        for peer in &MEMBERS[1..] {
            sim.network.partition("old-primary", *peer);
        }
        sim.network.advance(Duration::from_millis(40));
        assert!(sim.network.clock().now_ms() as i64 + CLOCK_SKEW_MS < LEASE_EXPIRES_LOCAL_MS);
        sim.record_write("old-primary", OLD_TERM, 1, AckPolicy::Local);

        // 3. Advance until old-primary self-fences on lease expiry.
        while sim.network.clock().now_ms() as i64 + CLOCK_SKEW_MS < LEASE_EXPIRES_LOCAL_MS {
            sim.network.advance(Duration::from_millis(10));
        }
        let self_fenced_at_ms = sim.network.clock().now_ms();

        // 4. Promote covered replica-a in term OLD_TERM + 1, epoch 2.
        sim.network.advance(Duration::from_millis(10));
        let members = voting_members(&MEMBERS);
        let stores = shared_vote_stores(&members);
        let outcome = run_candidate_election(
            &mut sim.network,
            &members,
            &stores,
            "replica-a",
            OLD_TERM,
            committed_watermark,
            committed_watermark,
        );
        let ElectionOutcome::Elected { term: new_term, .. } = outcome else {
            panic!("covered replica must be promoted, got {outcome:?}");
        };
        assert_eq!(new_term, OLD_TERM + 1);
        let promoted_at_ms = sim.network.clock().now_ms();

        // 5. Promoted owner commits a synchronous write.
        let w3 = sim.record_write("replica-a", new_term, 2, AckPolicy::Synchronous);
        assert!(sim.replicate("replica-a", new_term, w3, &["replica-b", "replica-c"]) >= 2);

        // 6. Late write from deposed owner is refused by self-fence / term fence.
        let stale_lease = WriterLease {
            database_key: "main".to_string(),
            holder_id: "old-primary".to_string(),
            term: OLD_TERM,
            generation: 1,
            acquired_at_ms: 0,
            expires_at_ms: u64::MAX,
        };
        let old_owner_late_write_refused = stale_lease.fenced_by_term(new_term);
        assert!(old_owner_late_write_refused);

        // 7. No double-owner window check.
        assert!(self_fenced_at_ms <= promoted_at_ms);
        let mut writers = BTreeMap::new();
        for w in &sim.accepted {
            assert!(w.term > 0);
            let prev = writers.insert((w.accepted_at_ms, w.epoch), w.owner_id);
            assert!(prev.is_none_or(|owner| owner == w.owner_id));
        }

        // 8. Acked write-loss check.
        let surviving = &sim.logs["replica-a"];
        let (mut sync_ack_loss_count, mut local_policy_losses) = (0, 0);
        for w in &sim.accepted {
            if !surviving.contains(&w.write_id) {
                match w.policy {
                    AckPolicy::Synchronous => sync_ack_loss_count += 1,
                    AckPolicy::Local => local_policy_losses += 1,
                }
            }
        }
        DstLeaseExpiryReport {
            promoted_owner: "replica-a".to_string(),
            self_fenced_owner: "old-primary".to_string(),
            old_owner_late_write_refused,
            sync_ack_loss_count,
            local_policy_losses,
        }
    }

    struct NetworkElectionTransport<'a> {
        network: &'a mut InProcessReplicationNetwork<ReplicationControlMessage>,
        members: Vec<Member>,
        stores: BTreeMap<String, Rc<MemoryLastVoteStore>>,
        candidate_id: String,
        watermark: u64,
        bumped_term: Option<u64>,
        promoted_term: Option<u64>,
    }

    impl NetworkElectionTransport<'_> {
        fn send_and_receive<T>(
            &mut self,
            from: &str,
            to: &str,
            msg: ReplicationControlMessage,
            extract: impl FnMut(ReplicationControlMessage) -> Option<T>,
        ) -> Option<T> {
            let outcome = self.network.send(from, to, msg);
            if !matches!(outcome, SendOutcome::Accepted { .. })
                || !self.network.advance_to_next_delivery()
            {
                return None;
            }
            self.network
                .drain_ready_for(to)
                .into_iter()
                .map(|d| d.message)
                .find_map(extract)
        }
    }

    impl ElectionTransport for NetworkElectionTransport<'_> {
        fn members(&self) -> Vec<Member> {
            self.members.clone()
        }

        fn request_vote(&mut self, peer_id: &str, req: &VoteRequest) -> VoteDecision {
            let from = self.candidate_id.clone();
            let Some(request) = self.send_and_receive(
                &from,
                peer_id,
                ReplicationControlMessage::ElectionVoteRequest(req.clone()),
                |m| match m {
                    ReplicationControlMessage::ElectionVoteRequest(r) => Some(r),
                    _ => None,
                },
            ) else {
                return unreachable_refusal(req);
            };
            let store = self.stores.get(peer_id).expect("known voter").clone();
            let decision = Voter::new(peer_id, RcStore(store))
                .consider(&request, self.watermark)
                .expect("memory vote store");
            self.send_and_receive(
                peer_id,
                &from,
                ReplicationControlMessage::ElectionVoteDecision(decision),
                |m| match m {
                    ReplicationControlMessage::ElectionVoteDecision(d) => Some(d),
                    _ => None,
                },
            )
            .unwrap_or_else(|| unreachable_refusal(req))
        }

        fn elapsed(&self) -> Duration {
            self.network.clock().elapsed()
        }
        fn bump_term(&mut self, new_term: u64) {
            self.bumped_term = Some(new_term);
        }
        fn promote(&mut self, new_term: u64) {
            self.promoted_term = Some(new_term);
        }
    }

    #[derive(Clone)]
    struct RcStore(Rc<MemoryLastVoteStore>);

    impl LastVoteStore for RcStore {
        fn load(&self) -> Result<LastVote, LastVoteError> {
            self.0.load()
        }
        fn persist(&self, vote: &LastVote) -> Result<(), LastVoteError> {
            self.0.persist(vote)
        }
    }

    fn unreachable_refusal(req: &VoteRequest) -> VoteDecision {
        VoteDecision::Refused(RefusalReason::StaleTerm {
            candidate_term: req.term,
            voter_term: u64::MAX,
        })
    }

    fn voting_members(ids: &[&str]) -> Vec<Member> {
        ids.iter().map(|id| Member::data_voting(*id)).collect()
    }

    fn shared_vote_stores(members: &[Member]) -> BTreeMap<String, Rc<MemoryLastVoteStore>> {
        members
            .iter()
            .map(|m| (m.id.clone(), Rc::new(MemoryLastVoteStore::new())))
            .collect()
    }

    fn partitioned_network(seed: u64) -> InProcessReplicationNetwork<ReplicationControlMessage> {
        let mut network = InProcessReplicationNetwork::new(
            seed,
            NetworkFaults {
                loss_per_million: 0,
                max_delay_ms: 20,
                reorder: true,
            },
        );
        for left in ["a", "b", "c"] {
            for right in ["d", "e"] {
                network.partition(left, right);
            }
        }
        network
    }

    fn lease_store(tag: &str) -> LeaseStore {
        LeaseStore::new(Arc::new(crate::storage::backend::LocalBackend)).with_prefix(format!(
            "{}/reddb-{tag}-{}",
            std::env::temp_dir().to_string_lossy(),
            crate::utils::now_unix_nanos(),
        ))
    }
}
