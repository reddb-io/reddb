#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{BTreeMap, BTreeSet};

use reddb_engine::hlc::{HlcError, HlcTimestamp, DEFAULT_MAX_CLOCK_OFFSET_MS};
use reddb_rql::ast::PlacementOptionsSpec;
use reddb_server::cluster::dist_txn::{
    evaluate_wait_die, DistTxnCodecError, DistTxnId, DistTxnRecord, DistTxnStatus, IntentOpKind,
    ParticipantRange, WaitDieDecision, WriteIntent,
};
use reddb_server::cluster::failure_domain::{FailureDomainMap, MemberLayoutView};
use reddb_server::cluster::identity::NodeIdentity;
use reddb_server::cluster::ownership::{
    CollectionId, OwnershipEpoch, PlacementMetadata, RangeBound, RangeBounds, RangeId,
    RangeOwnership, ShardKeyMode, ShardOwnershipCatalog,
};
use reddb_server::cluster::ownership_lease::{
    admit_durable_write, LeaseClockSample, LeasedOwner, OwnershipLease, OwnershipLeaseClockConfig,
    RangeRequest, SupervisorTerm,
};
use reddb_server::cluster::placement::{plan_collection_placement_with_policy, PlannedRangeSpec};
use reddb_server::cluster::placement_ddl::{apply_set_placement_to_store, compile_placement_spec};
use reddb_server::cluster::placement_policy::{
    validate_policy_against_topology, EffectivePlacementPolicy, PlacementPolicyStore,
};
use reddb_wire::replication::range_bookmark::{
    BookmarkHlc, RangeBookmarkEntry, RangeCausalBookmark,
};

use crate::clock::{NodeClock, SimClock};
use crate::network::{FaultProfile, SimNetwork};
use crate::rng::SimRng;

const BASE_SIM_TIME_MS: u64 = 1_700_000_000_000;
const HLC_NODE_COUNT: usize = 5;
const HLC_MAX_SKEW_MS: i64 = 250;
const HLC_ROUNDS: usize = 60;
const HLC_KEY_SPACE: u64 = 8;

const TWO_PC_NODE_COUNT: usize = 3;
const TWO_PC_TXN_COUNT: usize = 24;
const TWO_PC_KEY_COUNT: usize = 6;
const TWO_PC_HEARTBEAT_TTL_MS: u64 = 200;

const LEASE_NODE_COUNT: usize = 3;
const LEASE_TTL_MS: u64 = 200;
const LEASE_MAX_SKEW_MS: i64 = 10;
const LEASE_MAX_DRIFT_MS: u64 = 20;
const LEASE_SAFETY_MARGIN_MS: u64 = 30;
const LEASE_STEPS: usize = 80;

const PLACEMENT_TRIALS_PER_SEED: usize = 10;
const ALL_REGIONS: [&str; 5] = ["us-east", "us-west", "eu-central", "ap-south", "sa-east"];

const _: () = assert!(HLC_MAX_SKEW_MS * 2 <= 500);
const _: () = assert!(LEASE_SAFETY_MARGIN_MS >= LEASE_MAX_DRIFT_MS);
const _: () = assert!(LEASE_MAX_DRIFT_MS == 20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DigestHasher(u64);

impl DigestHasher {
    pub(crate) const fn new(seed: u64) -> Self {
        Self(0xcbf2_9ce4_8422_2325 ^ seed)
    }

    pub(crate) fn mix_u64(&mut self, value: u64) {
        self.0 ^= value;
        self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
    }

    pub(crate) fn mix_bytes(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 ^= u64::from(byte);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }

    pub(crate) const fn finish(self) -> u64 {
        self.0
    }
}

// ============================================================================
// Suite 1: HLC Causality & Uncertainty-Window Snapshot Visibility
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HlcSimSummary {
    pub seed: u64,
    pub local_writes: u64,
    pub causal_deliveries: u64,
    pub uncertainty_restarts: u64,
    pub bookmark_roundtrips: u64,
    pub digest: u64,
}

#[derive(Debug, Clone)]
struct HlcCausalMsg {
    key: u64,
    version: u64,
    write_hlc: HlcTimestamp,
    bookmark_token: String,
}

struct HlcNodeState {
    clock: NodeClock,
    last_hlc: HlcTimestamp,
    range_lsn: u64,
    bookmark: Option<RangeCausalBookmark>,
    versions: BTreeMap<u64, Vec<(HlcTimestamp, u64)>>,
}

struct HlcSimContext {
    seed: u64,
    clock: SimClock,
    rng: SimRng,
    network: SimNetwork<HlcCausalMsg>,
    nodes: Vec<HlcNodeState>,
    global_writes: BTreeMap<u64, Vec<(HlcTimestamp, u64)>>,
    local_writes: u64,
    causal_deliveries: u64,
    uncertainty_restarts: u64,
    bookmark_roundtrips: u64,
    digest: DigestHasher,
}

pub fn sim_hlc_causality_and_snapshots(seed: u64) -> HlcSimSummary {
    let mut ctx = HlcSimContext::new(seed);
    for round in 0..HLC_ROUNDS {
        ctx.step_round(round);
    }
    ctx.network.heal_all();
    while let Some(env) = ctx.network.pop_next_deliverable(&ctx.clock) {
        ctx.deliver_causal_message(env.to, &env.payload);
    }
    ctx.verify_negative_skew_rejection();
    ctx.finish()
}

impl HlcSimContext {
    fn new(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed);
        let clock = SimClock::new(
            BASE_SIM_TIME_MS,
            HLC_MAX_SKEW_MS,
            DEFAULT_MAX_CLOCK_OFFSET_MS,
        );
        let mut nodes = Vec::with_capacity(HLC_NODE_COUNT);
        for node_id in 0..HLC_NODE_COUNT {
            let skew_ms = rng.gen_i64_inclusive(-HLC_MAX_SKEW_MS, HLC_MAX_SKEW_MS);
            nodes.push(HlcNodeState {
                clock: clock.spawn_node_clock(node_id, skew_ms),
                last_hlc: HlcTimestamp::MIN,
                range_lsn: 0,
                bookmark: None,
                versions: BTreeMap::new(),
            });
        }
        let profile = FaultProfile {
            delay_ms_min: 1,
            delay_ms_max: 60,
            drop_pct: 10,
            duplicate_pct: 10,
        };
        Self {
            seed,
            clock,
            rng,
            network: SimNetwork::new(HLC_NODE_COUNT, profile),
            nodes,
            global_writes: BTreeMap::new(),
            local_writes: 0,
            causal_deliveries: 0,
            uncertainty_restarts: 0,
            bookmark_roundtrips: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn step_round(&mut self, round: usize) {
        let step_ms = self.rng.gen_range(1..20);
        self.clock.advance_by(step_ms);
        if self.rng.chance_pct(30) {
            let target = self.rng.gen_usize(0..HLC_NODE_COUNT);
            let drift = self.rng.gen_i64_inclusive(-40, 40);
            self.nodes[target].clock.inject_drift_step(drift);
        }
        if round.is_multiple_of(12) {
            self.network.heal_all();
        } else if self.rng.chance_pct(15) {
            let a = self.rng.gen_usize(0..HLC_NODE_COUNT);
            let b = self.rng.gen_usize(0..HLC_NODE_COUNT);
            if a != b {
                self.network.partition_link(a, b);
            }
        }
        let src = self.rng.gen_usize(0..HLC_NODE_COUNT);
        self.emit_local_write(src);
        let now_ms = self.clock.now_ms();
        while let Some(env) = self.network.pop_due(now_ms) {
            self.deliver_causal_message(env.to, &env.payload);
        }
    }

    fn emit_local_write(&mut self, src: usize) {
        let seed = self.seed;
        let write_hlc = self.nodes[src]
            .clock
            .hlc_now()
            .expect("invariant: bounded HLC now() cannot fail");
        assert!(
            write_hlc > self.nodes[src].last_hlc,
            "reproduce with SEED={seed}: local HLC regressed on node {src}"
        );
        self.nodes[src].last_hlc = write_hlc;
        self.nodes[src].range_lsn += 1;
        self.local_writes += 1;

        let key = self.rng.gen_range(0..HLC_KEY_SPACE);
        let version = self.local_writes;
        self.nodes[src]
            .versions
            .entry(key)
            .or_default()
            .push((write_hlc, version));
        self.global_writes
            .entry(key)
            .or_default()
            .push((write_hlc, version));

        let range_id = u64::try_from(src + 1).expect("invariant: node index fits u64");
        let entry = RangeBookmarkEntry::for_collection(
            "sim_orders",
            range_id,
            1,
            self.nodes[src].range_lsn,
        );
        let bm_hlc = BookmarkHlc::new(write_hlc.physical_ms, write_hlc.logical);
        let bookmark = RangeCausalBookmark::single(1, entry)
            .expect("invariant: single range bookmark entry is valid")
            .with_min_hlc_ts(bm_hlc);
        let token = verify_bookmark_roundtrip(&bookmark, write_hlc, seed);
        self.bookmark_roundtrips += 1;
        merge_node_bookmark(&mut self.nodes[src].bookmark, &bookmark, seed);

        let msg = HlcCausalMsg {
            key,
            version,
            write_hlc,
            bookmark_token: token,
        };
        let fanout = self.rng.gen_usize(1..3);
        let now_ms = self.clock.now_ms();
        for _ in 0..fanout {
            let dst = self.rng.gen_usize(0..HLC_NODE_COUNT);
            if dst != src {
                self.network
                    .send(src, dst, now_ms, msg.clone(), &mut self.rng);
            }
        }
        self.digest.mix_u64(write_hlc.physical_ms);
        self.digest.mix_u64(u64::from(write_hlc.logical));
    }

    fn deliver_causal_message(&mut self, dst: usize, msg: &HlcCausalMsg) {
        let seed = self.seed;
        let decoded = RangeCausalBookmark::decode_token(&msg.bookmark_token)
            .expect("invariant: wire bookmark token must decode");
        let expected_bm_hlc = BookmarkHlc::new(msg.write_hlc.physical_ms, msg.write_hlc.logical);
        assert_eq!(
            decoded.min_hlc_ts(),
            Some(expected_bm_hlc),
            "reproduce with SEED={seed}: bookmark min_hlc_ts lost across wire"
        );
        let recv_hlc = self.nodes[dst]
            .clock
            .hlc_observe(msg.write_hlc)
            .expect("invariant: +/-250ms skew stays within 500ms HLC offset bound");
        assert!(
            recv_hlc > msg.write_hlc,
            "reproduce with SEED={seed}: recv HLC {recv_hlc} not strictly after send HLC {}",
            msg.write_hlc
        );
        assert!(
            recv_hlc > self.nodes[dst].last_hlc,
            "reproduce with SEED={seed}: recv HLC {recv_hlc} regressed local node {dst}"
        );
        self.nodes[dst].last_hlc = recv_hlc;
        merge_node_bookmark(&mut self.nodes[dst].bookmark, &decoded, seed);
        let entry_list = self.nodes[dst].versions.entry(msg.key).or_default();
        entry_list.push((msg.write_hlc, msg.version));
        assert!(
            entry_list.iter().all(|&(ts, _)| ts < recv_hlc),
            "reproduce with SEED={seed}: local MVCC version timestamp exceeded recv_hlc on node {dst}"
        );

        let restarts =
            check_uncertainty_snapshot(msg.key, msg.write_hlc, recv_hlc, &self.global_writes, seed);
        self.causal_deliveries += 1;
        self.uncertainty_restarts += restarts;
        self.digest.mix_u64(recv_hlc.physical_ms);
        self.digest.mix_u64(u64::from(recv_hlc.logical));
        self.digest.mix_u64(restarts);
    }

    fn verify_negative_skew_rejection(&mut self) {
        let seed = self.seed;
        let before = self.nodes[0].clock.hlc_current();
        let rogue_ms = self.nodes[0]
            .clock
            .local_wall_ms()
            .saturating_add(DEFAULT_MAX_CLOCK_OFFSET_MS)
            .saturating_add(1);
        let err = self.nodes[0]
            .clock
            .hlc_observe(HlcTimestamp::new(rogue_ms, 0))
            .expect_err("skew past max_offset_ms must be rejected");
        assert!(
            matches!(err, HlcError::ClockSkewExceeded { .. }),
            "reproduce with SEED={seed}: expected ClockSkewExceeded, got {err:?}"
        );
        assert_eq!(
            self.nodes[0].clock.hlc_current(),
            before,
            "reproduce with SEED={seed}: rejected skew must not mutate HLC state"
        );
    }

    fn finish(self) -> HlcSimSummary {
        HlcSimSummary {
            seed: self.seed,
            local_writes: self.local_writes,
            causal_deliveries: self.causal_deliveries,
            uncertainty_restarts: self.uncertainty_restarts,
            bookmark_roundtrips: self.bookmark_roundtrips,
            digest: self.digest.finish(),
        }
    }
}

fn verify_bookmark_roundtrip(
    bookmark: &RangeCausalBookmark,
    expected_hlc: HlcTimestamp,
    seed: u64,
) -> String {
    let expected = BookmarkHlc::new(expected_hlc.physical_ms, expected_hlc.logical);
    let token = bookmark.encode_token();
    let from_token = RangeCausalBookmark::decode_token(&token)
        .expect("invariant: encoded rbm2 token must decode");
    assert_eq!(
        &from_token, bookmark,
        "reproduce with SEED={seed}: rbm2 token round-trip mismatch"
    );
    assert_eq!(
        from_token.min_hlc_ts(),
        Some(expected),
        "reproduce with SEED={seed}: rbm2 token min_hlc_ts mismatch"
    );
    let binary = bookmark.encode_binary();
    let from_binary = RangeCausalBookmark::decode_binary(&binary)
        .expect("invariant: encoded RBM2 binary bookmark must decode");
    assert_eq!(
        &from_binary, bookmark,
        "reproduce with SEED={seed}: RBM2 binary round-trip mismatch"
    );
    token
}

fn merge_node_bookmark(
    slot: &mut Option<RangeCausalBookmark>,
    incoming: &RangeCausalBookmark,
    seed: u64,
) {
    match slot {
        Some(existing) => {
            let prev_hlc = existing.min_hlc_ts();
            existing
                .merge_frontier(incoming)
                .expect("invariant: merging valid bookmarks succeeds");
            assert!(
                existing.min_hlc_ts() >= prev_hlc && existing.min_hlc_ts() >= incoming.min_hlc_ts(),
                "reproduce with SEED={seed}: bookmark merge regressed min_hlc_ts"
            );
        }
        None => {
            *slot = Some(incoming.clone());
        }
    }
}

fn check_uncertainty_snapshot(
    key: u64,
    causal_write_hlc: HlcTimestamp,
    initial_read_ts: HlcTimestamp,
    global_writes: &BTreeMap<u64, Vec<(HlcTimestamp, u64)>>,
    seed: u64,
) -> u64 {
    let mut read_ts = initial_read_ts;
    let mut restarts = 0u64;
    if let Some(history) = global_writes.get(&key) {
        for &(write_ts, _) in history {
            if write_ts.within_uncertainty(read_ts, DEFAULT_MAX_CLOCK_OFFSET_MS) {
                read_ts = write_ts;
                restarts += 1;
                assert!(
                    !write_ts.within_uncertainty(read_ts, DEFAULT_MAX_CLOCK_OFFSET_MS),
                    "reproduce with SEED={seed}: uncertainty restart failed to clear write_ts"
                );
            }
        }
    }
    assert!(
        read_ts >= initial_read_ts && read_ts > causal_write_hlc,
        "reproduce with SEED={seed}: snapshot read_ts {read_ts} violated causal bookmark write {causal_write_hlc}"
    );
    restarts
}

// ============================================================================
// Suite 2: Multi-Range 2PC Atomic Commit, Wait-Die, Crash & Recovery
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TwoPcSimSummary {
    pub seed: u64,
    pub txns_started: u64,
    pub txns_committed: u64,
    pub txns_aborted: u64,
    pub wait_die_waits: u64,
    pub wait_die_dies: u64,
    pub crashes_injected: u64,
    pub codec_checks: u64,
    pub digest: u64,
}

#[derive(Debug, Clone)]
enum TwoPcMsg {
    Prepare {
        intent_bytes: Vec<u8>,
        coordinator: usize,
    },
    VotePrepared {
        txn_id: DistTxnId,
        range_id: u64,
        prepare_hlc: HlcTimestamp,
    },
    VoteAbort {
        txn_id: DistTxnId,
        reason: String,
    },
    ResolveCommit {
        txn_id: DistTxnId,
    },
    ResolveAbort {
        txn_id: DistTxnId,
    },
}

type ExpectedTxnOps = Vec<(usize, Vec<u8>, IntentOpKind, Vec<u8>)>;
type KeyCommitEntry = (DistTxnId, IntentOpKind, Vec<u8>);

struct TwoPcNodeState {
    range_id: u64,
    clock: NodeClock,
    committed_kv: BTreeMap<Vec<u8>, Vec<u8>>,
    intents: BTreeMap<Vec<u8>, Vec<u8>>,
    txn_records: BTreeMap<DistTxnId, Vec<u8>>,
    applied_commits: BTreeSet<DistTxnId>,
    applied_aborts: BTreeSet<DistTxnId>,
    key_commit_log: BTreeMap<Vec<u8>, Vec<KeyCommitEntry>>,
    waiters: BTreeMap<Vec<u8>, Vec<(Vec<u8>, usize)>>,
    prepared_votes: BTreeMap<DistTxnId, BTreeMap<u64, HlcTimestamp>>,
}

struct TwoPcCluster {
    seed: u64,
    clock: SimClock,
    rng: SimRng,
    network: SimNetwork<TwoPcMsg>,
    nodes: Vec<TwoPcNodeState>,
    expected_writes: BTreeMap<DistTxnId, ExpectedTxnOps>,
    txns_started: u64,
    wait_die_waits: u64,
    wait_die_dies: u64,
    crashes_injected: u64,
    codec_checks: u64,
    digest: DigestHasher,
}

pub fn sim_2pc_atomic_crash_recovery(seed: u64) -> TwoPcSimSummary {
    let mut cluster = TwoPcCluster::new(seed);
    for txn_index in 0..TWO_PC_TXN_COUNT {
        cluster.clock.advance_by(cluster.rng.gen_range(5..25));
        cluster.start_random_txn(txn_index);
        cluster.maybe_inject_participant_crash();
        let now_ms = cluster.clock.now_ms();
        while let Some(env) = cluster.network.pop_due(now_ms) {
            cluster.dispatch_message(env.to, env.payload);
        }
    }
    cluster.run_recovery_sweep();
    cluster.verify_final_invariants()
}

impl TwoPcCluster {
    fn new(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed);
        let clock = SimClock::new(BASE_SIM_TIME_MS, 50, DEFAULT_MAX_CLOCK_OFFSET_MS);
        let mut nodes = Vec::with_capacity(TWO_PC_NODE_COUNT);
        for idx in 0..TWO_PC_NODE_COUNT {
            let skew = rng.gen_i64_inclusive(-50, 50);
            let range_id = u64::try_from(idx + 1).expect("invariant: node index fits u64");
            nodes.push(TwoPcNodeState {
                range_id,
                clock: clock.spawn_node_clock(idx, skew),
                committed_kv: BTreeMap::new(),
                intents: BTreeMap::new(),
                txn_records: BTreeMap::new(),
                applied_commits: BTreeSet::new(),
                applied_aborts: BTreeSet::new(),
                key_commit_log: BTreeMap::new(),
                waiters: BTreeMap::new(),
                prepared_votes: BTreeMap::new(),
            });
        }
        let profile = FaultProfile {
            delay_ms_min: 1,
            delay_ms_max: 30,
            drop_pct: 12,
            duplicate_pct: 10,
        };
        Self {
            seed,
            clock,
            rng,
            network: SimNetwork::new(TWO_PC_NODE_COUNT, profile),
            nodes,
            expected_writes: BTreeMap::new(),
            txns_started: 0,
            wait_die_waits: 0,
            wait_die_dies: 0,
            crashes_injected: 0,
            codec_checks: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn start_random_txn(&mut self, txn_index: usize) {
        let mut order = [0usize, 1, 2];
        self.rng.shuffle(&mut order);
        let participant_count = if self.rng.chance_pct(50) { 3 } else { 2 };
        let selected = &order[..participant_count];
        let coord = selected[0];
        let now_ms = self.clock.now_ms();
        if self.network.is_node_paused(coord, now_ms) {
            return;
        }
        let txn_id = DistTxnId::from_u128(self.rng.next_u128());
        let seed = self.seed;
        assert!(
            !self.expected_writes.contains_key(&txn_id),
            "reproduce with SEED={seed}: duplicate generated DistTxnId"
        );
        let priority =
            u32::try_from(self.rng.gen_range(0..4)).expect("invariant: priority in 0..4 fits u32");
        let start_hlc = self.nodes[coord]
            .clock
            .hlc_now()
            .expect("invariant: coordinator HLC now() succeeds");

        let (participants, ops) = self.build_random_txn_ops(selected, txn_index);
        let record = DistTxnRecord {
            txn_id,
            coordinator_node_id: format!("node-{coord}"),
            anchor_collection: "accounts".to_owned(),
            anchor_range_id: self.nodes[coord].range_id,
            start_hlc,
            priority,
            status: DistTxnStatus::Pending,
            participants,
            heartbeat_expires_at_ms: now_ms.saturating_add(TWO_PC_HEARTBEAT_TTL_MS),
            updated_at_ms: now_ms,
        };
        let encoded_record = self.persist_txn_record(coord, &record);
        self.digest.mix_bytes(&encoded_record[..16]);
        self.expected_writes.insert(txn_id, ops.clone());
        self.txns_started += 1;

        for (node_idx, key, op_kind, payload) in ops {
            let intent = WriteIntent {
                txn_id,
                collection: "accounts".to_owned(),
                range_id: self.nodes[node_idx].range_id,
                key,
                op_kind,
                payload,
                prepare_hlc: start_hlc,
                txn_start_hlc: start_hlc,
                txn_priority: priority,
                anchor_collection: "accounts".to_owned(),
                anchor_range_id: self.nodes[coord].range_id,
                expected_epoch: 1,
                expires_at_ms: now_ms.saturating_add(TWO_PC_HEARTBEAT_TTL_MS),
            };
            let intent_bytes = self.encode_and_verify_intent(&intent);
            self.network.send(
                coord,
                node_idx,
                now_ms,
                TwoPcMsg::Prepare {
                    intent_bytes,
                    coordinator: coord,
                },
                &mut self.rng,
            );
        }
    }

    fn build_random_txn_ops(
        &mut self,
        selected: &[usize],
        txn_index: usize,
    ) -> (Vec<ParticipantRange>, ExpectedTxnOps) {
        let mut participants = Vec::with_capacity(selected.len());
        let mut ops = Vec::with_capacity(selected.len());
        for &node_idx in selected {
            let range_id = self.nodes[node_idx].range_id;
            participants.push(ParticipantRange {
                collection: "accounts".to_owned(),
                range_id,
                expected_epoch: 1,
            });
            let key_num = self.rng.gen_usize(0..TWO_PC_KEY_COUNT);
            let key = format!("acct-{key_num}").into_bytes();
            let op_kind = if self.rng.chance_pct(25) {
                IntentOpKind::Delete
            } else {
                IntentOpKind::Put
            };
            let payload = match op_kind {
                IntentOpKind::Put => format!("v-{txn_index}-{node_idx}").into_bytes(),
                IntentOpKind::Delete => Vec::new(),
            };
            ops.push((node_idx, key, op_kind, payload));
        }
        (participants, ops)
    }

    fn maybe_inject_participant_crash(&mut self) {
        if !self.rng.chance_pct(20) {
            return;
        }
        let victim = self.rng.gen_usize(0..TWO_PC_NODE_COUNT);
        let pause_ms = self.rng.gen_range(25..90);
        let until_ms = self.clock.now_ms().saturating_add(pause_ms);
        self.network.pause_node(victim, until_ms);
        self.nodes[victim].waiters.clear();
        self.nodes[victim].prepared_votes.clear();
        self.crashes_injected += 1;
    }

    fn dispatch_message(&mut self, dst: usize, msg: TwoPcMsg) {
        match msg {
            TwoPcMsg::Prepare {
                intent_bytes,
                coordinator,
            } => self.handle_prepare(dst, coordinator, intent_bytes),
            TwoPcMsg::VotePrepared {
                txn_id,
                range_id,
                prepare_hlc,
            } => self.handle_vote_prepared(dst, txn_id, range_id, prepare_hlc),
            TwoPcMsg::VoteAbort { txn_id, reason } => self.handle_vote_abort(dst, txn_id, reason),
            TwoPcMsg::ResolveCommit { txn_id } => self.handle_resolve_commit(dst, txn_id),
            TwoPcMsg::ResolveAbort { txn_id } => self.handle_resolve_abort(dst, txn_id),
        }
    }

    fn handle_prepare(&mut self, node_idx: usize, coordinator: usize, intent_bytes: Vec<u8>) {
        let seed = self.seed;
        let intent = WriteIntent::decode(&intent_bytes)
            .expect("invariant: RDWI WriteIntent binary payload must decode");
        self.codec_checks += 1;
        if self.nodes[node_idx]
            .applied_commits
            .contains(&intent.txn_id)
            || self.nodes[node_idx].applied_aborts.contains(&intent.txn_id)
        {
            return;
        }
        let now_ms = self.clock.now_ms();
        if let Some(holder_bytes) = self.nodes[node_idx].intents.get(&intent.key) {
            let holder = WriteIntent::decode(holder_bytes)
                .expect("invariant: stored RDWI intent must decode");
            self.codec_checks += 1;
            match evaluate_wait_die(intent.wait_die_key(), holder.wait_die_key()) {
                WaitDieDecision::SameTxn => {
                    self.send_vote_prepared(
                        node_idx,
                        coordinator,
                        intent.txn_id,
                        intent.prepare_hlc,
                    );
                }
                WaitDieDecision::DieConflict => {
                    self.wait_die_dies += 1;
                    self.network.send(
                        node_idx,
                        coordinator,
                        now_ms,
                        TwoPcMsg::VoteAbort {
                            txn_id: intent.txn_id,
                            reason: "wait-die conflict".to_owned(),
                        },
                        &mut self.rng,
                    );
                }
                WaitDieDecision::WaitForHolder => {
                    self.wait_die_waits += 1;
                    let queue = self.nodes[node_idx]
                        .waiters
                        .entry(intent.key.clone())
                        .or_default();
                    let already_waiting = queue.iter().any(|(raw, _)| {
                        WriteIntent::decode(raw).is_ok_and(|w| w.txn_id == intent.txn_id)
                    });
                    if !already_waiting {
                        queue.push((intent_bytes, coordinator));
                    }
                    assert_wait_for_graph_acyclic(&self.nodes, seed);
                }
            }
            return;
        }
        self.nodes[node_idx]
            .intents
            .insert(intent.key.clone(), intent_bytes);
        self.send_vote_prepared(node_idx, coordinator, intent.txn_id, intent.prepare_hlc);
    }

    fn send_vote_prepared(
        &mut self,
        node_idx: usize,
        coordinator: usize,
        txn_id: DistTxnId,
        min_hlc: HlcTimestamp,
    ) {
        let local_hlc = self.nodes[node_idx]
            .clock
            .hlc_now()
            .expect("invariant: participant HLC now() succeeds");
        let prepare_hlc = local_hlc.max(min_hlc);
        let now_ms = self.clock.now_ms();
        self.network.send(
            node_idx,
            coordinator,
            now_ms,
            TwoPcMsg::VotePrepared {
                txn_id,
                range_id: self.nodes[node_idx].range_id,
                prepare_hlc,
            },
            &mut self.rng,
        );
    }

    fn handle_vote_prepared(
        &mut self,
        coord: usize,
        txn_id: DistTxnId,
        range_id: u64,
        prepare_hlc: HlcTimestamp,
    ) {
        let mut record = self.load_txn_record(coord, txn_id);
        let now_ms = self.clock.now_ms();
        if record.status.is_terminal() {
            self.broadcast_terminal_decision(coord, &record);
            return;
        }
        if record.is_heartbeat_expired(now_ms) {
            record
                .transition_to(
                    DistTxnStatus::Aborted {
                        reason: "heartbeat expired".to_owned(),
                    },
                    now_ms,
                )
                .expect("invariant: Pending -> Aborted is valid");
            self.persist_txn_record(coord, &record);
            self.broadcast_terminal_decision(coord, &record);
            return;
        }
        let votes = self.nodes[coord].prepared_votes.entry(txn_id).or_default();
        votes.insert(range_id, prepare_hlc);
        if votes.len() < record.participants.len() {
            return;
        }
        let max_prepare = votes
            .values()
            .copied()
            .max()
            .unwrap_or(record.start_hlc)
            .max(record.start_hlc);
        if self.rng.chance_pct(20) {
            self.crash_coordinator(coord);
            return;
        }
        let coord_hlc = self.nodes[coord]
            .clock
            .hlc_now()
            .expect("invariant: coordinator commit HLC succeeds");
        let commit_hlc = coord_hlc.max(max_prepare);
        record
            .transition_to(DistTxnStatus::Committed { commit_hlc }, now_ms)
            .expect("invariant: Pending -> Committed is valid");
        self.persist_txn_record(coord, &record);
        if self.rng.chance_pct(25) {
            self.crash_coordinator(coord);
            return;
        }
        self.broadcast_terminal_decision(coord, &record);
    }

    fn handle_vote_abort(&mut self, coord: usize, txn_id: DistTxnId, reason: String) {
        let mut record = self.load_txn_record(coord, txn_id);
        if record.status.is_terminal() {
            self.broadcast_terminal_decision(coord, &record);
            return;
        }
        let now_ms = self.clock.now_ms();
        record
            .transition_to(DistTxnStatus::Aborted { reason }, now_ms)
            .expect("invariant: Pending -> Aborted is valid");
        self.persist_txn_record(coord, &record);
        self.broadcast_terminal_decision(coord, &record);
    }

    fn crash_coordinator(&mut self, coord: usize) {
        let pause_ms = self.rng.gen_range(40..120);
        let until_ms = self.clock.now_ms().saturating_add(pause_ms);
        self.network.pause_node(coord, until_ms);
        self.nodes[coord].prepared_votes.clear();
        self.nodes[coord].waiters.clear();
        self.crashes_injected += 1;
    }

    fn broadcast_terminal_decision(&mut self, coord: usize, record: &DistTxnRecord) {
        let msg = match &record.status {
            DistTxnStatus::Committed { .. } => TwoPcMsg::ResolveCommit {
                txn_id: record.txn_id,
            },
            DistTxnStatus::Aborted { .. } => TwoPcMsg::ResolveAbort {
                txn_id: record.txn_id,
            },
            DistTxnStatus::Pending | DistTxnStatus::Staging { .. } => {
                unreachable!("invariant: broadcast_terminal_decision requires terminal status")
            }
        };
        let now_ms = self.clock.now_ms();
        for participant in &record.participants {
            let dst = usize::try_from(participant.range_id - 1)
                .expect("invariant: range_id maps to valid node index");
            self.network
                .send(coord, dst, now_ms, msg.clone(), &mut self.rng);
        }
    }

    fn handle_resolve_commit(&mut self, node_idx: usize, txn_id: DistTxnId) {
        let seed = self.seed;
        assert!(
            !self.nodes[node_idx].applied_aborts.contains(&txn_id),
            "reproduce with SEED={seed}: txn {txn_id} committed after abort on node {node_idx}"
        );
        if self.nodes[node_idx].applied_commits.contains(&txn_id) {
            return;
        }
        let matching_key = self.find_intent_key_for_txn(node_idx, txn_id);
        let key = matching_key.expect(
            "invariant: committed txn must still hold durable RDWI intent before first apply",
        );
        let raw_intent = self.nodes[node_idx]
            .intents
            .remove(&key)
            .expect("invariant: located intent key must remove cleanly");
        let intent = WriteIntent::decode(&raw_intent)
            .expect("invariant: durable RDWI intent must decode on commit");
        self.codec_checks += 1;
        match intent.op_kind {
            IntentOpKind::Put => {
                self.nodes[node_idx]
                    .committed_kv
                    .insert(key.clone(), intent.payload.clone());
            }
            IntentOpKind::Delete => {
                self.nodes[node_idx].committed_kv.remove(&key);
            }
        }
        self.nodes[node_idx]
            .key_commit_log
            .entry(key.clone())
            .or_default()
            .push((txn_id, intent.op_kind, intent.payload));
        self.nodes[node_idx].applied_commits.insert(txn_id);
        self.digest.mix_bytes(txn_id.as_bytes());
        self.wake_waiters_for_key(node_idx, &key);
    }

    fn handle_resolve_abort(&mut self, node_idx: usize, txn_id: DistTxnId) {
        let seed = self.seed;
        assert!(
            !self.nodes[node_idx].applied_commits.contains(&txn_id),
            "reproduce with SEED={seed}: txn {txn_id} aborted after commit on node {node_idx}"
        );
        self.nodes[node_idx].applied_aborts.insert(txn_id);
        for waiters in self.nodes[node_idx].waiters.values_mut() {
            waiters
                .retain(|(raw, _)| WriteIntent::decode(raw).map_or(true, |w| w.txn_id != txn_id));
        }
        if let Some(key) = self.find_intent_key_for_txn(node_idx, txn_id) {
            self.nodes[node_idx].intents.remove(&key);
            self.wake_waiters_for_key(node_idx, &key);
        }
    }

    fn find_intent_key_for_txn(&self, node_idx: usize, txn_id: DistTxnId) -> Option<Vec<u8>> {
        for (key, raw) in &self.nodes[node_idx].intents {
            let intent =
                WriteIntent::decode(raw).expect("invariant: stored RDWI intent must decode");
            if intent.txn_id == txn_id {
                return Some(key.clone());
            }
        }
        None
    }

    fn wake_waiters_for_key(&mut self, node_idx: usize, key: &[u8]) {
        let Some(queued) = self.nodes[node_idx].waiters.remove(key) else {
            return;
        };
        for (intent_bytes, coordinator) in queued {
            self.handle_prepare(node_idx, coordinator, intent_bytes);
        }
    }

    fn run_recovery_sweep(&mut self) {
        self.network.heal_all();
        for node_idx in 0..TWO_PC_NODE_COUNT {
            self.network.resume_node(node_idx);
        }
        self.network.set_profile(FaultProfile::ideal());
        self.clock
            .advance_by(TWO_PC_HEARTBEAT_TTL_MS.saturating_mul(3));
        let now_ms = self.clock.now_ms();
        let seed = self.seed;

        for coord in 0..TWO_PC_NODE_COUNT {
            let txn_ids: Vec<DistTxnId> = self.nodes[coord].txn_records.keys().copied().collect();
            for txn_id in txn_ids {
                let mut record = self.load_txn_record(coord, txn_id);
                if record.status.is_pending() {
                    assert!(
                        record.is_heartbeat_expired(now_ms),
                        "reproduce with SEED={seed}: pending txn {txn_id} expected to expire during recovery"
                    );
                    record
                        .transition_to(
                            DistTxnStatus::Aborted {
                                reason: "coordinator recovery timeout".to_owned(),
                            },
                            now_ms,
                        )
                        .expect("invariant: expired Pending txn transitions to Aborted");
                    self.persist_txn_record(coord, &record);
                }
                self.broadcast_terminal_decision(coord, &record);
            }
        }
        while let Some(env) = self.network.pop_next_deliverable(&self.clock) {
            self.dispatch_message(env.to, env.payload);
        }
    }

    fn verify_final_invariants(mut self) -> TwoPcSimSummary {
        let seed = self.seed;
        for (idx, node) in self.nodes.iter().enumerate() {
            assert!(
                node.intents.is_empty(),
                "reproduce with SEED={seed}: node {idx} left {} dangling write intents",
                node.intents.len()
            );
            assert!(
                node.waiters.values().all(Vec::is_empty),
                "reproduce with SEED={seed}: node {idx} left lingering Wait-Die waiters"
            );
        }
        let (committed_ids, aborted_ids, sample_rdtx) = self.verify_all_txn_records();
        verify_committed_kv_replay(&self.nodes, &committed_ids, seed);
        verify_2pc_codec_tamper_rejection(sample_rdtx.as_deref(), seed);

        let txns_committed =
            u64::try_from(committed_ids.len()).expect("invariant: committed count fits u64");
        let txns_aborted =
            u64::try_from(aborted_ids.len()).expect("invariant: aborted count fits u64");
        assert_eq!(
            txns_committed + txns_aborted,
            self.txns_started,
            "reproduce with SEED={seed}: terminal txn count mismatch"
        );
        self.digest.mix_u64(txns_committed);
        self.digest.mix_u64(txns_aborted);
        TwoPcSimSummary {
            seed,
            txns_started: self.txns_started,
            txns_committed,
            txns_aborted,
            wait_die_waits: self.wait_die_waits,
            wait_die_dies: self.wait_die_dies,
            crashes_injected: self.crashes_injected,
            codec_checks: self.codec_checks,
            digest: self.digest.finish(),
        }
    }

    fn verify_all_txn_records(
        &mut self,
    ) -> (BTreeSet<DistTxnId>, BTreeSet<DistTxnId>, Option<Vec<u8>>) {
        let seed = self.seed;
        let mut committed_ids = BTreeSet::new();
        let mut aborted_ids = BTreeSet::new();
        let mut sample_rdtx: Option<Vec<u8>> = None;

        for coord in 0..TWO_PC_NODE_COUNT {
            for (&txn_id, raw) in &self.nodes[coord].txn_records {
                if sample_rdtx.is_none() {
                    sample_rdtx = Some(raw.clone());
                }
                let decoded =
                    DistTxnRecord::decode(raw).expect("invariant: persisted RDTX must decode");
                let re_encoded = decoded
                    .encode()
                    .expect("invariant: decoded RDTX must re-encode cleanly");
                assert_eq!(
                    &re_encoded, raw,
                    "reproduce with SEED={seed}: RDTX binary round-trip drift for {txn_id}"
                );
                self.codec_checks += 1;
                let ops = self
                    .expected_writes
                    .get(&txn_id)
                    .expect("invariant: every persisted txn exists in expected_writes");
                verify_single_txn_atomicity(
                    &decoded,
                    ops,
                    &self.nodes,
                    &mut committed_ids,
                    &mut aborted_ids,
                    seed,
                );
            }
        }
        (committed_ids, aborted_ids, sample_rdtx)
    }

    fn persist_txn_record(&mut self, coord: usize, record: &DistTxnRecord) -> Vec<u8> {
        let seed = self.seed;
        let encoded = record
            .encode()
            .expect("invariant: DistTxnRecord must encode cleanly");
        let decoded = DistTxnRecord::decode(&encoded)
            .expect("invariant: encoded RDTX record must decode immediately");
        assert_eq!(
            &decoded, record,
            "reproduce with SEED={seed}: RDTX round-trip mismatch"
        );
        self.codec_checks += 1;
        self.nodes[coord]
            .txn_records
            .insert(record.txn_id, encoded.clone());
        encoded
    }

    fn load_txn_record(&mut self, coord: usize, txn_id: DistTxnId) -> DistTxnRecord {
        let raw = self.nodes[coord]
            .txn_records
            .get(&txn_id)
            .expect("invariant: coordinator must hold durable RDTX record");
        self.codec_checks += 1;
        DistTxnRecord::decode(raw).expect("invariant: durable RDTX record must decode")
    }

    fn encode_and_verify_intent(&mut self, intent: &WriteIntent) -> Vec<u8> {
        let seed = self.seed;
        let encoded = intent
            .encode()
            .expect("invariant: WriteIntent must encode cleanly");
        let decoded = WriteIntent::decode(&encoded)
            .expect("invariant: encoded RDWI intent must decode immediately");
        assert_eq!(
            &decoded, intent,
            "reproduce with SEED={seed}: RDWI round-trip mismatch"
        );
        self.codec_checks += 1;
        encoded
    }
}

fn verify_single_txn_atomicity(
    record: &DistTxnRecord,
    ops: &[(usize, Vec<u8>, IntentOpKind, Vec<u8>)],
    nodes: &[TwoPcNodeState],
    committed_ids: &mut BTreeSet<DistTxnId>,
    aborted_ids: &mut BTreeSet<DistTxnId>,
    seed: u64,
) {
    let txn_id = record.txn_id;
    match &record.status {
        DistTxnStatus::Committed { commit_hlc } => {
            assert!(
                *commit_hlc >= record.start_hlc,
                "reproduce with SEED={seed}: commit_hlc before start_hlc for {txn_id}"
            );
            committed_ids.insert(txn_id);
            for (node_idx, key, op_kind, payload) in ops {
                assert!(
                    nodes[*node_idx].applied_commits.contains(&txn_id),
                    "reproduce with SEED={seed}: partial commit — node {node_idx} missed {txn_id}"
                );
                let log_hits = nodes[*node_idx]
                    .key_commit_log
                    .get(key)
                    .map_or(0, |entries| {
                        entries
                            .iter()
                            .filter(|(id, kind, val)| {
                                *id == txn_id && kind == op_kind && val == payload
                            })
                            .count()
                    });
                assert_eq!(
                    log_hits, 1,
                    "reproduce with SEED={seed}: committed txn {txn_id} applied {log_hits} times on node {node_idx}"
                );
            }
        }
        DistTxnStatus::Aborted { .. } => {
            aborted_ids.insert(txn_id);
            for (node_idx, key, _, _) in ops {
                assert!(
                    !nodes[*node_idx].applied_commits.contains(&txn_id),
                    "reproduce with SEED={seed}: aborted txn {txn_id} leaked commit onto node {node_idx}"
                );
                let leaked = nodes[*node_idx]
                    .key_commit_log
                    .get(key)
                    .is_some_and(|entries| entries.iter().any(|(id, _, _)| *id == txn_id));
                assert!(
                    !leaked,
                    "reproduce with SEED={seed}: aborted txn {txn_id} left state on node {node_idx}"
                );
            }
        }
        DistTxnStatus::Pending | DistTxnStatus::Staging { .. } => {
            panic!(
                "reproduce with SEED={seed}: txn {txn_id} remained non-terminal ({:?}) after recovery",
                record.status
            );
        }
    }
}

fn verify_committed_kv_replay(
    nodes: &[TwoPcNodeState],
    committed_ids: &BTreeSet<DistTxnId>,
    seed: u64,
) {
    for (idx, node) in nodes.iter().enumerate() {
        let mut replayed: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for (key, entries) in &node.key_commit_log {
            for (txn_id, op_kind, payload) in entries {
                assert!(
                    committed_ids.contains(txn_id),
                    "reproduce with SEED={seed}: non-committed txn {txn_id} in commit log on node {idx}"
                );
                match op_kind {
                    IntentOpKind::Put => {
                        replayed.insert(key.clone(), payload.clone());
                    }
                    IntentOpKind::Delete => {
                        replayed.remove(key);
                    }
                }
            }
        }
        assert_eq!(
            replayed, node.committed_kv,
            "reproduce with SEED={seed}: committed_kv diverged from serialized commit log on node {idx}"
        );
    }
}

fn assert_wait_for_graph_acyclic(nodes: &[TwoPcNodeState], seed: u64) {
    let mut edges: BTreeMap<DistTxnId, BTreeSet<DistTxnId>> = BTreeMap::new();
    for node in nodes {
        for (key, queued) in &node.waiters {
            let Some(holder_raw) = node.intents.get(key) else {
                continue;
            };
            let holder =
                WriteIntent::decode(holder_raw).expect("invariant: stored RDWI intent must decode");
            for (waiter_raw, _) in queued {
                let waiter = WriteIntent::decode(waiter_raw)
                    .expect("invariant: queued RDWI intent must decode");
                edges
                    .entry(waiter.txn_id)
                    .or_default()
                    .insert(holder.txn_id);
            }
        }
    }
    let mut state: BTreeMap<DistTxnId, u8> = BTreeMap::new();
    let vertices: Vec<DistTxnId> = edges.keys().copied().collect();
    for start in vertices {
        if state.get(&start).copied().unwrap_or(0) == 0 {
            assert_dfs_acyclic(start, &edges, &mut state, seed);
        }
    }
}

fn assert_dfs_acyclic(
    node: DistTxnId,
    edges: &BTreeMap<DistTxnId, BTreeSet<DistTxnId>>,
    state: &mut BTreeMap<DistTxnId, u8>,
    seed: u64,
) {
    state.insert(node, 1);
    if let Some(neighbors) = edges.get(&node) {
        for &next in neighbors {
            let color = state.get(&next).copied().unwrap_or(0);
            assert!(
                color != 1,
                "reproduce with SEED={seed}: deadlock cycle detected in Wait-Die graph at {node} -> {next}"
            );
            if color == 0 {
                assert_dfs_acyclic(next, edges, state, seed);
            }
        }
    }
    state.insert(node, 2);
}

fn verify_2pc_codec_tamper_rejection(sample_rdtx: Option<&[u8]>, seed: u64) {
    if let Some(raw) = sample_rdtx {
        let mut tampered = raw.to_vec();
        tampered[6] ^= 0x01;
        let err = DistTxnRecord::decode(&tampered)
            .expect_err("tampered RDTX must fail checksum validation");
        assert_eq!(
            err,
            DistTxnCodecError::ChecksumMismatch,
            "reproduce with SEED={seed}: tampered RDTX should fail with ChecksumMismatch"
        );
    }
    let sample_intent = WriteIntent {
        txn_id: DistTxnId::from_u128(1),
        collection: "accounts".to_owned(),
        range_id: 1,
        key: b"acct-0".to_vec(),
        op_kind: IntentOpKind::Put,
        payload: b"check".to_vec(),
        prepare_hlc: HlcTimestamp::new(BASE_SIM_TIME_MS, 0),
        txn_start_hlc: HlcTimestamp::new(BASE_SIM_TIME_MS, 0),
        txn_priority: 1,
        anchor_collection: "accounts".to_owned(),
        anchor_range_id: 1,
        expected_epoch: 1,
        expires_at_ms: BASE_SIM_TIME_MS + 100,
    };
    let mut tampered = sample_intent
        .encode()
        .expect("invariant: sample WriteIntent encodes");
    tampered[6] ^= 0x01;
    let err =
        WriteIntent::decode(&tampered).expect_err("tampered RDWI must fail checksum validation");
    assert_eq!(
        err,
        DistTxnCodecError::ChecksumMismatch,
        "reproduce with SEED={seed}: tampered RDWI should fail with ChecksumMismatch"
    );
}

// ============================================================================
// Suite 3: Lease Fencing, Virtual SIGSTOP & Ownership Epoch Linearizability
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseSimSummary {
    pub seed: u64,
    pub leases_granted: u64,
    pub failovers: u64,
    pub sigstop_pauses: u64,
    pub stale_writes_rejected: u64,
    pub durable_writes_accepted: u64,
    pub max_epoch: u64,
    pub digest: u64,
}

#[derive(Debug, Clone)]
enum LeaseMsg {
    LeaseHeartbeat {
        term: SupervisorTerm,
        epoch: OwnershipEpoch,
    },
}

struct LeaseNodeState {
    identity: NodeIdentity,
    clock: NodeClock,
    leased_owner: LeasedOwner,
    cached_term: SupervisorTerm,
    cached_epoch: OwnershipEpoch,
    buffered_stale_write: Option<u64>,
}

struct LeaseCluster {
    seed: u64,
    clock: SimClock,
    rng: SimRng,
    network: SimNetwork<LeaseMsg>,
    collection: CollectionId,
    range_id: RangeId,
    catalog: ShardOwnershipCatalog,
    current_range: RangeOwnership,
    current_term: SupervisorTerm,
    active_owner_idx: usize,
    quorum_lease_expires_sim_ms: u64,
    last_accepted_epoch: OwnershipEpoch,
    next_write_seq: u64,
    nodes: Vec<LeaseNodeState>,
    leases_granted: u64,
    failovers: u64,
    sigstop_pauses: u64,
    stale_writes_rejected: u64,
    durable_writes_accepted: u64,
    digest: DigestHasher,
}

pub fn sim_lease_fencing_and_sigstop(seed: u64) -> LeaseSimSummary {
    let config =
        OwnershipLeaseClockConfig::new(LEASE_TTL_MS, LEASE_SAFETY_MARGIN_MS, LEASE_MAX_DRIFT_MS)
            .expect("invariant: safety margin >= max drift must be accepted");
    assert_eq!(config.lease_ttl_ms(), LEASE_TTL_MS);
    assert!(
        OwnershipLeaseClockConfig::new(LEASE_TTL_MS, LEASE_MAX_DRIFT_MS - 1, LEASE_MAX_DRIFT_MS)
            .is_err(),
        "reproduce with SEED={seed}: unsafe lease margin below max drift must fail"
    );

    let mut cluster = LeaseCluster::new(seed);
    for step in 0..LEASE_STEPS {
        cluster.step(step);
    }
    cluster.finish()
}

impl LeaseCluster {
    fn new(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed);
        let clock = SimClock::new(
            BASE_SIM_TIME_MS,
            LEASE_MAX_SKEW_MS,
            DEFAULT_MAX_CLOCK_OFFSET_MS,
        );
        let collection =
            CollectionId::new("ledger").expect("invariant: collection name is non-empty");
        let range_id = RangeId::new(1);
        let mut identities = Vec::with_capacity(LEASE_NODE_COUNT);
        let mut nodes = Vec::with_capacity(LEASE_NODE_COUNT);
        for idx in 0..LEASE_NODE_COUNT {
            let identity = NodeIdentity::from_certificate_subject(format!("CN=lease-node-{idx}"))
                .expect("invariant: valid CN identity");
            let skew = rng.gen_i64_inclusive(-LEASE_MAX_SKEW_MS, LEASE_MAX_SKEW_MS);
            identities.push(identity.clone());
            nodes.push(LeaseNodeState {
                identity,
                clock: clock.spawn_node_clock(idx, skew),
                leased_owner: LeasedOwner::unleased(),
                cached_term: SupervisorTerm::genesis(),
                cached_epoch: OwnershipEpoch::initial(),
                buffered_stale_write: None,
            });
        }
        let current_range = RangeOwnership::establish(
            collection.clone(),
            range_id,
            ShardKeyMode::Hash,
            RangeBounds::full(),
            identities[0].clone(),
            [identities[1].clone(), identities[2].clone()],
            PlacementMetadata::with_replication_factor(3),
        );
        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(current_range.clone())
            .expect("invariant: initial range update succeeds");

        let mut cluster = Self {
            seed,
            clock,
            rng,
            network: SimNetwork::new(LEASE_NODE_COUNT, FaultProfile::flaky()),
            collection,
            range_id,
            catalog,
            current_range,
            current_term: SupervisorTerm::genesis(),
            active_owner_idx: 0,
            quorum_lease_expires_sim_ms: BASE_SIM_TIME_MS,
            last_accepted_epoch: OwnershipEpoch::initial(),
            next_write_seq: 0,
            nodes,
            leases_granted: 0,
            failovers: 0,
            sigstop_pauses: 0,
            stale_writes_rejected: 0,
            durable_writes_accepted: 0,
            digest: DigestHasher::new(seed),
        };
        cluster.grant_lease_to_active_owner();
        cluster
    }

    fn step(&mut self, step: usize) {
        let delta_ms = self.rng.gen_range(10..45);
        self.clock.advance_by(delta_ms);
        for node in &self.nodes {
            if self.rng.chance_pct(25) {
                let drift = self.rng.gen_i64_inclusive(-3, 3);
                node.clock.inject_drift_step(drift);
            }
        }
        self.maybe_inject_faults(step);
        self.drain_heartbeats();
        self.attempt_unfrozen_stale_writes();
        self.maybe_renew_or_failover();
        assert_no_split_brain(&self.nodes, self.seed);
        self.attempt_active_owner_write();
    }

    fn maybe_inject_faults(&mut self, step: usize) {
        let now_ms = self.clock.now_ms();
        let owner = self.active_owner_idx;
        if step.is_multiple_of(15) {
            self.network.heal_all();
        }
        if !self.network.is_node_paused(owner, now_ms) && self.rng.chance_pct(18) {
            let freeze_ms = LEASE_TTL_MS
                .saturating_add(LEASE_SAFETY_MARGIN_MS)
                .saturating_add(self.rng.gen_range(25..150));
            self.next_write_seq += 1;
            self.nodes[owner].buffered_stale_write = Some(self.next_write_seq);
            self.network
                .pause_node(owner, now_ms.saturating_add(freeze_ms));
            self.sigstop_pauses += 1;
            return;
        }
        if self.rng.chance_pct(14) {
            if self.rng.chance_pct(50) {
                self.network.isolate(owner);
            } else {
                let other = (owner + 1) % LEASE_NODE_COUNT;
                self.network.partition_link(owner, other);
            }
        } else if self.rng.chance_pct(10) {
            self.current_term = self.current_term.next();
            let term = self.current_term;
            let epoch = self.current_range.epoch();
            for idx in 0..LEASE_NODE_COUNT {
                if !self.network.is_node_paused(idx, now_ms) && self.has_quorum_reachability(idx) {
                    self.nodes[idx].cached_term = term;
                    self.nodes[idx].cached_epoch = epoch;
                }
            }
        }
    }

    fn drain_heartbeats(&mut self) {
        let now_ms = self.clock.now_ms();
        while let Some(env) = self.network.pop_due(now_ms) {
            let LeaseMsg::LeaseHeartbeat { term, epoch } = env.payload;
            if term > self.nodes[env.to].cached_term {
                self.nodes[env.to].cached_term = term;
            }
            if epoch > self.nodes[env.to].cached_epoch {
                self.nodes[env.to].cached_epoch = epoch;
            }
        }
    }

    fn attempt_unfrozen_stale_writes(&mut self) {
        let now_ms = self.clock.now_ms();
        let seed = self.seed;
        for idx in 0..LEASE_NODE_COUNT {
            if self.network.is_node_paused(idx, now_ms) {
                continue;
            }
            let Some(write_seq) = self.nodes[idx].buffered_stale_write.take() else {
                continue;
            };
            let local_now = self.nodes[idx].clock.local_wall_ms();
            let local_check = self.nodes[idx].leased_owner.admit_request(
                RangeRequest::DurableWrite,
                self.nodes[idx].cached_term,
                self.nodes[idx].cached_epoch,
                local_now,
            );
            assert!(
                local_check.is_err(),
                "reproduce with SEED={seed}: node {idx} resumed after SIGSTOP past TTL without self-fencing"
            );
            let key = write_seq.to_be_bytes();
            let quorum_check = admit_durable_write(
                &self.catalog,
                &self.nodes[idx].leased_owner,
                &self.nodes[idx].identity,
                &self.collection,
                &key,
                self.current_term,
                local_now,
            );
            assert!(
                quorum_check.is_err(),
                "reproduce with SEED={seed}: stale post-SIGSTOP write {write_seq} admitted on node {idx}"
            );
            self.stale_writes_rejected += 1;
            self.digest.mix_u64(write_seq);
        }
    }

    fn maybe_renew_or_failover(&mut self) {
        let now_ms = self.clock.now_ms();
        let owner = self.active_owner_idx;
        let owner_healthy =
            !self.network.is_node_paused(owner, now_ms) && self.has_quorum_reachability(owner);
        if owner_healthy {
            let local_now = self.nodes[owner].clock.local_wall_ms();
            let needs_renew = self.nodes[owner].leased_owner.lease().is_none_or(|lease| {
                lease.supervisor_term() != self.current_term || lease.remaining_ms(local_now) < 80
            });
            if needs_renew {
                self.grant_lease_to_active_owner();
            }
            return;
        }
        let safe_takeover_ms = self
            .quorum_lease_expires_sim_ms
            .saturating_add(LEASE_SAFETY_MARGIN_MS);
        if now_ms < safe_takeover_ms {
            return;
        }
        let candidate = (0..LEASE_NODE_COUNT).find(|&idx| {
            idx != owner
                && !self.network.is_node_paused(idx, now_ms)
                && self.has_quorum_reachability(idx)
        });
        let Some(new_owner) = candidate else {
            return;
        };
        let prev_epoch = self.current_range.epoch();
        let new_replicas: Vec<NodeIdentity> = (0..LEASE_NODE_COUNT)
            .filter(|&idx| idx != new_owner)
            .map(|idx| self.nodes[idx].identity.clone())
            .collect();
        self.current_range = self
            .current_range
            .transfer_to(self.nodes[new_owner].identity.clone(), new_replicas);
        let new_epoch = self.current_range.epoch();
        let seed = self.seed;
        assert!(
            new_epoch > prev_epoch,
            "reproduce with SEED={seed}: ownership epoch must advance strictly ({new_epoch} <= {prev_epoch})"
        );
        self.catalog
            .apply_update(self.current_range.clone())
            .expect("invariant: epoch-advancing transfer updates catalog cleanly");
        self.active_owner_idx = new_owner;
        self.failovers += 1;
        self.grant_lease_to_active_owner();
        self.digest.mix_u64(new_epoch.value());
    }

    fn grant_lease_to_active_owner(&mut self) {
        let owner = self.active_owner_idx;
        let sim_now = self.clock.now_ms();
        let local_now = self.nodes[owner].clock.local_wall_ms();
        let lease = OwnershipLease::grant_at_clock(
            self.current_term,
            self.collection.clone(),
            self.range_id,
            self.nodes[owner].identity.clone(),
            self.current_range.epoch(),
            LeaseClockSample::new(local_now, sim_now),
            LEASE_TTL_MS,
        );
        self.nodes[owner].leased_owner.grant(lease);
        self.nodes[owner].cached_term = self.current_term;
        self.nodes[owner].cached_epoch = self.current_range.epoch();
        self.quorum_lease_expires_sim_ms = sim_now.saturating_add(LEASE_TTL_MS);
        self.leases_granted += 1;
        let msg = LeaseMsg::LeaseHeartbeat {
            term: self.current_term,
            epoch: self.current_range.epoch(),
        };
        for peer in 0..LEASE_NODE_COUNT {
            if peer != owner {
                self.network
                    .send(owner, peer, sim_now, msg.clone(), &mut self.rng);
            }
        }
    }

    fn attempt_active_owner_write(&mut self) {
        let now_ms = self.clock.now_ms();
        let owner = self.active_owner_idx;
        if self.network.is_node_paused(owner, now_ms) || !self.has_quorum_reachability(owner) {
            return;
        }
        let local_now = self.nodes[owner].clock.local_wall_ms();
        self.next_write_seq += 1;
        let key = self.next_write_seq.to_be_bytes();
        let admitted = admit_durable_write(
            &self.catalog,
            &self.nodes[owner].leased_owner,
            &self.nodes[owner].identity,
            &self.collection,
            &key,
            self.current_term,
            local_now,
        );
        if let Ok(range) = admitted {
            let seed = self.seed;
            assert!(
                range.epoch() >= self.last_accepted_epoch,
                "reproduce with SEED={seed}: linearizable write epoch regressed ({} < {})",
                range.epoch(),
                self.last_accepted_epoch
            );
            self.last_accepted_epoch = range.epoch();
            self.durable_writes_accepted += 1;
            self.digest.mix_u64(range.epoch().value());
            self.digest.mix_u64(self.next_write_seq);
        }
    }

    fn has_quorum_reachability(&self, node: usize) -> bool {
        let mut reachable = 1usize;
        for peer in 0..LEASE_NODE_COUNT {
            if peer != node
                && !self.network.is_partitioned(node, peer)
                && !self.network.is_partitioned(peer, node)
            {
                reachable += 1;
            }
        }
        reachable >= 2
    }

    fn finish(self) -> LeaseSimSummary {
        LeaseSimSummary {
            seed: self.seed,
            leases_granted: self.leases_granted,
            failovers: self.failovers,
            sigstop_pauses: self.sigstop_pauses,
            stale_writes_rejected: self.stale_writes_rejected,
            durable_writes_accepted: self.durable_writes_accepted,
            max_epoch: self.current_range.epoch().value(),
            digest: self.digest.finish(),
        }
    }
}

fn assert_no_split_brain(nodes: &[LeaseNodeState], seed: u64) {
    let mut local_durable_holders = 0usize;
    for node in nodes {
        let local_now = node.clock.local_wall_ms();
        let mode = node.leased_owner.evaluate_at_clock(
            node.cached_term,
            node.cached_epoch,
            LeaseClockSample::new(local_now, local_now),
        );
        if mode.may_write_durable() {
            local_durable_holders += 1;
        }
    }
    assert!(
        local_durable_holders <= 1,
        "reproduce with SEED={seed}: split-brain detected ({local_durable_holders} nodes hold locally valid durable leases)"
    );
}

// ============================================================================
// Suite 4: Multi-Region Placement Policy Safety under Region Outages
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacementSimSummary {
    pub seed: u64,
    pub topologies_tested: u64,
    pub plans_accepted: u64,
    pub plans_rejected_fail_closed: u64,
    pub ranges_verified: u64,
    pub digest: u64,
}

pub fn sim_geo_placement_policy_invariants(seed: u64) -> PlacementSimSummary {
    let mut rng = SimRng::from_seed(seed);
    let mut digest = DigestHasher::new(seed);
    let mut plans_accepted = 0u64;
    let mut plans_rejected_fail_closed = 0u64;
    let mut ranges_verified = 0u64;

    let collection = CollectionId::new("orders").expect("invariant: collection name is non-empty");
    let range_specs = build_disjoint_range_specs();
    let empty_ownership = ShardOwnershipCatalog::new();

    for _ in 0..PLACEMENT_TRIALS_PER_SEED {
        let verified = run_single_placement_trial(
            seed,
            &mut rng,
            &collection,
            &range_specs,
            &empty_ownership,
            &mut digest,
        );
        match verified {
            Some(count) => {
                plans_accepted += 1;
                ranges_verified += count;
            }
            None => {
                plans_rejected_fail_closed += 1;
            }
        }
    }

    verify_guaranteed_region_outage_fails_closed(&collection, &range_specs, &empty_ownership, seed);
    plans_rejected_fail_closed += 1;
    let topologies_tested = plans_accepted + plans_rejected_fail_closed;
    digest.mix_u64(plans_accepted);
    digest.mix_u64(plans_rejected_fail_closed);

    PlacementSimSummary {
        seed,
        topologies_tested,
        plans_accepted,
        plans_rejected_fail_closed,
        ranges_verified,
        digest: digest.finish(),
    }
}

fn run_single_placement_trial(
    seed: u64,
    rng: &mut SimRng,
    collection: &CollectionId,
    range_specs: &[PlannedRangeSpec],
    empty_ownership: &ShardOwnershipCatalog,
    digest: &mut DigestHasher,
) -> Option<u64> {
    let region_count = rng.gen_usize(3..(ALL_REGIONS.len() + 1));
    let members = generate_random_topology(rng, region_count);
    let spec = generate_random_placement_spec(rng, region_count);
    let compiled =
        compile_placement_spec(&spec).expect("invariant: generated placement spec is valid");
    let mut store = PlacementPolicyStore::new();
    let effective = apply_set_placement_to_store(&mut store, "prod", "orders", None, &spec)
        .expect("invariant: valid placement spec applies to empty store");
    assert_eq!(
        effective, compiled.effective,
        "reproduce with SEED={seed}: compiled and stored effective policies diverged"
    );

    let plan_result = plan_collection_placement_with_policy(
        "prod",
        collection,
        range_specs,
        &store,
        empty_ownership,
        &members,
    );
    let topology_result = validate_policy_against_topology(&effective, &members);
    let oracle_feasible = oracle_policy_feasible(&effective, &members);

    match plan_result {
        Ok(plan) => {
            assert!(
                topology_result.is_ok(),
                "reproduce with SEED={seed}: planner accepted topology rejected by policy validator"
            );
            assert!(
                oracle_feasible,
                "reproduce with SEED={seed}: planner accepted infeasible topology"
            );
            assert_eq!(
                plan.ranges.len(),
                range_specs.len(),
                "reproduce with SEED={seed}: planned range count mismatch"
            );
            for range in &plan.ranges {
                verify_placed_range(range, &effective, &members, seed);
                digest.mix_bytes(range.owner().as_str().as_bytes());
            }
            digest.mix_u64(1);
            Some(u64::try_from(plan.ranges.len()).expect("invariant: range count fits u64"))
        }
        Err(_) => {
            assert!(
                topology_result.is_err(),
                "reproduce with SEED={seed}: planner rejected topology accepted by policy validator"
            );
            assert!(
                !oracle_feasible,
                "reproduce with SEED={seed}: planner rejected feasible topology"
            );
            digest.mix_u64(2);
            None
        }
    }
}

fn build_disjoint_range_specs() -> Vec<PlannedRangeSpec> {
    let b1 = RangeBounds::new(RangeBound::Min, RangeBound::key(vec![0x55]))
        .expect("invariant: [Min, 0x55) is valid");
    let b2 = RangeBounds::new(RangeBound::key(vec![0x55]), RangeBound::key(vec![0xaa]))
        .expect("invariant: [0x55, 0xaa) is valid");
    let b3 = RangeBounds::new(RangeBound::key(vec![0xaa]), RangeBound::Max)
        .expect("invariant: [0xaa, Max) is valid");
    vec![
        PlannedRangeSpec::new(RangeId::new(1), ShardKeyMode::Hash, b1),
        PlannedRangeSpec::new(RangeId::new(2), ShardKeyMode::Hash, b2),
        PlannedRangeSpec::new(RangeId::new(3), ShardKeyMode::Hash, b3),
    ]
}

fn generate_random_topology(rng: &mut SimRng, region_count: usize) -> Vec<MemberLayoutView> {
    let node_count = rng.gen_usize(3..10);
    let active_regions = &ALL_REGIONS[..region_count];
    let failed_region = if rng.chance_pct(45) {
        Some(active_regions[rng.gen_usize(0..region_count)])
    } else {
        None
    };
    let mut members = Vec::with_capacity(node_count);
    for idx in 0..node_count {
        let region = active_regions[rng.gen_usize(0..region_count)];
        let zone_slot = (idx % 3) + 1;
        let spec =
            format!("region={region},zone={region}-z{zone_slot},host=host-{idx},disk=disk-{idx}");
        let failure_domains = FailureDomainMap::parse_member_spec(&spec)
            .expect("invariant: generated failure domain spec is valid");
        let is_witness = rng.chance_pct(10);
        let is_active = failed_region != Some(region) && !rng.chance_pct(15);
        let is_draining = rng.chance_pct(12);
        members.push(MemberLayoutView {
            node_id: format!("CN=node-{idx}"),
            is_witness,
            is_voter: is_witness || idx < 3,
            is_active,
            is_draining,
            grpc_addr: format!("10.0.0.{}:7443", idx + 1),
            failure_domains,
        });
    }
    members
}

fn generate_random_placement_spec(rng: &mut SimRng, region_count: usize) -> PlacementOptionsSpec {
    let mut pool: Vec<String> = ALL_REGIONS[..region_count]
        .iter()
        .map(|&region| region.to_owned())
        .collect();
    rng.shuffle(&mut pool);
    let allowed_len = rng.gen_usize(2..(region_count + 1));
    pool.truncate(allowed_len);
    let primary_region = Some(pool[0].clone());

    match rng.gen_range(0..4) {
        0 => {
            let max_rf = allowed_len.min(4);
            let min_replicas = rng.gen_usize(2..(max_rf + 1));
            let max_min_regions = min_replicas.min(3);
            let min_regions = rng.gen_usize(2..(max_min_regions + 1));
            PlacementOptionsSpec {
                primary_region,
                regions: Some(pool),
                survive: Some("region".to_owned()),
                min_replicas: Some(min_replicas),
                min_regions: Some(min_regions),
                ..PlacementOptionsSpec::default()
            }
        }
        1 => {
            let min_replicas = rng.gen_usize(2..5);
            PlacementOptionsSpec {
                primary_region,
                regions: Some(pool),
                survive: Some("zone".to_owned()),
                min_replicas: Some(min_replicas),
                ..PlacementOptionsSpec::default()
            }
        }
        2 => {
            let min_replicas = rng.gen_usize(2..4);
            PlacementOptionsSpec {
                primary_region,
                regions: Some(pool),
                locality: Some("REGIONAL BY TABLE".to_owned()),
                min_replicas: Some(min_replicas),
                spread_key: Some("zone".to_owned()),
                ..PlacementOptionsSpec::default()
            }
        }
        _ => {
            let global_len = allowed_len.min(3);
            pool.truncate(global_len);
            PlacementOptionsSpec {
                primary_region: Some(pool[0].clone()),
                regions: Some(pool),
                locality: Some("GLOBAL".to_owned()),
                survive: Some("region".to_owned()),
                min_replicas: Some(global_len),
                min_regions: Some(global_len),
                ..PlacementOptionsSpec::default()
            }
        }
    }
}

struct CopyCheckState<'a> {
    seen_nodes: BTreeSet<&'a str>,
    covered_regions: BTreeSet<&'a str>,
    spread_values: BTreeSet<&'a str>,
}

fn verify_placed_range(
    range: &RangeOwnership,
    policy: &EffectivePlacementPolicy,
    members: &[MemberLayoutView],
    seed: u64,
) {
    let by_id: BTreeMap<&str, &MemberLayoutView> = members
        .iter()
        .map(|member| (member.node_id.as_str(), member))
        .collect();
    let total_copies = 1 + range.replicas().len();
    assert_eq!(
        total_copies, policy.min_replicas,
        "reproduce with SEED={seed}: placed copy count {total_copies} != min_replicas {}",
        policy.min_replicas
    );
    let mut state = CopyCheckState {
        seen_nodes: BTreeSet::new(),
        covered_regions: BTreeSet::new(),
        spread_values: BTreeSet::new(),
    };
    verify_placed_copy(
        range.owner().as_str(),
        true,
        policy,
        &by_id,
        &mut state,
        seed,
    );
    for replica in range.replicas() {
        verify_placed_copy(replica.as_str(), false, policy, &by_id, &mut state, seed);
    }
    assert!(
        state.covered_regions.len() >= policy.min_regions,
        "reproduce with SEED={seed}: covered {} regions < min_regions {}",
        state.covered_regions.len(),
        policy.min_regions
    );
    if let Some(required) = policy.required_regions.as_ref() {
        for req in required {
            assert!(
                state.covered_regions.contains(req.as_str()),
                "reproduce with SEED={seed}: missing required region {req}"
            );
        }
    }
}

fn verify_placed_copy<'a>(
    node_id: &str,
    is_owner: bool,
    policy: &EffectivePlacementPolicy,
    by_id: &BTreeMap<&'a str, &'a MemberLayoutView>,
    state: &mut CopyCheckState<'a>,
    seed: u64,
) {
    let view = by_id
        .get(node_id)
        .expect("invariant: placed copy exists in member layout");
    assert!(
        view.is_active_data_member(),
        "reproduce with SEED={seed}: placed copy {} is not active non-draining data member",
        view.node_id
    );
    assert!(
        state.seen_nodes.insert(view.node_id.as_str()),
        "reproduce with SEED={seed}: duplicate node {} in placed copies",
        view.node_id
    );
    let region = view
        .failure_domains
        .region()
        .expect("invariant: generated member has region");
    if is_owner {
        assert!(
            policy.is_owner_region_permitted(region),
            "reproduce with SEED={seed}: owner region {region} violates policy"
        );
        if let Some(fixed_home) = policy.fixed_home.as_deref() {
            assert_eq!(
                region, fixed_home,
                "reproduce with SEED={seed}: owner region {region} != fixed_home {fixed_home}"
            );
        }
    } else {
        assert!(
            policy.is_replica_region_permitted(region),
            "reproduce with SEED={seed}: replica region {region} violates policy"
        );
    }
    state.covered_regions.insert(region);
    if let Some(spread_key) = policy.spread_key.as_deref() {
        let dom = view
            .failure_domains
            .domain_value(spread_key)
            .expect("invariant: generated copy has spread_key");
        assert!(
            state.spread_values.insert(dom),
            "reproduce with SEED={seed}: duplicate spread domain {spread_key}={dom}"
        );
    }
}

fn oracle_policy_feasible(policy: &EffectivePlacementPolicy, members: &[MemberLayoutView]) -> bool {
    let eligible: Vec<&MemberLayoutView> = members
        .iter()
        .filter(|member| {
            member.is_active_data_member()
                && member
                    .failure_domains
                    .region()
                    .is_some_and(|region| policy.is_replica_region_permitted(region))
        })
        .collect();
    if eligible.len() < policy.min_replicas {
        return false;
    }
    let mut picked: Vec<&MemberLayoutView> = Vec::with_capacity(policy.min_replicas);
    oracle_search_subset(&eligible, 0, policy, &mut picked)
}

fn oracle_search_subset<'a>(
    eligible: &[&'a MemberLayoutView],
    start_idx: usize,
    policy: &EffectivePlacementPolicy,
    picked: &mut Vec<&'a MemberLayoutView>,
) -> bool {
    if picked.len() == policy.min_replicas {
        return subset_satisfies_policy(picked, policy);
    }
    let remaining_needed = policy.min_replicas - picked.len();
    if start_idx + remaining_needed > eligible.len() {
        return false;
    }
    let last_start = eligible.len() - remaining_needed;
    for (offset, &candidate) in eligible[start_idx..=last_start].iter().enumerate() {
        picked.push(candidate);
        if oracle_search_subset(eligible, start_idx + offset + 1, policy, picked) {
            return true;
        }
        picked.pop();
    }
    false
}

fn subset_satisfies_policy(
    subset: &[&MemberLayoutView],
    policy: &EffectivePlacementPolicy,
) -> bool {
    let has_valid_owner = subset.iter().any(|member| {
        member.failure_domains.region().is_some_and(|region| {
            policy.is_owner_region_permitted(region)
                && policy
                    .fixed_home
                    .as_deref()
                    .is_none_or(|fixed| fixed == region)
        })
    });
    if !has_valid_owner {
        return false;
    }
    let regions: BTreeSet<&str> = subset
        .iter()
        .filter_map(|member| member.failure_domains.region())
        .collect();
    if regions.len() < policy.min_regions {
        return false;
    }
    if policy
        .required_regions
        .as_ref()
        .is_some_and(|required| !required.iter().all(|req| regions.contains(req.as_str())))
    {
        return false;
    }
    if let Some(spread_key) = policy.spread_key.as_deref() {
        let mut domains = BTreeSet::new();
        for member in subset {
            let Some(value) = member.failure_domains.domain_value(spread_key) else {
                return false;
            };
            if !domains.insert(value) {
                return false;
            }
        }
    }
    true
}

fn verify_guaranteed_region_outage_fails_closed(
    collection: &CollectionId,
    range_specs: &[PlannedRangeSpec],
    ownership: &ShardOwnershipCatalog,
    seed: u64,
) {
    let spec = PlacementOptionsSpec {
        primary_region: Some("us-east".to_owned()),
        regions: Some(vec![
            "us-east".to_owned(),
            "us-west".to_owned(),
            "eu-central".to_owned(),
        ]),
        survive: Some("region".to_owned()),
        min_replicas: Some(3),
        min_regions: Some(2),
        ..PlacementOptionsSpec::default()
    };
    let mut store = PlacementPolicyStore::new();
    let effective = apply_set_placement_to_store(&mut store, "prod", "orders", None, &spec)
        .expect("invariant: multi-region policy applies cleanly");

    let single_region_survivors: Vec<MemberLayoutView> = (0..3)
        .map(|idx| {
            let region = if idx == 0 { "us-east" } else { "us-west" };
            let is_active = region == "us-east";
            MemberLayoutView {
                node_id: format!("CN=outage-node-{idx}"),
                is_witness: false,
                is_voter: true,
                is_active,
                is_draining: false,
                grpc_addr: format!("10.9.0.{}:7443", idx + 1),
                failure_domains: FailureDomainMap::parse_member_spec(&format!(
                    "region={region},zone={region}-z{},host=outage-h{idx},disk=outage-d{idx}",
                    idx + 1
                ))
                .expect("invariant: outage fixture failure domain is valid"),
            }
        })
        .collect();

    assert!(
        plan_collection_placement_with_policy(
            "prod",
            collection,
            range_specs,
            &store,
            ownership,
            &single_region_survivors
        )
        .is_err(),
        "reproduce with SEED={seed}: SURVIVE='region' must fail closed with only 1 live region"
    );
    assert!(
        validate_policy_against_topology(&effective, &single_region_survivors).is_err(),
        "reproduce with SEED={seed}: policy validator must fail closed with only 1 live region"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dst_hlc_causality_and_snapshots_200_seeds() {
        let mut total_deliveries = 0u64;
        let mut total_roundtrips = 0u64;
        for seed in 1..=200 {
            let summary = sim_hlc_causality_and_snapshots(seed);
            assert!(
                summary.local_writes > 0,
                "reproduce with SEED={seed}: expected HLC local writes"
            );
            total_deliveries += summary.causal_deliveries;
            total_roundtrips += summary.bookmark_roundtrips;
        }
        assert!(total_deliveries > 0);
        assert!(total_roundtrips > 0);
    }

    #[test]
    fn dst_2pc_atomic_crash_recovery_150_seeds() {
        let mut total_committed = 0u64;
        let mut total_aborted = 0u64;
        let mut total_crashes = 0u64;
        for seed in 1..=150 {
            let summary = sim_2pc_atomic_crash_recovery(seed);
            assert!(
                summary.codec_checks > 0,
                "reproduce with SEED={seed}: expected RDTX/RDWI codec checks"
            );
            total_committed += summary.txns_committed;
            total_aborted += summary.txns_aborted;
            total_crashes += summary.crashes_injected;
        }
        assert!(total_committed > 0);
        assert!(total_aborted > 0);
        assert!(total_crashes > 0);
    }

    #[test]
    fn dst_lease_fencing_and_sigstop_150_seeds() {
        let mut total_failovers = 0u64;
        let mut total_stale_rejected = 0u64;
        let mut total_writes = 0u64;
        for seed in 1..=150 {
            let summary = sim_lease_fencing_and_sigstop(seed);
            assert!(
                summary.leases_granted > 0,
                "reproduce with SEED={seed}: expected leases granted"
            );
            total_failovers += summary.failovers;
            total_stale_rejected += summary.stale_writes_rejected;
            total_writes += summary.durable_writes_accepted;
        }
        assert!(total_failovers > 0);
        assert!(total_stale_rejected > 0);
        assert!(total_writes > 0);
    }

    #[test]
    fn dst_geo_placement_policy_invariants_100_seeds() {
        let mut total_accepted = 0u64;
        let mut total_rejected = 0u64;
        for seed in 1..=100 {
            let summary = sim_geo_placement_policy_invariants(seed);
            assert!(
                summary.topologies_tested > 0,
                "reproduce with SEED={seed}: expected topologies tested"
            );
            total_accepted += summary.plans_accepted;
            total_rejected += summary.plans_rejected_fail_closed;
        }
        assert!(total_accepted > 0);
        assert!(total_rejected > 0);
    }

    #[test]
    fn dst_deterministic_replay_produces_identical_digests() {
        for seed in [7u64, 42, 1337, 99_999] {
            assert_eq!(
                sim_hlc_causality_and_snapshots(seed),
                sim_hlc_causality_and_snapshots(seed)
            );
            assert_eq!(
                sim_2pc_atomic_crash_recovery(seed),
                sim_2pc_atomic_crash_recovery(seed)
            );
            assert_eq!(
                sim_lease_fencing_and_sigstop(seed),
                sim_lease_fencing_and_sigstop(seed)
            );
            assert_eq!(
                sim_geo_placement_policy_invariants(seed),
                sim_geo_placement_policy_invariants(seed)
            );
            assert_eq!(
                crate::sim_wave2::sim_gossip_anti_entropy_convergence(seed),
                crate::sim_wave2::sim_gossip_anti_entropy_convergence(seed)
            );
            assert_eq!(
                crate::sim_wave2::sim_follower_read_hlc_safe_time(seed),
                crate::sim_wave2::sim_follower_read_hlc_safe_time(seed)
            );
            assert_eq!(
                crate::sim_wave2::sim_voter_joint_quorum_and_regional_failover(seed),
                crate::sim_wave2::sim_voter_joint_quorum_and_regional_failover(seed)
            );
            assert_eq!(
                crate::sim_wave2::sim_topology_split_move_and_reconciler(seed),
                crate::sim_wave2::sim_topology_split_move_and_reconciler(seed)
            );
            assert_eq!(
                crate::sim_multi_raft::sim_multi_raft_range_groups(seed),
                crate::sim_multi_raft::sim_multi_raft_range_groups(seed)
            );
            assert_eq!(
                crate::sim_online_schema::sim_online_schema_change_f1(seed),
                crate::sim_online_schema::sim_online_schema_change_f1(seed)
            );
        }
    }
}
