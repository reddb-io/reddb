#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::{BTreeMap, BTreeSet};

use reddb_engine::hlc::{HlcTimestamp, DEFAULT_MAX_CLOCK_OFFSET_MS};
use reddb_rql::ast::SystemTimeExpr;
use reddb_server::cluster::drain::{commit_drain_removal, drain_status, plan_drain, run_drain};
use reddb_server::cluster::follower_read::{
    evaluate_mirror_follower_read, resolve_system_time_hlc, FollowerReadEligibility,
    FollowerReadError, FollowerReadMetrics, DEFAULT_FOLLOWER_READ_RETENTION_MS,
    MAX_FOLLOWER_READ_FUTURE_TOLERANCE_MS,
};
use reddb_server::cluster::gossip_loop::{
    select_gossip_targets, GossipAdvisoryState, GossipLoopConfig, GossipPeerTarget,
};
use reddb_server::cluster::manual_recovery::{RecoveryProbeClient, ReplicaCursorProbe};
use reddb_server::cluster::move_range::{
    recover_interrupted_move, split_range, MovePhase, MoveRange, MoveRecovery, SplitSide,
};
use reddb_server::cluster::placement_reconciler::{
    AutonomousPlacementConfig, AutonomousPlacementReconciler, CircuitBreakerState,
    CircuitSkipReason, ReconcilerCycleDecision, ReconcilerSkipReason,
};
use reddb_server::cluster::range_causal_wait::HlcSafeTimeTracker;
use reddb_server::cluster::regional_failover::{
    check_owner_write_epoch_fence, evaluate_automatic_regional_failover,
    evaluate_returning_owner_rejoin, verify_rejoined_replica_parity, ActiveSuccessorState,
    FailoverBlocked, RegionalFailoverConfig, RegionalFailoverDecision, ReturnAuthorityAction,
    ReturningDiskMode, ReturningOwnerState,
};
use reddb_server::cluster::strict_durability::{
    ReplicaDescriptor, ReplicaDurabilityClass, StrictQuorumSpec,
};
use reddb_server::cluster::supervisor::{ClusterSignals, MemberSignals};
use reddb_server::cluster::voter_reconfig::{
    evaluate_regional_survival, group_regional_data_members, RegionalDataMember, StrictHaltReason,
    StrictWritesVerdict, VoterConfig, VoterMember, VoterReconfigError, VoterReconfigMachine,
    VoterReconfigPhase, VoterReconfigPolicy, VoterReconfigTransition,
};
use reddb_server::replication::cdc::{ChangeOperation, ChangeRecord, RangeStreamPosition};
use reddb_server::replication::{
    CatalogVersionHint, LivenessObservation, LivenessStatus, LoadBucket, LoadMetricSample,
    MemberHealthInput, ReceivedSignal, SignalPlaneMessage, TopologyHint,
};
use reddb_topology::identity::NodeIdentity;
use reddb_topology::membership::{ClusterId, ClusterMember, MemberKind, MembershipCatalog};
use reddb_topology::ownership::{
    CollectionId, OwnershipEpoch, PlacementMetadata, RangeBound, RangeBounds, RangeId,
    RangeOwnership, RangeWriteReject, ShardKeyMode, ShardOwnershipCatalog,
};
use reddb_topology::ownership_transition::{
    run_transition, CatchUpEvidence, CommitWatermark, TransitionKind, TransitionRequest,
};
use reddb_topology::placement_apply::{
    PlacementApplyActionKind, PlacementApplyActionOutcome, PlacementApplyActionRecord,
    PlacementApplyReport,
};

use crate::clock::{NodeClock, SimClock};
use crate::network::{FaultProfile, SimNetwork};
use crate::rng::SimRng;
use crate::scenarios::DigestHasher;

const BASE_SIM_TIME_MS: u64 = 1_700_000_000_000;

// ============================================================================
// Suite 5: Gossip Anti-Entropy Convergence, Bounded Memory & Stale Rejection
// ============================================================================

const GOSSIP_NODE_COUNT: usize = 5;
const GOSSIP_PARTITION_ROUNDS: u64 = 20;
const GOSSIP_CONVERGE_ROUNDS: u64 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GossipSimSummary {
    pub seed: u64,
    pub frames_sent: u64,
    pub signals_ingested: u64,
    pub stale_epochs_injected: u64,
    pub converged_peers: u64,
    pub final_catalog_version: u64,
    pub digest: u64,
}

#[derive(Debug, Clone)]
struct GossipFramePayload {
    from_id: String,
    messages: Vec<SignalPlaneMessage>,
}

struct GossipNodeSim {
    node_id: String,
    grpc_addr: String,
    region: String,
    state: GossipAdvisoryState,
    high_catalog_rank: BTreeMap<String, (u64, u64, u64)>,
    high_liveness_rank: BTreeMap<(String, String), (u64, LivenessStatus)>,
}

pub fn sim_gossip_anti_entropy_convergence(seed: u64) -> GossipSimSummary {
    let mut rng = SimRng::from_seed(seed);
    let clock = SimClock::new(BASE_SIM_TIME_MS, 0, DEFAULT_MAX_CLOCK_OFFSET_MS);
    let mut digest = DigestHasher::new(seed);

    let fanout = rng.gen_usize(1..4);
    let max_payload = rng.gen_usize(6..15);
    let cfg = GossipLoopConfig {
        enabled: true,
        interval_ms: 500,
        fanout,
        max_payload_messages: max_payload,
        rpc_timeout_ms: 500,
        max_tracked_members: 8,
    }
    .normalized();

    let mut nodes = build_gossip_nodes(cfg);
    let all_targets: Vec<GossipPeerTarget> = nodes
        .iter()
        .map(|n| GossipPeerTarget {
            node_id: n.node_id.clone(),
            grpc_addr: n.grpc_addr.clone(),
            is_witness: false,
        })
        .collect();

    let mut net = SimNetwork::<GossipFramePayload>::new(
        GOSSIP_NODE_COUNT,
        FaultProfile {
            delay_ms_min: 1,
            delay_ms_max: 25,
            drop_pct: 12,
            duplicate_pct: 10,
        },
    );
    // Asymmetric partition: 0 <-> 1 <-> 2, but 0 !-> 2 and 2 !-> 0.
    net.partition(0, 2);
    if rng.chance_pct(50) {
        net.partition_link(0, 3);
    }

    let mut author_version = 1u64;
    let mut frames_sent = 0u64;
    let mut signals_ingested = 0u64;
    let mut stale_epochs_injected = 0u64;

    for round in 0..GOSSIP_PARTITION_ROUNDS {
        clock.advance_by(rng.gen_range(20..80));
        if rng.chance_pct(40) {
            author_version = author_version.saturating_add(1);
            nodes[0].grpc_addr = format!("10.1.0.1:{}", 7400 + author_version);
        }
        frames_sent += run_gossip_sim_round(
            &nodes,
            &all_targets,
            &mut net,
            &mut rng,
            round,
            clock.now_ms(),
            author_version,
            true,
            &mut stale_epochs_injected,
        );
        signals_ingested += drain_and_verify_gossip(
            &mut nodes,
            &mut net,
            clock.now_ms(),
            cfg.max_tracked_members,
            seed,
            &mut digest,
        );
    }

    // Verify strict bounded memory under heavy churn with a tiny cap.
    verify_gossip_bounded_memory_cap(seed);

    // Phase 2: heal all partitions, drain delayed Phase 1 frames, advance clock past the
    // 60s relay TTL for unversioned TopologyHints so old cached endpoints age out cleanly,
    // and converge all peers to the final version and endpoint.
    net.heal_all();
    net.set_profile(FaultProfile::ideal());
    while let Some(env) = net.pop_next_deliverable(&clock) {
        signals_ingested += ingest_gossip_envelope(
            &mut nodes[env.to],
            &env.payload,
            clock.now_ms(),
            cfg.max_tracked_members,
            seed,
            &mut digest,
        );
    }
    clock.advance_by(65_000);
    let final_version = author_version.saturating_add(1);
    nodes[0].grpc_addr = format!("10.1.0.1:{}", 7400 + final_version);
    let final_endpoint = nodes[0].grpc_addr.clone();

    for offset in 0..GOSSIP_CONVERGE_ROUNDS {
        clock.advance_by(20);
        let round = GOSSIP_PARTITION_ROUNDS + offset;
        frames_sent += run_gossip_sim_round(
            &nodes,
            &all_targets,
            &mut net,
            &mut rng,
            round,
            clock.now_ms(),
            final_version,
            false,
            &mut stale_epochs_injected,
        );
        signals_ingested += drain_and_verify_gossip(
            &mut nodes,
            &mut net,
            clock.now_ms(),
            cfg.max_tracked_members,
            seed,
            &mut digest,
        );
    }
    while let Some(env) = net.pop_next_deliverable(&clock) {
        signals_ingested += ingest_gossip_envelope(
            &mut nodes[env.to],
            &env.payload,
            clock.now_ms(),
            cfg.max_tracked_members,
            seed,
            &mut digest,
        );
    }

    let mut converged_peers = 0u64;
    for node in nodes.iter().skip(1) {
        let cat = node.state.catalog_hints_snapshot();
        let entry = cat
            .get("node-0")
            .expect("reproduce with SEED: peer must converge to node-0 catalog hint");
        assert_eq!(
            entry.ownership_catalog_version, final_version,
            "reproduce with SEED={seed}: peer {} diverged on node-0 catalog version",
            node.node_id
        );
        let topo = node.state.topology_hints_snapshot();
        let topo_entry = topo
            .get("node-0")
            .expect("reproduce with SEED: peer must converge to node-0 topology hint");
        assert_eq!(
            topo_entry.endpoint, final_endpoint,
            "reproduce with SEED={seed}: peer {} diverged on node-0 topology endpoint",
            node.node_id
        );
        converged_peers += 1;
    }

    digest.mix_u64(final_version);
    digest.mix_u64(converged_peers);
    GossipSimSummary {
        seed,
        frames_sent,
        signals_ingested,
        stale_epochs_injected,
        converged_peers,
        final_catalog_version: final_version,
        digest: digest.finish(),
    }
}

fn build_gossip_nodes(cfg: GossipLoopConfig) -> Vec<GossipNodeSim> {
    let regions = ["us-east", "us-west", "eu-central", "ap-south", "sa-east"];
    (0..GOSSIP_NODE_COUNT)
        .map(|idx| GossipNodeSim {
            node_id: format!("node-{idx}"),
            grpc_addr: format!("10.1.0.{}:7400", idx + 1),
            region: regions[idx].to_owned(),
            state: GossipAdvisoryState::new(cfg),
            high_catalog_rank: BTreeMap::new(),
            high_liveness_rank: BTreeMap::new(),
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn run_gossip_sim_round(
    nodes: &[GossipNodeSim],
    all_targets: &[GossipPeerTarget],
    net: &mut SimNetwork<GossipFramePayload>,
    rng: &mut SimRng,
    round: u64,
    now_ms: u64,
    author_version: u64,
    inject_rogue: bool,
    stale_epochs_injected: &mut u64,
) -> u64 {
    let mut sent = 0u64;
    for (src, node) in nodes.iter().enumerate() {
        let cfg = node.state.config();
        let remote_peers: Vec<GossipPeerTarget> = all_targets
            .iter()
            .filter(|p| p.node_id != node.node_id)
            .cloned()
            .collect();
        let targets = select_gossip_targets(&node.node_id, &remote_peers, cfg.fanout, round);
        let mut msgs = build_node_gossip_messages(node, round, now_ms, author_version);
        if inject_rogue && author_version > 1 && rng.chance_pct(35) {
            msgs.push(SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                member: "node-0".to_owned(),
                ownership_catalog_version: author_version.saturating_sub(1),
                topology_generation: 1,
                placement_generation: 1,
            }));
            msgs.push(SignalPlaneMessage::LivenessObservation(
                LivenessObservation {
                    observer: node.node_id.clone(),
                    observed: "node-0".to_owned(),
                    incarnation: 1,
                    status: LivenessStatus::Alive,
                },
            ));
            *stale_epochs_injected += 1;
        }
        msgs.truncate(cfg.max_payload_messages);
        let msg_count = u64::try_from(msgs.len()).expect("invariant: message len fits u64");
        for target in &targets {
            let dst = parse_node_index(&target.node_id);
            let payload = GossipFramePayload {
                from_id: node.node_id.clone(),
                messages: msgs.clone(),
            };
            if net.send(src, dst, now_ms, payload, rng) {
                node.state.record_frame_sent(msg_count);
                sent += 1;
            }
        }
        node.state.record_round_completed();
    }
    sent
}

fn build_node_gossip_messages(
    node: &GossipNodeSim,
    round: u64,
    now_ms: u64,
    author_version: u64,
) -> Vec<SignalPlaneMessage> {
    let cfg = node.state.config();
    let local_version = if node.node_id == "node-0" {
        author_version
    } else {
        1
    };
    let mut msgs = vec![
        SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
            member: node.node_id.clone(),
            ownership_catalog_version: local_version,
            topology_generation: local_version,
            placement_generation: 1,
        }),
        SignalPlaneMessage::TopologyHint(TopologyHint {
            member: node.node_id.clone(),
            endpoint: node.grpc_addr.clone(),
            region: node.region.clone(),
            failure_domain: format!("region={}", node.region),
        }),
        SignalPlaneMessage::LivenessObservation(LivenessObservation {
            observer: node.node_id.clone(),
            observed: "node-0".to_owned(),
            incarnation: round.saturating_add(1),
            status: LivenessStatus::Alive,
        }),
        SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
            member: node.node_id.clone(),
            disk_pressure: LoadBucket::Low,
            cpu_pressure: LoadBucket::Low,
            range_hotness: LoadBucket::Medium,
            write_throughput_bucket: 2,
            read_throughput_bucket: 4,
        }),
        SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
            member: node.node_id.clone(),
            error_count: 0,
            replication_lag_records: 0,
            read_only: false,
            self_fenced: false,
        }),
    ];
    let budget = cfg.max_payload_messages.saturating_sub(msgs.len());
    let relayed = node
        .state
        .recent_relay_hints(&node.node_id, now_ms, 60_000, budget);
    msgs.extend(relayed);
    msgs
}

fn drain_and_verify_gossip(
    nodes: &mut [GossipNodeSim],
    net: &mut SimNetwork<GossipFramePayload>,
    now_ms: u64,
    cap: usize,
    seed: u64,
    digest: &mut DigestHasher,
) -> u64 {
    let mut ingested = 0u64;
    while let Some(env) = net.pop_due(now_ms) {
        ingested +=
            ingest_gossip_envelope(&mut nodes[env.to], &env.payload, now_ms, cap, seed, digest);
    }
    ingested
}

fn ingest_gossip_envelope(
    dst: &mut GossipNodeSim,
    payload: &GossipFramePayload,
    now_ms: u64,
    cap: usize,
    seed: u64,
    digest: &mut DigestHasher,
) -> u64 {
    let mut count = 0u64;
    for msg in &payload.messages {
        let received = ReceivedSignal {
            from: payload.from_id.clone(),
            to: dst.node_id.clone(),
            message: msg.clone(),
        };
        dst.state.ingest_signal(&received, now_ms);
        count += 1;
    }
    let topo = dst.state.topology_hints_snapshot();
    let cats = dst.state.catalog_hints_snapshot();
    let live = dst.state.liveness_snapshot();
    let load = dst.state.load_samples_snapshot();
    let health = dst.state.health_inputs_snapshot();
    assert!(
        topo.len() <= cap
            && cats.len() <= cap
            && live.len() <= cap
            && load.len() <= cap
            && health.len() <= cap,
        "reproduce with SEED={seed}: gossip advisory maps exceeded cap {cap}"
    );
    for (member, entry) in &cats {
        let rank = (
            entry.ownership_catalog_version,
            entry.topology_generation,
            entry.placement_generation,
        );
        if let Some(&prev) = dst.high_catalog_rank.get(member) {
            assert!(
                rank >= prev,
                "reproduce with SEED={seed}: catalog hint regressed for {member} ({rank:?} < {prev:?})"
            );
        }
        dst.high_catalog_rank.insert(member.clone(), rank);
        digest.mix_u64(entry.ownership_catalog_version);
    }
    for entry in &live {
        let key = (entry.observer.clone(), entry.observed.clone());
        let rank = (entry.incarnation, entry.status);
        if let Some(&prev) = dst.high_liveness_rank.get(&key) {
            assert!(
                rank >= prev,
                "reproduce with SEED={seed}: liveness regressed for {key:?} ({rank:?} < {prev:?})"
            );
        }
        dst.high_liveness_rank.insert(key, rank);
    }
    count
}

fn verify_gossip_bounded_memory_cap(seed: u64) {
    let cap = 3usize;
    let cfg = GossipLoopConfig {
        max_tracked_members: cap,
        ..GossipLoopConfig::default()
    };
    let state = GossipAdvisoryState::new(cfg);
    for idx in 0..12u64 {
        let member = format!("churn-{idx}");
        let ts = BASE_SIM_TIME_MS + idx * 10;
        let signals = [
            SignalPlaneMessage::CatalogVersionHint(CatalogVersionHint {
                member: member.clone(),
                ownership_catalog_version: idx + 1,
                topology_generation: 1,
                placement_generation: 1,
            }),
            SignalPlaneMessage::TopologyHint(TopologyHint {
                member: member.clone(),
                endpoint: format!("10.9.0.{}:7443", idx + 1),
                region: "us-east".to_owned(),
                failure_domain: "region=us-east".to_owned(),
            }),
            SignalPlaneMessage::LivenessObservation(LivenessObservation {
                observer: "obs".to_owned(),
                observed: member.clone(),
                incarnation: 1,
                status: LivenessStatus::Alive,
            }),
            SignalPlaneMessage::LoadMetricSample(LoadMetricSample {
                member: member.clone(),
                disk_pressure: LoadBucket::Low,
                cpu_pressure: LoadBucket::Low,
                range_hotness: LoadBucket::Low,
                write_throughput_bucket: 1,
                read_throughput_bucket: 1,
            }),
            SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
                member,
                error_count: 0,
                replication_lag_records: 0,
                read_only: false,
                self_fenced: false,
            }),
        ];
        for msg in signals {
            state.ingest_signal(
                &ReceivedSignal {
                    from: "obs".to_owned(),
                    to: "local".to_owned(),
                    message: msg,
                },
                ts,
            );
        }
        assert!(
            state.catalog_hints_snapshot().len() <= cap
                && state.topology_hints_snapshot().len() <= cap
                && state.liveness_snapshot().len() <= cap
                && state.load_samples_snapshot().len() <= cap
                && state.health_inputs_snapshot().len() <= cap,
            "reproduce with SEED={seed}: bounded gossip cap {cap} breached at churn idx {idx}"
        );
    }
}

fn parse_node_index(node_id: &str) -> usize {
    node_id
        .strip_prefix("node-")
        .and_then(|s| s.parse::<usize>().ok())
        .expect("invariant: simulated node_id has node-<idx> format")
}

// ============================================================================
// Suite 6: Follower Read AS OF SYSTEM TIME & HLC Safe-Time Closed Watermarks
// ============================================================================

const FOLLOWER_NODE_COUNT: usize = 4; // node 0 = owner, nodes 1..4 = mirrors
const FOLLOWER_RANGE_COUNT: u64 = 3;
const FOLLOWER_ROUNDS: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FollowerReadSimSummary {
    pub seed: u64,
    pub closed_ts_updates: u64,
    pub local_mirror_reads: u64,
    pub owner_fallbacks: u64,
    pub safe_time_waits: u64,
    pub rejected_queries: u64,
    pub digest: u64,
}

#[derive(Debug, Clone, Copy)]
struct ClosedTsHeartbeat {
    range_id: u64,
    closed_hlc: HlcTimestamp,
}

struct MirrorSimNode {
    clock: NodeClock,
    tracker: HlcSafeTimeTracker,
    shadow_closed: BTreeMap<u64, HlcTimestamp>,
    install_complete: bool,
    hosted_ranges: BTreeSet<u64>,
}

pub fn sim_follower_read_hlc_safe_time(seed: u64) -> FollowerReadSimSummary {
    let mut rng = SimRng::from_seed(seed);
    let clock = SimClock::new(BASE_SIM_TIME_MS, 200, DEFAULT_MAX_CLOCK_OFFSET_MS);
    let mut digest = DigestHasher::new(seed);

    let owner_clock = clock.spawn_node_clock(0, rng.gen_i64_inclusive(-150, 150));
    let mut mirrors: Vec<MirrorSimNode> = (1..FOLLOWER_NODE_COUNT)
        .map(|idx| {
            let skew = rng.gen_i64_inclusive(-200, 200);
            let mut hosted = BTreeSet::new();
            for rid in 1..=FOLLOWER_RANGE_COUNT {
                if rid != FOLLOWER_RANGE_COUNT || idx != 3 {
                    hosted.insert(rid);
                }
            }
            MirrorSimNode {
                clock: clock.spawn_node_clock(idx, skew),
                tracker: HlcSafeTimeTracker::new(),
                shadow_closed: BTreeMap::new(),
                install_complete: idx != 2,
                hosted_ranges: hosted,
            }
        })
        .collect();

    let mut net = SimNetwork::<ClosedTsHeartbeat>::new(
        FOLLOWER_NODE_COUNT,
        FaultProfile {
            delay_ms_min: 10,
            delay_ms_max: 250,
            drop_pct: 15,
            duplicate_pct: 10,
        },
    );
    let metrics = FollowerReadMetrics::new();
    let mut closed_ts_updates = 0u64;
    let mut total_queries = 0u64;

    for round in 0..FOLLOWER_ROUNDS {
        clock.advance_by(rng.gen_range(200..900));
        if round == 12 {
            // Mirror 2 finishes snapshot installation mid-run.
            mirrors[1].install_complete = true;
        }
        if rng.chance_pct(25) {
            let target = rng.gen_usize(0..mirrors.len());
            mirrors[target]
                .clock
                .inject_drift_step(rng.gen_i64_inclusive(-30, 30));
        }

        // Owner advances closed timestamp and ships heartbeats to mirrors.
        let now_ms = clock.now_ms();
        for range_id in 1..=FOLLOWER_RANGE_COUNT {
            let owner_ts = owner_clock
                .hlc_now()
                .expect("invariant: owner HLC now succeeds");
            let hb = ClosedTsHeartbeat {
                range_id,
                closed_hlc: owner_ts,
            };
            for mirror_node in 1..FOLLOWER_NODE_COUNT {
                net.send(0, mirror_node, now_ms, hb, &mut rng);
            }
        }

        // Deliver due closed-ts heartbeats and assert strict safe-time monotonicity.
        while let Some(env) = net.pop_due(now_ms) {
            let mirror = &mut mirrors[env.to - 1];
            let hb = env.payload;
            let prev = mirror.shadow_closed.get(&hb.range_id).copied();
            let effective = mirror
                .tracker
                .advance_range_hlc("ledger", hb.range_id, hb.closed_hlc);
            let expected = prev.map_or(hb.closed_hlc, |p| p.max(hb.closed_hlc));
            assert_eq!(
                effective, expected,
                "reproduce with SEED={seed}: HlcSafeTimeTracker violated monotonicity on range {}",
                hb.range_id
            );
            mirror.shadow_closed.insert(hb.range_id, expected);
            verify_global_closed_hlc_invariant(mirror, seed);
            closed_ts_updates += 1;
            digest.mix_u64(effective.physical_ms);
        }

        // Issue randomized AS OF SYSTEM TIME queries across mirrors.
        for mirror in &mirrors {
            let range_id = rng.gen_range(1..(FOLLOWER_RANGE_COUNT + 1));
            evaluate_sim_follower_query(mirror, range_id, &metrics, &mut rng, seed, &mut digest);
            total_queries += 1;
        }
    }

    let snap = metrics.snapshot();
    assert_eq!(
        snap.local_mirror_reads_total
            + snap.owner_fallback_reads_total
            + snap.rejected_stale_or_future_total,
        total_queries,
        "reproduce with SEED={seed}: follower read metric accounting mismatch"
    );
    FollowerReadSimSummary {
        seed,
        closed_ts_updates,
        local_mirror_reads: snap.local_mirror_reads_total,
        owner_fallbacks: snap.owner_fallback_reads_total,
        safe_time_waits: snap.safe_time_waits_total,
        rejected_queries: snap.rejected_stale_or_future_total,
        digest: digest.finish(),
    }
}

fn verify_global_closed_hlc_invariant(mirror: &MirrorSimNode, seed: u64) {
    let all_ranges: Vec<(String, u64)> = (1..=FOLLOWER_RANGE_COUNT)
        .map(|rid| ("ledger".to_owned(), rid))
        .collect();
    let global = mirror.tracker.global_closed_hlc(&all_ranges);
    if mirror.shadow_closed.len() < usize::try_from(FOLLOWER_RANGE_COUNT).expect("fits usize") {
        assert_eq!(
            global, None,
            "reproduce with SEED={seed}: global_closed_hlc must be None until all ranges advance"
        );
    } else {
        let expected_min = mirror
            .shadow_closed
            .values()
            .copied()
            .min()
            .expect("invariant: non-empty shadow_closed has minimum");
        assert_eq!(
            global,
            Some(expected_min),
            "reproduce with SEED={seed}: global_closed_hlc diverged from min(range_safe_hlc)"
        );
    }
}

fn evaluate_sim_follower_query(
    mirror: &MirrorSimNode,
    range_id: u64,
    metrics: &FollowerReadMetrics,
    rng: &mut SimRng,
    seed: u64,
    digest: &mut DigestHasher,
) {
    let now_ms = mirror.clock.local_wall_ms();
    let retention_ms = DEFAULT_FOLLOWER_READ_RETENTION_MS;
    let choice = rng.gen_range(0..7);
    let expr = match choice {
        0 => SystemTimeExpr::FollowerReadTimestamp,
        1 => {
            let off = rng.gen_i64_inclusive(-20_000, -500);
            SystemTimeExpr::RelativeOffsetMs(off)
        }
        2 => {
            // Near-present valid timestamp (may exceed mirror closed_ts -> must wait/fallback).
            let delta = rng.gen_i64_inclusive(-3_000, 200);
            let ts = i64::try_from(now_ms.saturating_add_signed(delta)).expect("sim ms fits i64");
            SystemTimeExpr::AbsoluteUnixMs(ts)
        }
        3 => {
            // Future beyond +500ms tolerance -> MUST fail closed!
            let bad_ms = now_ms
                .saturating_add(MAX_FOLLOWER_READ_FUTURE_TOLERANCE_MS)
                .saturating_add(rng.gen_range(1..5_000));
            let ts = i64::try_from(bad_ms).expect("sim ms fits i64");
            SystemTimeExpr::AbsoluteUnixMs(ts)
        }
        4 => {
            // Pre-retention timestamp -> MUST fail closed!
            let bad_ms = now_ms
                .saturating_sub(retention_ms)
                .saturating_sub(rng.gen_range(1..10_000));
            let ts = i64::try_from(bad_ms).expect("sim ms fits i64");
            SystemTimeExpr::AbsoluteUnixMs(ts)
        }
        5 => SystemTimeExpr::RelativeOffsetMs(rng.gen_i64_inclusive(1, 500)),
        _ => SystemTimeExpr::AbsoluteUnixMs(-rng.gen_i64_inclusive(1, 1_000)),
    };

    match resolve_system_time_hlc(&expr, now_ms, retention_ms) {
        Err(err) => {
            match choice {
                3 => assert!(
                    matches!(err, FollowerReadError::FutureTimestamp { .. }),
                    "reproduce with SEED={seed}: >500ms future must yield FutureTimestamp, got {err:?}"
                ),
                4 => assert!(
                    matches!(err, FollowerReadError::BeforeRetentionWindow { .. }),
                    "reproduce with SEED={seed}: pre-retention must yield BeforeRetentionWindow"
                ),
                5 => assert!(matches!(err, FollowerReadError::InvalidOffsetMs { .. })),
                6 => assert!(matches!(err, FollowerReadError::NegativeTimestampMs { .. })),
                _ => panic!("reproduce with SEED={seed}: unexpected rejection {err:?} for choice {choice}"),
            }
            metrics.record_rejected_stale_or_future();
            digest.mix_u64(choice);
        }
        Ok(target_hlc) => {
            assert!(
                choice <= 2,
                "reproduce with SEED={seed}: invalid query choice {choice} was not rejected"
            );
            let is_replica = mirror.hosted_ranges.contains(&range_id);
            let safe_hlc = mirror.tracker.range_safe_hlc("ledger", range_id);
            let decision = evaluate_mirror_follower_read(
                is_replica,
                mirror.install_complete,
                safe_hlc,
                target_hlc,
            );
            match decision {
                FollowerReadEligibility::ServeLocalMirror {
                    safe_hlc: served_safe,
                } => {
                    assert!(
                        is_replica && mirror.install_complete,
                        "reproduce with SEED={seed}: served locally without installed replica"
                    );
                    let shadow = mirror
                        .shadow_closed
                        .get(&range_id)
                        .copied()
                        .expect("invariant: served mirror must have closed_ts");
                    assert_eq!(served_safe, shadow);
                    assert!(
                        target_hlc <= shadow,
                        "reproduce with SEED={seed}: mirror served target {target_hlc} above closed_ts {shadow}"
                    );
                    metrics.record_local_mirror_read();
                    digest.mix_u64(served_safe.physical_ms);
                }
                FollowerReadEligibility::WaitForSafeTime {
                    current_safe_hlc, ..
                } => {
                    assert!(
                        current_safe_hlc.is_none_or(|s| s < target_hlc),
                        "reproduce with SEED={seed}: waited even though safe_hlc covered target"
                    );
                    metrics.record_safe_time_wait();
                    // Lagging mirror whose wait budget expires falls back safely to owner.
                    metrics.record_owner_fallback_read();
                    digest.mix_u64(target_hlc.physical_ms ^ 0x55);
                }
                FollowerReadEligibility::FallbackToOwner { .. } => {
                    assert!(
                        !is_replica || !mirror.install_complete || target_hlc.is_zero(),
                        "reproduce with SEED={seed}: unexpected owner fallback on healthy mirror"
                    );
                    metrics.record_owner_fallback_read();
                    digest.mix_u64(target_hlc.physical_ms ^ 0xaa);
                }
            }
        }
    }
}

// ============================================================================
// Suite 7: Voter Joint Quorum, Regional Failover Fail-Closed & Node Drain
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VoterFailoverSimSummary {
    pub seed: u64,
    pub voter_transitions: u64,
    pub joint_reconfigs: u64,
    pub regional_promotions: u64,
    pub regional_halts_fail_closed: u64,
    pub returning_owners_fenced: u64,
    pub drains_completed: u64,
    pub digest: u64,
}

struct SimProbeClient {
    probes: BTreeMap<String, ReplicaCursorProbe>,
}

impl RecoveryProbeClient for SimProbeClient {
    fn probe_replica(&self, node_id: &str, _range_id: u64) -> Result<ReplicaCursorProbe, String> {
        self.probes
            .get(node_id)
            .cloned()
            .ok_or_else(|| format!("node {node_id} unreachable"))
    }
}

struct SimDrainSignals {
    watermark: CommitWatermark,
    caught_up: BTreeSet<NodeIdentity>,
}

impl ClusterSignals for SimDrainSignals {
    fn member_signals(&self, _member: &NodeIdentity) -> MemberSignals {
        MemberSignals::healthy()
    }

    fn commit_watermark(&self, _collection: &CollectionId, _range_id: RangeId) -> CommitWatermark {
        self.watermark
    }

    fn catch_up(
        &self,
        _collection: &CollectionId,
        _range_id: RangeId,
        candidate: &NodeIdentity,
    ) -> Option<CatchUpEvidence> {
        self.caught_up.contains(candidate).then(|| {
            CatchUpEvidence::new(candidate.clone(), self.watermark.term, self.watermark.lsn)
        })
    }
}

pub fn sim_voter_joint_quorum_and_regional_failover(seed: u64) -> VoterFailoverSimSummary {
    let mut rng = SimRng::from_seed(seed);
    let mut digest = DigestHasher::new(seed);

    let (voter_transitions, joint_reconfigs) =
        run_voter_reconfig_churn(&mut rng, seed, &mut digest);
    let (regional_promotions, regional_halts_fail_closed, returning_owners_fenced) =
        run_regional_failover_and_rejoin_trials(&mut rng, seed, &mut digest);
    let drains_completed = run_member_drain_trial(&mut rng, seed, &mut digest);

    VoterFailoverSimSummary {
        seed,
        voter_transitions,
        joint_reconfigs,
        regional_promotions,
        regional_halts_fail_closed,
        returning_owners_fenced,
        drains_completed,
        digest: digest.finish(),
    }
}

fn run_voter_reconfig_churn(rng: &mut SimRng, seed: u64, digest: &mut DigestHasher) -> (u64, u64) {
    let regions = ["us-east", "us-west", "eu-central", "ap-south"];
    let mut initial = BTreeMap::new();
    for idx in 0..3usize {
        let id = format!("v-{idx}");
        initial.insert(id.clone(), VoterMember::data_voter(id, regions[idx]));
    }
    let mut machine = VoterReconfigMachine::new(initial, 1, VoterReconfigPolicy::default())
        .expect("invariant: 3-voter initial config is valid");
    let mut next_id = 3usize;
    let mut transitions = 0u64;
    let mut joint_reconfigs = 0u64;

    assert_exhaustive_quorum_intersection(machine.active_config(), seed);

    for step in 0..8usize {
        let active_ids: Vec<String> = machine
            .active_config()
            .active_voter_ids()
            .into_iter()
            .collect();
        if step % 3 == 2 {
            // Joint consensus replacement of one voter with a newly caught-up learner.
            let new_node = format!("v-{next_id}");
            next_id += 1;
            let new_region = regions[rng.gen_usize(0..regions.len())];
            let learner = VoterMember::learner(new_node.clone(), new_region, false);
            machine
                .register_learner(learner)
                .expect("invariant: fresh learner registers cleanly");
            // Premature promotion MUST fail closed before catch-up.
            let err = machine
                .propose(VoterReconfigTransition::AddSingleVoter {
                    node_id: new_node.clone(),
                })
                .expect_err("uncaught-up learner must not be promoted");
            assert!(
                matches!(err, VoterReconfigError::LearnerNotCaughtUp { .. }),
                "reproduce with SEED={seed}: expected LearnerNotCaughtUp, got {err:?}"
            );
            machine
                .mark_learner_caught_up(&new_node)
                .expect("invariant: learner catch-up succeeds");

            let mut new_voters = match machine.active_config() {
                VoterConfig::Single(map) => map.clone(),
                VoterConfig::Joint { .. } => unreachable!("expected Stable Single config"),
            };
            let victim = active_ids[rng.gen_usize(0..active_ids.len())].clone();
            new_voters.remove(&victim);
            new_voters.insert(
                new_node.clone(),
                VoterMember::data_voter(new_node, new_region),
            );
            let prop = machine
                .propose(VoterReconfigTransition::ReplaceJoint { new_voters })
                .expect("invariant: valid joint replacement proposes cleanly");
            assert_eq!(prop.phase, VoterReconfigPhase::JointPendingCommit);
            assert_exhaustive_quorum_intersection(machine.active_config(), seed);

            // Commit joint config with full active union.
            let all_ack = machine.active_config().active_voter_ids();
            let commit = machine
                .commit_config(prop.config_index, &all_ack)
                .expect("invariant: joint quorum commits cleanly");
            assert_eq!(commit.phase, VoterReconfigPhase::JointCommitted);

            let final_prop = machine
                .finalize_joint_to_new()
                .expect("invariant: finalize joint to C_new succeeds");
            assert_exhaustive_quorum_intersection(machine.active_config(), seed);
            let new_ack = machine.active_config().active_voter_ids();
            machine
                .commit_config(final_prop.config_index, &new_ack)
                .expect("invariant: C_new commits cleanly");
            joint_reconfigs += 1;
            transitions += 2;
            digest.mix_u64(final_prop.config_index);
        } else if active_ids.len() < 5 && (active_ids.len() <= 3 || rng.chance_pct(55)) {
            let new_node = format!("v-{next_id}");
            next_id += 1;
            let region = regions[rng.gen_usize(0..regions.len())];
            machine
                .register_learner(VoterMember::learner(new_node.clone(), region, false))
                .expect("invariant: register learner");
            machine
                .mark_learner_caught_up(&new_node)
                .expect("invariant: catch up learner");
            let prop = machine
                .propose(VoterReconfigTransition::AddSingleVoter { node_id: new_node })
                .expect("invariant: single-voter add succeeds");
            assert_exhaustive_quorum_intersection(machine.active_config(), seed);
            if rng.chance_pct(20) {
                machine
                    .rollback_uncommitted()
                    .expect("invariant: uncommitted add rolls back cleanly");
                assert_exhaustive_quorum_intersection(machine.active_config(), seed);
            } else {
                let all_ack = machine.active_config().active_voter_ids();
                machine
                    .commit_config(prop.config_index, &all_ack)
                    .expect("invariant: add commits cleanly");
                transitions += 1;
            }
            digest.mix_u64(machine.config_index());
        } else {
            let victim = active_ids[rng.gen_usize(0..active_ids.len())].clone();
            let prop = machine
                .propose(VoterReconfigTransition::RemoveSingleVoter { node_id: victim })
                .expect("invariant: single-voter remove succeeds");
            assert_exhaustive_quorum_intersection(machine.active_config(), seed);
            let all_ack = machine.active_config().active_voter_ids();
            machine
                .commit_config(prop.config_index, &all_ack)
                .expect("invariant: remove commits cleanly");
            transitions += 1;
            digest.mix_u64(machine.config_index());
        }
    }
    (transitions, joint_reconfigs)
}

fn assert_exhaustive_quorum_intersection(config: &VoterConfig, seed: u64) {
    config
        .verify_quorum_intersection()
        .expect("invariant: VoterConfig::verify_quorum_intersection must hold");
    let voters: Vec<String> = config.active_voter_ids().into_iter().collect();
    assert!(
        voters.len() <= 6,
        "invariant: simulation keeps active voters <= 6 for exhaustive bitmask verification"
    );
    let total_masks = 1u32 << voters.len();
    let mut quorums = Vec::new();
    for mask in 1..total_masks {
        let mut set = BTreeSet::new();
        for (bit, voter) in voters.iter().enumerate() {
            if (mask & (1u32 << bit)) != 0 {
                set.insert(voter.clone());
            }
        }
        if config.has_voting_quorum(&set) {
            quorums.push(mask);
        }
    }
    assert!(
        !quorums.is_empty(),
        "reproduce with SEED={seed}: active voter config has no valid quorum"
    );
    for &q1 in &quorums {
        for &q2 in &quorums {
            assert!(
                (q1 & q2) != 0,
                "reproduce with SEED={seed}: disjoint quorums detected ({q1:#b} vs {q2:#b})"
            );
        }
    }
}

fn run_regional_failover_and_rejoin_trials(
    rng: &mut SimRng,
    seed: u64,
    digest: &mut DigestHasher,
) -> (u64, u64, u64) {
    let cfg = RegionalFailoverConfig::enabled_for_qualification();
    let witness_halts = run_witness_fail_closed_failover_check(&cfg, seed);
    let (promotions, quorum_halts, fenced) =
        run_three_region_failover_and_rejoin_check(&cfg, rng, seed, digest);
    (promotions, witness_halts + quorum_halts, fenced)
}

fn run_witness_fail_closed_failover_check(cfg: &RegionalFailoverConfig, seed: u64) -> u64 {
    // 2 data regions + 1 witness region: losing 1 data region leaves < 2 data regions,
    // so automatic failover MUST fail closed with HaltStrictWrites despite supervisor quorum.
    let witness_spec = StrictQuorumSpec {
        owner_id: "node-east".to_owned(),
        owner_region: "us-east".to_owned(),
        local_replicas: Vec::new(),
        remote_replicas: vec![
            ReplicaDescriptor::new("node-west", "us-west", ReplicaDurabilityClass::FullDurable),
            ReplicaDescriptor::new("node-wit", "eu-central", ReplicaDurabilityClass::Witness),
        ],
        local_write_quorum: 1,
        remote_write_regions_min: 1,
        remote_recovery_quorum_min: 1,
    };
    let mut witness_voters = BTreeMap::new();
    witness_voters.insert("us-east".to_owned(), vec![("node-east".to_owned(), false)]);
    witness_voters.insert("us-west".to_owned(), vec![("node-west".to_owned(), false)]);
    witness_voters.insert("eu-central".to_owned(), vec![("node-wit".to_owned(), true)]);
    let permitted_all: BTreeSet<String> = ["us-east", "us-west", "eu-central"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut probes = BTreeMap::new();
    probes.insert(
        "node-west".to_owned(),
        ReplicaCursorProbe {
            node_id: "node-west".to_owned(),
            region: "us-west".to_owned(),
            durability_class: ReplicaDurabilityClass::FullDurable,
            epoch: 3,
            term: 5,
            durable_lsn: 200,
            applied_lsn: 200,
            known_committed_lsn: 200,
            tail_hash_blake3: [0x33u8; 32],
            gap_free: true,
        },
    );
    let client = SimProbeClient { probes };
    let removed_east: BTreeSet<String> = ["us-east".to_owned()].into_iter().collect();
    let decision = evaluate_automatic_regional_failover(
        cfg,
        1,
        3,
        &witness_spec,
        None,
        &permitted_all,
        &witness_voters,
        &removed_east,
        &client,
    )
    .expect("invariant: 2-of-3 supervisor quorum yields HaltStrictWrites decision");
    assert!(
        matches!(decision, RegionalFailoverDecision::HaltStrictWrites { .. }),
        "reproduce with SEED={seed}: < 2 surviving data regions MUST halt strict writes, got {decision:?}"
    );

    let vcfg = VoterConfig::single_from_members([
        VoterMember::data_voter("node-east", "us-east"),
        VoterMember::data_voter("node-west", "us-west"),
        VoterMember::witness_voter("node-wit", "eu-central"),
    ])
    .expect("invariant: valid voter config");
    let data_by_region = group_regional_data_members(&[
        RegionalDataMember::full_durable("node-east", "us-east"),
        RegionalDataMember::full_durable("node-west", "us-west"),
    ]);
    let survival = evaluate_regional_survival(&vcfg, &data_by_region, &removed_east);
    assert_eq!(
        survival.strict_writes_verdict,
        StrictWritesVerdict::HaltStrictWrites {
            reason: StrictHaltReason::InsufficientDataRegions {
                surviving_data_regions: 1
            }
        },
        "reproduce with SEED={seed}: survival check must fail closed on 1 surviving data region"
    );
    1
}

fn run_three_region_failover_and_rejoin_check(
    cfg: &RegionalFailoverConfig,
    rng: &mut SimRng,
    seed: u64,
    digest: &mut DigestHasher,
) -> (u64, u64, u64) {
    let permitted_all: BTreeSet<String> = ["us-east", "us-west", "eu-central"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let removed_east: BTreeSet<String> = ["us-east".to_owned()].into_iter().collect();
    let full_spec = StrictQuorumSpec {
        owner_id: "node-east".to_owned(),
        owner_region: "us-east".to_owned(),
        local_replicas: Vec::new(),
        remote_replicas: vec![
            ReplicaDescriptor::new("node-west", "us-west", ReplicaDurabilityClass::FullDurable),
            ReplicaDescriptor::new("node-eu", "eu-central", ReplicaDurabilityClass::FullDurable),
        ],
        local_write_quorum: 1,
        remote_write_regions_min: 1,
        remote_recovery_quorum_min: 2,
    };
    let mut full_voters = BTreeMap::new();
    full_voters.insert("us-east".to_owned(), vec![("node-east".to_owned(), false)]);
    full_voters.insert("us-west".to_owned(), vec![("node-west".to_owned(), false)]);
    full_voters.insert("eu-central".to_owned(), vec![("node-eu".to_owned(), false)]);

    let old_epoch = rng.gen_range(1..20);
    let base_lsn = rng.gen_range(50..500);
    let west_ahead = rng.chance_pct(50);
    let west_lsn = if west_ahead { base_lsn + 10 } else { base_lsn };
    let eu_lsn = if west_ahead { base_lsn } else { base_lsn + 10 };
    let mut full_probes = BTreeMap::new();
    full_probes.insert(
        "node-west".to_owned(),
        ReplicaCursorProbe {
            node_id: "node-west".to_owned(),
            region: "us-west".to_owned(),
            durability_class: ReplicaDurabilityClass::FullDurable,
            epoch: old_epoch,
            term: 4,
            durable_lsn: west_lsn,
            applied_lsn: west_lsn,
            known_committed_lsn: base_lsn,
            tail_hash_blake3: [0x44u8; 32],
            gap_free: true,
        },
    );
    full_probes.insert(
        "node-eu".to_owned(),
        ReplicaCursorProbe {
            node_id: "node-eu".to_owned(),
            region: "eu-central".to_owned(),
            durability_class: ReplicaDurabilityClass::FullDurable,
            epoch: old_epoch,
            term: 4,
            durable_lsn: eu_lsn,
            applied_lsn: eu_lsn,
            known_committed_lsn: base_lsn,
            tail_hash_blake3: [0x44u8; 32],
            gap_free: true,
        },
    );
    let full_client = SimProbeClient {
        probes: full_probes,
    };
    let promo = evaluate_automatic_regional_failover(
        cfg,
        1,
        old_epoch,
        &full_spec,
        None,
        &permitted_all,
        &full_voters,
        &removed_east,
        &full_client,
    )
    .expect("invariant: 3-region failover with 2 surviving data regions promotes cleanly");

    let (new_epoch, successor_id, sealed_lsn) = match promo {
        RegionalFailoverDecision::PromoteAndResumeStrict {
            plan,
            fenced_old_epoch,
            ..
        } => {
            assert_eq!(fenced_old_epoch, old_epoch);
            assert_eq!(plan.epoch_seal.new_epoch, old_epoch + 1);
            (
                plan.epoch_seal.new_epoch,
                plan.epoch_seal.successor_node_id,
                plan.epoch_seal.sealed_lsn,
            )
        }
        other => {
            panic!("reproduce with SEED={seed}: expected PromoteAndResumeStrict, got {other:?}")
        }
    };

    let removed_two: BTreeSet<String> = ["us-east", "eu-central"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let blocked = evaluate_automatic_regional_failover(
        cfg,
        1,
        old_epoch,
        &full_spec,
        None,
        &permitted_all,
        &full_voters,
        &removed_two,
        &full_client,
    )
    .expect_err("losing 2 of 3 regions must fail with NoSupervisorQuorum");
    assert!(
        matches!(blocked, FailoverBlocked::NoSupervisorQuorum { .. }),
        "reproduce with SEED={seed}: expected NoSupervisorQuorum, got {blocked:?}"
    );

    verify_returning_owner_fencing_and_parity(
        cfg,
        rng,
        old_epoch,
        new_epoch,
        successor_id,
        west_ahead,
        sealed_lsn,
        seed,
    );
    digest.mix_u64(new_epoch);
    digest.mix_u64(sealed_lsn);
    (1, 1, 1)
}

#[allow(clippy::too_many_arguments)]
fn verify_returning_owner_fencing_and_parity(
    cfg: &RegionalFailoverConfig,
    rng: &mut SimRng,
    old_epoch: u64,
    new_epoch: u64,
    successor_id: String,
    west_ahead: bool,
    sealed_lsn: u64,
    seed: u64,
) {
    assert!(
        check_owner_write_epoch_fence(old_epoch, old_epoch, new_epoch).is_err(),
        "reproduce with SEED={seed}: stale returning owner write must be fenced"
    );
    let disk_mode = if rng.chance_pct(35) {
        ReturningDiskMode::BlankDisk
    } else {
        ReturningDiskMode::OriginalDisk
    };
    let returning_lsn = if disk_mode == ReturningDiskMode::BlankDisk {
        0
    } else {
        sealed_lsn.saturating_add(rng.gen_range(0..5))
    };
    let returning = ReturningOwnerState {
        node_id: "node-east".to_owned(),
        region: "us-east".to_owned(),
        old_epoch,
        disk_mode,
        local_lsn: returning_lsn,
        tail_hash_blake3: [0x99u8; 32],
        prefix_matches_active_history: rng.chance_pct(50),
    };
    let active = ActiveSuccessorState {
        node_id: successor_id,
        region: if west_ahead {
            "us-west".to_owned()
        } else {
            "eu-central".to_owned()
        },
        current_epoch: new_epoch,
        current_lsn: sealed_lsn,
        tail_hash_blake3: [0x44u8; 32],
    };
    let rejoin = evaluate_returning_owner_rejoin(cfg, &returning, &active)
        .expect("invariant: returning owner rejoin plan succeeds");
    assert!(rejoin.stale_epoch_fenced);
    assert_eq!(rejoin.adopted_epoch, new_epoch);
    assert!(!rejoin.counts_toward_strict_quorum_immediately);
    assert_eq!(
        rejoin.authority_action,
        ReturnAuthorityAction::RemainReplica
    );
    assert!(
        verify_rejoined_replica_parity(
            old_epoch,
            sealed_lsn,
            [0x44u8; 32],
            true,
            100,
            new_epoch,
            sealed_lsn,
            [0x44u8; 32],
            100,
        )
        .is_err(),
        "reproduce with SEED={seed}: parity check must reject stale epoch"
    );
    assert!(
        verify_rejoined_replica_parity(
            new_epoch,
            sealed_lsn,
            [0x44u8; 32],
            true,
            100,
            new_epoch,
            sealed_lsn,
            [0x44u8; 32],
            100,
        )
        .is_ok(),
        "reproduce with SEED={seed}: exact parity must pass"
    );
}

fn run_member_drain_trial(rng: &mut SimRng, seed: u64, digest: &mut DigestHasher) -> u64 {
    let ids: Vec<NodeIdentity> = (0..4usize)
        .map(|i| {
            NodeIdentity::from_certificate_subject(format!("CN=drain-node-{i}"))
                .expect("invariant: valid CN identity")
        })
        .collect();
    let cluster_id = ClusterId::new("sim-drain").expect("invariant: non-empty cluster id");
    let mut membership = MembershipCatalog::new(
        cluster_id,
        ids.iter()
            .cloned()
            .map(|id| ClusterMember::joined_empty(id, MemberKind::Data)),
    );
    let orders = CollectionId::new("orders").expect("invariant: non-empty collection");
    let mut catalog = ShardOwnershipCatalog::new();
    let b1 = RangeBounds::new(RangeBound::Min, RangeBound::key(vec![0x80]))
        .expect("invariant: valid lower range bounds");
    let b2 = RangeBounds::new(RangeBound::key(vec![0x80]), RangeBound::Max)
        .expect("invariant: valid upper range bounds");
    catalog
        .apply_update(RangeOwnership::establish(
            orders.clone(),
            RangeId::new(1),
            ShardKeyMode::Ordered,
            b1,
            ids[0].clone(),
            [ids[1].clone(), ids[2].clone()],
            PlacementMetadata::with_replication_factor(3),
        ))
        .expect("invariant: insert range 1");
    catalog
        .apply_update(RangeOwnership::establish(
            orders,
            RangeId::new(2),
            ShardKeyMode::Ordered,
            b2,
            ids[1].clone(),
            [ids[0].clone(), ids[3].clone()],
            PlacementMetadata::with_replication_factor(3),
        ))
        .expect("invariant: insert range 2");

    let target_idx = rng.gen_usize(0..4);
    let target = ids[target_idx].clone();
    membership.begin_drain(&target);

    let signals = SimDrainSignals {
        watermark: CommitWatermark::new(2, 100),
        caught_up: ids.iter().cloned().collect(),
    };
    let plan = plan_drain(&target, &membership, &catalog, &signals);
    assert!(
        plan.is_complete(),
        "reproduce with SEED={seed}: 4-node drain plan must not block"
    );
    let outcome = run_drain(&target, &membership, &mut catalog, &signals);
    assert!(
        outcome.is_drained(),
        "reproduce with SEED={seed}: drain execution must succeed cleanly"
    );
    let status = drain_status(&target, &membership, &catalog, &signals);
    assert!(
        status.removable,
        "reproduce with SEED={seed}: drained member must be removable"
    );
    let removed = commit_drain_removal(&target, &mut membership, &catalog)
        .expect("invariant: drained member removal succeeds");
    assert_eq!(removed.identity(), &target);
    digest.mix_u64(u64::try_from(target_idx).expect("fits u64"));
    1
}

// ============================================================================
// Suite 8: Topology Splits, Interrupted-Move Recovery & Placement Reconciler
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopologyReconcilerSimSummary {
    pub seed: u64,
    pub splits_applied: u64,
    pub moves_completed: u64,
    pub interrupted_recoveries: u64,
    pub reconciler_cycles: u64,
    pub circuit_trips: u64,
    pub digest: u64,
}

pub fn sim_topology_split_move_and_reconciler(seed: u64) -> TopologyReconcilerSimSummary {
    let mut rng = SimRng::from_seed(seed);
    let mut digest = DigestHasher::new(seed);

    let (splits_applied, moves_completed, interrupted_recoveries) =
        run_topology_split_and_move_sim(&mut rng, seed, &mut digest);
    let (reconciler_cycles, circuit_trips) =
        run_reconciler_circuit_breaker_sim(&mut rng, seed, &mut digest);

    TopologyReconcilerSimSummary {
        seed,
        splits_applied,
        moves_completed,
        interrupted_recoveries,
        reconciler_cycles,
        circuit_trips,
        digest: digest.finish(),
    }
}

fn run_topology_split_and_move_sim(
    rng: &mut SimRng,
    seed: u64,
    digest: &mut DigestHasher,
) -> (u64, u64, u64) {
    let nodes: Vec<NodeIdentity> = (0..4usize)
        .map(|i| {
            NodeIdentity::from_certificate_subject(format!("CN=topo-node-{i}"))
                .expect("invariant: valid CN identity")
        })
        .collect();
    let orders = CollectionId::new("orders").expect("invariant: non-empty collection");
    let mut catalog = ShardOwnershipCatalog::new();
    catalog
        .apply_update(RangeOwnership::establish(
            orders.clone(),
            RangeId::new(1),
            ShardKeyMode::Ordered,
            RangeBounds::full(),
            nodes[0].clone(),
            [nodes[1].clone(), nodes[2].clone()],
            PlacementMetadata::with_replication_factor(3),
        ))
        .expect("invariant: establish full range");

    let mut max_epoch_by_range: BTreeMap<RangeId, OwnershipEpoch> = BTreeMap::new();
    max_epoch_by_range.insert(RangeId::new(1), OwnershipEpoch::initial());
    let mut next_range_id = 2u64;
    let mut splits_applied = 0u64;
    let mut moves_completed = 0u64;
    let mut interrupted_recoveries = 0u64;

    verify_ordered_keyspace_tiling(&catalog, &orders, rng, seed);

    for step in 0..12usize {
        let range_ids: Vec<RangeId> = catalog
            .ranges_for(&orders)
            .map(RangeOwnership::range_id)
            .collect();
        let chosen_id = range_ids[rng.gen_usize(0..range_ids.len())];
        let chosen = catalog
            .range(&orders, chosen_id)
            .expect("invariant: chosen range exists")
            .clone();

        if step.is_multiple_of(3) && splits_applied < 5 {
            if let Some(split_key) = midpoint_key_in_bounds(chosen.bounds()) {
                let side = if rng.chance_pct(50) {
                    SplitSide::Upper
                } else {
                    SplitSide::Lower
                };
                let target = nodes[rng.gen_usize(0..nodes.len())].clone();
                let new_id = RangeId::new(next_range_id);
                next_range_id += 1;
                let split = split_range(&chosen, &split_key, side, new_id, target)
                    .expect("invariant: interior midpoint split succeeds");
                split
                    .apply(&mut catalog)
                    .expect("invariant: applying valid split succeeds");
                max_epoch_by_range.insert(new_id, OwnershipEpoch::initial());
                splits_applied += 1;
                verify_ordered_keyspace_tiling(&catalog, &orders, rng, seed);
                digest.mix_u64(new_id.value());
                continue;
            }
        }

        let target = nodes
            .iter()
            .find(|n| *n != chosen.owner())
            .expect("invariant: non-owner node exists")
            .clone();
        let prev_epoch = chosen.epoch();
        if step % 3 == 1 {
            run_whole_range_move_step(&mut catalog, &orders, chosen_id, &target, prev_epoch, seed);
            moves_completed += 1;
        } else {
            run_interrupted_move_recovery_step(
                &mut catalog,
                &orders,
                chosen_id,
                &target,
                prev_epoch,
                seed,
            );
            interrupted_recoveries += 1;
        }

        // Verify strict epoch monotonicity and old-owner fencing.
        let updated = catalog
            .range(&orders, chosen_id)
            .expect("invariant: updated range exists");
        let updated_epoch = updated.epoch();
        let recorded = max_epoch_by_range[&chosen_id];
        assert!(
            updated_epoch > recorded,
            "reproduce with SEED={seed}: range {chosen_id} epoch did not advance strictly"
        );
        max_epoch_by_range.insert(chosen_id, updated_epoch);
        if let Some(sample_key) = midpoint_key_in_bounds(updated.bounds()) {
            let old_write =
                catalog.admit_public_write(chosen.owner(), &orders, &sample_key, prev_epoch);
            assert!(
                matches!(
                    old_write,
                    Err(RangeWriteReject::NotOwner { .. } | RangeWriteReject::StaleEpoch { .. })
                ),
                "reproduce with SEED={seed}: stale owner write was not fenced"
            );
        }
        // Also exercise direct run_transition rejection on stale epoch.
        let stale_req = TransitionRequest::new(
            TransitionKind::Handoff,
            orders.clone(),
            chosen_id,
            updated.owner().clone(),
            prev_epoch,
            updated.version(),
            chosen.owner().clone(),
            CommitWatermark::new(2, 120),
        )
        .with_evidence(CatchUpEvidence::new(chosen.owner().clone(), 2, 120));
        assert!(
            run_transition(&mut catalog, &stale_req).is_err(),
            "reproduce with SEED={seed}: stale-epoch run_transition must fail"
        );
        verify_ordered_keyspace_tiling(&catalog, &orders, rng, seed);
        digest.mix_u64(updated_epoch.value());
    }

    (splits_applied, moves_completed, interrupted_recoveries)
}

fn run_whole_range_move_step(
    catalog: &mut ShardOwnershipCatalog,
    orders: &CollectionId,
    chosen_id: RangeId,
    target: &NodeIdentity,
    prev_epoch: OwnershipEpoch,
    seed: u64,
) {
    let mut mv = MoveRange::begin(catalog, orders.clone(), chosen_id, target.clone())
        .expect("invariant: MoveRange::begin succeeds");
    assert_eq!(mv.phase(), MovePhase::CopyingSnapshot);
    mv.complete_snapshot(CommitWatermark::new(1, 50))
        .expect("invariant: complete_snapshot succeeds");
    assert!(
        mv.cut_over(catalog, CommitWatermark::new(1, 75)).is_err(),
        "reproduce with SEED={seed}: cutover behind watermark must fail"
    );
    let rec = ChangeRecord {
        term: 1,
        lsn: 75,
        timestamp: 1,
        operation: ChangeOperation::Insert,
        collection: "orders".to_owned(),
        entity_id: 75,
        entity_kind: "row".to_owned(),
        entity_bytes: Some(vec![1]),
        range_id: Some(chosen_id.value()),
        ownership_epoch: Some(prev_epoch.value()),
        ..Default::default()
    };
    mv.record_catch_up(&[rec])
        .expect("invariant: record_catch_up succeeds");
    let outcome = mv
        .cut_over(catalog, CommitWatermark::new(1, 75))
        .expect("invariant: cutover after catch-up succeeds");
    assert!(outcome.fenced_old_owner());
}

fn run_interrupted_move_recovery_step(
    catalog: &mut ShardOwnershipCatalog,
    orders: &CollectionId,
    chosen_id: RangeId,
    target: &NodeIdentity,
    prev_epoch: OwnershipEpoch,
    seed: u64,
) {
    let _dropped_mv = MoveRange::begin(catalog, orders.clone(), chosen_id, target.clone())
        .expect("invariant: enlist target before simulated crash");
    let live = CommitWatermark::new(2, 120);
    let behind_pos = RangeStreamPosition::new(chosen_id.value(), 80, 2, prev_epoch.value());
    let aborted = recover_interrupted_move(catalog, orders, chosen_id, target, behind_pos, live)
        .expect("invariant: behind-watermark recovery returns AbortedSourceRetained");
    assert!(
        matches!(aborted, MoveRecovery::AbortedSourceRetained { .. }),
        "reproduce with SEED={seed}: behind target must not be promoted"
    );

    let caught_up_pos = RangeStreamPosition::new(chosen_id.value(), 120, 2, prev_epoch.value());
    let promoted =
        recover_interrupted_move(catalog, orders, chosen_id, target, caught_up_pos, live)
            .expect("invariant: caught-up recovery promotes target");
    assert!(
        promoted.promoted(),
        "reproduce with SEED={seed}: caught-up interrupted move must promote"
    );
    assert!(
        recover_interrupted_move(catalog, orders, chosen_id, target, caught_up_pos, live).is_err(),
        "reproduce with SEED={seed}: duplicate recovery on current owner must reject"
    );
}

fn midpoint_key_in_bounds(bounds: &RangeBounds) -> Option<Vec<u8>> {
    let lo: u32 = match bounds.lower() {
        RangeBound::Min => 0,
        RangeBound::Key(bytes) if bytes.len() == 2 => {
            u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
        }
        _ => return None,
    };
    let hi: u32 = match bounds.upper() {
        RangeBound::Max => 65_536,
        RangeBound::Key(bytes) if bytes.len() == 2 => {
            u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
        }
        _ => return None,
    };
    if hi <= lo + 1 {
        return None;
    }
    let mid = lo + (hi - lo) / 2;
    let mid_u16 = u16::try_from(mid).expect("invariant: midpoint fits u16");
    Some(mid_u16.to_be_bytes().to_vec())
}

fn verify_ordered_keyspace_tiling(
    catalog: &ShardOwnershipCatalog,
    collection: &CollectionId,
    rng: &mut SimRng,
    seed: u64,
) {
    let mut ranges: Vec<&RangeOwnership> = catalog.ranges_for(collection).collect();
    assert!(
        !ranges.is_empty(),
        "reproduce with SEED={seed}: catalog has zero ranges"
    );
    ranges.sort_by(|a, b| a.bounds().lower().cmp(b.bounds().lower()));
    assert_eq!(
        ranges[0].bounds().lower(),
        &RangeBound::Min,
        "reproduce with SEED={seed}: keyspace gap at Min"
    );
    for pair in ranges.windows(2) {
        assert_eq!(
            pair[0].bounds().upper(),
            pair[1].bounds().lower(),
            "reproduce with SEED={seed}: keyspace gap or overlap between {} and {}",
            pair[0].range_id(),
            pair[1].range_id()
        );
    }
    assert_eq!(
        ranges[ranges.len() - 1].bounds().upper(),
        &RangeBound::Max,
        "reproduce with SEED={seed}: keyspace gap at Max"
    );
    for _ in 0..8 {
        let probe = u16::try_from(rng.gen_range(0..65_536)).expect("fits u16");
        let key = probe.to_be_bytes();
        let routed = catalog
            .route(collection, &key)
            .expect("reproduce with SEED: every key must route to a range");
        assert!(routed.bounds().contains(&key));
    }
}

fn run_reconciler_circuit_breaker_sim(
    rng: &mut SimRng,
    seed: u64,
    digest: &mut DigestHasher,
) -> (u64, u64) {
    let max_aborts = u32::try_from(rng.gen_range(2..5)).expect("fits u32");
    let cooldown_ms = rng.gen_range(10_000..25_000);
    let cfg = AutonomousPlacementConfig {
        enabled: true,
        interval_ms: 5_000,
        max_moves_per_cycle: rng.gen_usize(1..5),
        max_splits_per_cycle: rng.gen_usize(0..3),
        max_consecutive_aborts: max_aborts,
        circuit_cooldown_ms: cooldown_ms,
        policy_violations_only: rng.chance_pct(50),
    };
    let reconciler = AutonomousPlacementReconciler::new(cfg);
    let clock = SimClock::new(BASE_SIM_TIME_MS, 0, DEFAULT_MAX_CLOCK_OFFSET_MS);

    // Gate checks for non-leader, invalid lease, unadmitted, draining.
    assert_eq!(
        reconciler.plan_cycle_decision(clock.now_ms(), false, true, true, false, 1),
        ReconcilerCycleDecision::Skip {
            reason: ReconcilerSkipReason::NotLeader
        }
    );
    assert_eq!(
        reconciler.plan_cycle_decision(clock.now_ms(), true, false, true, false, 1),
        ReconcilerCycleDecision::Skip {
            reason: ReconcilerSkipReason::LeaseInvalid
        }
    );
    assert_eq!(
        reconciler.plan_cycle_decision(clock.now_ms(), true, true, false, false, 1),
        ReconcilerCycleDecision::Skip {
            reason: ReconcilerSkipReason::NotAdmitted
        }
    );
    assert_eq!(
        reconciler.plan_cycle_decision(clock.now_ms(), true, true, true, true, 1),
        ReconcilerCycleDecision::Skip {
            reason: ReconcilerSkipReason::PeerDraining
        }
    );

    // Drive consecutive failures to trip the circuit breaker on EXACTLY max_aborts.
    for attempt in 1..=max_aborts {
        clock.advance_by(1_000);
        let decision = reconciler.plan_cycle_decision(clock.now_ms(), true, true, true, false, 5);
        assert!(
            matches!(decision, ReconcilerCycleDecision::Proceed { .. }),
            "reproduce with SEED={seed}: expected Proceed before trip on attempt {attempt}"
        );
        let failed_report = make_apply_report(false);
        let tripped = reconciler.record_cycle_result(clock.now_ms(), &failed_report);
        assert_eq!(
            tripped,
            attempt == max_aborts,
            "reproduce with SEED={seed}: circuit breaker tripped at wrong attempt {attempt}/{max_aborts}"
        );
    }
    assert!(matches!(
        reconciler.circuit_breaker_state(),
        CircuitBreakerState::Open { .. }
    ));

    // Before cooldown expires, cycles MUST be skipped with CircuitOpen.
    clock.advance_by(cooldown_ms / 2);
    let during_cooldown =
        reconciler.plan_cycle_decision(clock.now_ms(), true, true, true, false, 5);
    assert!(
        matches!(
            during_cooldown,
            ReconcilerCycleDecision::Skip {
                reason: ReconcilerSkipReason::CircuitOpen {
                    detail: CircuitSkipReason::Open { .. }
                }
            }
        ),
        "reproduce with SEED={seed}: breaker must reject during cooldown"
    );

    // After cooldown expires, breaker moves to HalfOpen and blocks concurrent probes.
    clock.advance_by(cooldown_ms);
    let probe = reconciler.plan_cycle_decision(clock.now_ms(), true, true, true, false, 6);
    assert!(matches!(probe, ReconcilerCycleDecision::Proceed { .. }));
    assert!(matches!(
        reconciler.circuit_breaker_state(),
        CircuitBreakerState::HalfOpen { .. }
    ));
    let concurrent = reconciler.plan_cycle_decision(clock.now_ms(), true, true, true, false, 6);
    assert!(
        matches!(
            concurrent,
            ReconcilerCycleDecision::Skip {
                reason: ReconcilerSkipReason::CircuitOpen {
                    detail: CircuitSkipReason::HalfOpenProbeInFlight { .. }
                }
            }
        ),
        "reproduce with SEED={seed}: concurrent half-open probe must be skipped"
    );

    // Failing half-open probe re-opens immediately; subsequent cooldown + clean probe closes it.
    if rng.chance_pct(50) {
        let retripped = reconciler.record_cycle_error(clock.now_ms(), "injected half-open error");
        assert!(
            retripped,
            "reproduce with SEED={seed}: failed half-open probe must immediately re-trip"
        );
        clock.advance_by(cooldown_ms);
        let second_probe =
            reconciler.plan_cycle_decision(clock.now_ms(), true, true, true, false, 7);
        assert!(matches!(
            second_probe,
            ReconcilerCycleDecision::Proceed { .. }
        ));
    }
    let ok_report = make_apply_report(true);
    let tripped_after_ok = reconciler.record_cycle_result(clock.now_ms(), &ok_report);
    assert!(!tripped_after_ok);
    assert_eq!(
        reconciler.circuit_breaker_state(),
        CircuitBreakerState::Closed
    );

    let telemetry = reconciler.telemetry_snapshot();
    digest.mix_u64(telemetry.cycles_total);
    digest.mix_u64(telemetry.circuit_trips_total);
    (telemetry.cycles_total, telemetry.circuit_trips_total)
}

fn make_apply_report(ok: bool) -> PlacementApplyReport {
    let outcome = if ok {
        PlacementApplyActionOutcome::Applied
    } else {
        PlacementApplyActionOutcome::Failed {
            error: "injected move failure".to_owned(),
        }
    };
    PlacementApplyReport::from_actions(
        5,
        false,
        vec![PlacementApplyActionRecord {
            collection: "orders".to_owned(),
            range_id: 1,
            action_kind: PlacementApplyActionKind::MoveWhole,
            from_owner_id: "CN=topo-node-0".to_owned(),
            from_region: "us-east".to_owned(),
            to_owner_id: "CN=topo-node-1".to_owned(),
            to_region: "us-west".to_owned(),
            source_epoch: 1,
            migration_copy_bytes: 1_024,
            outcome,
        }],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dst_gossip_anti_entropy_convergence_150_seeds() {
        let mut total_frames = 0u64;
        let mut total_stale = 0u64;
        for seed in 1..=150 {
            let summary = sim_gossip_anti_entropy_convergence(seed);
            assert_eq!(
                summary.converged_peers, 4,
                "reproduce with SEED={seed}: expected all 4 peers to converge"
            );
            total_frames += summary.frames_sent;
            total_stale += summary.stale_epochs_injected;
        }
        assert!(total_frames > 0);
        assert!(total_stale > 0);
    }

    #[test]
    fn dst_follower_read_hlc_safe_time_150_seeds() {
        let mut total_local = 0u64;
        let mut total_fallbacks = 0u64;
        let mut total_rejected = 0u64;
        for seed in 1..=150 {
            let summary = sim_follower_read_hlc_safe_time(seed);
            assert!(
                summary.closed_ts_updates > 0,
                "reproduce with SEED={seed}: expected closed_ts updates"
            );
            total_local += summary.local_mirror_reads;
            total_fallbacks += summary.owner_fallbacks;
            total_rejected += summary.rejected_queries;
        }
        assert!(total_local > 0);
        assert!(total_fallbacks > 0);
        assert!(total_rejected > 0);
    }

    #[test]
    fn dst_voter_joint_quorum_and_regional_failover_150_seeds() {
        let mut total_joints = 0u64;
        let mut total_promotions = 0u64;
        let mut total_halts = 0u64;
        let mut total_drains = 0u64;
        for seed in 1..=150 {
            let summary = sim_voter_joint_quorum_and_regional_failover(seed);
            assert!(summary.returning_owners_fenced > 0);
            total_joints += summary.joint_reconfigs;
            total_promotions += summary.regional_promotions;
            total_halts += summary.regional_halts_fail_closed;
            total_drains += summary.drains_completed;
        }
        assert!(total_joints > 0);
        assert!(total_promotions > 0);
        assert!(total_halts > 0);
        assert!(total_drains == 150);
    }

    #[test]
    fn dst_topology_split_move_and_reconciler_150_seeds() {
        let mut total_splits = 0u64;
        let mut total_moves = 0u64;
        let mut total_recoveries = 0u64;
        let mut total_trips = 0u64;
        for seed in 1..=150 {
            let summary = sim_topology_split_move_and_reconciler(seed);
            assert!(summary.reconciler_cycles > 0);
            total_splits += summary.splits_applied;
            total_moves += summary.moves_completed;
            total_recoveries += summary.interrupted_recoveries;
            total_trips += summary.circuit_trips;
        }
        assert!(total_splits > 0);
        assert!(total_moves > 0);
        assert!(total_recoveries > 0);
        assert!(total_trips > 0);
    }

    #[test]
    fn dst_wave2_deterministic_replay_produces_identical_digests() {
        for seed in [7u64, 42, 1337] {
            assert_eq!(
                sim_gossip_anti_entropy_convergence(seed),
                sim_gossip_anti_entropy_convergence(seed)
            );
            assert_eq!(
                sim_follower_read_hlc_safe_time(seed),
                sim_follower_read_hlc_safe_time(seed)
            );
            assert_eq!(
                sim_voter_joint_quorum_and_regional_failover(seed),
                sim_voter_joint_quorum_and_regional_failover(seed)
            );
            assert_eq!(
                sim_topology_split_move_and_reconciler(seed),
                sim_topology_split_move_and_reconciler(seed)
            );
        }
    }
}
