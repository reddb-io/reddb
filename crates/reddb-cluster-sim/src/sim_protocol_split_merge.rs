#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Deterministic simulation testing (DST) suites for:
//! - **Suite A (100 seeds):** Mixed-version rolling upgrades (`v3 -> v4`), capability gating,
//!   `Unknown` future capability filtering, `N-2` skew rejection, and monotonic floor ratcheting
//!   driving [`reddb_topology::protocol_version::ClusterProtocolState`].
//! - **Suite B (50 seeds):** Chaotic auto-split and auto-merge hysteresis, cooldowns, exponential
//!   failure backoff, explicit partition protection, draining owner protection, and zero-gap /
//!   zero-overlap keyspace tiling driving [`reddb_topology::split_merge::AutoSplitMergePlanner`]
//!   and [`reddb_topology::ownership::ShardOwnershipCatalog`].

use std::collections::{BTreeMap, BTreeSet};

use reddb_topology::identity::NodeIdentity;
use reddb_topology::ownership::{
    cmp_range_ownership_ref_by_bounds, CollectionId, PlacementMetadata, RangeBound, RangeBounds,
    RangeId, RangeOwnership, ShardKeyMode, ShardOwnershipCatalog,
};
use reddb_topology::protocol_version::{
    capabilities_for_version, ClusterCapability, ClusterProtocolState, ClusterProtocolVersion,
    NodeProtocolAdvertisement, ProtocolCompatibilityError, ALL_KNOWN_CAPABILITIES, V1_BASELINE,
    V2_DIST_TXN_AND_TOPOLOGY, V3_FOLLOWER_READS_AND_DIST_SQL, V4_MULTI_RAFT_CHANGEFEED_MERGE,
};
use reddb_topology::split_merge::{
    AutoSplitMergeConfig, AutoSplitMergePlanner, RangeLoadSample, SplitMergeAction,
};

use crate::rng::SimRng;
use crate::scenarios::DigestHasher;

const BASE_SIM_TIME_MS: u64 = 1_700_000_000_000;
const KEYSPACE_SLOTS_U32: u32 = 65_536;
const SPLIT_MERGE_CYCLES: usize = 110;

const V4_ONLY_CAPABILITIES: [ClusterCapability; 4] = [
    ClusterCapability::RangeMerge,
    ClusterCapability::ClusterChangefeed,
    ClusterCapability::MultiRaftDataPlane,
    ClusterCapability::MultiWayJoin,
];

const V3_AND_BELOW_CAPABILITIES: [ClusterCapability; 8] = [
    ClusterCapability::DistributedTxn2Pc,
    ClusterCapability::ParallelCommits1Rtt,
    ClusterCapability::WatchTopology,
    ClusterCapability::FollowerReadsHlc,
    ClusterCapability::AdvisoryGossip,
    ClusterCapability::ClusterBackupPitr,
    ClusterCapability::DistributedJoin,
    ClusterCapability::OnlineSchemaChangeF1,
];

const _: () = assert!(V4_ONLY_CAPABILITIES.len() + V3_AND_BELOW_CAPABILITIES.len() == 12);

// ============================================================================
// Suite A: Rolling Mixed-Version Upgrade & Capability Gate DST (100 Seeds)
// ============================================================================

/// Deterministic metrics and digest summary for one protocol rolling-upgrade DST seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolUpgradeSimReport {
    pub seed: u64,
    pub node_count: usize,
    pub steps_verified: u64,
    pub mixed_v3_v4_steps: u64,
    pub v4_capability_denials: u64,
    pub v4_capability_activations: u64,
    pub skew_rejections: u64,
    pub downgrade_rejections: u64,
    pub crash_restart_events: u64,
    pub out_of_order_ads: u64,
    pub unknown_capability_ads: u64,
    pub final_floor_version: u32,
    pub digest: u64,
}

#[derive(Debug, Clone)]
struct SimPeerVersion {
    node_id: String,
    current_max: ClusterProtocolVersion,
    admitted: bool,
    inject_unknown_cap: bool,
}

/// Runs one deterministic mixed-version rolling upgrade (`v3 -> v4`) DST seed.
pub fn run_protocol_upgrade_seed(seed: u64) -> ProtocolUpgradeSimReport {
    ProtocolUpgradeSim::new(seed).run()
}

struct ProtocolUpgradeSim {
    seed: u64,
    rng: SimRng,
    now_ms: u64,
    peers: Vec<SimPeerVersion>,
    state: ClusterProtocolState,
    steps_verified: u64,
    mixed_v3_v4_steps: u64,
    v4_capability_denials: u64,
    v4_capability_activations: u64,
    skew_rejections: u64,
    downgrade_rejections: u64,
    crash_restart_events: u64,
    out_of_order_ads: u64,
    unknown_capability_ads: u64,
    digest: DigestHasher,
}

impl ProtocolUpgradeSim {
    fn new(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed ^ 0x4b1d_0001_a001);
        let node_count = rng.gen_usize(3..8);
        let mut peers = Vec::with_capacity(node_count);
        for idx in 0..node_count {
            peers.push(SimPeerVersion {
                node_id: format!("proto-node-{idx}"),
                current_max: V3_FOLLOWER_READS_AND_DIST_SQL,
                admitted: true,
                inject_unknown_cap: rng.chance_pct(45),
            });
        }
        Self {
            seed,
            rng,
            now_ms: BASE_SIM_TIME_MS,
            peers,
            state: ClusterProtocolState::new(),
            steps_verified: 0,
            mixed_v3_v4_steps: 0,
            v4_capability_denials: 0,
            v4_capability_activations: 0,
            skew_rejections: 0,
            downgrade_rejections: 0,
            crash_restart_events: 0,
            out_of_order_ads: 0,
            unknown_capability_ads: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn run(mut self) -> ProtocolUpgradeSimReport {
        self.bootstrap_v3_cluster();
        self.run_chaotic_rolling_upgrade();
        self.finalize_v4_and_verify_floor_ratchet();
        self.finish()
    }

    fn build_adv(
        &mut self,
        node_id: &str,
        min_v: ClusterProtocolVersion,
        max_v: ClusterProtocolVersion,
        with_unknown: bool,
        timestamp_ms: u64,
    ) -> NodeProtocolAdvertisement {
        let mut caps = capabilities_for_version(max_v);
        if with_unknown {
            caps.insert(ClusterCapability::Unknown);
            self.unknown_capability_ads = self.unknown_capability_ads.saturating_add(1);
        }
        NodeProtocolAdvertisement {
            node_id: node_id.to_owned(),
            min_version: min_v,
            max_version: max_v,
            capabilities: caps,
            binary_version: format!("1.65.{}-sim", max_v.as_u32()),
            advertised_at_ms: timestamp_ms,
        }
    }

    fn bootstrap_v3_cluster(&mut self) {
        let count = self.peers.len();
        for idx in 0..count {
            let node_id = self.peers[idx].node_id.clone();
            let with_unknown = self.peers[idx].inject_unknown_cap;
            let ts = self.now_ms;
            let adv = self.build_adv(
                &node_id,
                V1_BASELINE,
                V3_FOLLOWER_READS_AND_DIST_SQL,
                with_unknown,
                ts,
            );
            self.state
                .upsert_peer(adv)
                .expect("invariant: initial v3 peer admitted");
        }
        self.verify_step_invariants();
    }

    fn run_chaotic_rolling_upgrade(&mut self) {
        let mut upgrade_order: Vec<usize> = (0..self.peers.len()).collect();
        self.rng.shuffle(&mut upgrade_order);

        for (step_idx, &peer_idx) in upgrade_order.iter().enumerate() {
            self.now_ms = self.now_ms.saturating_add(self.rng.gen_range(50..400));

            // Upgrade this peer to v4 (possibly advertising transient Unknown future caps).
            let node_id = self.peers[peer_idx].node_id.clone();
            let with_unknown = self.peers[peer_idx].inject_unknown_cap || self.rng.chance_pct(35);
            let ts = self.now_ms;
            let adv = self.build_adv(
                &node_id,
                V1_BASELINE,
                V4_MULTI_RAFT_CHANGEFEED_MERGE,
                with_unknown,
                ts,
            );
            self.peers[peer_idx].current_max = V4_MULTI_RAFT_CHANGEFEED_MERGE;
            self.peers[peer_idx].admitted = true;
            self.state
                .upsert_peer(adv)
                .expect("invariant: v4 upgrade advertisement admitted");
            self.verify_step_invariants();

            // Probe N-2 skew rejection (v2 peer joining a cluster that already contains v4).
            self.probe_n_minus_2_skew_rejection();

            // Inject random crash & restart of another node mid-upgrade.
            if self.peers.len() >= 3 && self.rng.chance_pct(65) {
                self.inject_crash_and_restart(peer_idx);
            }

            // Inject out-of-order advertisement (stale timestamp) while floor is still v1.
            if step_idx + 1 < upgrade_order.len() && self.rng.chance_pct(55) {
                self.inject_out_of_order_ad(peer_idx);
            }
        }

        // Ensure all peers are admitted at v4 before finalizing.
        for idx in 0..self.peers.len() {
            if !self.peers[idx].admitted
                || self.peers[idx].current_max != V4_MULTI_RAFT_CHANGEFEED_MERGE
            {
                let node_id = self.peers[idx].node_id.clone();
                let ts = self.now_ms;
                let adv = self.build_adv(
                    &node_id,
                    V1_BASELINE,
                    V4_MULTI_RAFT_CHANGEFEED_MERGE,
                    self.peers[idx].inject_unknown_cap,
                    ts,
                );
                self.peers[idx].current_max = V4_MULTI_RAFT_CHANGEFEED_MERGE;
                self.peers[idx].admitted = true;
                self.state
                    .upsert_peer(adv)
                    .expect("invariant: final v4 admission succeeds");
                self.verify_step_invariants();
            }
        }
    }

    fn inject_crash_and_restart(&mut self, upgraded_idx: usize) {
        let victim = (upgraded_idx + 1) % self.peers.len();
        let node_id = self.peers[victim].node_id.clone();
        let victim_ver = self.peers[victim].current_max;
        let with_unknown = self.peers[victim].inject_unknown_cap;

        // Crash: remove peer from protocol negotiation set.
        let removed = self.state.remove_peer(&node_id);
        assert!(
            removed.is_some(),
            "reproduce with SEED={}: crashed peer {node_id} must exist before removal",
            self.seed
        );
        self.peers[victim].admitted = false;
        self.crash_restart_events = self.crash_restart_events.saturating_add(1);
        self.verify_step_invariants();

        // Restart: re-admit peer at its current binary version.
        self.now_ms = self.now_ms.saturating_add(self.rng.gen_range(20..120));
        let ts = self.now_ms;
        let adv = self.build_adv(&node_id, V1_BASELINE, victim_ver, with_unknown, ts);
        self.peers[victim].admitted = true;
        self.state
            .upsert_peer(adv)
            .expect("invariant: restarted peer re-admitted cleanly");
        self.verify_step_invariants();
    }

    fn inject_out_of_order_ad(&mut self, peer_idx: usize) {
        let node_id = self.peers[peer_idx].node_id.clone();
        let stale_ts = self.now_ms.saturating_sub(500);
        // Simulate delayed pre-upgrade v3 gossip/heartbeat arriving out of order before floor
        // ratchet, then immediately followed by the current v4 advertisement.
        let stale_adv = self.build_adv(
            &node_id,
            V1_BASELINE,
            V3_FOLLOWER_READS_AND_DIST_SQL,
            false,
            stale_ts,
        );
        self.peers[peer_idx].current_max = V3_FOLLOWER_READS_AND_DIST_SQL;
        self.state
            .upsert_peer(stale_adv)
            .expect("invariant: pre-ratchet stale v3 ad accepted and re-gates v4 safely");
        self.out_of_order_ads = self.out_of_order_ads.saturating_add(1);
        self.verify_step_invariants();

        let fresh_ts = self.now_ms.saturating_add(10);
        self.now_ms = fresh_ts;
        let fresh_adv = self.build_adv(
            &node_id,
            V1_BASELINE,
            V4_MULTI_RAFT_CHANGEFEED_MERGE,
            self.peers[peer_idx].inject_unknown_cap,
            fresh_ts,
        );
        self.peers[peer_idx].current_max = V4_MULTI_RAFT_CHANGEFEED_MERGE;
        self.state
            .upsert_peer(fresh_adv)
            .expect("invariant: fresh v4 ad restores upgraded state");
        self.verify_step_invariants();
    }

    fn probe_n_minus_2_skew_rejection(&mut self) {
        let has_v4 = self
            .state
            .peers()
            .values()
            .any(|p| p.max_version == V4_MULTI_RAFT_CHANGEFEED_MERGE);
        if !has_v4 {
            return;
        }
        let rogue_id = "rogue-v2-skew";
        let rogue_adv = self.build_adv(
            rogue_id,
            V1_BASELINE,
            V2_DIST_TXN_AND_TOPOLOGY,
            false,
            self.now_ms,
        );
        self.state
            .upsert_peer(rogue_adv)
            .expect("invariant: v2 peer admitted before floor ratchet for skew window probe");
        let skew_err = self
            .state
            .validate_rolling_upgrade_window(1)
            .expect_err("reproduce with SEED: v2 + v4 cluster must violate N-1 skew window");
        assert_eq!(
            skew_err,
            ProtocolCompatibilityError::VersionSkewExceedsWindow {
                min_max_version: V2_DIST_TXN_AND_TOPOLOGY,
                max_max_version: V4_MULTI_RAFT_CHANGEFEED_MERGE,
                max_skew: 1,
            },
            "reproduce with SEED={}: unexpected skew error",
            self.seed
        );
        assert!(
            !self.state.summary().rolling_upgrade_n_minus_1_ok,
            "reproduce with SEED={}: summary must report rolling_upgrade_n_minus_1_ok == false",
            self.seed
        );
        self.state.remove_peer(rogue_id);
        self.skew_rejections = self.skew_rejections.saturating_add(1);
    }

    fn verify_step_invariants(&mut self) {
        let seed = self.seed;
        self.steps_verified = self.steps_verified.saturating_add(1);
        let admitted_peers: Vec<&NodeProtocolAdvertisement> = self.state.peers().values().collect();
        assert!(
            !admitted_peers.is_empty(),
            "reproduce with SEED={seed}: cluster must have at least one admitted peer"
        );

        let any_v3 = admitted_peers
            .iter()
            .any(|p| p.max_version == V3_FOLLOWER_READS_AND_DIST_SQL);
        let all_v4 = admitted_peers
            .iter()
            .all(|p| p.max_version == V4_MULTI_RAFT_CHANGEFEED_MERGE);

        // Unknown future capabilities MUST NEVER activate.
        assert!(
            !self
                .state
                .active_capabilities()
                .contains(&ClusterCapability::Unknown),
            "reproduce with SEED={seed}: Unknown capability leaked into active_capabilities"
        );
        assert!(
            self.state
                .require_capability(ClusterCapability::Unknown)
                .is_err(),
            "reproduce with SEED={seed}: Unknown capability must always be denied"
        );

        if any_v3 {
            self.mixed_v3_v4_steps = self.mixed_v3_v4_steps.saturating_add(1);
            assert_eq!(
                self.state.effective_version(),
                Some(V3_FOLLOWER_READS_AND_DIST_SQL),
                "reproduce with SEED={seed}: effective_version must stay V3 while any peer is V3"
            );
            assert_eq!(
                self.state.validate_rolling_upgrade_window(1),
                Ok(V3_FOLLOWER_READS_AND_DIST_SQL),
                "reproduce with SEED={seed}: v3+v4 rolling upgrade must pass N-1 skew window"
            );
            for cap in V4_ONLY_CAPABILITIES {
                let err = self
                    .state
                    .require_capability(cap)
                    .expect_err("v4-only capability must be denied while a v3 peer exists");
                assert_eq!(
                    err,
                    ProtocolCompatibilityError::CapabilityNotActive {
                        capability: cap,
                        required_version: V4_MULTI_RAFT_CHANGEFEED_MERGE,
                        effective_version: Some(V3_FOLLOWER_READS_AND_DIST_SQL),
                    },
                    "reproduce with SEED={seed}: unexpected error gating {cap}"
                );
                self.v4_capability_denials = self.v4_capability_denials.saturating_add(1);
            }
            for cap in V3_AND_BELOW_CAPABILITIES {
                assert!(
                    self.state.require_capability(cap).is_ok(),
                    "reproduce with SEED={seed}: v3-and-below capability {cap} must stay active"
                );
            }
            // Cannot prematurely ratchet floor to V4 while any V3 peer exists.
            assert!(
                self.state
                    .ratchet_floor(V4_MULTI_RAFT_CHANGEFEED_MERGE)
                    .is_err(),
                "reproduce with SEED={seed}: ratchet_floor(V4) must fail while effective is V3"
            );
            self.digest.mix_u64(3);
        } else {
            assert!(
                all_v4,
                "reproduce with SEED={seed}: expected all admitted peers at V4"
            );
            assert_eq!(
                self.state.effective_version(),
                Some(V4_MULTI_RAFT_CHANGEFEED_MERGE),
                "reproduce with SEED={seed}: effective_version must activate V4 once all peers \
                 advertise V4"
            );
            assert_eq!(
                self.state.validate_rolling_upgrade_window(1),
                Ok(V4_MULTI_RAFT_CHANGEFEED_MERGE)
            );
            for &cap in ALL_KNOWN_CAPABILITIES {
                assert!(
                    self.state.require_capability(cap).is_ok(),
                    "reproduce with SEED={seed}: capability {cap} must be active at V4"
                );
            }
            self.v4_capability_activations = self.v4_capability_activations.saturating_add(1);
            self.digest.mix_u64(4);
        }
    }

    fn finalize_v4_and_verify_floor_ratchet(&mut self) {
        let seed = self.seed;
        assert_eq!(
            self.state.effective_version(),
            Some(V4_MULTI_RAFT_CHANGEFEED_MERGE),
            "reproduce with SEED={seed}: cluster must converge to V4"
        );
        let ratcheted = self
            .state
            .ratchet_floor_to_effective()
            .expect("invariant: ratchet_floor_to_effective succeeds at V4");
        assert_eq!(ratcheted, V4_MULTI_RAFT_CHANGEFEED_MERGE);
        assert_eq!(self.state.floor_version(), V4_MULTI_RAFT_CHANGEFEED_MERGE);

        // Verify monotonic floor rejects downgrade attempts.
        for lower in [
            V1_BASELINE,
            V2_DIST_TXN_AND_TOPOLOGY,
            V3_FOLLOWER_READS_AND_DIST_SQL,
        ] {
            let err = self
                .state
                .ratchet_floor(lower)
                .expect_err("floor downgrade must be rejected");
            assert!(
                matches!(
                    err,
                    ProtocolCompatibilityError::UnsupportedVersionRange { .. }
                ),
                "reproduce with SEED={seed}: expected UnsupportedVersionRange on floor downgrade \
                 to {lower}, got {err:?}"
            );
            self.downgrade_rejections = self.downgrade_rejections.saturating_add(1);
        }

        self.verify_post_ratchet_peer_rejections();
        assert_eq!(
            self.state.effective_version(),
            Some(V4_MULTI_RAFT_CHANGEFEED_MERGE)
        );
    }

    fn verify_post_ratchet_peer_rejections(&mut self) {
        let seed = self.seed;
        let target_id = self.peers[0].node_id.clone();
        let ts = self.now_ms.saturating_add(100);

        for (node_id, min_v, max_v, with_unknown, count_as_downgrade) in [
            (
                target_id.as_str(),
                V1_BASELINE,
                V3_FOLLOWER_READS_AND_DIST_SQL,
                false,
                true,
            ),
            (
                "rogue-post-ratchet-v2",
                V1_BASELINE,
                V2_DIST_TXN_AND_TOPOLOGY,
                false,
                true,
            ),
            (
                "future-v5-only",
                ClusterProtocolVersion::new(5),
                ClusterProtocolVersion::new(6),
                true,
                false,
            ),
        ] {
            let adv = self.build_adv(node_id, min_v, max_v, with_unknown, ts);
            assert!(
                matches!(
                    self.state.upsert_peer(adv),
                    Err(ProtocolCompatibilityError::UnsupportedVersionRange { .. })
                ),
                "reproduce with SEED={seed}: peer {node_id} [{min_v}, {max_v}] must be rejected \
                 under V4 floor"
            );
            if count_as_downgrade {
                self.downgrade_rejections = self.downgrade_rejections.saturating_add(1);
            }
        }

        // Persisted floor survives control-plane restart.
        let mut rehydrated =
            ClusterProtocolState::with_floor_version(V4_MULTI_RAFT_CHANGEFEED_MERGE)
                .expect("invariant: V4 floor valid");
        let stale_v3 = self.build_adv(
            &target_id,
            V1_BASELINE,
            V3_FOLLOWER_READS_AND_DIST_SQL,
            false,
            self.now_ms,
        );
        assert!(
            rehydrated.upsert_peer(stale_v3).is_err(),
            "reproduce with SEED={seed}: rehydrated V4 floor must reject V3 peer"
        );
        self.downgrade_rejections = self.downgrade_rejections.saturating_add(1);
    }

    fn finish(mut self) -> ProtocolUpgradeSimReport {
        self.digest.mix_u64(self.steps_verified);
        self.digest.mix_u64(self.v4_capability_denials);
        self.digest.mix_u64(self.skew_rejections);
        self.digest.mix_u64(self.downgrade_rejections);
        ProtocolUpgradeSimReport {
            seed: self.seed,
            node_count: self.peers.len(),
            steps_verified: self.steps_verified,
            mixed_v3_v4_steps: self.mixed_v3_v4_steps,
            v4_capability_denials: self.v4_capability_denials,
            v4_capability_activations: self.v4_capability_activations,
            skew_rejections: self.skew_rejections,
            downgrade_rejections: self.downgrade_rejections,
            crash_restart_events: self.crash_restart_events,
            out_of_order_ads: self.out_of_order_ads,
            unknown_capability_ads: self.unknown_capability_ads,
            final_floor_version: self.state.floor_version().as_u32(),
            digest: self.digest.finish(),
        }
    }
}

// ============================================================================
// Suite B: Chaotic Auto-Split / Merge Hysteresis & Keyspace Tiling DST (50 Seeds)
// ============================================================================

/// Deterministic metrics and digest summary for one auto-split/merge DST seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitMergeSimReport {
    pub seed: u64,
    pub node_count: usize,
    pub max_ranges_observed: usize,
    pub final_range_count: usize,
    pub splits_applied: u64,
    pub merges_applied: u64,
    pub cooldown_skips_verified: u64,
    pub failure_backoffs_verified: u64,
    pub draining_guards_verified: u64,
    pub explicit_partition_guards_verified: u64,
    pub tiling_checks: u64,
    pub digest: u64,
}

/// Runs one deterministic chaotic auto-split/merge hysteresis & keyspace-tiling DST seed.
pub fn run_split_merge_seed(seed: u64) -> SplitMergeSimReport {
    AutoSplitMergeSim::new(seed).run()
}

struct AutoSplitMergeSim {
    seed: u64,
    rng: SimRng,
    now_ms: u64,
    nodes: Vec<NodeIdentity>,
    config: AutoSplitMergeConfig,
    planner: AutoSplitMergePlanner,
    catalog: ShardOwnershipCatalog,
    orders_coll: CollectionId,
    locked_coll: CollectionId,
    next_range_id: u64,
    last_cycle_action_ms: BTreeMap<String, u64>,
    expected_backoff_until_ms: BTreeMap<String, u64>,
    max_ranges_observed: usize,
    splits_applied: u64,
    merges_applied: u64,
    cooldown_skips_verified: u64,
    failure_backoffs_verified: u64,
    draining_guards_verified: u64,
    explicit_partition_guards_verified: u64,
    tiling_checks: u64,
    digest: DigestHasher,
}

impl AutoSplitMergeSim {
    fn new(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed ^ 0x5917_3e9e_0002);
        let node_count = rng.gen_usize(3..6);
        let nodes: Vec<NodeIdentity> = (0..node_count)
            .map(|idx| {
                NodeIdentity::from_certificate_subject(format!("CN=sm-node-{idx}"))
                    .expect("invariant: valid CN")
            })
            .collect();

        let config = AutoSplitMergeConfig {
            enabled: true,
            split_bytes_threshold: 256 * 1024 * 1024,
            split_rows_threshold: 250_000,
            split_qps_threshold: 10_000,
            merge_bytes_threshold: 32 * 1024 * 1024,
            merge_rows_threshold: 25_000,
            merge_qps_threshold: 500,
            min_ranges_per_collection: 1,
            max_ranges_per_collection: rng.gen_usize(4..9),
            cooldown_ms: rng.gen_range(10_000..25_001),
            max_actions_per_cycle: rng.gen_usize(1..3),
        };
        let planner =
            AutoSplitMergePlanner::new(config.clone()).expect("invariant: valid split/merge cfg");
        let orders_coll = CollectionId::new("orders").expect("invariant: valid collection");
        let locked_coll = CollectionId::new("locked_parts").expect("invariant: valid collection");
        let catalog = build_initial_split_merge_catalog(&orders_coll, &locked_coll, &nodes);

        Self {
            seed,
            rng,
            now_ms: BASE_SIM_TIME_MS,
            nodes,
            config,
            planner,
            catalog,
            orders_coll,
            locked_coll,
            next_range_id: 2,
            last_cycle_action_ms: BTreeMap::new(),
            expected_backoff_until_ms: BTreeMap::new(),
            max_ranges_observed: 1,
            splits_applied: 0,
            merges_applied: 0,
            cooldown_skips_verified: 0,
            failure_backoffs_verified: 0,
            draining_guards_verified: 0,
            explicit_partition_guards_verified: 0,
            tiling_checks: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn run(mut self) -> SplitMergeSimReport {
        self.verify_all_collections_tiling_and_bounds();
        for cycle in 0..SPLIT_MERGE_CYCLES {
            self.step_cycle(cycle);
        }
        self.finish()
    }

    fn step_cycle(&mut self, cycle: usize) {
        // Mix short steps (inside cooldown) and longer steps (past cooldown).
        let step_ms = if cycle.is_multiple_of(3) {
            self.rng
                .gen_range(1_000..self.config.cooldown_ms.max(2_000))
        } else {
            self.config
                .cooldown_ms
                .saturating_add(self.rng.gen_range(1_000..8_000))
        };
        self.now_ms = self.now_ms.saturating_add(step_ms);

        let (in_deadband, draining_owners, explicit_locked_ids, samples) =
            self.build_cycle_samples(cycle);
        let in_cooldown_before = self.planner.is_in_cooldown("orders", self.now_ms);
        let backoff_until = self
            .expected_backoff_until_ms
            .get("orders")
            .copied()
            .unwrap_or(0);
        let in_backoff = self.now_ms < backoff_until;

        let actions = self.planner.evaluate(self.now_ms, &self.catalog, &samples);

        if in_deadband {
            assert!(
                actions.iter().all(|a| a.collection() != "orders"),
                "reproduce with SEED={}: planner emitted action inside hysteresis deadband at \
                 cycle {cycle}",
                self.seed
            );
        }
        self.assert_action_safety_invariants(
            &actions,
            &draining_owners,
            &explicit_locked_ids,
            in_cooldown_before,
            in_backoff,
        );

        self.execute_actions(cycle, &actions);
        self.verify_all_collections_tiling_and_bounds();
    }

    fn build_cycle_samples(
        &mut self,
        cycle: usize,
    ) -> (
        bool,
        BTreeSet<NodeIdentity>,
        BTreeSet<(String, u64)>,
        Vec<RangeLoadSample>,
    ) {
        let mut draining_owners = BTreeSet::new();
        if cycle >= 8 && self.rng.chance_pct(30) {
            let drain_idx = self.rng.gen_usize(0..self.nodes.len());
            draining_owners.insert(self.nodes[drain_idx].clone());
        }

        let mut explicit_locked_ids = BTreeSet::new();
        explicit_locked_ids.insert(("locked_parts".to_owned(), 100));
        explicit_locked_ids.insert(("locked_parts".to_owned(), 101));

        let orders_meta: Vec<(u64, bool)> = {
            let mut orders_ranges: Vec<&RangeOwnership> =
                self.catalog.ranges_for(&self.orders_coll).collect();
            orders_ranges.sort_by(cmp_range_ownership_ref_by_bounds);
            orders_ranges
                .into_iter()
                .map(|r| (r.range_id().value(), draining_owners.contains(r.owner())))
                .collect()
        };

        // Regime schedule: hot-spot spike -> deadband -> cool-down -> chaotic mixed phases.
        let regime = match cycle {
            0..=27 => 0,  // Hot spikes to drive splits up from 1 range
            28..=37 => 1, // Warm hysteresis deadband (neither split nor merge)
            38..=65 => 2, // Cool-down to drive contiguous merges back down
            _ => self.rng.gen_usize(0..3),
        };

        let hot_target_idx = if orders_meta.is_empty() {
            0
        } else {
            self.rng.gen_usize(0..orders_meta.len())
        };
        let lock_idx = if orders_meta.len() >= 2 && self.rng.chance_pct(25) {
            Some(self.rng.gen_usize(0..orders_meta.len()))
        } else {
            None
        };

        let mut samples = Vec::with_capacity(orders_meta.len() + 2);
        for (idx, (rid, owner_draining)) in orders_meta.into_iter().enumerate() {
            let has_explicit_partition = lock_idx == Some(idx);
            if has_explicit_partition {
                explicit_locked_ids.insert(("orders".to_owned(), rid));
            }
            let (bytes, rows, qps) = self.sample_load_for_regime(regime, idx == hot_target_idx);
            samples.push(RangeLoadSample {
                collection: "orders".to_owned(),
                range_id: rid,
                bytes,
                rows,
                qps,
                owner_draining,
                has_explicit_partition,
            });
        }

        // Permanent cold explicit-partition collection samples.
        for rid in [100u64, 101u64] {
            let owner_draining = self
                .catalog
                .range(&self.locked_coll, RangeId::new(rid))
                .is_some_and(|r| draining_owners.contains(r.owner()));
            samples.push(RangeLoadSample {
                collection: "locked_parts".to_owned(),
                range_id: rid,
                bytes: 512,
                rows: 5,
                qps: 1,
                owner_draining,
                has_explicit_partition: true,
            });
        }
        (regime == 1, draining_owners, explicit_locked_ids, samples)
    }

    fn sample_load_for_regime(&mut self, regime: usize, is_hot_target: bool) -> (u64, u64, u64) {
        match regime {
            0 => {
                if is_hot_target || self.rng.chance_pct(45) {
                    (
                        self.config
                            .split_bytes_threshold
                            .saturating_add(self.rng.gen_range(1..64_000_000)),
                        self.config
                            .split_rows_threshold
                            .saturating_add(self.rng.gen_range(1..50_000)),
                        self.config
                            .split_qps_threshold
                            .saturating_add(self.rng.gen_range(1..15_000)),
                    )
                } else {
                    (
                        self.config.merge_bytes_threshold.saturating_mul(2),
                        self.config.merge_rows_threshold.saturating_mul(2),
                        self.config.merge_qps_threshold.saturating_mul(2),
                    )
                }
            }
            1 => (
                // Strictly inside hysteresis deadband: > merge threshold, < split threshold.
                self.config.merge_bytes_threshold.saturating_mul(2),
                self.config.merge_rows_threshold.saturating_mul(2),
                self.config.merge_qps_threshold.saturating_mul(2),
            ),
            _ => (
                self.rng
                    .gen_range(1_024..self.config.merge_bytes_threshold / 2),
                self.rng.gen_range(10..self.config.merge_rows_threshold / 2),
                self.rng.gen_range(1..self.config.merge_qps_threshold / 2),
            ),
        }
    }

    fn assert_action_safety_invariants(
        &mut self,
        actions: &[SplitMergeAction],
        draining_owners: &BTreeSet<NodeIdentity>,
        explicit_locked_ids: &BTreeSet<(String, u64)>,
        in_cooldown_before: bool,
        in_backoff: bool,
    ) {
        let seed = self.seed;
        assert!(
            actions.len() <= self.config.max_actions_per_cycle,
            "reproduce with SEED={seed}: planner exceeded max_actions_per_cycle"
        );

        let orders_has_actions = actions.iter().any(|a| a.collection() == "orders");
        if in_cooldown_before {
            assert!(
                !orders_has_actions,
                "reproduce with SEED={seed}: planner emitted orders action during cooldown at \
                 now_ms={}",
                self.now_ms
            );
            self.cooldown_skips_verified = self.cooldown_skips_verified.saturating_add(1);
        }
        if in_backoff {
            assert!(
                !orders_has_actions,
                "reproduce with SEED={seed}: planner emitted orders action during failure backoff"
            );
            self.failure_backoffs_verified = self.failure_backoffs_verified.saturating_add(1);
        }

        for action in actions {
            assert_ne!(
                action.collection(),
                "locked_parts",
                "reproduce with SEED={seed}: explicit-partition collection locked_parts must \
                 never be merged or split when cold"
            );
        }
        self.explicit_partition_guards_verified =
            self.explicit_partition_guards_verified.saturating_add(1);

        self.assert_per_action_guards(actions, draining_owners, explicit_locked_ids);
        if !draining_owners.is_empty() {
            self.draining_guards_verified = self.draining_guards_verified.saturating_add(1);
        }
    }

    fn assert_per_action_guards(
        &self,
        actions: &[SplitMergeAction],
        draining_owners: &BTreeSet<NodeIdentity>,
        explicit_locked_ids: &BTreeSet<(String, u64)>,
    ) {
        let seed = self.seed;
        let mut saw_split: BTreeSet<&str> = BTreeSet::new();
        let mut saw_merge: BTreeSet<&str> = BTreeSet::new();
        for action in actions {
            let coll = action.collection();
            if let Some(&prev_ms) = self.last_cycle_action_ms.get(coll) {
                assert!(
                    self.now_ms >= prev_ms.saturating_add(self.config.cooldown_ms),
                    "reproduce with SEED={seed}: thrashing on {coll}: action at {} within \
                     cooldown {} of previous action at {prev_ms}",
                    self.now_ms,
                    self.config.cooldown_ms
                );
            }
            match action {
                SplitMergeAction::Split {
                    collection,
                    range_id,
                    ..
                } => {
                    saw_split.insert(collection.as_str());
                    let coll_id =
                        CollectionId::new(collection).expect("invariant: valid collection");
                    let range = self
                        .catalog
                        .range(&coll_id, RangeId::new(*range_id))
                        .expect("invariant: split target exists in catalog");
                    assert!(
                        !draining_owners.contains(range.owner()),
                        "reproduce with SEED={seed}: planner split range {range_id} owned by \
                         draining node {}",
                        range.owner()
                    );
                }
                SplitMergeAction::Merge {
                    collection,
                    left_range_id,
                    right_range_id,
                    ..
                } => {
                    saw_merge.insert(collection.as_str());
                    assert!(
                        !explicit_locked_ids.contains(&(collection.clone(), *left_range_id))
                            && !explicit_locked_ids
                                .contains(&(collection.clone(), *right_range_id)),
                        "reproduce with SEED={seed}: planner merged explicit-partition range \
                         ({left_range_id}, {right_range_id})"
                    );
                    let coll_id =
                        CollectionId::new(collection).expect("invariant: valid collection");
                    let left = self
                        .catalog
                        .range(&coll_id, RangeId::new(*left_range_id))
                        .expect("invariant: merge left exists");
                    let right = self
                        .catalog
                        .range(&coll_id, RangeId::new(*right_range_id))
                        .expect("invariant: merge right exists");
                    assert!(
                        !draining_owners.contains(left.owner())
                            && !draining_owners.contains(right.owner()),
                        "reproduce with SEED={seed}: planner merged range owned by draining node"
                    );
                }
            }
        }
        for coll in &saw_split {
            assert!(
                !saw_merge.contains(coll),
                "reproduce with SEED={seed}: collection {coll} had both Split and Merge in one \
                 cycle"
            );
        }
    }

    fn record_collection_failure(&mut self, coll: &str) {
        let prev_failures = self.planner.consecutive_failures(coll);
        self.planner.record_failure(coll, self.now_ms);
        let shift = prev_failures.min(4);
        let backoff_ms = self
            .config
            .cooldown_ms
            .max(1)
            .saturating_mul(1_u64 << shift);
        self.expected_backoff_until_ms
            .insert(coll.to_owned(), self.now_ms.saturating_add(backoff_ms));
        self.last_cycle_action_ms
            .insert(coll.to_owned(), self.now_ms);
        self.digest.mix_u64(0xfa11);
    }

    fn execute_actions(&mut self, cycle: usize, actions: &[SplitMergeAction]) {
        if actions.is_empty() {
            return;
        }
        // Inject occasional transient execution failure on cycles immediately followed by a short
        // step (`(cycle + 1) % 3 == 0`) so exponential failure backoff is actively verified.
        if cycle > 6 && cycle % 3 == 2 && self.rng.chance_pct(35) {
            let mut failed_colls: BTreeSet<String> = BTreeSet::new();
            for action in actions {
                failed_colls.insert(action.collection().to_owned());
            }
            for coll in failed_colls {
                self.record_collection_failure(&coll);
            }
            return;
        }

        let mut succeeded_colls: BTreeSet<String> = BTreeSet::new();
        let mut failed_colls: BTreeSet<String> = BTreeSet::new();
        for action in actions {
            match action {
                SplitMergeAction::Split {
                    collection,
                    range_id,
                    ..
                } => {
                    if self.apply_catalog_split(collection, *range_id) {
                        succeeded_colls.insert(collection.clone());
                        self.splits_applied = self.splits_applied.saturating_add(1);
                    } else {
                        failed_colls.insert(collection.clone());
                    }
                }
                SplitMergeAction::Merge {
                    collection,
                    left_range_id,
                    right_range_id,
                    ..
                } => {
                    self.apply_catalog_merge(collection, *left_range_id, *right_range_id);
                    succeeded_colls.insert(collection.clone());
                    self.merges_applied = self.merges_applied.saturating_add(1);
                }
            }
        }
        for coll in &failed_colls {
            self.record_collection_failure(coll);
        }
        for coll in succeeded_colls {
            if !failed_colls.contains(&coll) {
                self.planner.record_success(&coll, self.now_ms);
                self.expected_backoff_until_ms.remove(&coll);
                self.last_cycle_action_ms.insert(coll, self.now_ms);
            }
        }
    }

    fn apply_catalog_split(&mut self, collection: &str, range_id: u64) -> bool {
        let coll_id = CollectionId::new(collection).expect("invariant: valid collection");
        let original = self
            .catalog
            .range(&coll_id, RangeId::new(range_id))
            .expect("invariant: split range exists")
            .clone();
        let Some(split_key) = pick_interior_split_key(original.bounds(), &mut self.rng) else {
            return false;
        };
        let (left_bounds, right_bounds) = original
            .bounds()
            .split_at(&split_key)
            .expect("invariant: chosen interior split key splits bounds");
        let new_rid = self.next_range_id;
        self.next_range_id = self.next_range_id.saturating_add(1);
        let owner_idx = usize::try_from(new_rid % u64::try_from(self.nodes.len()).expect("fits"))
            .expect("invariant: owner index fits usize");
        let right_owner = self.nodes[owner_idx].clone();

        self.catalog
            .apply_update(original.with_bounds(left_bounds))
            .expect("invariant: shrink left range succeeds");
        self.catalog
            .apply_update(RangeOwnership::establish(
                coll_id,
                RangeId::new(new_rid),
                ShardKeyMode::Ordered,
                right_bounds,
                right_owner,
                [],
                PlacementMetadata::with_replication_factor(1),
            ))
            .expect("invariant: create carved right range succeeds");
        self.digest.mix_u64(range_id);
        self.digest.mix_u64(new_rid);
        true
    }

    fn apply_catalog_merge(&mut self, collection: &str, left_rid: u64, right_rid: u64) {
        let coll_id = CollectionId::new(collection).expect("invariant: valid collection");
        let left = self
            .catalog
            .range(&coll_id, RangeId::new(left_rid))
            .expect("invariant: left merge range exists")
            .clone();
        let right = self
            .catalog
            .range(&coll_id, RangeId::new(right_rid))
            .expect("invariant: right merge range exists")
            .clone();
        let merged_bounds = left
            .bounds()
            .merge_adjacent(right.bounds())
            .expect("invariant: planner only emits contiguous adjacent merges");
        let surviving = left.with_merged_bounds(merged_bounds, right.epoch(), right.version());
        self.catalog
            .apply_merge(surviving, right.range_id())
            .expect("invariant: catalog apply_merge succeeds");
        self.digest.mix_u64(left_rid ^ 0x9999);
        self.digest.mix_u64(right_rid);
    }

    fn verify_all_collections_tiling_and_bounds(&mut self) {
        let orders_count = verify_collection_tiling(&self.catalog, &self.orders_coll, self.seed);
        assert!(
            orders_count >= self.config.min_ranges_per_collection
                && orders_count <= self.config.max_ranges_per_collection,
            "reproduce with SEED={}: orders range_count {orders_count} outside [{}, {}]",
            self.seed,
            self.config.min_ranges_per_collection,
            self.config.max_ranges_per_collection
        );
        self.max_ranges_observed = self.max_ranges_observed.max(orders_count);

        let locked_count = verify_collection_tiling(&self.catalog, &self.locked_coll, self.seed);
        assert_eq!(
            locked_count, 2,
            "reproduce with SEED={}: explicit-partition collection locked_parts must remain at 2 \
             ranges",
            self.seed
        );
        self.tiling_checks = self.tiling_checks.saturating_add(1);
    }

    fn finish(mut self) -> SplitMergeSimReport {
        let final_range_count = self.catalog.ranges_for(&self.orders_coll).count();
        self.digest.mix_u64(self.splits_applied);
        self.digest.mix_u64(self.merges_applied);
        self.digest
            .mix_u64(u64::try_from(final_range_count).expect("fits u64"));
        SplitMergeSimReport {
            seed: self.seed,
            node_count: self.nodes.len(),
            max_ranges_observed: self.max_ranges_observed,
            final_range_count,
            splits_applied: self.splits_applied,
            merges_applied: self.merges_applied,
            cooldown_skips_verified: self.cooldown_skips_verified,
            failure_backoffs_verified: self.failure_backoffs_verified,
            draining_guards_verified: self.draining_guards_verified,
            explicit_partition_guards_verified: self.explicit_partition_guards_verified,
            tiling_checks: self.tiling_checks,
            digest: self.digest.finish(),
        }
    }
}

fn build_initial_split_merge_catalog(
    orders_coll: &CollectionId,
    locked_coll: &CollectionId,
    nodes: &[NodeIdentity],
) -> ShardOwnershipCatalog {
    let mut catalog = ShardOwnershipCatalog::new();
    catalog
        .declare_collection(orders_coll.clone(), ShardKeyMode::Ordered)
        .expect("invariant: declare orders");
    catalog
        .apply_update(RangeOwnership::establish(
            orders_coll.clone(),
            RangeId::new(1),
            ShardKeyMode::Ordered,
            RangeBounds::full(),
            nodes[0].clone(),
            [],
            PlacementMetadata::with_replication_factor(1),
        ))
        .expect("invariant: seed full-keyspace orders range");

    catalog
        .declare_collection(locked_coll.clone(), ShardKeyMode::Ordered)
        .expect("invariant: declare locked_parts");
    let mid_key = 32_768_u16.to_be_bytes().to_vec();
    let (left_b, right_b) = RangeBounds::full()
        .split_at(&mid_key)
        .expect("invariant: midpoint split succeeds");
    catalog
        .apply_update(
            RangeOwnership::establish(
                locked_coll.clone(),
                RangeId::new(100),
                ShardKeyMode::Ordered,
                left_b,
                nodes[0].clone(),
                [],
                PlacementMetadata::with_replication_factor(1),
            )
            .with_logical_partition_id("part_west"),
        )
        .expect("invariant: add locked_parts left");
    catalog
        .apply_update(
            RangeOwnership::establish(
                locked_coll.clone(),
                RangeId::new(101),
                ShardKeyMode::Ordered,
                right_b,
                nodes[1 % nodes.len()].clone(),
                [],
                PlacementMetadata::with_replication_factor(1),
            )
            .with_logical_partition_id("part_east"),
        )
        .expect("invariant: add locked_parts right");
    catalog
}

fn bounds_to_u32_interval(bounds: &RangeBounds) -> Option<(u32, u32)> {
    let lo = match bounds.lower() {
        RangeBound::Min => 0u32,
        RangeBound::Key(bytes) if bytes.len() == 2 => {
            u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
        }
        _ => return None,
    };
    let hi = match bounds.upper() {
        RangeBound::Max => KEYSPACE_SLOTS_U32,
        RangeBound::Key(bytes) if bytes.len() == 2 => {
            u32::from(u16::from_be_bytes([bytes[0], bytes[1]]))
        }
        _ => return None,
    };
    (hi > lo).then_some((lo, hi))
}

fn pick_interior_split_key(bounds: &RangeBounds, rng: &mut SimRng) -> Option<Vec<u8>> {
    let (lo, hi) = bounds_to_u32_interval(bounds)?;
    let span = hi.saturating_sub(lo);
    if span <= 4 {
        return None;
    }
    let quarter = (span / 4).max(1);
    let low_pick = lo.saturating_add(quarter);
    let high_pick = hi.saturating_sub(quarter);
    let split_u32 = if high_pick > low_pick {
        let drawn = rng.gen_range(u64::from(low_pick)..u64::from(high_pick));
        u32::try_from(drawn).expect("invariant: drawn split fits u32")
    } else {
        lo.saturating_add(span / 2)
    };
    let split_u16 = u16::try_from(split_u32).expect("invariant: interior split fits u16");
    Some(split_u16.to_be_bytes().to_vec())
}

fn verify_collection_tiling(
    catalog: &ShardOwnershipCatalog,
    coll_id: &CollectionId,
    seed: u64,
) -> usize {
    let mut ranges: Vec<&RangeOwnership> = catalog.ranges_for(coll_id).collect();
    assert!(
        !ranges.is_empty(),
        "reproduce with SEED={seed}: collection {coll_id} has zero ranges"
    );
    ranges.sort_by(cmp_range_ownership_ref_by_bounds);

    assert_eq!(
        ranges[0].bounds().lower(),
        &RangeBound::Min,
        "reproduce with SEED={seed}: collection {coll_id} has leading keyspace gap before {}",
        ranges[0].bounds().lower()
    );
    let last = ranges
        .last()
        .expect("invariant: non-empty ranges has last element");
    assert_eq!(
        last.bounds().upper(),
        &RangeBound::Max,
        "reproduce with SEED={seed}: collection {coll_id} has trailing keyspace gap after {}",
        last.bounds().upper()
    );

    let mut probe_keys: Vec<Vec<u8>> = vec![
        Vec::new(),
        vec![0x00, 0x00],
        vec![0x00, 0x01],
        vec![0x7f, 0xff],
        vec![0x80, 0x00],
        vec![0xff, 0xfe],
        vec![0xff, 0xff],
        vec![0xff, 0xff, 0xff],
    ];
    for step in 0..32u16 {
        probe_keys.push((step * 2_048).to_be_bytes().to_vec());
    }

    for pair in ranges.windows(2) {
        let left = pair[0];
        let right = pair[1];
        assert_eq!(
            left.bounds().upper(),
            right.bounds().lower(),
            "reproduce with SEED={seed}: gap or overlap between {} ({}) and {} ({})",
            left.range_id(),
            left.bounds(),
            right.range_id(),
            right.bounds()
        );
        assert!(
            left.bounds().merge_adjacent(right.bounds()).is_ok(),
            "reproduce with SEED={seed}: adjacent ranges {} and {} failed merge_adjacent",
            left.range_id(),
            right.range_id()
        );
        if let RangeBound::Key(boundary) = right.bounds().lower() {
            probe_keys.push(boundary.clone());
            if boundary.len() == 2 {
                let val = u16::from_be_bytes([boundary[0], boundary[1]]);
                if val > 0 {
                    probe_keys.push((val - 1).to_be_bytes().to_vec());
                }
                if val < u16::MAX {
                    probe_keys.push((val + 1).to_be_bytes().to_vec());
                }
            }
        }
    }

    for key in &probe_keys {
        let matching: Vec<RangeId> = ranges
            .iter()
            .filter(|r| r.bounds().contains(key))
            .map(|r| r.range_id())
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "reproduce with SEED={seed}: probe key {key:02x?} matched {} ranges ({matching:?}) \
             on {coll_id}",
            matching.len()
        );
        let routed = catalog
            .route(coll_id, key)
            .expect("invariant: probe key must route to a range");
        assert_eq!(
            routed.range_id(),
            matching[0],
            "reproduce with SEED={seed}: catalog.route disagreed with linear scan for {key:02x?}"
        );
    }

    ranges.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_rolling_upgrade_100_seeds_capability_and_skew_safety() {
        let mut total_mixed_steps = 0u64;
        let mut total_v4_denials = 0u64;
        let mut total_v4_activations = 0u64;
        let mut total_skew_rejections = 0u64;
        let mut total_downgrade_rejections = 0u64;
        let mut total_crashes = 0u64;
        let mut total_out_of_order = 0u64;
        let mut total_unknown_ads = 0u64;

        for seed in 1..=100 {
            let report = run_protocol_upgrade_seed(seed);
            assert!(
                (3..=7).contains(&report.node_count),
                "reproduce with SEED={seed}: unexpected node_count {}",
                report.node_count
            );
            assert!(
                report.mixed_v3_v4_steps > 0,
                "reproduce with SEED={seed}: expected mixed v3/v4 steps"
            );
            assert!(
                report.v4_capability_denials >= 4,
                "reproduce with SEED={seed}: expected v4 capability denials while v3 present"
            );
            assert!(
                report.v4_capability_activations > 0,
                "reproduce with SEED={seed}: expected v4 activation after full upgrade"
            );
            assert!(
                report.skew_rejections > 0,
                "reproduce with SEED={seed}: expected N-2 skew rejection"
            );
            assert!(
                report.downgrade_rejections >= 6,
                "reproduce with SEED={seed}: expected floor & peer downgrade rejections"
            );
            assert_eq!(report.final_floor_version, 4);

            total_mixed_steps += report.mixed_v3_v4_steps;
            total_v4_denials += report.v4_capability_denials;
            total_v4_activations += report.v4_capability_activations;
            total_skew_rejections += report.skew_rejections;
            total_downgrade_rejections += report.downgrade_rejections;
            total_crashes += report.crash_restart_events;
            total_out_of_order += report.out_of_order_ads;
            total_unknown_ads += report.unknown_capability_ads;
        }

        assert!(total_mixed_steps >= 300);
        assert!(total_v4_denials >= 1_200);
        assert!(total_v4_activations >= 100);
        assert!(total_skew_rejections >= 300);
        assert!(total_downgrade_rejections >= 600);
        assert!(total_crashes > 0);
        assert!(total_out_of_order > 0);
        assert!(total_unknown_ads > 0);
    }

    #[test]
    fn auto_split_merge_50_seeds_keyspace_continuity_and_hysteresis() {
        let mut total_splits = 0u64;
        let mut total_merges = 0u64;
        let mut total_cooldown_skips = 0u64;
        let mut total_failure_backoffs = 0u64;
        let mut total_draining_guards = 0u64;
        let mut total_explicit_guards = 0u64;
        let mut total_tiling_checks = 0u64;

        for seed in 1..=50 {
            let report = run_split_merge_seed(seed);
            assert!(
                report.splits_applied > 0,
                "reproduce with SEED={seed}: expected auto-splits under hot-spot spikes"
            );
            assert!(
                report.merges_applied > 0,
                "reproduce with SEED={seed}: expected auto-merges under cool-down"
            );
            assert!(
                report.max_ranges_observed >= 2,
                "reproduce with SEED={seed}: expected collection to expand past 1 range"
            );
            assert!(
                report.cooldown_skips_verified > 0,
                "reproduce with SEED={seed}: expected cooldown suppression checks"
            );
            assert!(report.draining_guards_verified > 0);
            assert!(report.explicit_partition_guards_verified > 0);
            assert_eq!(
                report.tiling_checks,
                u64::try_from(SPLIT_MERGE_CYCLES + 1).expect("fits u64")
            );

            total_splits += report.splits_applied;
            total_merges += report.merges_applied;
            total_cooldown_skips += report.cooldown_skips_verified;
            total_failure_backoffs += report.failure_backoffs_verified;
            total_draining_guards += report.draining_guards_verified;
            total_explicit_guards += report.explicit_partition_guards_verified;
            total_tiling_checks += report.tiling_checks;
        }

        assert!(total_splits >= 100);
        assert!(total_merges >= 50);
        assert!(total_cooldown_skips >= 50);
        assert!(total_failure_backoffs > 0);
        assert!(total_draining_guards >= 50);
        assert!(total_explicit_guards >= 50 * u64::try_from(SPLIT_MERGE_CYCLES).expect("fits u64"));
        assert!(total_tiling_checks >= 5_000);
    }

    #[test]
    fn protocol_and_split_merge_determinism_check() {
        for seed in [1u64, 17, 42, 99] {
            assert_eq!(
                run_protocol_upgrade_seed(seed),
                run_protocol_upgrade_seed(seed),
                "reproduce with SEED={seed}: protocol upgrade DST must be deterministic"
            );
        }
        for seed in [1u64, 13, 37, 50] {
            assert_eq!(
                run_split_merge_seed(seed),
                run_split_merge_seed(seed),
                "reproduce with SEED={seed}: auto-split/merge DST must be deterministic"
            );
        }
    }
}
