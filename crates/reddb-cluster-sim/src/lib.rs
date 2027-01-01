#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

pub mod clock;
pub mod network;
pub mod rng;
pub mod scenarios;
pub mod sim_changefeed;
pub mod sim_multi_raft;
pub mod sim_online_schema;
pub mod sim_protocol_split_merge;
pub mod sim_wave2;

pub use clock::{NodeClock, SimClock};
pub use network::{Envelope, FaultProfile, NetworkStats, SimNetwork, MAX_INFLIGHT_EVENTS};
pub use rng::SimRng;
pub use scenarios::{
    sim_2pc_atomic_crash_recovery, sim_geo_placement_policy_invariants,
    sim_hlc_causality_and_snapshots, sim_lease_fencing_and_sigstop, HlcSimSummary, LeaseSimSummary,
    PlacementSimSummary, TwoPcSimSummary,
};
pub use sim_changefeed::{run_changefeed_seed, SimChangefeedReport};
pub use sim_multi_raft::{sim_multi_raft_range_groups, MultiRaftSimSummary};
pub use sim_online_schema::{sim_online_schema_change_f1, OnlineSchemaSimSummary};
pub use sim_protocol_split_merge::{
    run_protocol_upgrade_seed, run_split_merge_seed, ProtocolUpgradeSimReport, SplitMergeSimReport,
};
pub use sim_wave2::{
    sim_follower_read_hlc_safe_time, sim_gossip_anti_entropy_convergence,
    sim_topology_split_move_and_reconciler, sim_voter_joint_quorum_and_regional_failover,
    FollowerReadSimSummary, GossipSimSummary, TopologyReconcilerSimSummary,
    VoterFailoverSimSummary,
};
