#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

pub mod clock;
pub mod network;
pub mod rng;
pub mod scenarios;

pub use clock::{NodeClock, SimClock};
pub use network::{Envelope, FaultProfile, NetworkStats, SimNetwork, MAX_INFLIGHT_EVENTS};
pub use rng::SimRng;
pub use scenarios::{
    sim_2pc_atomic_crash_recovery, sim_geo_placement_policy_invariants,
    sim_hlc_causality_and_snapshots, sim_lease_fencing_and_sigstop, HlcSimSummary, LeaseSimSummary,
    PlacementSimSummary, TwoPcSimSummary,
};
