pub mod bookmark;
pub mod cascade;
pub mod cdc;
pub mod commit_policy;
pub mod commit_resolution;
pub mod commit_waiter;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod control_plane;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod dst;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod election;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod failover;
pub mod fence;
pub mod flow_control;
pub mod lease;
pub mod logical;
pub mod lsn_wait;
pub(crate) mod metadata;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod mirror_shipper;
pub mod primary;
pub mod quorum;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod reconnect;
pub mod replica;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod request_auth;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod rollback;
pub mod scheduler;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod signal_plane;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod supervisor;
pub mod swap_db;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod topology_advertiser;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod witness;

pub const DEFAULT_REPLICA_TIMEOUT_MS: u128 = 5_000;

pub use bookmark::{BookmarkDecodeError, CausalBookmark};
pub use cascade::{
    plan_upstream, CascadeRefusal, CascadeRelay, CascadeUpstream, DownstreamSlot, ReplicaClass,
    UpstreamChoice,
};
pub use commit_policy::CommitPolicy;
pub use commit_waiter::{AwaitOutcome, CommitWaiter};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use control_plane::{
    ControlPlaneConsensus, ControlPlaneEntry, ControlPlaneEntryKind, ControlPlaneLogIndex,
    ControlPlanePayload, ControlPlaneRole, DurableControlPlane, MemberId, ProposeRefusal,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use election::{
    quorum_threshold, randomized_election_timeout, ElectionCoordinator, ElectionOutcome,
    ElectionRequest, ElectionTransport, FileLastVoteStore, LastVote, LastVoteError, LastVoteStore,
    Member, MemberKind, MemoryLastVoteStore, RefusalReason, VoteDecision, VoteRequest, Voter,
    VotingState,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use failover::{
    FailoverCoordinator, FailoverError, FailoverMode, FailoverNode, FailoverOutcome,
    FailoverRequest, FailoverTransport, NodeRole, RoleAssignment,
};
pub use fence::{
    term_is_stale, FenceBoundary, FenceVerdict, FileTermStore, MemoryTermStore, StaleTermFenced,
    StaleTermRejection, StreamHandshake, TermFence, TermStore, TermStoreError,
};
pub use flow_control::{Admission, FlowController};
pub use lease::{LeaseError, LeaseStore, WriterLease};
pub use lsn_wait::{LsnWaitRegistry, LsnWatermark, WaitParkOutcome};
pub use quorum::{QuorumConfig, QuorumCoordinator, QuorumError};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use rollback::{
    DivergentTail, RollbackCoordinator, RollbackError, RollbackEvent, RollbackOutcome,
    RollbackPlan, RollbackRequest, RollbackTransport, TailRecord,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use signal_plane::{
    CatalogVersionHint, IntraClusterSignalBus, LivenessObservation, LivenessStatus, LoadBucket,
    LoadMetricSample, MemberHealthInput, ReceivedSignal, SharedSignalTransport, SignalFrame,
    SignalPlane, SignalPlaneLimits, SignalPlaneMessage, SignalPlaneMetrics, SignalPlaneSchedule,
    SignalTransportError, SimulatedSignalPlane, TopologyHint, TransportSignalPlane,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use supervisor::{parse_supervisor_peers, SupervisorConfig, SupervisorNode, SupervisorPeer};
pub use swap_db::{RebootstrapInProgress, SwapDb};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use topology_advertiser::{
    LagConfig, TopologyAdvertiser, TopologyAuthGate, TOPOLOGY_READ_CAPABILITY,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use witness::{RuntimeProfile, WitnessSupervisor};

pub const DEFAULT_REPLICATION_TERM: u64 = reddb_wire::replication::DEFAULT_REPLICATION_TERM;
pub const DEFAULT_SLOT_RETENTION_MAX_LAG_LSN: u64 = 100_000;
pub const DEFAULT_SLOT_IDLE_TIMEOUT_MS: u64 = 86_400_000;
pub const SHIPPED_FAILOVER_PROFILES: [FailoverProfile; 3] = [
    FailoverProfile::CONSERVATIVE,
    FailoverProfile::BALANCED,
    FailoverProfile::AGGRESSIVE,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailoverProfileName {
    Conservative,
    Balanced,
    Aggressive,
    Custom,
}

impl FailoverProfileName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Conservative => "conservative",
            Self::Balanced => "balanced",
            Self::Aggressive => "aggressive",
            Self::Custom => "custom",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailoverProfile {
    pub name: FailoverProfileName,
    pub lease_window_ms: u64,
    pub member_health_score_threshold: u8,
    pub promotion_grace_ms: u64,
    pub max_clock_drift_ms: u64,
}

impl FailoverProfile {
    pub const CONSERVATIVE: Self = Self {
        name: FailoverProfileName::Conservative,
        lease_window_ms: 60_000,
        member_health_score_threshold: 90,
        promotion_grace_ms: 30_000,
        max_clock_drift_ms: 5_000,
    };
    pub const BALANCED: Self = Self {
        name: FailoverProfileName::Balanced,
        lease_window_ms: 30_000,
        member_health_score_threshold: 75,
        promotion_grace_ms: 10_000,
        max_clock_drift_ms: 5_000,
    };
    pub const AGGRESSIVE: Self = Self {
        name: FailoverProfileName::Aggressive,
        lease_window_ms: 15_000,
        member_health_score_threshold: 60,
        promotion_grace_ms: 5_000,
        max_clock_drift_ms: 2_000,
    };
    pub const fn shipped() -> &'static [Self] {
        &SHIPPED_FAILOVER_PROFILES
    }
    pub const fn name_str(self) -> &'static str {
        self.name.as_str()
    }
    pub fn validate(self) -> Result<Self, String> {
        crate::bail_if!(
            self.lease_window_ms == 0,
            "failover profile lease_window_ms must be positive".to_string()
        );
        crate::bail_if!(
            self.member_health_score_threshold > 100,
            "failover profile member_health_score_threshold must be <= 100".to_string()
        );
        crate::bail_if!(
            self.promotion_grace_ms >= self.lease_window_ms,
            "failover profile promotion_grace_ms must be smaller than lease_window_ms".to_string()
        );
        let safety_margin_ms = self.lease_window_ms - self.promotion_grace_ms;
        crate::bail_if!(safety_margin_ms < self.max_clock_drift_ms, format!(
                "failover profile lease safety margin {safety_margin_ms}ms is below configured max clock drift {}ms",
                self.max_clock_drift_ms
            ));
        Ok(self)
    }
    pub const fn lease_safety_margin_ms(self) -> u64 {
        self.lease_window_ms - self.promotion_grace_ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shipped_failover_profiles_satisfy_lease_safety_validation() {
        for profile in FailoverProfile::shipped() {
            profile.validate().expect(profile.name_str());
            assert!(
                profile.lease_safety_margin_ms() >= profile.max_clock_drift_ms,
                "{}",
                profile.name_str()
            );
        }
    }
    #[test]
    fn failover_profile_rejects_margin_below_configured_clock_drift() {
        let invalid = FailoverProfile {
            name: FailoverProfileName::Custom,
            lease_window_ms: 1_000,
            member_health_score_threshold: 80,
            promotion_grace_ms: 900,
            max_clock_drift_ms: 200,
        };
        let err = invalid.validate().expect_err("profile must be rejected");
        assert!(err.contains("lease safety margin"));
        assert!(err.contains("max clock drift"));
    }
    #[test]
    fn runtime_open_rejects_invalid_failover_profile() {
        let invalid = FailoverProfile {
            name: FailoverProfileName::Custom,
            lease_window_ms: 1_000,
            member_health_score_threshold: 80,
            promotion_grace_ms: 900,
            max_clock_drift_ms: 200,
        };
        let options = crate::RedDBOptions::in_memory()
            .with_replication(ReplicationConfig::primary().with_failover_profile(invalid));
        let err = match crate::RedDBRuntime::with_options(options) {
            Ok(_) => panic!(),
            Err(err) => err,
        };
        assert!(err.to_string().contains("invalid config"));
        assert!(err.to_string().contains("lease safety margin"));
    }
    #[test]
    fn changing_failover_profile_updates_active_profile() {
        let mut config = ReplicationConfig::primary();
        config
            .change_failover_profile(FailoverProfile::AGGRESSIVE, "test")
            .expect("");
        assert_eq!(
            config.failover_profile.name,
            FailoverProfileName::Aggressive
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ReplicationRole {
    #[default]
    Standalone,
    Primary,
    Replica {
        primary_addr: String,
    },
}

#[derive(Debug, Clone)]
pub struct ReplicationConfig {
    pub role: ReplicationRole,
    pub term: u64,
    pub poll_interval_ms: u64,
    pub max_batch_size: usize,
    pub region: String,
    pub quorum: QuorumConfig,
    pub slot_retention_max_lag_lsn: u64,
    pub slot_idle_timeout_ms: u64,
    pub replica_class: ReplicaClass,
    pub cascade_from: Option<CascadeUpstream>,
    pub failover_profile: FailoverProfile,
}

impl ReplicationConfig {
    pub fn standalone() -> Self {
        Self {
            role: ReplicationRole::Standalone,
            term: DEFAULT_REPLICATION_TERM,
            poll_interval_ms: 100,
            max_batch_size: 1000,
            region: "local".into(),
            quorum: QuorumConfig::async_commit(),
            slot_retention_max_lag_lsn: DEFAULT_SLOT_RETENTION_MAX_LAG_LSN,
            slot_idle_timeout_ms: DEFAULT_SLOT_IDLE_TIMEOUT_MS,
            replica_class: ReplicaClass::Voting,
            cascade_from: None,
            failover_profile: FailoverProfile::BALANCED,
        }
    }
    pub fn primary() -> Self {
        Self {
            role: ReplicationRole::Primary,
            term: DEFAULT_REPLICATION_TERM,
            poll_interval_ms: 100,
            max_batch_size: 1000,
            region: "local".into(),
            quorum: QuorumConfig::async_commit(),
            slot_retention_max_lag_lsn: DEFAULT_SLOT_RETENTION_MAX_LAG_LSN,
            slot_idle_timeout_ms: DEFAULT_SLOT_IDLE_TIMEOUT_MS,
            replica_class: ReplicaClass::Voting,
            cascade_from: None,
            failover_profile: FailoverProfile::BALANCED,
        }
    }
    pub fn replica(primary_addr: impl Into<String>) -> Self {
        Self {
            role: ReplicationRole::Replica {
                primary_addr: primary_addr.into(),
            },
            term: DEFAULT_REPLICATION_TERM,
            poll_interval_ms: 100,
            max_batch_size: 1000,
            region: "local".into(),
            quorum: QuorumConfig::async_commit(),
            slot_retention_max_lag_lsn: DEFAULT_SLOT_RETENTION_MAX_LAG_LSN,
            slot_idle_timeout_ms: DEFAULT_SLOT_IDLE_TIMEOUT_MS,
            replica_class: ReplicaClass::Voting,
            cascade_from: None,
            failover_profile: FailoverProfile::BALANCED,
        }
    }
    pub fn with_quorum(mut self, quorum: QuorumConfig) -> Self {
        self.quorum = quorum;
        self
    }
    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }
    pub fn with_term(mut self, term: u64) -> Self {
        self.term = term;
        self
    }
    pub fn with_slot_retention_max_lag_lsn(mut self, max_lag_lsn: u64) -> Self {
        self.slot_retention_max_lag_lsn = max_lag_lsn;
        self
    }
    pub fn with_slot_idle_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.slot_idle_timeout_ms = timeout_ms;
        self
    }
    pub fn with_failover_profile(mut self, profile: FailoverProfile) -> Self {
        self.failover_profile = profile;
        self
    }
    pub fn validate_failover_profile(&self) -> Result<(), String> {
        self.failover_profile.validate().map(|_| ())
    }
    pub fn change_failover_profile(
        &mut self,
        profile: FailoverProfile,
        changed_by: impl Into<String>,
    ) -> Result<(), String> {
        let profile = profile.validate()?;
        let old_profile = self.failover_profile.name_str().to_string();
        self.failover_profile = profile;
        crate::telemetry::operator_event::OperatorEvent::FailoverProfileChanged {
            old_profile,
            new_profile: profile.name_str().to_string(),
            changed_by: changed_by.into(),
        }
        .emit_global();
        Ok(())
    }
    pub fn with_replica_class(mut self, class: ReplicaClass) -> Self {
        self.replica_class = class;
        self
    }
    pub fn cascading_from(mut self, node_id: impl Into<String>, addr: impl Into<String>) -> Self {
        self.replica_class = ReplicaClass::AsyncReadReplica;
        self.cascade_from = Some(CascadeUpstream::new(node_id, addr));
        self
    }
    pub fn resolved_upstream(
        &self,
        self_node_id: &str,
    ) -> (UpstreamChoice, Option<CascadeRefusal>) {
        plan_upstream(self_node_id, self.replica_class, self.cascade_from.as_ref())
    }
}
