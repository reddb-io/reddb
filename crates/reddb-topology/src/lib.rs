#![allow(clippy::unwrap_used)]
#![allow(
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::result_large_err,
    clippy::should_implement_trait,
    clippy::new_without_default,
    clippy::enum_variant_names,
    clippy::wrong_self_convention,
    clippy::len_without_is_empty,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

macro_rules! bail_if {
    ($cond:expr, $err:expr $(,)?) => {
        if $cond {
            return Err($err);
        }
    };
}
pub(crate) use bail_if;

pub mod changefeed;
pub mod cross_range;
pub mod demand_telemetry;
pub mod failure_domain;
pub mod identity;
pub mod membership;
pub mod multi_raft;
pub mod online_schema;
pub mod ownership;
pub mod ownership_transition;
pub mod partitioning;
pub mod placement;
pub mod placement_advisor;
pub mod placement_apply;
pub mod placement_ddl;
pub mod placement_policy;
pub mod protocol_version;
pub mod range_trace;
pub mod routing;
pub mod slot;
pub mod split_merge;
pub mod topology;

pub use changefeed::{
    compute_global_resolved_hlc, reconcile_range_merge, reconcile_range_split, ChangefeedEnvelope,
    ChangefeedEventKind, ChangefeedHlc, ChangefeedJob, ChangefeedJobStatus, ChangefeedSinkKind,
    ChangefeedSpec, RangeChangefeedCursor, ResolvedTimestampTracker,
    DEFAULT_CHANGEFEED_MAX_BATCH_ROWS, DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
    MAX_CHANGEFEED_BATCH_ROWS, MAX_CHANGEFEED_RESOLVED_INTERVAL_MS,
    MIN_CHANGEFEED_RESOLVED_INTERVAL_MS,
};
pub use cross_range::{
    ConsistentReadLeg, ConsistentReadPlan, ConsistentReadReject, ExactClaimPlan, ExactClaimReject,
    GlobalReadWatermark, KeyTarget, PinnedTarget, RangeParticipant, ReadFanout, ReadFanoutBudget,
    ReadFanoutPolicy, ReadFanoutReject, ReadFanoutTrace, ReadLeg, ResolvedTarget,
    WriteTransactionPlan, WriteTransactionReject, WriterParticipation,
};
pub use identity::{
    ClusterVoterIdentity, NodeIdentity, NodeIdentityError, ReplicationPeerIdentity,
};
pub use membership::{
    AdmissionOutcome, BaselineAssessment, ClusterId, ClusterIdError, ClusterMember, MemberKind,
    MemberState, MembershipCatalog, RESILIENT_DATA_MEMBER_BASELINE,
};
pub use multi_raft::{
    JointVoterSet, MultiRaftError, MultiRaftRouter, RaftRole, RangeGroupId, RangeGroupSplitPlan,
    RangeLogEntry, RangeRaftCommand, RangeRaftMessage, RangeRaftOutbox, RangeRaftPersistentState,
    RangeRaftReplica,
};
pub use online_schema::{
    compute_lease_barrier_deadline_ms, lease_barrier_satisfied, next_add_state, next_drop_state,
    next_rollback_state, verify_f1_two_version_invariant, F1InvariantViolation,
    RangeBackfillCheckpoint, SchemaChangeDirection, SchemaChangeJob, SchemaChangeJobStatus,
    SchemaChangeKind, SchemaElementState,
};
pub use ownership::{
    CatalogError, CatalogVersion, CollectionGroupAuthority, CollectionGroupId,
    CollectionGroupIdError, CollectionId, CollectionIdError, HotMirrorCandidate,
    HotMirrorPromotion, HotMirrorPromotionRefusal, OwnershipEpoch, PlacementAuthorityCatalog,
    PlacementAuthorityError, PlacementAuthorityId, PlacementAuthorityIdError, PlacementMetadata,
    RangeBound, RangeBounds, RangeBoundsError, RangeId, RangeOwnership, RangeRole,
    RangeWriteReject, ReplicaRole, ShardKeyMode, ShardOwnershipCatalog, UpdateOutcome,
};
pub use ownership_transition::{
    prepare, run_transition, validate_archive_recovery_source, ArchiveRecoveryEvidence,
    ArchiveRecoveryRejection, CatchUpEvidence, CommitWatermark, InvalidCandidateReason,
    PreparedTransition, TransitionError, TransitionKind, TransitionOutcome, TransitionRejection,
    TransitionRequest,
};
pub use placement::{
    classify_move, AuthorityScopedPlannedMove, AuthorityScopedRebalancePlan,
    CollectionGroupPlacementAuthority, HotspotRange, MemberCapacity, MoveKind, MoveReason,
    PlacementPolicy, PlacementSignals, PlacementWarning, PlannedMove, PlannedReplicaReplacement,
    RangeLoad, RebalancePlan, SplitPolicy, WeightedPlacementPlanner, NEUTRAL_OPERATOR_WEIGHT,
};
pub use protocol_version::{
    capabilities_for_version, ClusterCapability, ClusterProtocolState, ClusterProtocolVersion,
    NodeProtocolAdvertisement, ProtocolClusterSummary, ProtocolCompatibilityError,
    ALL_KNOWN_CAPABILITIES, CURRENT_CLUSTER_PROTOCOL_VERSION,
    MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION, V1_BASELINE, V2_DIST_TXN_AND_TOPOLOGY,
    V3_FOLLOWER_READS_AND_DIST_SQL, V4_MULTI_RAFT_CHANGEFEED_MERGE,
};
pub use routing::{
    ForwardContext, ForwardCoordinator, ForwardError, ForwardMetadata, ForwardMetricsSnapshot,
    ForwardOutcome, RedirectReason, RequestOperation, RouteDecision, RoutedRequest, RoutingHint,
    RoutingPolicy, DEFAULT_FORWARD_IN_FLIGHT_LIMIT, DEFAULT_FORWARD_PER_HOP_BUDGET_MS,
    DEFAULT_MAX_FORWARD_HOPS, DEFAULT_MAX_FORWARD_PAYLOAD,
};
pub use slot::{
    hash_shard_key_to_range_key, hash_shard_key_to_slot, HashSlot, HashSlotError,
    HASH_SLOT_GOLDEN_VECTORS, PRODUCTION_HASH_SLOT_COUNT,
};
pub use split_merge::{
    AutoSplitMergeConfig, AutoSplitMergePlanner, RangeLoadSample, SplitMergeAction,
};
pub use topology::{
    CatalogVersionSignal, ClientTopology, HintOutcome, RefreshOutcome, TopologyAuthority,
    TopologyRange, TopologySnapshot, TopologyUpdate,
};
