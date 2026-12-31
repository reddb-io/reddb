pub mod archive_recovery;
pub mod bootstrap_authority;
pub mod commit_resolution;
pub mod control_plane;
pub mod cross_range;
pub mod demand_telemetry;
pub mod dist_txn;
pub mod drain;
pub mod erasure;
pub mod failure_domain;
pub mod hot_mirror_failover;
pub mod identity;
pub mod join;
#[cfg(not(target_family = "wasm"))]
pub mod live_coordinator;
pub mod manual_recovery;
pub mod membership;
pub mod move_range;
pub mod op_dedup;
pub mod ownership;
pub mod ownership_force;
pub mod ownership_lease;
pub mod ownership_transition;
pub mod partitioning;
pub mod placement;
pub mod placement_advisor;
pub mod placement_apply;
pub mod placement_ddl;
pub mod placement_policy;
pub mod placement_reconciler;
pub mod range_causal_wait;
pub mod range_trace;
pub mod regional_failover;
pub mod routing;
pub mod scatter_partial;
pub mod slot;
#[cfg(not(target_family = "wasm"))]
pub mod stateless_router;
pub mod storage_port;
pub mod strict_durability;
pub mod supervisor;
pub mod topology;
#[cfg(not(target_family = "wasm"))]
pub mod topology_stream;
pub mod voter_reconfig;

pub use archive_recovery::{
    recover_archive_replica, ArchiveRecoveryError, ArchiveRecoveryMode, ArchiveRecoveryOutcome,
    ArchiveRecoveryRequest, ArchiveRecoveryRpoEvidence, ArchivedRangeReplica,
    RestoredArchiveReplica, SkippedDataEvidence,
};
pub use bootstrap_authority::{
    authorize as authorize_cluster_bootstrap, authorize_vault_bootstrap,
    authorize_vault_bootstrap_with_owner_proof, authorize_with_owner_proof, is_cluster_shaped,
    plan_vault_bootstrap, AuthBootstrapInput, BootstrapDisposition, SystemRangeOwnerProof,
    VaultBootstrapPlan,
};
pub use commit_resolution::{
    is_local_ack, resolve_commit_policy, resolve_request_commit_policy, CollectionDataModel,
    CommitPolicyResolution, CommitPolicyViolation, FailoverEligibility, GuardrailDisposition,
    HaIntent, ResolutionSource,
};
pub use control_plane::{
    ControlPlaneConsensus, ControlPlaneEntry, ControlPlaneError, ControlPlaneIndex,
    ControlPlaneTerm, DurableVoteState, MembershipChange, OwnershipTransition,
    SingleNodeControlPlane,
};
pub use cross_range::{
    ConsistentReadLeg, ConsistentReadPlan, ConsistentReadReject, ExactClaimPlan, ExactClaimReject,
    GlobalReadWatermark, KeyTarget, PinnedTarget, RangeParticipant, ReadFanout, ReadFanoutBudget,
    ReadFanoutPolicy, ReadFanoutReject, ReadFanoutTrace, ReadLeg, ResolvedTarget,
    WriteTransactionPlan, WriteTransactionReject, WriterParticipation,
};
pub use drain::{
    drain_status, plan_drain, plan_force_remove, run_drain, run_force_remove, DrainBlock,
    DrainBlockReason, DrainOutcome, DrainPlan, DrainStatus, DrainStep, ForceCapability,
    ForceRemoveAudit, ForceRemoveOrder, ForceRemoveOrderError, ForceRemovePlan, ForceRemoveResult,
    ForcedBlock, ForcedPromotion, OwnedHandoff, RemovalRejection, ReplicaEvacuation,
};
pub use erasure::{
    decode_erasure_shards, encode_erasure_shards, ErasureDecodeOutcome, ErasureError, ErasureShard,
};
pub use hot_mirror_failover::{
    execute_hot_mirror_failover, plan_hot_mirror_failover, HotMirrorEpochEvidence,
    HotMirrorFailoverCandidate, HotMirrorFailoverError, HotMirrorFailoverEvidence,
    HotMirrorFailoverPlan, HotMirrorInputs, HotMirrorRangeEvidence, WatermarkOutcome,
};
pub use identity::{
    ClusterVoterIdentity, NodeIdentity, NodeIdentityError, ReplicationPeerIdentity,
};
pub use join::{ControlPlaneSnapshot, JoinGrant, JoinRejection, JoinRequest, SeedAuthority};
#[cfg(not(target_family = "wasm"))]
pub use live_coordinator::{
    parse_cluster_peers, ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo,
    LiveClusterCoordinator, MirrorShipperBackpressureSnapshot, RangeFileBackupOutcome,
    RangeRestoreOutcome, WireRangeArchiveManifest, WireRangeOwnership, WireTieringPolicy,
};
pub use membership::{
    AdmissionOutcome, BaselineAssessment, ClusterId, ClusterIdError, ClusterMember, MemberKind,
    MemberState, MembershipCatalog, RESILIENT_DATA_MEMBER_BASELINE,
};
pub use move_range::{
    classify_move, recover_interrupted_move, split_range, MoveError, MoveKind, MovePhase,
    MoveRange, MoveRecovery, RangeSplit, SplitError, SplitPolicy, SplitSide,
};
pub use ownership::{
    CatalogError, CatalogVersion, CollectionGroupAuthority, CollectionGroupId,
    CollectionGroupIdError, CollectionId, CollectionIdError, HotMirrorCandidate,
    HotMirrorPromotion, HotMirrorPromotionRefusal, OwnershipEpoch, PlacementAuthorityCatalog,
    PlacementAuthorityError, PlacementAuthorityId, PlacementAuthorityIdError, PlacementMetadata,
    RangeBound, RangeBounds, RangeBoundsError, RangeId, RangeOwnership, RangeRole,
    RangeWriteReject, ReplicaRole, ShardKeyMode, ShardOwnershipCatalog, UpdateOutcome,
};
pub use ownership_force::{
    force_transition, EmptyOperatorReason, ForceDenial, ForceFailure, ForceTransitionCapability,
    ForcedTransitionAudit, ForcedTransitionDisposition, ForcedTransitionRequest, OperatorReason,
};
pub use ownership_lease::{
    admit_durable_write, DurableWriteReject, FenceReason, LeaseClockConfigError, LeaseClockSample,
    LeaseFenceRejection, LeasedOwner, OwnerWriteMode, OwnershipLease, OwnershipLeaseClockConfig,
    RangeRequest, SupervisorTerm,
};
pub use ownership_transition::{
    prepare, run_transition, validate_archive_recovery_source, ArchiveRecoveryEvidence,
    ArchiveRecoveryRejection, CatchUpEvidence, CommitWatermark, InvalidCandidateReason,
    PreparedTransition, TransitionError, TransitionKind, TransitionOutcome, TransitionRejection,
    TransitionRequest,
};
pub use placement::{
    AuthorityScopedPlannedMove, AuthorityScopedRebalancePlan, CollectionGroupPlacementAuthority,
    HotspotRange, MemberCapacity, MoveReason, PlacementPolicy, PlacementSignals, PlacementWarning,
    PlannedMove, PlannedReplicaReplacement, RangeLoad, RebalancePlan, WeightedPlacementPlanner,
    NEUTRAL_OPERATOR_WEIGHT,
};
pub use routing::{
    ForwardContext, ForwardCoordinator, ForwardError, ForwardMetadata, ForwardMetricsSnapshot,
    ForwardOutcome, RedirectReason, RequestOperation, RouteDecision, RoutedRequest, RoutingHint,
    RoutingPolicy, DEFAULT_FORWARD_IN_FLIGHT_LIMIT, DEFAULT_FORWARD_PER_HOP_BUDGET_MS,
    DEFAULT_MAX_FORWARD_HOPS, DEFAULT_MAX_FORWARD_PAYLOAD,
};
pub use slot::{
    hash_shard_key_to_range_key, hash_shard_key_to_slot, HashSlot, HashSlotError,
    PRODUCTION_HASH_SLOT_COUNT,
};
#[cfg(not(target_family = "wasm"))]
pub use stateless_router::{
    RoutedPeerTarget, StatelessRouterConfig, StatelessRouterError, StatelessRouterNode,
    WatchTopologyOutcome,
};
pub use storage_port::{RangeCursorPosition, RangeStoragePort, RuntimeStoragePort};
pub use supervisor::{
    BlockedFailover, BlockedReason, ClusterSignals, ClusterSupervisor, FailoverPlan,
    GossipDerivedSignals, GossipMemberSignals, HealthClass, HealthPolicy, HealthScore,
    MemberSignals, PlannedPromotion,
};
pub use topology::{
    ClientTopology, HintOutcome, RefreshOutcome, TopologyAuthority, TopologyRange,
    TopologySnapshot, TopologyUpdate,
};
#[cfg(not(target_family = "wasm"))]
pub use topology_stream::{ListPartitionRoutingTable, TopologyBroadcaster, TopologySnapshotState};
