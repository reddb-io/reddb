pub mod archive_recovery;
pub mod bootstrap_authority;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod changefeed;
#[cfg(not(all(feature = "server", not(target_family = "wasm"))))]
pub use reddb_topology::changefeed;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod cluster_backup;
pub use crate::replication::commit_resolution;
pub mod control_plane;
pub use reddb_topology::cross_range;
pub use reddb_topology::demand_telemetry;
pub mod dist_txn;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod distributed_join;
pub mod drain;
pub mod erasure;
pub use reddb_topology::failure_domain;
pub mod follower_read;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod gossip_loop;
pub mod hot_mirror_failover;
pub use reddb_topology::identity;
pub mod join;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod live_coordinator;
pub mod manual_recovery;
pub use reddb_topology::membership;
pub mod move_range;
pub use reddb_topology::multi_raft;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod multi_raft_runtime;
pub use reddb_topology::online_schema;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod online_schema_change;
pub mod op_dedup;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod op_dedup_store;
pub use reddb_topology::ownership;
pub mod ownership_force;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(crate) mod ownership_gate;
pub mod ownership_lease;
pub use reddb_topology::ownership_transition;
pub use reddb_topology::partitioning;
pub use reddb_topology::placement;
pub use reddb_topology::placement_advisor;
pub use reddb_topology::placement_apply;
pub use reddb_topology::placement_ddl;
pub use reddb_topology::placement_policy;
pub mod placement_reconciler;
pub use reddb_topology::protocol_version;
pub mod range_causal_wait;
pub use reddb_topology::range_trace;
pub mod regional_failover;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod router_pgwire;
pub use reddb_topology::routing;
pub mod scatter_partial;
pub use reddb_topology::slot;
pub use reddb_topology::split_merge;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub mod stateless_router;
pub mod storage_port;
pub mod strict_durability;
pub mod supervisor;
pub use reddb_topology::topology;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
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
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use changefeed::{
    changefeed_to_hlc, decode_changefeed_admin_reply, decode_changefeed_admin_rpc,
    decode_changefeed_scan_reply, decode_changefeed_scan_request, encode_changefeed_admin_reply,
    encode_changefeed_admin_rpc, encode_changefeed_scan_reply, encode_changefeed_scan_request,
    hlc_to_changefeed, ChangefeedAdminRpc, ChangefeedAdminRpcReply, ChangefeedCatalogEvent,
    ChangefeedControlError, ChangefeedMetrics, ChangefeedMetricsSnapshot, ChangefeedScanRangeReply,
    ChangefeedScanRangeRequest, ChangefeedScannedChange, ChangefeedSinkDispatcher,
    ChangefeedStepOutcome, ClusterChangefeedHost, ClusterChangefeedManager, NdjsonFileSink,
    WebhookSink, CHANGEFEED_ADMIN_REPLY_COLUMN, CHANGEFEED_SCAN_REPLY_COLUMN,
    DEFAULT_POLL_BUFFER_CAPACITY, DEFAULT_POLL_EVENTS_LIMIT, DEFAULT_WEBHOOK_TIMEOUT_MS,
    INTERNAL_CHANGEFEED_ADMIN_PREFIX, INTERNAL_CHANGEFEED_SCAN_PREFIX,
    MAX_RETAINED_CHANGEFEED_JOBS,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use cluster_backup::{
    ClusterBackupCatalogRange, ClusterBackupDdl, ClusterBackupInspectOutcome,
    ClusterBackupManifest, ClusterBackupManifestEnvelope, ClusterBackupOutcome,
    ClusterBackupRangeFile, ClusterRestoreOptions, ClusterRestoreOutcome, ClusterRestoreRequest,
    PartitionBackupEntry, WireHlcTimestamp, CLUSTER_BACKUP_FORMAT_VERSION, ENV_CLUSTER_BACKUP_ROOT,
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
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use distributed_join::{
    decode_join_fragment_reply, decode_join_fragment_rpc, encode_join_fragment_reply,
    encode_join_fragment_rpc, execute_distributed_join, execute_distributed_join_plan,
    handle_local_join_fragment, plan_distributed_join, shuffle_partition_for_keys, BoxJoinFuture,
    ColocatedRangePair, DistributedJoinConfig, DistributedJoinFragmentReply,
    DistributedJoinFragmentRequest, DistributedJoinHost, DistributedJoinMetrics,
    DistributedJoinMetricsSnapshot, DistributedJoinPlan, JoinAggFunc, JoinAggItem,
    JoinAggOutputCol, JoinAggPlan, JoinArithOp, JoinFieldRef, JoinKeyPair, JoinOrderItem,
    JoinPredicate, JoinProjectionCol, JoinRangeTarget, JoinSide, JoinSliceSpec, JoinStrategy,
    JoinTableSpec, JoinTopNPlan, JoinValueExpr, LocalRangeScanner, PartialAggBatch,
    PartialAggGroup, PartialAggState, WireJoinValue, WireRow, WireRowBatch,
    DEFAULT_SHUFFLE_PARTITIONS, INTERNAL_DIST_JOIN_PREFIX, MAX_BROADCAST_BYTES, MAX_BROADCAST_ROWS,
    MAX_DIST_JOIN_RPC_BYTES, MAX_JOIN_MATERIALIZED_ROWS, MAX_SHUFFLE_PARTITIONS,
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
pub use join::{ControlPlaneSnapshot, JoinGrant, JoinRejection, JoinRequest, SeedAuthority};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use live_coordinator::{
    parse_cluster_peers, ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo,
    LiveClusterCoordinator, MirrorShipperBackpressureSnapshot, RangeFileBackupOutcome,
    RangeRestoreOutcome, WireRangeArchiveManifest, WireRangeOwnership, WireTieringPolicy,
};
pub use move_range::{
    classify_move, merge_ranges, recover_interrupted_move, split_range, MoveError, MoveKind,
    MovePhase, MoveRange, MoveRangeError, MoveRecovery, RangeMerge, RangeSplit, SplitError,
    SplitPolicy, SplitSide,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use multi_raft_runtime::{
    normalize_multi_raft_endpoint, raft_role_as_str, FsRangeRaftStore, GrpcMultiRaftTransport,
    InMemoryMultiRaftTransport, InMemoryRangeRaftStore, MultiRaftEngine, MultiRaftMetrics,
    MultiRaftMetricsSnapshot, MultiRaftRuntimeConfig, MultiRaftTransport, NoopRangeRaftApplySink,
    PeerAddrResolver, RangeGroupStatusSnapshot, RangeRaftApplySink, RangeRaftStateStore,
    DEFAULT_MULTI_RAFT_ELECTION_TIMEOUT_MS, DEFAULT_MULTI_RAFT_HEARTBEAT_INTERVAL_MS,
    DEFAULT_MULTI_RAFT_PROPOSAL_TIMEOUT_MS, DEFAULT_MULTI_RAFT_TICK_INTERVAL_MS,
    ENV_MULTI_RAFT_ENABLED, MAX_RAFT_BATCH_MESSAGES,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use online_schema_change::{
    decode_backfill_chunk_reply, decode_backfill_chunk_request, decode_phase_sync_request,
    encode_backfill_chunk_reply, encode_backfill_chunk_request, encode_phase_sync_request,
    CancelJobError, OnlineSchemaChangeHost, OnlineSchemaChangeManager, OnlineSchemaChangeMetrics,
    OnlineSchemaChangeMetricsSnapshot, SchemaChangeBackfillChunkReply,
    SchemaChangeBackfillChunkRequest, SchemaChangeCatalogEvent, SchemaChangePhaseSyncRequest,
    StepOutcome, DEFAULT_BACKFILL_CHUNK_SIZE, INTERNAL_SCHEMA_CHANGE_BACKFILL_PREFIX,
    INTERNAL_SCHEMA_CHANGE_SYNC_PREFIX, MAX_RETAINED_SCHEMA_JOBS,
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
pub use reddb_topology::changefeed::{
    compute_global_resolved_hlc, reconcile_range_merge, reconcile_range_split, ChangefeedEnvelope,
    ChangefeedEventKind, ChangefeedHlc, ChangefeedJob, ChangefeedJobStatus, ChangefeedSinkKind,
    ChangefeedSpec, RangeChangefeedCursor, ResolvedTimestampTracker,
    DEFAULT_CHANGEFEED_MAX_BATCH_ROWS, DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
    MAX_CHANGEFEED_BATCH_ROWS, MAX_CHANGEFEED_RESOLVED_INTERVAL_MS,
    MIN_CHANGEFEED_RESOLVED_INTERVAL_MS,
};
pub use reddb_topology::cross_range::{
    ConsistentReadLeg, ConsistentReadPlan, ConsistentReadReject, ExactClaimPlan, ExactClaimReject,
    GlobalReadWatermark, KeyTarget, PinnedTarget, RangeParticipant, ReadFanout, ReadFanoutBudget,
    ReadFanoutPolicy, ReadFanoutReject, ReadFanoutTrace, ReadLeg, ResolvedTarget,
    WriteTransactionPlan, WriteTransactionReject, WriterParticipation,
};
pub use reddb_topology::identity::{
    ClusterVoterIdentity, NodeIdentity, NodeIdentityError, ReplicationPeerIdentity,
};
pub use reddb_topology::membership::{
    AdmissionOutcome, BaselineAssessment, ClusterId, ClusterIdError, ClusterMember, MemberKind,
    MemberState, MembershipCatalog, RESILIENT_DATA_MEMBER_BASELINE,
};
pub use reddb_topology::online_schema::{
    compute_lease_barrier_deadline_ms, lease_barrier_satisfied, next_add_state, next_drop_state,
    next_rollback_state, verify_f1_two_version_invariant, F1InvariantViolation,
    RangeBackfillCheckpoint, SchemaChangeDirection, SchemaChangeJob, SchemaChangeJobStatus,
    SchemaChangeKind, SchemaElementState,
};
pub use reddb_topology::ownership::{
    CatalogError, CatalogVersion, CollectionGroupAuthority, CollectionGroupId,
    CollectionGroupIdError, CollectionId, CollectionIdError, HotMirrorCandidate,
    HotMirrorPromotion, HotMirrorPromotionRefusal, OwnershipEpoch, PlacementAuthorityCatalog,
    PlacementAuthorityError, PlacementAuthorityId, PlacementAuthorityIdError, PlacementMetadata,
    RangeBound, RangeBounds, RangeBoundsError, RangeId, RangeOwnership, RangeRole,
    RangeWriteReject, ReplicaRole, ShardKeyMode, ShardOwnershipCatalog, UpdateOutcome,
};
pub use reddb_topology::ownership_transition::{
    prepare, run_transition, validate_archive_recovery_source, ArchiveRecoveryEvidence,
    ArchiveRecoveryRejection, CatchUpEvidence, CommitWatermark, InvalidCandidateReason,
    PreparedTransition, TransitionError, TransitionKind, TransitionOutcome, TransitionRejection,
    TransitionRequest,
};
pub use reddb_topology::placement::{
    AuthorityScopedPlannedMove, AuthorityScopedRebalancePlan, CollectionGroupPlacementAuthority,
    HotspotRange, MemberCapacity, MoveReason, PlacementPolicy, PlacementSignals, PlacementWarning,
    PlannedMove, PlannedReplicaReplacement, RangeLoad, RebalancePlan, WeightedPlacementPlanner,
    NEUTRAL_OPERATOR_WEIGHT,
};
pub use reddb_topology::protocol_version::{
    capabilities_for_version, ClusterCapability, ClusterProtocolState, ClusterProtocolVersion,
    NodeProtocolAdvertisement, ProtocolClusterSummary, ProtocolCompatibilityError,
    ALL_KNOWN_CAPABILITIES, CURRENT_CLUSTER_PROTOCOL_VERSION,
    MIN_SUPPORTED_CLUSTER_PROTOCOL_VERSION, V1_BASELINE, V2_DIST_TXN_AND_TOPOLOGY,
    V3_FOLLOWER_READS_AND_DIST_SQL, V4_MULTI_RAFT_CHANGEFEED_MERGE,
};
pub use reddb_topology::routing::{
    ForwardContext, ForwardCoordinator, ForwardError, ForwardMetadata, ForwardMetricsSnapshot,
    ForwardOutcome, RedirectReason, RequestOperation, RouteDecision, RoutedRequest, RoutingHint,
    RoutingPolicy, DEFAULT_FORWARD_IN_FLIGHT_LIMIT, DEFAULT_FORWARD_PER_HOP_BUDGET_MS,
    DEFAULT_MAX_FORWARD_HOPS, DEFAULT_MAX_FORWARD_PAYLOAD,
};
pub use reddb_topology::slot::{
    hash_shard_key_to_range_key, hash_shard_key_to_slot, HashSlot, HashSlotError,
    PRODUCTION_HASH_SLOT_COUNT,
};
pub use reddb_topology::split_merge::{
    AutoSplitMergeConfig, AutoSplitMergePlanner, RangeLoadSample, SplitMergeAction,
};
pub use reddb_topology::topology::{
    ClientTopology, HintOutcome, RefreshOutcome, TopologyAuthority, TopologyRange,
    TopologySnapshot, TopologyUpdate,
};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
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
#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub use topology_stream::{ListPartitionRoutingTable, TopologyBroadcaster, TopologySnapshotState};

const _: () = assert!(
    reddb_wire::routing::HASH_SLOT_COUNT == reddb_topology::slot::PRODUCTION_HASH_SLOT_COUNT
);

impl reddb_topology::topology::CatalogVersionSignal for crate::replication::ReceivedSignal {
    fn catalog_version_hint(&self) -> Option<u64> {
        match &self.message {
            crate::replication::SignalPlaneMessage::CatalogVersionHint(hint) => {
                Some(hint.ownership_catalog_version)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod topology_bridge_tests {
    use super::identity::NodeIdentity;
    use super::ownership::{
        CollectionId, OwnershipEpoch, PlacementMetadata, RangeBounds, RangeId, RangeOwnership,
        RangeRole, RangeWriteReject, ShardKeyMode, ShardOwnershipCatalog,
    };

    #[test]
    fn internal_apply_path_stays_privileged_for_a_public_write_replica() {
        use crate::replication::cdc::{ChangeOperation, ChangeRecord, RangeAuthority};
        let mut catalog = ShardOwnershipCatalog::new();
        let orders = CollectionId::new("orders").unwrap();
        let owner = NodeIdentity::from_certificate_subject("CN=node-a").unwrap();
        let replica = NodeIdentity::from_certificate_subject("CN=node-b").unwrap();
        catalog
            .apply_update(RangeOwnership::establish(
                orders.clone(),
                RangeId::new(7),
                ShardKeyMode::Ordered,
                RangeBounds::full(),
                owner,
                [replica.clone()],
                PlacementMetadata::with_replication_factor(3),
            ))
            .unwrap();
        assert!(matches!(
            catalog
                .admit_public_write(&replica, &orders, b"k", OwnershipEpoch::initial())
                .unwrap_err(),
            RangeWriteReject::NotOwner {
                role: RangeRole::Replica,
                ..
            }
        ));
        let record = ChangeRecord {
            term: 1,
            lsn: 1,
            operation: ChangeOperation::Insert,
            collection: orders.as_str().to_string(),
            entity_id: 1,
            entity_kind: "row".to_string(),
            entity_bytes: Some(vec![1]),
            ..Default::default()
        }
        .with_range_authority(7, OwnershipEpoch::initial().value());
        let fence = RangeAuthority {
            range_id: 7,
            min_term: 1,
            min_ownership_epoch: OwnershipEpoch::initial().value(),
        };
        assert!(fence.admit(&record).is_ok());
    }

    #[test]
    fn hash_slot_golden_vectors_match_wire_crate() {
        assert_eq!(
            reddb_topology::slot::HASH_SLOT_GOLDEN_VECTORS,
            reddb_wire::routing::HASH_SLOT_GOLDEN_VECTORS
        );
    }
}
