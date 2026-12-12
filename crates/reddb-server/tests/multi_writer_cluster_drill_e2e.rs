//! End-to-end multi-writer cluster drill (issue #1005, PRD #987).
//!
//! This is the *final verification slice* for the multi-writer cluster: where
//! the per-slice tests (#994/#998/#999/#1000/#1002/#1004) each exercise one rule
//! in isolation, this suite drives the public cluster API end-to-end the way a
//! control plane would, asserting that join, the ownership catalog, routing,
//! leases, failover, forced recovery, drain, rebalancing, and cross-range
//! behaviour compose into one coherent architecture.
//!
//! Acceptance criteria (issue #1005), one test each plus a cohesive whole-drill
//! diagnostics test at the end:
//!
//!  1. A three-data-member cluster joins, advertises topology, creates ranges,
//!     and accepts writes through any-node routing.
//!  2. Different ranges can have different owners while preserving single-writer
//!     authority per range.
//!  3. A stale client receives routing correction or safe forwarding.
//!  4. A range owner failure promotes a replica only when the range commit
//!     watermark is covered.
//!  5. A forced recovery path fences an old owner and emits audit evidence.
//!  6. Drain and rebalancing move ownership without violating write authority.
//!  7. Cross-range write transactions are rejected; simple cross-range read
//!     fanout works.
//!  8. The drill records enough diagnostics to debug membership, ownership
//!     epoch, lease, and WAL/catch-up failures.
//!
//! The model is pure: no clock, no network, no engine. Health, watermarks,
//! catch-up evidence, capacity, and load are injected through the public
//! [`ClusterSignals`]/[`PlacementSignals`] traits, so every assertion is
//! deterministic.

use std::collections::HashMap;
use std::time::Duration;

use reddb_server::cluster::{
    admit_durable_write, execute_hot_mirror_failover, force_transition, plan_drain,
    plan_hot_mirror_failover, recover_archive_replica, run_drain, AdmissionOutcome,
    ArchiveRecoveryError, ArchiveRecoveryMode, ArchiveRecoveryRequest, ArchivedRangeReplica,
    BlockedReason, CatchUpEvidence, ClientTopology, ClusterId, ClusterMember, ClusterSignals,
    ClusterSupervisor, CollectionId, CommitWatermark, DrainStep, DurableWriteReject, FenceReason,
    ForceTransitionCapability, ForcedTransitionDisposition, ForcedTransitionRequest,
    GossipDerivedSignals, GossipMemberSignals, HealthPolicy, HintOutcome, HotMirrorFailoverError,
    HotMirrorInputs, JoinRequest, KeyTarget, LeasedOwner, MemberCapacity, MemberKind,
    MemberSignals, MembershipCatalog, NodeIdentity, OperatorReason, OwnerWriteMode, OwnershipEpoch,
    OwnershipLease, PlacementMetadata, PlacementPolicy, PlacementSignals, RangeBound, RangeBounds,
    RangeId, RangeLoad, RangeOwnership, RangeRequest, RangeRole, RangeWriteReject,
    ReadFanoutBudget, ReadFanoutPolicy, RedirectReason, RequestOperation, RouteDecision,
    RoutedRequest, RoutingHint, RoutingPolicy, SeedAuthority, ShardKeyMode, ShardOwnershipCatalog,
    SupervisorTerm, TransitionKind, WatermarkOutcome, WeightedPlacementPlanner,
    WriteTransactionReject,
};
use reddb_server::replication::{
    FailoverProfile, LivenessObservation, LivenessStatus, MemberHealthInput, SharedSignalTransport,
    SignalPlane, SignalPlaneLimits, SignalPlaneMessage, TransportSignalPlane,
};

// --- shared cluster vocabulary ------------------------------------------------

const CLUSTER: &str = "drill-cluster";
const NODE_A: &str = "CN=data-a,O=reddb";
const NODE_B: &str = "CN=data-b,O=reddb";
const NODE_C: &str = "CN=data-c,O=reddb";
const KEY_LOW: [u8; 1] = [0x10];
const KEY_HIGH: [u8; 1] = [0x90];

fn ident(cn: &str) -> NodeIdentity {
    NodeIdentity::from_certificate_subject(cn).expect("valid certificate subject")
}

fn cluster_id() -> ClusterId {
    ClusterId::new(CLUSTER).expect("valid cluster id")
}

fn coll(name: &str) -> CollectionId {
    CollectionId::new(name).expect("valid collection id")
}

fn lower_half() -> RangeBounds {
    RangeBounds::new(RangeBound::Min, RangeBound::key([0x80])).expect("valid bounds")
}

fn upper_half() -> RangeBounds {
    RangeBounds::new(RangeBound::key([0x80]), RangeBound::Max).expect("valid bounds")
}

// --- injected, scriptable signals --------------------------------------------

#[derive(Default)]
struct DrillSignals {
    members: HashMap<NodeIdentity, MemberSignals>,
    watermarks: HashMap<(CollectionId, RangeId), CommitWatermark>,
    catch_up: HashMap<(CollectionId, RangeId, NodeIdentity), CatchUpEvidence>,
    capacity: HashMap<NodeIdentity, MemberCapacity>,
    load: HashMap<(CollectionId, RangeId), RangeLoad>,
}

impl DrillSignals {
    fn set_health(&mut self, cn: &str, signals: MemberSignals) {
        self.members.insert(ident(cn), signals);
    }

    fn set_watermark(&mut self, collection: &CollectionId, range_id: RangeId, wm: CommitWatermark) {
        self.watermarks.insert((collection.clone(), range_id), wm);
    }

    fn set_catch_up(
        &mut self,
        collection: &CollectionId,
        range_id: RangeId,
        cn: &str,
        applied_term: u64,
        applied_lsn: u64,
    ) {
        self.catch_up.insert(
            (collection.clone(), range_id, ident(cn)),
            CatchUpEvidence::new(ident(cn), applied_term, applied_lsn),
        );
    }

    fn set_capacity(&mut self, cn: &str, capacity: MemberCapacity) {
        self.capacity.insert(ident(cn), capacity);
    }

    fn set_load(&mut self, collection: &CollectionId, range_id: RangeId, load: RangeLoad) {
        self.load.insert((collection.clone(), range_id), load);
    }
}

impl ClusterSignals for DrillSignals {
    fn member_signals(&self, member: &NodeIdentity) -> MemberSignals {
        self.members
            .get(member)
            .copied()
            .unwrap_or_else(MemberSignals::healthy)
    }

    fn commit_watermark(&self, collection: &CollectionId, range_id: RangeId) -> CommitWatermark {
        self.watermarks
            .get(&(collection.clone(), range_id))
            .copied()
            .unwrap_or_else(|| CommitWatermark::new(1, 0))
    }

    fn catch_up(
        &self,
        collection: &CollectionId,
        range_id: RangeId,
        candidate: &NodeIdentity,
    ) -> Option<CatchUpEvidence> {
        self.catch_up
            .get(&(collection.clone(), range_id, candidate.clone()))
            .cloned()
    }
}

impl PlacementSignals for DrillSignals {
    fn member_capacity(&self, member: &NodeIdentity) -> MemberCapacity {
        self.capacity
            .get(member)
            .copied()
            .unwrap_or_else(|| MemberCapacity::with_disk(1_000_000_000))
    }

    fn range_load(&self, collection: &CollectionId, range_id: RangeId) -> RangeLoad {
        self.load
            .get(&(collection.clone(), range_id))
            .copied()
            .unwrap_or_else(|| RangeLoad::idle(0))
    }
}

fn failed_health() -> MemberSignals {
    MemberSignals {
        since_last_heartbeat: Duration::from_secs(60),
        replication_lag_lsn: 50_000,
        recent_errors: 100,
        unhealthy_for: Duration::from_secs(60),
    }
}

fn compressed_archive(
    collection: &CollectionId,
    payload: &[u8],
    expected_checksum: u32,
    covered_watermark: CommitWatermark,
) -> ArchivedRangeReplica {
    let compressed = zstd::stream::encode_all(payload, 0).expect("compress range archive");
    ArchivedRangeReplica::new(
        collection.clone(),
        RangeId::new(1),
        "archive-1539-chaos",
        compressed,
        expected_checksum,
        covered_watermark,
    )
}

// --- shared cluster builders & assertions ------------------------------------

fn join_three_member_cluster() -> MembershipCatalog {
    let founders = [ClusterMember::joined_empty(ident(NODE_A), MemberKind::Data)];
    let mut seed = SeedAuthority::new(
        MembershipCatalog::new(cluster_id(), founders),
        [
            (ident(NODE_B), MemberKind::Data),
            (ident(NODE_C), MemberKind::Data),
        ],
    );
    for cn in [NODE_B, NODE_C] {
        let grant = seed
            .evaluate_join(JoinRequest::authenticated(
                cluster_id(),
                ident(cn),
                MemberKind::Data,
            ))
            .unwrap_or_else(|rej| panic!("authorised join for {cn} should succeed: {rej:?}"));
        assert_eq!(grant.outcome, AdmissionOutcome::Admitted, "{cn} admitted");
    }
    seed.catalog().clone()
}

fn range(
    collection: &CollectionId,
    id: u64,
    bounds: RangeBounds,
    owner: &str,
    replicas: &[&str],
) -> RangeOwnership {
    RangeOwnership::establish(
        collection.clone(),
        RangeId::new(id),
        ShardKeyMode::Ordered,
        bounds,
        ident(owner),
        replicas.iter().map(|r| ident(r)).collect::<Vec<_>>(),
        PlacementMetadata::with_replication_factor(3),
    )
}

fn catalog_with_ranges(ranges: Vec<RangeOwnership>) -> (ShardOwnershipCatalog, CollectionId) {
    let orders = coll("orders");
    let mut catalog = ShardOwnershipCatalog::new();
    catalog
        .declare_collection(orders.clone(), ShardKeyMode::Ordered)
        .expect("declare orders");
    for r in ranges {
        catalog.apply_update(r).expect("range applied");
    }
    (catalog, orders)
}

fn ownership_two_ranges() -> (ShardOwnershipCatalog, CollectionId) {
    let orders = coll("orders");
    catalog_with_ranges(vec![
        range(&orders, 1, lower_half(), NODE_A, &[NODE_B, NODE_C]),
        range(&orders, 2, upper_half(), NODE_B, &[NODE_A, NODE_C]),
    ])
}

fn leased_owner(
    orders: &CollectionId,
    owner: &str,
    epoch: OwnershipEpoch,
    expires_at_ms: u64,
) -> LeasedOwner {
    LeasedOwner::with_lease(OwnershipLease::grant(
        SupervisorTerm::genesis(),
        orders.clone(),
        RangeId::new(1),
        ident(owner),
        epoch,
        0,
        expires_at_ms,
    ))
}

fn assert_txn_redirect(
    catalog: &ShardOwnershipCatalog,
    receiver: &NodeIdentity,
    orders: &CollectionId,
    expected_owner: &str,
) -> RoutingHint {
    let write = RoutedRequest::new(
        orders.clone(),
        KEY_LOW.to_vec(),
        RequestOperation::Transaction,
    );
    match catalog.plan_route(receiver, &write, &RoutingPolicy::forwarding()) {
        RouteDecision::Redirect { hint, reason } => {
            assert_eq!(hint.owner(), &ident(expected_owner));
            assert_eq!(reason, RedirectReason::Transaction);
            hint
        }
        other => panic!("expected redirect to {expected_owner}, got {other:?}"),
    }
}

fn assert_epoch_superseded(
    owner: &LeasedOwner,
    old_epoch: OwnershipEpoch,
    new_epoch: OwnershipEpoch,
    now_ms: u64,
) {
    match owner.admit_request(
        RangeRequest::DurableWrite,
        SupervisorTerm::genesis(),
        new_epoch,
        now_ms,
    ) {
        Err(err) => match err.reason {
            FenceReason::EpochSuperseded {
                lease_epoch,
                current_epoch,
            } => {
                assert_eq!(lease_epoch, old_epoch);
                assert_eq!(current_epoch, new_epoch);
            }
            other => panic!("expected epoch fence, got {other:?}"),
        },
        Ok(()) => panic!("old owner accepted a durable write after epoch bump"),
    }
}

fn assert_stale_durable_write(
    catalog: &ShardOwnershipCatalog,
    stale_lease: &LeasedOwner,
    orders: &CollectionId,
    old_epoch: OwnershipEpoch,
    new_epoch: OwnershipEpoch,
) {
    match admit_durable_write(
        catalog,
        stale_lease,
        &ident(NODE_A),
        orders,
        &KEY_LOW,
        SupervisorTerm::genesis(),
        500,
    ) {
        Err(DurableWriteReject::StaleOwnership {
            attempted_owner,
            current_owner,
            attempted_epoch,
            current_epoch,
            ..
        }) => {
            assert_eq!(attempted_owner, ident(NODE_A));
            assert_eq!(current_owner, ident(NODE_B));
            assert_eq!(attempted_epoch, old_epoch);
            assert_eq!(current_epoch, new_epoch);
        }
        other => panic!("expected stale ownership rejection, got {other:?}"),
    }
}

#[derive(Default)]
struct DrillDiagnostics {
    lines: Vec<String>,
}

impl DrillDiagnostics {
    fn record(&mut self, dimension: &str, detail: impl Into<String>) {
        self.lines.push(format!("[{dimension}] {}", detail.into()));
    }

    fn dump(&self) -> String {
        self.lines.join("\n")
    }

    fn has(&self, dimension: &str) -> bool {
        self.lines
            .iter()
            .any(|l| l.starts_with(&format!("[{dimension}]")))
    }

    fn assert_contains_all(&self, needles: &[&str]) {
        let dump = self.dump();
        for needle in needles {
            assert!(dump.contains(needle), "missing {needle} in:\n{dump}");
        }
    }
}

// --- criterion 1: join, advertise topology, create ranges, any-node routing ---

#[test]
fn three_member_cluster_joins_advertises_topology_and_accepts_routed_writes() {
    let membership = join_three_member_cluster();
    assert_eq!(membership.data_member_count(), 3);
    for cn in [NODE_A, NODE_B, NODE_C] {
        assert!(membership.is_authorized(&ident(cn)), "{cn} is authorised");
    }

    let (catalog, orders) = ownership_two_ranges();
    let snapshot = catalog.topology_snapshot();
    assert_eq!(snapshot.ranges().len(), 2);
    assert_eq!(
        snapshot.route(&orders, &KEY_LOW).expect("low").owner(),
        &ident(NODE_A)
    );
    assert_eq!(
        snapshot.route(&orders, &KEY_HIGH).expect("high").owner(),
        &ident(NODE_B)
    );

    assert_txn_redirect(&catalog, &ident(NODE_B), &orders, NODE_A);

    let write = RoutedRequest::new(
        orders.clone(),
        KEY_LOW.to_vec(),
        RequestOperation::Transaction,
    );
    assert!(catalog
        .plan_route(&ident(NODE_A), &write, &RoutingPolicy::forwarding())
        .is_local());
    let admitted = catalog
        .admit_public_write(&ident(NODE_A), &orders, &KEY_LOW, OwnershipEpoch::initial())
        .expect("owner admits write at current epoch");
    assert_eq!(admitted.owner(), &ident(NODE_A));
}

// --- criterion 2: per-range owners, single-writer authority -------------------

#[test]
fn distinct_range_owners_each_hold_exclusive_single_writer_authority() {
    let (catalog, orders) = ownership_two_ranges();
    assert_eq!(
        catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
        &ident(NODE_A)
    );
    assert_eq!(
        catalog.range(&orders, RangeId::new(2)).unwrap().owner(),
        &ident(NODE_B)
    );

    for (node, rid, role) in [
        (NODE_A, 1, RangeRole::Owner),
        (NODE_A, 2, RangeRole::Replica),
        (NODE_B, 1, RangeRole::Replica),
        (NODE_B, 2, RangeRole::Owner),
    ] {
        assert_eq!(
            catalog.role_at(&ident(node), &orders, RangeId::new(rid)),
            Some(role)
        );
    }

    assert!(catalog
        .admit_public_write(&ident(NODE_A), &orders, &KEY_LOW, OwnershipEpoch::initial())
        .is_ok());
    assert!(catalog
        .admit_public_write(
            &ident(NODE_B),
            &orders,
            &KEY_HIGH,
            OwnershipEpoch::initial()
        )
        .is_ok());

    for (writer, key, expected_owner) in [(NODE_B, &KEY_LOW, NODE_A), (NODE_A, &KEY_HIGH, NODE_B)] {
        match catalog.admit_public_write(&ident(writer), &orders, key, OwnershipEpoch::initial()) {
            Err(RangeWriteReject::NotOwner { role, owner, .. }) => {
                assert_eq!(role, RangeRole::Replica);
                assert_eq!(owner, ident(expected_owner));
            }
            other => panic!("expected NotOwner rejection, got {other:?}"),
        }
    }
}

// --- criterion 3: stale client gets correction or safe forwarding -------------

#[test]
fn stale_client_is_corrected_by_redirect_and_safe_reads_are_forwarded() {
    let (mut catalog, orders) = ownership_two_ranges();
    let mut client = ClientTopology::from_snapshot(catalog.topology_snapshot());
    let current = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
    catalog
        .apply_update(current.transfer_to(ident(NODE_B), [ident(NODE_A), ident(NODE_C)]))
        .expect("ownership transfer applied");

    let stale_owner = client
        .resolve(&orders, &KEY_LOW)
        .expect("stale resolve")
        .clone();
    assert_eq!(stale_owner, ident(NODE_A));

    let hint = assert_txn_redirect(&catalog, &stale_owner, &orders, NODE_B);
    assert!(hint.epoch().value() > OwnershipEpoch::initial().value());
    assert_eq!(client.apply_hint(&hint), HintOutcome::Corrected);
    assert_eq!(client.resolve(&orders, &KEY_LOW).unwrap(), &ident(NODE_B));
    assert!(client.needs_refresh());

    let read = RoutedRequest::new(
        orders.clone(),
        KEY_LOW.to_vec(),
        RequestOperation::SafePointOp,
    )
    .with_payload_len(64);
    match catalog.plan_route(&ident(NODE_A), &read, &RoutingPolicy::forwarding()) {
        RouteDecision::Forward { hint } => assert_eq!(hint.owner(), &ident(NODE_B)),
        other => panic!("expected safe forward to owner, got {other:?}"),
    }
}

#[test]
fn stale_topology_targeting_old_owner_cannot_create_split_brain_writes() {
    let (mut catalog, orders) = ownership_two_ranges();
    let mut client = ClientTopology::from_snapshot(catalog.topology_snapshot());
    let term = SupervisorTerm::genesis();
    let before = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
    let old_epoch = before.epoch();
    let old_owner = leased_owner(&orders, NODE_A, old_epoch, 10_000);

    catalog
        .apply_update(before.transfer_to(ident(NODE_B), [ident(NODE_A), ident(NODE_C)]))
        .expect("ownership transition applied");
    let new_epoch = catalog.range(&orders, RangeId::new(1)).unwrap().epoch();
    assert!(new_epoch.value() > old_epoch.value());

    let stale_owner = client.resolve(&orders, &KEY_LOW).unwrap().clone();
    assert_eq!(stale_owner, ident(NODE_A));

    let hint = assert_txn_redirect(&catalog, &stale_owner, &orders, NODE_B);
    assert_eq!(hint.epoch(), new_epoch);
    assert_eq!(client.apply_hint(&hint), HintOutcome::Corrected);
    assert!(client.needs_refresh());

    assert_epoch_superseded(&old_owner, old_epoch, new_epoch, 500);
    assert_stale_durable_write(&catalog, &old_owner, &orders, old_epoch, new_epoch);

    let new_owner = leased_owner(&orders, NODE_B, new_epoch, 10_000);
    let admitted = admit_durable_write(
        &catalog,
        &new_owner,
        &ident(NODE_B),
        &orders,
        &KEY_LOW,
        term,
        500,
    )
    .expect("new owner accepts durable write at bumped epoch");
    assert_eq!(admitted.owner(), &ident(NODE_B));
    assert_eq!(admitted.epoch(), new_epoch);
}

// --- criterion 4: failover only when commit watermark is covered --------------

#[test]
fn failover_promotes_a_covered_replica_and_blocks_an_uncovered_one() {
    let supervisor = ClusterSupervisor::new(HealthPolicy::default());
    let watermark = CommitWatermark::new(3, 1_000);

    // Scenario A: owner a fails; replica b covers watermark, replica c is behind -> promote b.
    {
        let membership = join_three_member_cluster();
        let (mut catalog, orders) = catalog_with_ranges(vec![range(
            &coll("orders"),
            1,
            RangeBounds::full(),
            NODE_A,
            &[NODE_B, NODE_C],
        )]);
        let mut signals = DrillSignals::default();
        signals.set_health(NODE_A, failed_health());
        signals.set_watermark(&orders, RangeId::new(1), watermark);
        signals.set_catch_up(&orders, RangeId::new(1), NODE_B, 3, 1_000);
        signals.set_catch_up(&orders, RangeId::new(1), NODE_C, 2, 200);

        let (outcomes, plan) = supervisor.run_failovers(&membership, &mut catalog, &signals);
        assert_eq!(plan.promotions.len(), 1);
        assert_eq!(plan.promotions[0].candidate, ident(NODE_B));
        assert!(plan.blocked.is_empty());
        let outcome = outcomes[0].as_ref().expect("promotion activates");
        assert_eq!(outcome.kind, TransitionKind::Promote);
        assert_eq!(outcome.new_owner, ident(NODE_B));
        assert!(outcome.fenced_old_owner());
        let now = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(now.owner(), &ident(NODE_B));
        assert!(now.epoch().value() > OwnershipEpoch::initial().value());
    }

    // Scenario B: only replica c is behind watermark -> blocked, authority untouched.
    {
        let membership = join_three_member_cluster();
        let (catalog, orders) = catalog_with_ranges(vec![range(
            &coll("orders"),
            1,
            RangeBounds::full(),
            NODE_A,
            &[NODE_C],
        )]);
        let mut signals = DrillSignals::default();
        signals.set_health(NODE_A, failed_health());
        signals.set_watermark(&orders, RangeId::new(1), watermark);
        signals.set_catch_up(&orders, RangeId::new(1), NODE_C, 2, 200);

        let plan = supervisor.plan_failovers(&membership, &catalog, &signals);
        assert!(plan.promotions.is_empty());
        assert_eq!(plan.blocked.len(), 1);
        assert_eq!(plan.blocked[0].reason, BlockedReason::NoSafeCandidate);
        assert_eq!(
            catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
            &ident(NODE_A)
        );
    }
}

#[test]
fn issue_1851_gossip_derived_member_signals_drive_supervisor_failover() {
    let membership = join_three_member_cluster();
    let (mut catalog, orders) = ownership_two_ranges();
    let policy = HealthPolicy {
        grace_period: Duration::from_millis(FailoverProfile::AGGRESSIVE.promotion_grace_ms),
        ..HealthPolicy::default()
    };
    let supervisor = ClusterSupervisor::new(policy);
    let mut base_signals = DrillSignals::default();
    base_signals.set_watermark(&orders, RangeId::new(1), CommitWatermark::new(7, 1_200));
    base_signals.set_catch_up(&orders, RangeId::new(1), NODE_B, 7, 1_200);
    base_signals.set_catch_up(&orders, RangeId::new(1), NODE_C, 7, 1_200);

    let transport = SharedSignalTransport::default();
    let limits = SignalPlaneLimits {
        fanout: 2,
        max_payload_messages: 8,
    };
    let mut supervisor_leader =
        TransportSignalPlane::new(NODE_B.to_string(), transport.clone(), limits);
    let mut peer = TransportSignalPlane::new(NODE_C.to_string(), transport, limits);
    let members = vec![NODE_A.to_string(), NODE_B.to_string(), NODE_C.to_string()];
    supervisor_leader.set_members(members.clone());
    peer.set_members(members);

    let mut gossip = GossipMemberSignals::default();
    publish_gossip_round(
        &mut peer,
        &mut supervisor_leader,
        &mut gossip,
        1,
        LivenessStatus::Alive,
        0,
        0,
    );

    let leader_view = GossipDerivedSignals::new(&gossip, &base_signals, Duration::ZERO, policy);
    let owner_score = supervisor
        .assess_members(&membership, &leader_view)
        .remove(&ident(NODE_A))
        .expect("owner scored through gossip");
    assert!(owner_score.is_healthy());
    assert!(supervisor
        .plan_failovers(&membership, &catalog, &leader_view)
        .is_empty());

    publish_gossip_round(
        &mut peer,
        &mut supervisor_leader,
        &mut gossip,
        2,
        LivenessStatus::Unreachable,
        100,
        50_000,
    );

    let failover_view =
        GossipDerivedSignals::new(&gossip, &base_signals, policy.grace_period, policy);
    let (outcomes, plan) = supervisor.run_failovers(&membership, &mut catalog, &failover_view);
    assert_eq!(plan.promotions.len(), 1);
    assert!(plan.blocked.is_empty());
    assert_eq!(plan.promotions[0].failed_owner, ident(NODE_A));
    assert_eq!(plan.promotions[0].candidate, ident(NODE_B));
    let outcome = outcomes[0].as_ref().expect("promotion activates");
    assert_eq!(outcome.kind, TransitionKind::Promote);
    assert_eq!(outcome.new_owner, ident(NODE_B));
    assert!(outcome.fenced_old_owner());
}

fn publish_gossip_round(
    peer: &mut TransportSignalPlane,
    supervisor_leader: &mut TransportSignalPlane,
    gossip: &mut GossipMemberSignals,
    incarnation: u64,
    status: LivenessStatus,
    error_count: u64,
    replication_lag_records: u64,
) {
    peer.publish(
        NODE_C.to_string(),
        SignalPlaneMessage::LivenessObservation(LivenessObservation {
            observer: NODE_C.to_string(),
            observed: NODE_A.to_string(),
            incarnation,
            status,
        }),
    );
    peer.publish(
        NODE_C.to_string(),
        SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
            member: NODE_A.to_string(),
            error_count,
            replication_lag_records,
            read_only: false,
            self_fenced: false,
        }),
    );
    for _ in 0..6 {
        peer.advance_round();
        supervisor_leader.advance_round();
    }
    for signal in supervisor_leader.drain_received(&NODE_B.to_string()) {
        gossip
            .record_received(Duration::ZERO, &signal)
            .expect("gossip member id is a node identity");
    }
}

// --- criterion 5: forced recovery fences old owner + emits audit evidence -----

#[test]
fn forced_recovery_fences_the_old_owner_and_emits_audit_evidence() {
    let (mut catalog, orders) = ownership_two_ranges();
    let operator = ident("CN=operator,O=reddb");

    // Unauthorised force (no capability) is denied and produces audit evidence.
    let denied = force_transition(
        &mut catalog,
        &ForcedTransitionRequest::new(orders.clone(), RangeId::new(1), ident(NODE_C)),
        1_000,
    );
    assert!(!denied.is_allowed());
    assert!(matches!(
        denied.disposition(),
        ForcedTransitionDisposition::Denied(_)
    ));
    assert_eq!(
        catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
        &ident(NODE_A)
    );

    // Authorised force recovers range 1 onto node-c, fencing old owner a.
    let request = ForcedTransitionRequest::new(orders.clone(), RangeId::new(1), ident(NODE_C))
        .with_capability(ForceTransitionCapability::granted_to(operator.clone()))
        .with_reason(OperatorReason::new("node-a unreachable; manual recovery").unwrap())
        .with_replicas([ident(NODE_B)]);
    let audit = force_transition(&mut catalog, &request, 2_000);
    assert!(audit.is_allowed());
    assert!(audit.fenced_old_owner());
    assert_eq!(audit.operator(), Some(&operator));
    assert_eq!(audit.reason(), Some("node-a unreachable; manual recovery"));
    assert_eq!(audit.attempted_at_ms(), 2_000);
    let (prev_epoch, new_epoch) = match audit.disposition() {
        ForcedTransitionDisposition::Allowed {
            previous_owner,
            new_owner,
            previous_epoch,
            new_epoch,
            ..
        } => {
            assert_eq!(previous_owner, &ident(NODE_A));
            assert_eq!(new_owner, &ident(NODE_C));
            (*previous_epoch, *new_epoch)
        }
        other => panic!("expected Allowed disposition, got {other:?}"),
    };
    assert!(new_epoch.value() > prev_epoch.value());

    match catalog.admit_public_write(&ident(NODE_A), &orders, &KEY_LOW, prev_epoch) {
        Err(RangeWriteReject::NotOwner { owner, .. }) => assert_eq!(owner, ident(NODE_C)),
        Err(RangeWriteReject::StaleEpoch { .. }) => {}
        other => panic!("expected fenced old owner to be rejected, got {other:?}"),
    }
    assert!(catalog
        .admit_public_write(&ident(NODE_C), &orders, &KEY_LOW, new_epoch)
        .is_ok());
}

// --- criterion 6: drain + rebalance preserve write authority ------------------

#[test]
fn drain_and_rebalance_move_ownership_without_breaking_write_authority() {
    let mut membership = join_three_member_cluster();
    let (mut catalog, orders) = catalog_with_ranges(vec![
        range(&coll("orders"), 1, lower_half(), NODE_A, &[NODE_C]),
        range(&coll("orders"), 2, upper_half(), NODE_B, &[NODE_A, NODE_C]),
    ]);

    let mut signals = DrillSignals::default();
    signals.set_watermark(&orders, RangeId::new(2), CommitWatermark::new(1, 500));
    signals.set_catch_up(&orders, RangeId::new(2), NODE_A, 1, 500);
    signals.set_catch_up(&orders, RangeId::new(2), NODE_C, 1, 500);

    assert_eq!(membership.begin_drain(&ident(NODE_B)), Some(true));
    let plan = plan_drain(&ident(NODE_B), &membership, &catalog, &signals);
    assert!(!plan.is_empty());
    assert!(plan
        .steps
        .iter()
        .any(|s| matches!(s, DrainStep::Handoff(_))));

    let outcome = run_drain(&ident(NODE_B), &membership, &mut catalog, &signals);
    assert!(outcome.is_drained());

    let range2 = catalog.range(&orders, RangeId::new(2)).unwrap();
    assert_ne!(range2.owner(), &ident(NODE_B));
    assert!(range2.epoch().value() > OwnershipEpoch::initial().value());
    assert!(catalog.entries().all(|r| r.owner() != &ident(NODE_B)));

    // Rebalance on a skewed cluster moves from real owner to another node.
    let membership = join_three_member_cluster();
    let (catalog, orders) = ownership_two_ranges();
    let mut signals = DrillSignals::default();
    signals.set_capacity(NODE_A, MemberCapacity::new(10_000_000, 1));
    signals.set_capacity(NODE_B, MemberCapacity::new(10_000_000, 1));
    signals.set_capacity(NODE_C, MemberCapacity::new(10_000_000_000, 1));
    signals.set_load(
        &orders,
        RangeId::new(1),
        RangeLoad {
            bytes_used: 9_000_000,
            read_ops: 100_000,
            write_ops: 100_000,
        },
    );
    signals.set_load(&orders, RangeId::new(2), RangeLoad::idle(1_000));

    let rebalance = WeightedPlacementPlanner::new(PlacementPolicy::default()).plan_rebalance(
        &membership,
        &catalog,
        &signals,
    );
    assert!(!rebalance.is_empty());
    for mv in &rebalance.moves {
        let owner = catalog.range(&mv.collection, mv.range_id).unwrap().owner();
        assert_eq!(&mv.from, owner);
        assert_ne!(mv.from, mv.to);
    }
}

// --- criterion 7: cross-range write rejected, read fanout works ---------------

#[test]
fn cross_range_writes_are_rejected_and_read_fanout_spans_owners() {
    let (catalog, orders) = ownership_two_ranges();

    let single = catalog
        .plan_write_transaction(&[KeyTarget::new(orders.clone(), KEY_LOW.to_vec())])
        .expect("single-writer transaction is plannable");
    assert_eq!(single.writer(), &ident(NODE_A));

    let both = [
        KeyTarget::new(orders.clone(), KEY_LOW.to_vec()),
        KeyTarget::new(orders.clone(), KEY_HIGH.to_vec()),
    ];
    match catalog.plan_write_transaction(&both) {
        Err(WriteTransactionReject::CrossRange { writers }) => {
            assert_eq!(writers.len(), 2);
            let named: Vec<_> = writers.iter().map(|w| w.writer().clone()).collect();
            assert!(named.contains(&ident(NODE_A)) && named.contains(&ident(NODE_B)));
        }
        other => panic!("expected CrossRange rejection, got {other:?}"),
    }

    let fanout = catalog
        .plan_read_fanout(
            &both,
            ReadFanoutPolicy::explicit(ReadFanoutBudget::default()),
        )
        .expect("explicit cross-range read fanout is plannable");
    assert!(fanout.is_cross_range());
    assert_eq!(fanout.legs().len(), 2);
    assert_eq!(fanout.trace().owner_count(), 2);
    assert_eq!(fanout.trace().range_count(), 2);
    let leg_owners: Vec<_> = fanout.legs().iter().map(|l| l.owner().clone()).collect();
    assert!(leg_owners.contains(&ident(NODE_A)) && leg_owners.contains(&ident(NODE_B)));
}

// --- criterion 8: the whole drill records debuggable diagnostics --------------

#[test]
fn whole_drill_records_membership_epoch_lease_and_catchup_diagnostics() {
    let mut diag = DrillDiagnostics::default();

    let mut membership = join_three_member_cluster();
    diag.record(
        "membership",
        format!(
            "joined cluster={} data_members={}",
            membership.cluster_id().as_str(),
            membership.data_member_count()
        ),
    );

    let (mut catalog, orders) = ownership_two_ranges();
    for entry in catalog.entries() {
        diag.record(
            "ownership-epoch",
            format!(
                "range={} owner={} epoch={} version={}",
                entry.range_id().value(),
                entry.owner().as_str(),
                entry.epoch().value(),
                entry.version().value(),
            ),
        );
    }

    let holder = leased_owner(&orders, NODE_A, OwnershipEpoch::initial(), 1_000);
    assert_eq!(
        holder.evaluate(SupervisorTerm::genesis(), OwnershipEpoch::initial(), 500),
        OwnerWriteMode::Durable
    );
    diag.record("lease", "range=1 owner=data-a mode=Durable t=500ms");
    assert!(admit_durable_write(
        &catalog,
        &holder,
        &ident(NODE_A),
        &orders,
        &KEY_LOW,
        SupervisorTerm::genesis(),
        500,
    )
    .is_ok());

    match holder.evaluate(SupervisorTerm::genesis(), OwnershipEpoch::initial(), 1_500) {
        OwnerWriteMode::Fenced(FenceReason::Expired {
            now_ms,
            expires_at_ms,
        }) => {
            diag.record(
                "lease",
                format!("range=1 self-fenced reason=Expired now={now_ms} expires={expires_at_ms}"),
            );
        }
        other => panic!("expected expired self-fence, got {other:?}"),
    }
    match admit_durable_write(
        &catalog,
        &holder,
        &ident(NODE_A),
        &orders,
        &KEY_LOW,
        SupervisorTerm::genesis(),
        1_500,
    ) {
        Err(DurableWriteReject::Fenced { reason, .. }) => {
            diag.record(
                "lease",
                format!("range=1 durable-write fenced reason={reason:?}"),
            );
        }
        other => panic!("expected fenced durable write past expiry, got {other:?}"),
    }

    let watermark = CommitWatermark::new(3, 1_000);
    let mut signals = DrillSignals::default();
    signals.set_health(NODE_A, failed_health());
    signals.set_watermark(&orders, RangeId::new(1), watermark);
    signals.set_catch_up(&orders, RangeId::new(1), NODE_B, 3, 1_000);
    signals.set_catch_up(&orders, RangeId::new(1), NODE_C, 2, 200);
    diag.record(
        "wal-catchup",
        format!(
            "range=1 watermark=(term={},lsn={}) data-b=(3,1000)->covers data-c=(2,200)->behind",
            watermark.term, watermark.lsn
        ),
    );

    let (outcomes, plan) = ClusterSupervisor::new(HealthPolicy::default()).run_failovers(
        &membership,
        &mut catalog,
        &signals,
    );
    assert_eq!(plan.promotions[0].candidate, ident(NODE_B));
    let outcome = outcomes[0].as_ref().expect("promotion activates");
    diag.record(
        "ownership-epoch",
        format!(
            "range=1 promoted owner={} epoch {}->{} (watermark term={})",
            outcome.new_owner.as_str(),
            outcome.previous_epoch.value(),
            outcome.new_epoch.value(),
            outcome.watermark.term,
        ),
    );

    assert_eq!(membership.len(), 3);
    let _ = membership.member_mut(&ident(NODE_A));

    for dimension in ["membership", "ownership-epoch", "lease", "wal-catchup"] {
        assert!(
            diag.has(dimension),
            "diagnostics must cover '{dimension}'; got:\n{}",
            diag.dump()
        );
    }
    diag.assert_contains_all(&["epoch 1->", "watermark="]);
}

#[test]
fn issue_1539_killed_owner_fails_over_with_epoch_fence_and_evidence() {
    let membership = join_three_member_cluster();
    let (mut catalog, orders) = ownership_two_ranges();
    let old_epoch = catalog.range(&orders, RangeId::new(1)).unwrap().epoch();
    let old_owner = leased_owner(&orders, NODE_A, old_epoch, 10_000);
    let watermark = CommitWatermark::new(4, 1_500);
    let mut signals = DrillSignals::default();
    let mut diag = DrillDiagnostics::default();

    signals.set_health(NODE_A, failed_health());
    signals.set_watermark(&orders, RangeId::new(1), watermark);
    signals.set_catch_up(&orders, RangeId::new(1), NODE_B, 4, 1_500);
    signals.set_catch_up(&orders, RangeId::new(1), NODE_C, 3, 900);
    diag.record(
        "chaos-owner-death",
        format!(
            "killed={} range=1 epoch={} watermark=(term={},lsn={}) data-b=(4,1500)->covers data-c=(3,900)->behind",
            ident(NODE_A).as_str(),
            old_epoch.value(),
            watermark.term,
            watermark.lsn
        ),
    );

    let (outcomes, plan) = ClusterSupervisor::new(HealthPolicy::default()).run_failovers(
        &membership,
        &mut catalog,
        &signals,
    );
    assert_eq!(plan.promotions.len(), 1);
    assert!(plan.blocked.is_empty());
    let outcome = outcomes[0].as_ref().expect("promotion activates");
    assert_eq!(outcome.previous_owner, ident(NODE_A));
    assert_eq!(outcome.new_owner, ident(NODE_B));
    assert!(outcome.fenced_old_owner());
    assert_eq!(outcome.watermark, watermark);
    diag.record(
        "chaos-owner-death",
        format!(
            "outcome=promoted owner={} epoch {}->{} watermark=(term={},lsn={})",
            outcome.new_owner.as_str(),
            outcome.previous_epoch.value(),
            outcome.new_epoch.value(),
            outcome.watermark.term,
            outcome.watermark.lsn
        ),
    );

    assert_epoch_superseded(&old_owner, old_epoch, outcome.new_epoch, 1_000);
    diag.record(
        "chaos-owner-death",
        format!(
            "old-owner-write=rejected reason=EpochSuperseded lease_epoch={} current_epoch={}",
            old_epoch.value(),
            outcome.new_epoch.value()
        ),
    );
    diag.assert_contains_all(&[
        "killed=",
        "outcome=promoted",
        "watermark=(term=4,lsn=1500)",
        "old-owner-write=rejected",
    ]);
}

#[test]
fn issue_1539_stale_cache_redirects_and_stale_owner_write_is_rejected() {
    let (mut catalog, orders) = ownership_two_ranges();
    let mut client = ClientTopology::from_snapshot(catalog.topology_snapshot());
    let before = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
    let old_epoch = before.epoch();
    let stale_owner = leased_owner(&orders, NODE_A, old_epoch, 10_000);
    let mut diag = DrillDiagnostics::default();

    catalog
        .apply_update(before.transfer_to(ident(NODE_B), [ident(NODE_A), ident(NODE_C)]))
        .expect("ownership transfer applied");
    let new_epoch = catalog.range(&orders, RangeId::new(1)).unwrap().epoch();

    let cached_owner = client.resolve(&orders, &KEY_LOW).unwrap().clone();
    assert_eq!(cached_owner, ident(NODE_A));
    let hint = assert_txn_redirect(&catalog, &cached_owner, &orders, NODE_B);
    assert_eq!(hint.epoch(), new_epoch);
    assert_eq!(client.apply_hint(&hint), HintOutcome::Corrected);
    diag.record(
        "chaos-stale-cache",
        format!(
            "cached_owner={} redirect_owner={} epoch {}->{} refresh={}",
            cached_owner.as_str(),
            hint.owner().as_str(),
            old_epoch.value(),
            hint.epoch().value(),
            client.needs_refresh()
        ),
    );

    assert_stale_durable_write(&catalog, &stale_owner, &orders, old_epoch, new_epoch);
    diag.record(
        "chaos-stale-cache",
        format!(
            "stale-write=rejected attempted_owner={} current_owner={} attempted_epoch={} current_epoch={}",
            ident(NODE_A).as_str(),
            ident(NODE_B).as_str(),
            old_epoch.value(),
            new_epoch.value()
        ),
    );
    diag.assert_contains_all(&[
        "cached_owner=",
        "redirect_owner=",
        "refresh=true",
        "stale-write=rejected",
    ]);
}

#[test]
fn issue_1539_lagging_or_broken_hot_mirror_is_not_promoted() {
    let (mut catalog, orders) = ownership_two_ranges();
    let watermark = CommitWatermark::new(5, 2_000);
    let inputs = HotMirrorInputs::new(&catalog, orders.clone(), RangeId::new(1), watermark)
        .with_catch_up(CatchUpEvidence::new(ident(NODE_B), 5, 1_999));
    let mut diag = DrillDiagnostics::default();

    let plan = plan_hot_mirror_failover(&inputs).expect("known range");
    assert!(plan.eligible_candidates().is_empty());
    assert_eq!(plan.ineligible_candidates().len(), 2);
    for (node, term, lsn) in [(NODE_B, 5, 1_999), (NODE_C, 0, 0)] {
        let cand = plan
            .ineligible_candidates()
            .iter()
            .find(|c| c.candidate == ident(node))
            .expect("candidate considered");
        assert_eq!(
            cand.watermark_outcome,
            WatermarkOutcome::Behind {
                applied_term: term,
                applied_lsn: lsn
            }
        );
    }
    diag.record(
        "chaos-hot-mirror",
        format!(
            "range=1 owner={} watermark=(term={},lsn={}) data-b=(5,1999)->behind data-c=missing-evidence->broken",
            plan.previous_owner().as_str(),
            watermark.term,
            watermark.lsn
        ),
    );

    let err = execute_hot_mirror_failover(&mut catalog, &plan, &ident(NODE_B)).unwrap_err();
    assert!(matches!(
        err,
        HotMirrorFailoverError::CandidateNotEligible { .. }
    ));
    assert_eq!(
        catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
        &ident(NODE_A)
    );
    diag.record(
        "chaos-hot-mirror",
        "outcome=refused owner=unchanged reason=watermark-not-covered",
    );
    diag.assert_contains_all(&[
        "watermark=(term=5,lsn=2000)",
        "data-b=(5,1999)->behind",
        "data-c=missing-evidence->broken",
        "outcome=refused",
    ]);
}

#[test]
fn issue_1539_archive_restore_requires_checksum_and_watermark_evidence() {
    let (mut catalog, orders) = ownership_two_ranges();
    let latest = CommitWatermark::new(9, 4_000);
    let payload = b"range-1 archive seed";
    let mut diag = DrillDiagnostics::default();

    let corrupt = compressed_archive(
        &orders,
        payload,
        crc32fast::hash(b"different range seed"),
        latest,
    );
    match corrupt.restore() {
        Err(ArchiveRecoveryError::ChecksumMismatch {
            archive_id,
            expected,
            computed,
        }) => {
            assert_eq!(archive_id, "archive-1539-chaos");
            assert_eq!(expected, crc32fast::hash(b"different range seed"));
            assert_eq!(computed, crc32fast::hash(payload));
            diag.record(
                "chaos-archive-restore",
                format!(
                    "archive={archive_id} checksum=rejected expected={expected:#010x} computed={computed:#010x}"
                ),
            );
        }
        other => panic!("expected checksum mismatch, got {other:?}"),
    }
    assert_eq!(
        catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
        &ident(NODE_A)
    );

    let make_req = |restored| {
        ArchiveRecoveryRequest::new(
            orders.clone(),
            RangeId::new(1),
            ident(NODE_C),
            latest,
            ArchiveRecoveryMode::RequireFullWatermark,
            ForceTransitionCapability::granted_to(ident("CN=operator,O=reddb")),
            OperatorReason::new("issue 1539 archive recovery drill").unwrap(),
        )
        .with_replicas([ident(NODE_B)])
        .with_restored_archive(restored)
    };

    let behind = compressed_archive(
        &orders,
        payload,
        crc32fast::hash(payload),
        CommitWatermark::new(9, 3_900),
    )
    .restore()
    .expect("checksum-valid archive restores");
    match recover_archive_replica(&mut catalog, &make_req(behind), 10_000) {
        Err(ArchiveRecoveryError::WatermarkGap {
            restored_watermark,
            latest_commit_watermark,
            skipped_lsn,
        }) => {
            assert_eq!(restored_watermark, CommitWatermark::new(9, 3_900));
            assert_eq!(latest_commit_watermark, latest);
            assert_eq!(skipped_lsn, 100);
            diag.record(
                "chaos-archive-restore",
                format!(
                    "watermark=rejected restored=(term={},lsn={}) latest=(term={},lsn={}) skipped_lsn={skipped_lsn}",
                    restored_watermark.term,
                    restored_watermark.lsn,
                    latest_commit_watermark.term,
                    latest_commit_watermark.lsn
                ),
            );
        }
        other => panic!("expected watermark gap, got {other:?}"),
    }
    assert_eq!(
        catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
        &ident(NODE_A)
    );

    let covered = compressed_archive(&orders, payload, crc32fast::hash(payload), latest)
        .restore()
        .expect("checksum-valid archive restores");
    let outcome = recover_archive_replica(&mut catalog, &make_req(covered), 11_000)
        .expect("checksum and watermark validated recovery can proceed");
    assert!(outcome.is_zero_rpo());
    assert_eq!(outcome.seed.checksum(), crc32fast::hash(payload));
    assert_eq!(outcome.evidence.latest_commit_watermark, latest);
    assert_eq!(
        catalog.range(&orders, RangeId::new(1)).unwrap().owner(),
        &ident(NODE_C)
    );
    diag.record(
        "chaos-archive-restore",
        format!(
            "outcome=recovered owner={} checksum={:#010x} restored_watermark=(term={},lsn={}) latest=(term={},lsn={}) rpo_lsn={}",
            catalog.range(&orders, RangeId::new(1)).unwrap().owner().as_str(),
            outcome.seed.checksum(),
            outcome.evidence.restored_watermark.term,
            outcome.evidence.restored_watermark.lsn,
            outcome.evidence.latest_commit_watermark.term,
            outcome.evidence.latest_commit_watermark.lsn,
            outcome.rpo_lsn()
        ),
    );
    diag.assert_contains_all(&[
        "checksum=rejected",
        "watermark=rejected",
        "skipped_lsn=100",
        "outcome=recovered",
        "rpo_lsn=0",
    ]);
}
