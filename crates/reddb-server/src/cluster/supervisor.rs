//! Member health scoring and automatic range failover (issue #998, PRD #987,
//! ADR 0037).
//!
//! The **Cluster Supervisor** is the control-plane component that watches the
//! authorized members ([`MembershipCatalog`]), decides when an owner has failed,
//! and drives a *safe, fenced* range failover through the one sanctioned path —
//! the ownership transition state machine ([`super::ownership_transition`]). It
//! never edits ownership directly: every promotion it proposes is a
//! [`TransitionRequest`] that the transition machine re-validates (three-part
//! CAS + commit-watermark safety gate) before it touches the catalog.
//!
//! ## Health scoring, not a single short timeout
//!
//! A naive supervisor declares a member dead the instant one heartbeat is late.
//! That is brittle: a single dropped packet, a GC pause, or a brief network
//! hiccup triggers a needless, disruptive failover (and, under load, a *storm*
//! of them). Instead the supervisor combines four signals into a
//! [`HealthScore`]:
//!
//! * **Liveness** — time since the last heartbeat. The dominant signal, but not
//!   the only one.
//! * **Replication lag** — how far behind the range commit watermark the member
//!   is. A live-but-far-behind owner is a poor owner.
//! * **Recent errors** — observed failures in the recent window.
//! * **Grace period** — how long the member has been continuously below the
//!   failover threshold. This is the flapping damper: a member that dips and
//!   recovers inside the grace window is never failed over.
//!
//! The first three combine into a 0..=100 score (weighted, liveness-heavy);
//! the score classifies the member as [`Healthy`](HealthClass::Healthy),
//! [`Degraded`](HealthClass::Degraded), or [`Failed`](HealthClass::Failed). The
//! grace period then gates the *action*: only a `Failed` owner that has stayed
//! failed for at least the grace period is eligible for automatic failover.
//! Together the score and the grace period damp false positives and flapping
//! (acceptance criteria 1 and 4).
//!
//! ## Safe candidate selection
//!
//! When an owner is eligible for failover, the supervisor considers **only**
//! candidates that are (a) current replicas of the range, (b) still authorized
//! data members, and (c) backed by catch-up evidence that covers the range
//! commit watermark — exactly the bar the transition machine enforces. An
//! arbitrary node, a witness, or a replica that has not caught up is never a
//! promotion target (acceptance criterion 2). Among the safe candidates the
//! supervisor prefers the healthiest, breaking ties by stable identity order so
//! the plan is deterministic.
//!
//! The selected promotion is a [`TransitionKind::Promote`] request; activating
//! it bumps the ownership epoch, which fences the failed owner — any write it
//! still attempts under the old epoch is rejected by
//! [`admit_public_write`](super::ownership::ShardOwnershipCatalog::admit_public_write)
//! (acceptance criterion 3).
//!
//! ## Purity
//!
//! All state the supervisor needs from the running cluster — heartbeat,
//! lag, error counts, grace tracking, per-range commit watermarks, and
//! per-candidate catch-up progress — is read through the [`ClusterSignals`]
//! trait, injected by the caller. The supervisor itself is a pure policy over
//! the membership and ownership catalogs plus those signals, so the whole
//! scoring/selection/fencing story is exercised deterministically with a
//! scripted fake — no clock, no network, no engine.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::replication::{LivenessStatus, MemberHealthInput, ReceivedSignal, SignalPlaneMessage};

use super::identity::NodeIdentity;
use super::identity::NodeIdentityError;
use super::membership::MembershipCatalog;
use super::ownership::{CollectionId, RangeId, ShardOwnershipCatalog};
use super::ownership_transition::{
    run_transition, CatchUpEvidence, CommitWatermark, TransitionError, TransitionKind,
    TransitionOutcome, TransitionRequest,
};

/// Raw, point-in-time health signals for one member, read from the running
/// cluster through [`ClusterSignals::member_signals`]. The supervisor turns
/// these into a [`HealthScore`]; it owns no clock or counters itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberSignals {
    /// Time since the member's last heartbeat was received (liveness).
    pub since_last_heartbeat: Duration,
    /// How many WAL LSNs the member trails the range commit watermark by, as an
    /// aggregate liveness-of-replication signal. Zero means fully caught up.
    pub replication_lag_lsn: u64,
    /// Observed errors from the member in the recent observation window.
    pub recent_errors: u32,
    /// How long the member has been *continuously* below the failover
    /// threshold. Zero for a healthy member; the caller resets it the moment the
    /// member recovers. This is the grace-period input that damps flapping —
    /// the supervisor refuses to fail over until it reaches the policy's grace
    /// period.
    pub unhealthy_for: Duration,
}

impl MemberSignals {
    /// A perfectly healthy member: fresh heartbeat, no lag, no errors, never
    /// unhealthy. Handy as a test/observation baseline.
    pub fn healthy() -> Self {
        Self {
            since_last_heartbeat: Duration::ZERO,
            replication_lag_lsn: 0,
            recent_errors: 0,
            unhealthy_for: Duration::ZERO,
        }
    }
}

/// Gossip-derived member health inputs keyed by the same [`NodeIdentity`] the
/// supervisor already scores.
///
/// The tracker is deliberately just a transport adapter: it folds
/// signal-plane liveness and health-input messages into [`MemberSignals`], then
/// the existing [`HealthPolicy`] keeps doing all scoring and grace gating.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GossipMemberSignals {
    members: BTreeMap<NodeIdentity, GossipMemberState>,
}

impl GossipMemberSignals {
    pub fn record_received(
        &mut self,
        observed_at: Duration,
        signal: &ReceivedSignal,
    ) -> Result<(), NodeIdentityError> {
        self.record_message(observed_at, &signal.message)
    }

    pub fn record_message(
        &mut self,
        observed_at: Duration,
        message: &SignalPlaneMessage,
    ) -> Result<(), NodeIdentityError> {
        match message {
            SignalPlaneMessage::LivenessObservation(observation) => {
                let member = NodeIdentity::from_certificate_subject(&observation.observed)?;
                self.members
                    .entry(member)
                    .or_default()
                    .record_liveness(observed_at, observation.status);
            }
            SignalPlaneMessage::MemberHealthInput(input) => {
                let member = NodeIdentity::from_certificate_subject(&input.member)?;
                self.members.entry(member).or_default().record_health(input);
            }
            SignalPlaneMessage::LoadMetricSample(_)
            | SignalPlaneMessage::CatalogVersionHint(_)
            | SignalPlaneMessage::TopologyHint(_) => {}
        }
        Ok(())
    }

    pub fn member_signals_at(
        &self,
        member: &NodeIdentity,
        now: Duration,
        policy: &HealthPolicy,
    ) -> MemberSignals {
        self.members
            .get(member)
            .map(|state| state.to_member_signals(now, policy))
            .unwrap_or_else(MemberSignals::healthy)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GossipMemberState {
    liveness: LivenessStatus,
    liveness_since: Duration,
    replication_lag_lsn: u64,
    recent_errors: u32,
}

impl Default for GossipMemberState {
    fn default() -> Self {
        Self {
            liveness: LivenessStatus::Alive,
            liveness_since: Duration::ZERO,
            replication_lag_lsn: 0,
            recent_errors: 0,
        }
    }
}

impl GossipMemberState {
    fn record_liveness(&mut self, observed_at: Duration, liveness: LivenessStatus) {
        if self.liveness != liveness {
            self.liveness = liveness;
            self.liveness_since = observed_at;
        }
    }

    fn record_health(&mut self, input: &MemberHealthInput) {
        self.replication_lag_lsn = input.replication_lag_records;
        self.recent_errors = if input.self_fenced {
            u32::MAX
        } else {
            input.error_count.saturating_add(u32::from(input.read_only))
        };
    }

    fn to_member_signals(&self, now: Duration, policy: &HealthPolicy) -> MemberSignals {
        let unhealthy_for = now.saturating_sub(self.liveness_since);
        let (since_last_heartbeat, unhealthy_for) = match self.liveness {
            LivenessStatus::Alive => (Duration::ZERO, Duration::ZERO),
            LivenessStatus::Suspect => (half_duration(policy.heartbeat_timeout), Duration::ZERO),
            LivenessStatus::Unreachable => (policy.heartbeat_timeout, unhealthy_for),
        };

        MemberSignals {
            since_last_heartbeat,
            replication_lag_lsn: self.replication_lag_lsn,
            recent_errors: self.recent_errors,
            unhealthy_for,
        }
    }
}

fn half_duration(duration: Duration) -> Duration {
    Duration::from_secs_f64(duration.as_secs_f64() / 2.0)
}

/// [`ClusterSignals`] view that gets member health from gossip observations and
/// delegates watermarks/catch-up evidence to the existing control-plane source.
pub struct GossipDerivedSignals<'a, S: ClusterSignals + ?Sized> {
    gossip: &'a GossipMemberSignals,
    delegate: &'a S,
    now: Duration,
    policy: HealthPolicy,
}

impl<'a, S: ClusterSignals + ?Sized> GossipDerivedSignals<'a, S> {
    pub fn new(
        gossip: &'a GossipMemberSignals,
        delegate: &'a S,
        now: Duration,
        policy: HealthPolicy,
    ) -> Self {
        Self {
            gossip,
            delegate,
            now,
            policy,
        }
    }
}

/// How a member's [`HealthScore`] classifies against the policy thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthClass {
    /// Above the degraded threshold — a fully serving member.
    Healthy,
    /// Below the degraded threshold but above the failover threshold — observed
    /// as impaired, but **not** failed over. Surfacing this is what lets an
    /// operator see trouble building before it becomes an outage.
    Degraded,
    /// At or below the failover threshold — a failover candidate *once the grace
    /// period has elapsed*.
    Failed,
}

/// A member's combined health, with the per-axis sub-scores kept visible so an
/// operator (or a test) can see *why* a member scored as it did rather than
/// just the verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthScore {
    /// Combined 0..=100 score (higher is healthier).
    pub overall: u8,
    /// Liveness sub-score from the heartbeat age (0..=100).
    pub liveness: u8,
    /// Replication-lag sub-score (0..=100).
    pub lag: u8,
    /// Recent-error sub-score (0..=100).
    pub errors: u8,
    /// The classification the combined score falls into.
    pub class: HealthClass,
}

impl HealthScore {
    pub fn is_healthy(&self) -> bool {
        self.class == HealthClass::Healthy
    }

    pub fn is_failed(&self) -> bool {
        self.class == HealthClass::Failed
    }
}

/// The tunables that turn raw signals into a [`HealthScore`] and gate failover.
///
/// The defaults ([`HealthPolicy::default`]) are deliberately conservative:
/// generous enough that an ordinary hiccup does not trip a failover, with a
/// grace period long enough to ride out a transient blip.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthPolicy {
    /// Heartbeat age at or beyond which the liveness sub-score bottoms out at 0.
    pub heartbeat_timeout: Duration,
    /// Replication lag (LSNs) at or beyond which the lag sub-score bottoms out.
    pub max_replication_lag: u64,
    /// Recent-error count at or beyond which the error sub-score bottoms out.
    pub max_recent_errors: u32,
    /// Score (inclusive) at or below which a member is [`Failed`](HealthClass::Failed).
    pub failover_threshold: u8,
    /// Score (inclusive) at or below which a member is at least
    /// [`Degraded`](HealthClass::Degraded). Must be `>= failover_threshold`.
    pub degraded_threshold: u8,
    /// How long a member must stay continuously `Failed` before the supervisor
    /// will fail it over. The flapping damper: a shorter blip never triggers a
    /// transition.
    pub grace_period: Duration,
}

impl Default for HealthPolicy {
    fn default() -> Self {
        Self {
            heartbeat_timeout: Duration::from_secs(10),
            max_replication_lag: 10_000,
            max_recent_errors: 20,
            failover_threshold: 30,
            degraded_threshold: 70,
            grace_period: Duration::from_secs(30),
        }
    }
}

/// Linear sub-score in 0..=100: full marks at `0`, zero at/after `limit`.
fn ramp_down(value: f64, limit: f64) -> u8 {
    if limit <= 0.0 {
        // No tolerance configured: anything non-zero is a total failure on this
        // axis, zero is perfect.
        return if value <= 0.0 { 100 } else { 0 };
    }
    let clamped = value.min(limit);
    (100.0 * (1.0 - clamped / limit)).round() as u8
}

impl HealthPolicy {
    /// Combine raw `signals` into a [`HealthScore`] under this policy.
    ///
    /// The three serving signals fold into the overall score with a
    /// liveness-heavy weighting (liveness 70%, lag 20%, errors 10%): a member
    /// whose heartbeat has fully lapsed must be able to reach the failover
    /// threshold on liveness alone — a crashed node stops heartbeating but its
    /// *last-known* lag and error counts may still look fine, so trusting them
    /// would wedge failover shut. At the same time a live owner that is far
    /// behind or erroring is penalised rather than trusted blindly, and a
    /// *brief* heartbeat gap with good lag/errors stays out of the failover band
    /// (which a single short fixed timeout could not express). The grace-period
    /// signal (`unhealthy_for`) is *not* part of the score — it gates the
    /// failover action in [`failover_eligible`](Self::failover_eligible).
    pub fn evaluate(&self, signals: &MemberSignals) -> HealthScore {
        let liveness = ramp_down(
            signals.since_last_heartbeat.as_secs_f64(),
            self.heartbeat_timeout.as_secs_f64(),
        );
        let lag = ramp_down(
            signals.replication_lag_lsn as f64,
            self.max_replication_lag as f64,
        );
        let errors = ramp_down(signals.recent_errors as f64, self.max_recent_errors as f64);

        let overall =
            (liveness as f64 * 0.7 + lag as f64 * 0.2 + errors as f64 * 0.1).round() as u8;
        let class = if overall <= self.failover_threshold {
            HealthClass::Failed
        } else if overall <= self.degraded_threshold {
            HealthClass::Degraded
        } else {
            HealthClass::Healthy
        };

        HealthScore {
            overall,
            liveness,
            lag,
            errors,
            class,
        }
    }

    /// Whether a member with this `score` and these `signals` is eligible for
    /// automatic failover: it must be [`Failed`](HealthClass::Failed) **and**
    /// have stayed unhealthy for at least the grace period. A `Failed` member
    /// still inside the grace window is held back — the flapping damper.
    pub fn failover_eligible(&self, score: &HealthScore, signals: &MemberSignals) -> bool {
        score.is_failed() && signals.unhealthy_for >= self.grace_period
    }
}

/// The cluster state the supervisor reads but does not own: per-member health
/// signals, per-range commit watermarks, and per-candidate catch-up evidence.
///
/// Production backs this onto the heartbeat tracker, the replica registry, and
/// the per-range stream progress (issue #992); tests back it onto a scripted
/// fake. Keeping it behind a trait is what makes the supervisor a pure policy.
pub trait ClusterSignals {
    /// Current raw health signals for `member`.
    fn member_signals(&self, member: &NodeIdentity) -> MemberSignals;

    /// The range commit watermark a promotion candidate must cover for
    /// `(collection, range_id)` — the highest `(term, lsn)` known durable under
    /// the range's commit policy.
    fn commit_watermark(&self, collection: &CollectionId, range_id: RangeId) -> CommitWatermark;

    /// The catch-up evidence the supervisor has for `candidate` on the range, or
    /// `None` if the candidate's progress is unknown (in which case it cannot be
    /// promoted — fail closed).
    fn catch_up(
        &self,
        collection: &CollectionId,
        range_id: RangeId,
        candidate: &NodeIdentity,
    ) -> Option<CatchUpEvidence>;
}

impl<S: ClusterSignals + ?Sized> ClusterSignals for GossipDerivedSignals<'_, S> {
    fn member_signals(&self, member: &NodeIdentity) -> MemberSignals {
        self.gossip
            .member_signals_at(member, self.now, &self.policy)
    }

    fn commit_watermark(&self, collection: &CollectionId, range_id: RangeId) -> CommitWatermark {
        self.delegate.commit_watermark(collection, range_id)
    }

    fn catch_up(
        &self,
        collection: &CollectionId,
        range_id: RangeId,
        candidate: &NodeIdentity,
    ) -> Option<CatchUpEvidence> {
        self.delegate.catch_up(collection, range_id, candidate)
    }
}

/// A safe, validated promotion the supervisor proposes for one range: the failed
/// owner, the chosen caught-up candidate, the owner's health at decision time,
/// and the [`TransitionRequest`] (already carrying the three-part CAS,
/// watermark, and catch-up evidence) to run through the transition machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedPromotion {
    pub collection: CollectionId,
    pub range_id: RangeId,
    pub failed_owner: NodeIdentity,
    pub candidate: NodeIdentity,
    pub candidate_score: HealthScore,
    pub owner_score: HealthScore,
    pub request: TransitionRequest,
}

/// Why a failing owner's range could **not** be failed over. Surfaced rather
/// than silently skipped, so an operator can see a range that needs attention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockedReason {
    /// The owner is failing but no replica is a safe candidate — none is an
    /// authorized data member with catch-up evidence covering the commit
    /// watermark. Failing over here could lose committed writes.
    NoSafeCandidate,
}

/// A failing owner's range with no safe failover target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedFailover {
    pub collection: CollectionId,
    pub range_id: RangeId,
    pub failed_owner: NodeIdentity,
    pub owner_score: HealthScore,
    pub reason: BlockedReason,
}

/// The supervisor's decision for one scan: the safe promotions to run and the
/// failing ranges with no safe target. A cluster with all owners healthy yields
/// an empty plan ([`is_empty`](Self::is_empty)) — the healthy no-op.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FailoverPlan {
    /// Safe, ready-to-run promotions, in `(collection, range_id)` order.
    pub promotions: Vec<PlannedPromotion>,
    /// Failing ranges that have no safe candidate.
    pub blocked: Vec<BlockedFailover>,
}

impl FailoverPlan {
    /// Nothing to do — every owner is healthy (or degraded-but-not-failed, or
    /// within its grace period). The healthy no-op the supervisor must produce
    /// for a stable cluster.
    pub fn is_empty(&self) -> bool {
        self.promotions.is_empty() && self.blocked.is_empty()
    }
}

/// The cluster supervisor: health scoring + automatic range failover planning.
///
/// Holds only the [`HealthPolicy`]; all live state is read through
/// [`ClusterSignals`] at scan time, so one supervisor instance serves the whole
/// cluster lifetime.
#[derive(Debug, Clone, Default)]
pub struct ClusterSupervisor {
    policy: HealthPolicy,
}

impl ClusterSupervisor {
    /// A supervisor with the given health policy.
    pub fn new(policy: HealthPolicy) -> Self {
        Self { policy }
    }

    pub fn policy(&self) -> &HealthPolicy {
        &self.policy
    }

    /// Score a single member's health under the policy. The building block of
    /// degraded-member detection: an operator surface calls this for every
    /// authorized member to render a health view.
    pub fn assess(&self, signals: &MemberSignals) -> HealthScore {
        self.policy.evaluate(signals)
    }

    /// Score every authorized member of `membership`, in stable identity order.
    /// Includes healthy, degraded, and failed members alike — the input to a
    /// cluster health dashboard.
    pub fn assess_members(
        &self,
        membership: &MembershipCatalog,
        signals: &impl ClusterSignals,
    ) -> BTreeMap<NodeIdentity, HealthScore> {
        membership
            .members()
            .map(|m| {
                let id = m.identity().clone();
                let score = self.policy.evaluate(&signals.member_signals(&id));
                (id, score)
            })
            .collect()
    }

    /// Plan automatic failovers across the whole ownership catalog **without**
    /// mutating it. For each range whose owner is failover-eligible (Failed and
    /// past the grace period), pick the safest caught-up replica candidate and
    /// produce a [`PlannedPromotion`]; if no replica is safe, record a
    /// [`BlockedFailover`]. Owners that are healthy, merely degraded, or still
    /// inside their grace period produce nothing.
    pub fn plan_failovers(
        &self,
        membership: &MembershipCatalog,
        ownership: &ShardOwnershipCatalog,
        signals: &impl ClusterSignals,
    ) -> FailoverPlan {
        // entries() yields ranges in (collection, range_id) order, so the plan
        // is deterministic.
        let mut plan = FailoverPlan::default();

        for range in ownership.entries() {
            let owner = range.owner().clone();
            let owner_signals = signals.member_signals(&owner);
            let owner_score = self.policy.evaluate(&owner_signals);

            // Healthy or degraded-but-not-failed owners are left alone; a failed
            // owner still inside its grace period is held back (flapping damper).
            if !self.policy.failover_eligible(&owner_score, &owner_signals) {
                continue;
            }

            let collection = range.collection().clone();
            let range_id = range.range_id();
            let watermark = signals.commit_watermark(&collection, range_id);

            // Consider only safe candidates: a current replica, still an
            // authorized data member, not itself failed, with catch-up evidence
            // covering the commit watermark.
            let mut best: Option<(HealthScore, CatchUpEvidence, NodeIdentity)> = None;
            for candidate in range.replicas() {
                if !membership
                    .member(candidate)
                    .is_some_and(|m| m.kind().holds_data())
                {
                    continue;
                }
                let cand_score = self.policy.evaluate(&signals.member_signals(candidate));
                if cand_score.is_failed() {
                    // Promoting a failed replica just moves the outage; skip it.
                    continue;
                }
                let Some(evidence) = signals.catch_up(&collection, range_id, candidate) else {
                    continue;
                };
                if !evidence.covers(watermark) {
                    // Replica is a copy of the range but has not caught up to the
                    // commit watermark — promoting it could lose committed
                    // writes. This is the unsafe-candidate rejection.
                    continue;
                }

                // Prefer the healthiest candidate; break ties by stable identity
                // order for determinism.
                let better = match &best {
                    None => true,
                    Some((best_score, _, best_id)) => {
                        cand_score.overall > best_score.overall
                            || (cand_score.overall == best_score.overall && candidate < best_id)
                    }
                };
                if better {
                    best = Some((cand_score, evidence, candidate.clone()));
                }
            }

            match best {
                Some((candidate_score, evidence, candidate)) => {
                    let request = TransitionRequest::new(
                        TransitionKind::Promote,
                        collection.clone(),
                        range_id,
                        owner.clone(),
                        range.epoch(),
                        range.version(),
                        candidate.clone(),
                        watermark,
                    )
                    .with_evidence(evidence)
                    .with_replicas(remaining_replicas(range.replicas(), &candidate));
                    plan.promotions.push(PlannedPromotion {
                        collection,
                        range_id,
                        failed_owner: owner,
                        candidate,
                        candidate_score,
                        owner_score,
                        request,
                    });
                }
                None => plan.blocked.push(BlockedFailover {
                    collection,
                    range_id,
                    failed_owner: owner,
                    owner_score,
                    reason: BlockedReason::NoSafeCandidate,
                }),
            }
        }

        plan
    }

    /// Plan failovers and immediately run the safe promotions through the
    /// ownership transition machine, fencing each failed owner via the epoch
    /// bump. Returns the activated [`TransitionOutcome`]s and the surviving
    /// [`FailoverPlan`] (whose `blocked` entries still need attention; its
    /// `promotions` are the requests that were run).
    ///
    /// Each promotion is an independent catalog entry, so running them in
    /// sequence never invalidates another's CAS. A promotion whose CAS lost a
    /// race (the catalog moved between planning and activation) surfaces as a
    /// [`TransitionError`] in the returned vector rather than aborting the rest.
    pub fn run_failovers(
        &self,
        membership: &MembershipCatalog,
        ownership: &mut ShardOwnershipCatalog,
        signals: &impl ClusterSignals,
    ) -> (
        Vec<Result<TransitionOutcome, TransitionError>>,
        FailoverPlan,
    ) {
        let plan = self.plan_failovers(membership, ownership, signals);
        let outcomes = plan
            .promotions
            .iter()
            .map(|p| run_transition(ownership, &p.request))
            .collect();
        (outcomes, plan)
    }
}

/// The replica set the new owner carries after promotion: the old replica set
/// minus the promoted candidate (it becomes owner, not its own replica). The
/// failed owner is intentionally *not* added back as a replica — it is fenced
/// and presumed down; the rebalancer re-replicates once it returns or is
/// replaced.
fn remaining_replicas(replicas: &[NodeIdentity], promoted: &NodeIdentity) -> Vec<NodeIdentity> {
    replicas
        .iter()
        .filter(|r| *r != promoted)
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::membership::{ClusterId, ClusterMember, MemberKind};
    use crate::cluster::ownership::{
        CatalogVersion, OwnershipEpoch, PlacementMetadata, RangeBounds, RangeOwnership, RangeRole,
        RangeWriteReject, ShardKeyMode,
    };
    use crate::replication::LivenessObservation;
    use std::collections::HashMap;

    fn ident(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).unwrap()
    }

    fn collection(name: &str) -> CollectionId {
        CollectionId::new(name).unwrap()
    }

    fn membership(members: &[&str]) -> MembershipCatalog {
        MembershipCatalog::new(
            ClusterId::new("cluster-x").unwrap(),
            members
                .iter()
                .map(|m| ClusterMember::joined_empty(ident(m), MemberKind::Data)),
        )
    }

    fn catalog_with(owner: &str, replicas: &[&str]) -> (ShardOwnershipCatalog, CollectionId) {
        let orders = collection("orders");
        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(RangeOwnership::establish(
                orders.clone(),
                RangeId::new(1),
                ShardKeyMode::Hash,
                RangeBounds::full(),
                ident(owner),
                replicas.iter().map(|r| ident(r)),
                PlacementMetadata::with_replication_factor(3),
            ))
            .unwrap();
        (catalog, orders)
    }

    struct FakeSignals {
        members: HashMap<NodeIdentity, MemberSignals>,
        watermark: CommitWatermark,
        catch_up: HashMap<NodeIdentity, CatchUpEvidence>,
    }

    impl FakeSignals {
        fn new(watermark: CommitWatermark) -> Self {
            Self {
                members: HashMap::new(),
                watermark,
                catch_up: HashMap::new(),
            }
        }

        fn with_member(mut self, cn: &str, signals: MemberSignals) -> Self {
            self.members.insert(ident(cn), signals);
            self
        }

        fn with_catch_up(mut self, cn: &str, applied_term: u64, applied_lsn: u64) -> Self {
            self.catch_up.insert(
                ident(cn),
                CatchUpEvidence::new(ident(cn), applied_term, applied_lsn),
            );
            self
        }
    }

    impl ClusterSignals for FakeSignals {
        fn member_signals(&self, member: &NodeIdentity) -> MemberSignals {
            self.members
                .get(member)
                .copied()
                .unwrap_or_else(MemberSignals::healthy)
        }
        fn commit_watermark(&self, _: &CollectionId, _: RangeId) -> CommitWatermark {
            self.watermark
        }
        fn catch_up(
            &self,
            _: &CollectionId,
            _: RangeId,
            c: &NodeIdentity,
        ) -> Option<CatchUpEvidence> {
            self.catch_up.get(c).cloned()
        }
    }

    fn sig(hb_s: u64, lag: u64, errs: u32, unhealthy_s: u64) -> MemberSignals {
        MemberSignals {
            since_last_heartbeat: Duration::from_secs(hb_s),
            replication_lag_lsn: lag,
            recent_errors: errs,
            unhealthy_for: Duration::from_secs(unhealthy_s),
        }
    }

    fn failed_signals() -> MemberSignals {
        sig(60, 50_000, 100, 60)
    }

    fn gossip_with(
        observer: &str,
        observed: &str,
        incarnation: u64,
        status: LivenessStatus,
        error_count: u32,
        replication_lag_records: u64,
    ) -> GossipMemberSignals {
        let mut gossip = GossipMemberSignals::default();
        gossip
            .record_message(
                Duration::ZERO,
                &SignalPlaneMessage::LivenessObservation(LivenessObservation {
                    observer: observer.to_string(),
                    observed: observed.to_string(),
                    incarnation,
                    status,
                }),
            )
            .unwrap();
        gossip
            .record_message(
                Duration::ZERO,
                &SignalPlaneMessage::MemberHealthInput(MemberHealthInput {
                    member: observed.to_string(),
                    error_count,
                    replication_lag_records,
                    read_only: false,
                    self_fenced: false,
                }),
            )
            .unwrap();
        gossip
    }

    #[test]
    fn health_scoring_matrix_across_axes() {
        let policy = HealthPolicy::default();
        // (signals, expected_overall, expected_class, expected_subscores_opt)
        let cases = [
            (
                MemberSignals::healthy(),
                100,
                HealthClass::Healthy,
                Some((100, 100, 100)),
            ),
            (
                sig(2, 0, 0, 0),
                86,
                HealthClass::Healthy,
                Some((80, 100, 100)),
            ),
            (
                sig(0, 10_000, 20, 0),
                70,
                HealthClass::Degraded,
                Some((100, 0, 0)),
            ),
            (
                sig(30, 0, 0, 30),
                30,
                HealthClass::Failed,
                Some((0, 100, 100)),
            ),
            (
                sig(30, 50_000, 100, 30),
                0,
                HealthClass::Failed,
                Some((0, 0, 0)),
            ),
        ];
        for (signals, expected_overall, expected_class, subs) in cases {
            let score = policy.evaluate(&signals);
            assert_eq!(
                (score.overall, score.class),
                (expected_overall, expected_class)
            );
            if let Some((liv, lag, err)) = subs {
                assert_eq!((score.liveness, score.lag, score.errors), (liv, lag, err));
            }
        }
    }

    #[test]
    fn healthy_degraded_and_within_grace_owners_are_not_failed_over() {
        let supervisor = ClusterSupervisor::default();

        // Healthy cluster -> empty plan.
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let (catalog, _) = catalog_with("CN=node-a", &["CN=node-b", "CN=node-c"]);
        assert!(supervisor
            .plan_failovers(
                &members,
                &catalog,
                &FakeSignals::new(CommitWatermark::new(1, 10))
            )
            .is_empty());

        // Degraded owner is observable as Degraded but not failed over.
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let (catalog, _) = catalog_with("CN=node-a", &["CN=node-b"]);
        let degraded = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", sig(0, 10_000, 20, 0));
        assert_eq!(
            supervisor
                .assess(&degraded.member_signals(&ident("CN=node-a")))
                .class,
            HealthClass::Degraded
        );
        assert!(supervisor
            .plan_failovers(&members, &catalog, &degraded)
            .is_empty());

        // Flapping owner scored Failed but inside 30s grace period is damped.
        let flapping = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", sig(30, 50_000, 100, 2))
            .with_catch_up("CN=node-b", 1, 10);
        assert_eq!(
            supervisor
                .assess(&flapping.member_signals(&ident("CN=node-a")))
                .class,
            HealthClass::Failed
        );
        assert!(supervisor
            .plan_failovers(&members, &catalog, &flapping)
            .is_empty());
    }

    #[test]
    fn safe_promotion_fences_old_owner_updates_replicas_and_prefers_healthiest() {
        let supervisor = ClusterSupervisor::default();
        let members = membership(&["CN=node-a", "CN=node-b", "CN=node-c"]);
        let (mut catalog, orders) = catalog_with("CN=node-a", &["CN=node-b", "CN=node-c"]);
        let signals = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", failed_signals())
            .with_catch_up("CN=node-b", 1, 10)
            .with_catch_up("CN=node-c", 1, 10);

        let (outcomes, plan) = supervisor.run_failovers(&members, &mut catalog, &signals);
        assert_eq!(plan.promotions.len(), 1);
        assert!(plan.blocked.is_empty());
        assert_eq!(
            (
                &plan.promotions[0].failed_owner,
                &plan.promotions[0].candidate
            ),
            (&ident("CN=node-a"), &ident("CN=node-b"))
        );
        let outcome = outcomes[0].as_ref().expect("promotion should activate");
        assert_eq!(outcome.kind, TransitionKind::Promote);
        assert!(outcome.fenced_old_owner());
        assert_eq!(outcome.new_owner, ident("CN=node-b"));

        let range = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(
            (range.owner(), range.role_of(&ident("CN=node-b"))),
            (&ident("CN=node-b"), RangeRole::Owner)
        );
        assert!(!range.replicas().contains(&ident("CN=node-b")));
        assert!(range.replicas().contains(&ident("CN=node-c")));
        assert!(!range.replicas().contains(&ident("CN=node-a")));
        assert!(matches!(
            catalog
                .admit_public_write(
                    &ident("CN=node-a"),
                    &orders,
                    b"k",
                    OwnershipEpoch::initial()
                )
                .unwrap_err(),
            RangeWriteReject::NotOwner { .. } | RangeWriteReject::StaleEpoch { .. }
        ));

        // Healthier candidate wins over lower identity tie-break.
        let (catalog2, _) = catalog_with("CN=node-a", &["CN=node-b", "CN=node-c"]);
        let health_pref = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", failed_signals())
            .with_member("CN=node-b", sig(4, 0, 0, 0))
            .with_member("CN=node-c", MemberSignals::healthy())
            .with_catch_up("CN=node-b", 1, 10)
            .with_catch_up("CN=node-c", 1, 10);
        let plan2 = supervisor.plan_failovers(&members, &catalog2, &health_pref);
        assert_eq!(plan2.promotions.len(), 1);
        assert_eq!(plan2.promotions[0].candidate, ident("CN=node-c"));
    }

    #[test]
    fn unsafe_unknown_non_replica_and_failed_candidates_block_failover() {
        let supervisor = ClusterSupervisor::default();

        // 1. Replica one LSN behind commit watermark -> blocked and catalog untouched.
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let (mut catalog, orders) = catalog_with("CN=node-a", &["CN=node-b"]);
        let behind = FakeSignals::new(CommitWatermark::new(2, 50))
            .with_member("CN=node-a", failed_signals())
            .with_catch_up("CN=node-b", 2, 49);
        let (outcomes, plan) = supervisor.run_failovers(&members, &mut catalog, &behind);
        assert!(plan.promotions.is_empty() && outcomes.is_empty());
        assert_eq!(plan.blocked.len(), 1);
        assert_eq!(
            (&plan.blocked[0].reason, &plan.blocked[0].failed_owner),
            (&BlockedReason::NoSafeCandidate, &ident("CN=node-a"))
        );
        let range = catalog.range(&orders, RangeId::new(1)).unwrap();
        assert_eq!(
            (range.owner(), range.epoch(), range.version()),
            (
                &ident("CN=node-a"),
                OwnershipEpoch::initial(),
                CatalogVersion::initial()
            )
        );

        // 2. Unknown catch-up progress -> blocked.
        let unknown = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", failed_signals());
        let plan = supervisor.plan_failovers(&members, &catalog, &unknown);
        assert_eq!(plan.blocked.len(), 1);
        assert_eq!(plan.blocked[0].reason, BlockedReason::NoSafeCandidate);

        // 3. Non-replica caught-up member -> blocked.
        let non_rep_members = membership(&["CN=node-a", "CN=node-c"]);
        let (no_rep_cat, _) = catalog_with("CN=node-a", &[]);
        let non_rep_sig = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", failed_signals())
            .with_catch_up("CN=node-c", 9, 999);
        let plan = supervisor.plan_failovers(&non_rep_members, &no_rep_cat, &non_rep_sig);
        assert_eq!(plan.blocked.len(), 1);
        assert!(plan.promotions.is_empty());

        // 4. Caught-up replica that is itself Failed -> blocked.
        let failed_rep = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", failed_signals())
            .with_member("CN=node-b", failed_signals())
            .with_catch_up("CN=node-b", 1, 10);
        let plan = supervisor.plan_failovers(&members, &catalog, &failed_rep);
        assert_eq!(plan.blocked.len(), 1);
        assert_eq!(plan.blocked[0].reason, BlockedReason::NoSafeCandidate);
    }

    #[test]
    fn assess_members_and_gossip_derived_signals() {
        let supervisor = ClusterSupervisor::default();
        let members = membership(&["CN=node-a", "CN=node-b"]);
        let signals = FakeSignals::new(CommitWatermark::new(1, 10))
            .with_member("CN=node-a", failed_signals());
        let scores = supervisor.assess_members(&members, &signals);
        assert_eq!(scores.len(), 2);
        assert_eq!(scores[&ident("CN=node-a")].class, HealthClass::Failed);
        assert_eq!(scores[&ident("CN=node-b")].class, HealthClass::Healthy);

        // Gossip Alive observation keeps member healthy without direct heartbeat.
        let policy = HealthPolicy::default();
        let alive_gossip = gossip_with("CN=node-c", "CN=node-a", 1, LivenessStatus::Alive, 0, 0);
        let s =
            alive_gossip.member_signals_at(&ident("CN=node-a"), Duration::from_secs(60), &policy);
        assert_eq!(s, MemberSignals::healthy());
        assert_eq!(policy.evaluate(&s).class, HealthClass::Healthy);

        // Gossip Unreachable observation crosses grace period and triggers failover.
        let fast_policy = HealthPolicy {
            grace_period: Duration::from_secs(5),
            ..HealthPolicy::default()
        };
        let fast_sup = ClusterSupervisor::new(fast_policy);
        let (mut catalog, _) = catalog_with("CN=node-a", &["CN=node-b"]);
        let base = FakeSignals::new(CommitWatermark::new(1, 10)).with_catch_up("CN=node-b", 1, 10);
        let dead_gossip = gossip_with(
            "CN=node-b",
            "CN=node-a",
            2,
            LivenessStatus::Unreachable,
            100,
            50_000,
        );
        let derived =
            GossipDerivedSignals::new(&dead_gossip, &base, fast_policy.grace_period, fast_policy);
        let (outcomes, plan) = fast_sup.run_failovers(&members, &mut catalog, &derived);
        assert_eq!(plan.promotions.len(), 1);
        assert_eq!(
            (
                &plan.promotions[0].failed_owner,
                &plan.promotions[0].candidate
            ),
            (&ident("CN=node-a"), &ident("CN=node-b"))
        );
        assert!(outcomes[0].as_ref().unwrap().fenced_old_owner());
    }
}
