//! Ownership leases and owner self-fence behavior (issue #997, PRD #987,
//! ADR 0037).
//!
//! The [`ShardOwnershipCatalog`] (issue #989) records *who* owns a range and the
//! [ownership-transition machine](super::ownership_transition) is the only
//! sanctioned way to *move* that authority. But catalog ownership alone is not
//! enough to make a durable write safe: a node that the catalog still names as
//! owner may have been partitioned away from the Cluster Supervisor, so the rest
//! of the cluster has already moved on without it being able to learn so. The
//! ownership *lease* closes that gap.
//!
//! Per the glossary an **ownership lease** is *"time-bounded authority for a range
//! owner to accept durable writes, issued under the current Cluster Supervisor
//! term and ownership epoch. If the Supervisor loses majority, owners may continue
//! only until their valid lease expires."* The lease is the owner's *positive*
//! permission to write — without a currently-valid one it must stop, even if the
//! catalog still names it owner and nothing has explicitly deposed it.
//!
//! ## What a lease binds together
//!
//! An [`OwnershipLease`] ties four identities together, matching ADR 0037's
//! "expected term and ownership epoch" fencing inputs plus the range and owner the
//! authority is *for*:
//!
//! * [`SupervisorTerm`] — the Cluster Supervisor term the lease was granted under.
//!   When the Supervisor term advances (a new Supervisor leader), an old lease no
//!   longer matches and the owner self-fences.
//! * [`CollectionId`] + [`RangeId`] — the single range this authority covers. A
//!   lease is per-range, exactly like [`RangeRole`].
//! * `owner` ([`NodeIdentity`]) — the node the authority was issued to.
//! * [`OwnershipEpoch`] — the ownership epoch in force when the lease was granted.
//!   If ownership moves (the epoch bumps via a [transition](super::ownership_transition)),
//!   the lease no longer matches the catalog and the owner self-fences.
//!
//! plus a `[granted_at_ms, expires_at_ms)` validity window — the *time-bounded*
//! part. Those millisecond values are the holder's monotonic clock readings from
//! grant time: wall-clock jumps are never part of lease validity and therefore
//! can neither extend nor shorten write authority. Time is passed in explicitly
//! (`now_ms`) so the whole module stays a pure, deterministic data model with no
//! clock I/O, just like its siblings.
//!
//! ## Self-fence and read-only mode
//!
//! [`LeasedOwner`] is the owner's local view of its own lease. It answers one
//! question — *may I take a durable write right now?* — by [`evaluate`] against the
//! current Supervisor term, the range's current ownership epoch, and the current
//! time. The answer is an [`OwnerWriteMode`]: either [`Durable`] (a valid lease
//! covers the write) or [`Fenced`] with the [`FenceReason`] that revoked authority.
//! An owner self-fences — per the glossary's **owner self-fence** — when its lease
//! *expires*, is *revoked*, or no longer matches the current *Supervisor term* or
//! *ownership epoch*; it does not wait for clients to stop routing to it.
//!
//! A fenced owner is not dead: per the glossary's **self-fenced read mode** it
//! *"may continue serving explicitly stale/read-only requests and replication
//! catch-up, while rejecting durable writes until quorum/lease authority is
//! restored."* [`admit_request`](LeasedOwner::admit_request) encodes exactly that —
//! a [`DurableWrite`](RangeRequest::DurableWrite) is rejected once fenced, while a
//! [`StaleRead`](RangeRequest::StaleRead) and
//! [`ReplicationCatchUp`](RangeRequest::ReplicationCatchUp) are still served.
//!
//! ## Lease *in addition to* ownership
//!
//! [`admit_durable_write`] is the combined gate the public write path calls: it
//! first routes the key and checks catalog ownership (the [`RangeRole`] gate from
//! issue #990), then requires a valid lease on top. A node that is the catalog
//! owner but holds no current lease is rejected — "durable writes require a valid
//! current ownership lease *in addition to* matching range ownership".
//! The lease is intentionally never the sole guard: ownership-epoch admission
//! remains the authoritative safety mechanism, and the lease only contributes the
//! liveness deadline for an otherwise-current owner.
//!
//! [`evaluate`]: LeasedOwner::evaluate
//! [`Durable`]: OwnerWriteMode::Durable
//! [`Fenced`]: OwnerWriteMode::Fenced

use super::identity::NodeIdentity;
use super::ownership::{
    CatalogVersion, CollectionId, OwnershipEpoch, RangeId, RangeOwnership, RangeRole,
    ShardOwnershipCatalog,
};

/// The Cluster Supervisor term an ownership lease is granted under.
///
/// A lease is authority *"issued under the current Cluster Supervisor term"*: when
/// a new Supervisor leader is elected the term advances, and a lease stamped with
/// an older term no longer matches — its holder self-fences
/// ([`FenceReason::TermSuperseded`]). This is the control-plane analogue of the
/// replication term that fences a deposed primary (ADR 0030).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SupervisorTerm(u64);

impl SupervisorTerm {
    /// The term a freshly-bootstrapped Supervisor starts at.
    pub fn genesis() -> Self {
        Self(1)
    }

    pub fn new(value: u64) -> Self {
        Self(value)
    }

    pub fn value(self) -> u64 {
        self.0
    }

    /// The next term, as minted when a new Supervisor leader is elected.
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl std::fmt::Display for SupervisorTerm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// One local clock sample used by the lease holder.
///
/// Only [`monotonic_ms`](Self::monotonic_ms) participates in lease expiry. The
/// wall-clock value is carried for callers that sample both clocks together, but
/// this model deliberately ignores it so NTP or operator wall-clock corrections
/// cannot alter authority duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseClockSample {
    monotonic_ms: u64,
    wall_ms: u64,
}

impl LeaseClockSample {
    pub fn new(monotonic_ms: u64, wall_ms: u64) -> Self {
        Self {
            monotonic_ms,
            wall_ms,
        }
    }

    pub fn monotonic(monotonic_ms: u64) -> Self {
        Self {
            monotonic_ms,
            wall_ms: 0,
        }
    }

    pub fn monotonic_ms(self) -> u64 {
        self.monotonic_ms
    }

    pub fn wall_ms(self) -> u64 {
        self.wall_ms
    }
}

/// Configuration-time lease clock discipline.
///
/// The safety margin must cover the operator's configured maximum inter-node
/// clock drift. Epoch admission is still the safety mechanism; this validation
/// prevents configuring a lease liveness margin that is narrower than the clock
/// uncertainty the cluster claims to tolerate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnershipLeaseClockConfig {
    lease_ttl_ms: u64,
    safety_margin_ms: u64,
    max_clock_drift_ms: u64,
}

impl OwnershipLeaseClockConfig {
    pub fn new(
        lease_ttl_ms: u64,
        safety_margin_ms: u64,
        max_clock_drift_ms: u64,
    ) -> Result<Self, LeaseClockConfigError> {
        if safety_margin_ms < max_clock_drift_ms {
            return Err(LeaseClockConfigError::SafetyMarginBelowMaxDrift {
                safety_margin_ms,
                max_clock_drift_ms,
            });
        }
        Ok(Self {
            lease_ttl_ms,
            safety_margin_ms,
            max_clock_drift_ms,
        })
    }

    pub fn lease_ttl_ms(self) -> u64 {
        self.lease_ttl_ms
    }

    pub fn safety_margin_ms(self) -> u64 {
        self.safety_margin_ms
    }

    pub fn max_clock_drift_ms(self) -> u64 {
        self.max_clock_drift_ms
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseClockConfigError {
    SafetyMarginBelowMaxDrift {
        safety_margin_ms: u64,
        max_clock_drift_ms: u64,
    },
}

impl std::fmt::Display for LeaseClockConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SafetyMarginBelowMaxDrift {
                safety_margin_ms,
                max_clock_drift_ms,
            } => write!(
                f,
                "ownership lease safety margin {safety_margin_ms} ms is below configured max clock drift {max_clock_drift_ms} ms"
            ),
        }
    }
}

impl std::error::Error for LeaseClockConfigError {}

/// Time-bounded write authority for one range owner, issued under a Supervisor
/// term and ownership epoch.
///
/// A lease is the owner's *positive* permission to take durable writes. It is
/// per-range (it names its [`CollectionId`] + [`RangeId`]), bound to the owner it
/// was issued to, and valid only on the holder's monotonic
/// `[granted_at_ms, expires_at_ms)` window and only while the Supervisor term and
/// ownership epoch it carries still match the live cluster. The owner
/// re-validates it on every durable write through [`LeasedOwner::evaluate`];
/// once any binding no longer holds, the owner self-fences.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnershipLease {
    supervisor_term: SupervisorTerm,
    collection: CollectionId,
    range_id: RangeId,
    owner: NodeIdentity,
    epoch: OwnershipEpoch,
    granted_at_monotonic_ms: u64,
    expires_at_monotonic_ms: u64,
}

impl OwnershipLease {
    /// Grant a lease valid for `ttl_ms` from monotonic `granted_at_ms`, under
    /// `supervisor_term` and ownership `epoch`, for `owner`'s authority over
    /// `(collection, range_id)`.
    #[allow(clippy::too_many_arguments)]
    pub fn grant(
        supervisor_term: SupervisorTerm,
        collection: CollectionId,
        range_id: RangeId,
        owner: NodeIdentity,
        epoch: OwnershipEpoch,
        granted_at_ms: u64,
        ttl_ms: u64,
    ) -> Self {
        Self::grant_at_clock(
            supervisor_term,
            collection,
            range_id,
            owner,
            epoch,
            LeaseClockSample::monotonic(granted_at_ms),
            ttl_ms,
        )
    }

    /// Grant a lease from a holder-local clock sample. Expiry is derived only
    /// from the monotonic component of the sample; wall time is deliberately not
    /// retained in the lease authority calculation.
    #[allow(clippy::too_many_arguments)]
    pub fn grant_at_clock(
        supervisor_term: SupervisorTerm,
        collection: CollectionId,
        range_id: RangeId,
        owner: NodeIdentity,
        epoch: OwnershipEpoch,
        granted_at: LeaseClockSample,
        ttl_ms: u64,
    ) -> Self {
        let granted_at_monotonic_ms = granted_at.monotonic_ms();
        Self {
            supervisor_term,
            collection,
            range_id,
            owner,
            epoch,
            granted_at_monotonic_ms,
            expires_at_monotonic_ms: granted_at_monotonic_ms.saturating_add(ttl_ms),
        }
    }

    pub fn supervisor_term(&self) -> SupervisorTerm {
        self.supervisor_term
    }

    pub fn collection(&self) -> &CollectionId {
        &self.collection
    }

    pub fn range_id(&self) -> RangeId {
        self.range_id
    }

    pub fn owner(&self) -> &NodeIdentity {
        &self.owner
    }

    pub fn epoch(&self) -> OwnershipEpoch {
        self.epoch
    }

    pub fn granted_at_ms(&self) -> u64 {
        self.granted_at_monotonic_ms
    }

    pub fn expires_at_ms(&self) -> u64 {
        self.expires_at_monotonic_ms
    }

    /// Has the lease's validity window closed at `now_ms`? The window is
    /// half-open: the instant `now_ms == expires_at_ms` is already expired, so a
    /// lease never grants authority at or past its stated end.
    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_monotonic_ms
    }

    pub fn is_expired_at(&self, now: LeaseClockSample) -> bool {
        self.is_expired(now.monotonic_ms())
    }

    /// Milliseconds of authority left at `now_ms`, saturating to zero once
    /// expired. The owner's keep-alive uses this to decide when to renew.
    pub fn remaining_ms(&self, now_ms: u64) -> u64 {
        self.expires_at_monotonic_ms.saturating_sub(now_ms)
    }

    pub fn remaining_at(&self, now: LeaseClockSample) -> u64 {
        self.remaining_ms(now.monotonic_ms())
    }

    /// Does this lease cover the range `(collection, range_id)` for `owner`? A
    /// lease is per-range and per-owner, so a held lease for a *different* range
    /// or issued to a *different* owner does not authorise this one.
    fn covers(&self, collection: &CollectionId, range_id: RangeId, owner: &NodeIdentity) -> bool {
        self.collection == *collection && self.range_id == range_id && self.owner == *owner
    }
}

/// Why a range owner is self-fenced — the cause that revoked its durable-write
/// authority. Reported by [`LeasedOwner::evaluate`] and carried in every
/// durable-write rejection so an operator (or the owner's own logs) can see
/// *which* binding lapsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FenceReason {
    /// The owner holds no lease at all (never granted one, or it was dropped).
    /// Catalog ownership without a lease is not authority to write.
    Unleased,
    /// The Supervisor explicitly revoked the lease before its window closed —
    /// e.g. ahead of a planned ownership handoff.
    Revoked,
    /// The lease was granted under an older Supervisor term than the current one:
    /// a new Supervisor leader has been elected, so the lease no longer matches.
    TermSuperseded {
        lease_term: SupervisorTerm,
        current_term: SupervisorTerm,
    },
    /// The lease's ownership epoch no longer matches the range's current epoch:
    /// ownership has moved via a transition, fencing this (now stale) owner.
    EpochSuperseded {
        lease_epoch: OwnershipEpoch,
        current_epoch: OwnershipEpoch,
    },
    /// The lease's validity window has closed at the current time. With the
    /// Supervisor partitioned away the owner cannot renew, so it stops writing
    /// the moment the lease lapses.
    Expired { now_ms: u64, expires_at_ms: u64 },
}

impl std::fmt::Display for FenceReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unleased => write!(f, "owner holds no ownership lease"),
            Self::Revoked => write!(f, "ownership lease was revoked"),
            Self::TermSuperseded {
                lease_term,
                current_term,
            } => write!(
                f,
                "ownership lease granted under supervisor term {lease_term} is behind current term {current_term}"
            ),
            Self::EpochSuperseded {
                lease_epoch,
                current_epoch,
            } => write!(
                f,
                "ownership lease epoch {lease_epoch} no longer matches current ownership epoch {current_epoch}"
            ),
            Self::Expired {
                now_ms,
                expires_at_ms,
            } => write!(
                f,
                "ownership lease expired at {expires_at_ms} ms (now {now_ms} ms)"
            ),
        }
    }
}

impl std::error::Error for FenceReason {}

/// The owner's durable-write authority after evaluating its lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerWriteMode {
    /// A valid lease covers the write — durable writes are authorised.
    Durable,
    /// The owner is self-fenced: durable writes are rejected, but
    /// [`self-fenced read mode`](LeasedOwner::admit_request) still serves stale
    /// reads and replication catch-up. Carries the [`FenceReason`].
    Fenced(FenceReason),
}

impl OwnerWriteMode {
    /// Whether durable writes are authorised in this mode.
    pub fn may_write_durable(&self) -> bool {
        matches!(self, OwnerWriteMode::Durable)
    }

    /// Whether the owner is self-fenced.
    pub fn is_fenced(&self) -> bool {
        matches!(self, OwnerWriteMode::Fenced(_))
    }
}

/// A request kind a (possibly self-fenced) range owner may be asked to serve.
///
/// The distinction drives [`self-fenced read mode`](LeasedOwner::admit_request):
/// a fenced owner rejects [`DurableWrite`](Self::DurableWrite) but still serves
/// [`StaleRead`](Self::StaleRead) and [`ReplicationCatchUp`](Self::ReplicationCatchUp).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeRequest {
    /// A durable mutation. Requires a currently-valid lease.
    DurableWrite,
    /// An explicitly stale / read-only request. Served even while self-fenced.
    StaleRead,
    /// Replication catch-up (a replica streaming the range's log forward).
    /// Served even while self-fenced — it is the very mechanism by which the
    /// member rejoins under a newer ownership epoch.
    ReplicationCatchUp,
}

/// Why a request was refused while the owner is self-fenced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseFenceRejection {
    /// The fence cause that was in effect when the request was refused.
    pub reason: FenceReason,
}

impl std::fmt::Display for LeaseFenceRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "durable write rejected: owner is self-fenced ({})",
            self.reason
        )
    }
}

impl std::error::Error for LeaseFenceRejection {}

/// A range owner's local view of its own ownership lease — the thing that decides
/// whether it may take a durable write *right now*.
///
/// This is the home of owner self-fence behavior. It holds at most one lease (a
/// lease is per-range, so one [`LeasedOwner`] tracks one owned range) plus a
/// `revoked` flag the Supervisor can trip. [`evaluate`](Self::evaluate) folds the
/// lease, the revoke flag, the current Supervisor term, the range's current
/// ownership epoch, and the current time into an [`OwnerWriteMode`]; everything
/// else is built on that one decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeasedOwner {
    lease: Option<OwnershipLease>,
    revoked: bool,
}

impl LeasedOwner {
    /// An owner holding no lease — self-fenced until one is granted.
    pub fn unleased() -> Self {
        Self::default()
    }

    /// An owner holding `lease`.
    pub fn with_lease(lease: OwnershipLease) -> Self {
        Self {
            lease: Some(lease),
            revoked: false,
        }
    }

    /// Install a freshly-granted (or renewed) lease, clearing any prior revoke.
    /// Renewing is how the owner extends its window before the old one expires.
    pub fn grant(&mut self, lease: OwnershipLease) {
        self.lease = Some(lease);
        self.revoked = false;
    }

    /// Revoke the current lease. The owner self-fences immediately on its next
    /// [`evaluate`](Self::evaluate), without waiting for the window to close —
    /// this is the Supervisor's explicit "stop writing now" ahead of a handoff.
    pub fn revoke(&mut self) {
        self.revoked = true;
    }

    /// The lease currently held, if any. `None` once revoked-and-dropped or never
    /// granted; note a *held-but-invalid* lease (expired, stale term/epoch) still
    /// returns `Some` here — validity is [`evaluate`](Self::evaluate)'s job.
    pub fn lease(&self) -> Option<&OwnershipLease> {
        self.lease.as_ref()
    }

    /// Decide the owner's durable-write authority against the current control
    /// plane. The lease must be present and un-revoked, granted under the current
    /// `current_term`, carry the range's current `current_epoch`, and still be
    /// inside its validity window at `now_ms`. Any failure self-fences with the
    /// corresponding [`FenceReason`].
    ///
    /// Checks run fail-closed in order of authority: an explicit revoke first,
    /// then absence of a lease, then Supervisor-term supersession, then ownership
    /// epoch supersession, then time expiry. The first cause that holds is the
    /// one reported.
    pub fn evaluate(
        &self,
        current_term: SupervisorTerm,
        current_epoch: OwnershipEpoch,
        now_ms: u64,
    ) -> OwnerWriteMode {
        if self.revoked {
            return OwnerWriteMode::Fenced(FenceReason::Revoked);
        }
        let Some(lease) = &self.lease else {
            return OwnerWriteMode::Fenced(FenceReason::Unleased);
        };
        if lease.supervisor_term != current_term {
            return OwnerWriteMode::Fenced(FenceReason::TermSuperseded {
                lease_term: lease.supervisor_term,
                current_term,
            });
        }
        if lease.epoch != current_epoch {
            return OwnerWriteMode::Fenced(FenceReason::EpochSuperseded {
                lease_epoch: lease.epoch,
                current_epoch,
            });
        }
        if lease.is_expired(now_ms) {
            return OwnerWriteMode::Fenced(FenceReason::Expired {
                now_ms,
                expires_at_ms: lease.expires_at_monotonic_ms,
            });
        }
        OwnerWriteMode::Durable
    }

    pub fn evaluate_at_clock(
        &self,
        current_term: SupervisorTerm,
        current_epoch: OwnershipEpoch,
        now: LeaseClockSample,
    ) -> OwnerWriteMode {
        self.evaluate(current_term, current_epoch, now.monotonic_ms())
    }

    /// Admit (or refuse) a request in light of the owner's current mode — the
    /// encoding of **self-fenced read mode**. A [`DurableWrite`] needs a valid
    /// lease; a [`StaleRead`] and [`ReplicationCatchUp`] are served regardless,
    /// so a fenced owner keeps answering reads and catching up replicas while it
    /// rejects durable writes.
    ///
    /// [`DurableWrite`]: RangeRequest::DurableWrite
    /// [`StaleRead`]: RangeRequest::StaleRead
    /// [`ReplicationCatchUp`]: RangeRequest::ReplicationCatchUp
    pub fn admit_request(
        &self,
        request: RangeRequest,
        current_term: SupervisorTerm,
        current_epoch: OwnershipEpoch,
        now_ms: u64,
    ) -> Result<(), LeaseFenceRejection> {
        match self.evaluate(current_term, current_epoch, now_ms) {
            OwnerWriteMode::Durable => Ok(()),
            OwnerWriteMode::Fenced(reason) => match request {
                RangeRequest::StaleRead | RangeRequest::ReplicationCatchUp => Ok(()),
                RangeRequest::DurableWrite => Err(LeaseFenceRejection { reason }),
            },
        }
    }

    pub fn admit_request_at_clock(
        &self,
        request: RangeRequest,
        current_term: SupervisorTerm,
        current_epoch: OwnershipEpoch,
        now: LeaseClockSample,
    ) -> Result<(), LeaseFenceRejection> {
        self.admit_request(request, current_term, current_epoch, now.monotonic_ms())
    }
}

/// Why a lease-gated durable write was rejected — either the catalog ownership
/// gate refused it (routing / not-owner), or the owner is self-fenced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableWriteReject {
    /// No range of the collection covers the routed key — re-resolve routing.
    NoRange { collection: CollectionId },
    /// This node previously held ownership for the range, but the catalog has
    /// advanced to a newer owner/epoch. Carries both ownership identities and
    /// epochs so callers can distinguish stale ownership from an ordinary
    /// non-owner write.
    StaleOwnership {
        collection: CollectionId,
        range_id: RangeId,
        attempted_owner: NodeIdentity,
        current_owner: NodeIdentity,
        attempted_epoch: OwnershipEpoch,
        current_epoch: OwnershipEpoch,
    },
    /// This node is not the catalog owner of the routed range (it is a replica or
    /// holds no copy). The write must be routed to `owner`.
    NotOwner {
        collection: CollectionId,
        range_id: RangeId,
        role: RangeRole,
        owner: NodeIdentity,
        epoch: OwnershipEpoch,
        version: CatalogVersion,
    },
    /// This node *is* the catalog owner, but it is self-fenced: it holds no valid
    /// lease for the range. Carries the [`FenceReason`].
    Fenced {
        collection: CollectionId,
        range_id: RangeId,
        reason: FenceReason,
    },
}

impl std::fmt::Display for DurableWriteReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRange { collection } => write!(
                f,
                "no range of collection {collection} covers the routed key — re-resolve routing"
            ),
            Self::StaleOwnership {
                collection,
                range_id,
                attempted_owner,
                current_owner,
                attempted_epoch,
                current_epoch,
            } => write!(
                f,
                "stale ownership for {collection}/{range_id}: {attempted_owner} tried epoch {attempted_epoch}, current owner is {current_owner} at epoch {current_epoch}"
            ),
            Self::NotOwner {
                collection,
                range_id,
                owner,
                epoch,
                version,
                ..
            } => write!(
                f,
                "this node does not own {collection}/{range_id} — route the durable write to {owner} at epoch {epoch} (catalog version {version})"
            ),
            Self::Fenced {
                collection,
                range_id,
                reason,
            } => write!(
                f,
                "owner of {collection}/{range_id} is self-fenced and rejects the durable write: {reason}"
            ),
        }
    }
}

impl std::error::Error for DurableWriteReject {}

/// The combined durable-write gate: catalog ownership **and** a valid lease.
///
/// Routes `key` to its range, requires `node` to be the range's current
/// [`Owner`](RangeRole::Owner) (the issue #990 gate), then requires `holder` to
/// hold a lease that covers this range and is valid at `current_term` /
/// `now_ms` against the range's current ownership epoch. On success returns the
/// owned [`RangeOwnership`]; otherwise the [`DurableWriteReject`] explaining which
/// layer refused.
///
/// This is the literal encoding of the acceptance criterion *"durable writes
/// require a valid current ownership lease in addition to matching range
/// ownership"*: catalog ownership is necessary but not sufficient, and the lease
/// is checked against the catalog's *current* epoch, so an owner whose lease epoch
/// has been superseded by a transition is fenced here too.
pub fn admit_durable_write<'c>(
    catalog: &'c ShardOwnershipCatalog,
    holder: &LeasedOwner,
    node: &NodeIdentity,
    collection: &CollectionId,
    key: &[u8],
    current_term: SupervisorTerm,
    now_ms: u64,
) -> Result<&'c RangeOwnership, DurableWriteReject> {
    let range =
        catalog
            .route_shard_key(collection, key)
            .ok_or_else(|| DurableWriteReject::NoRange {
                collection: collection.clone(),
            })?;

    let role = range.role_of(node);
    let held_lease = holder
        .lease()
        .filter(|lease| lease.covers(collection, range.range_id(), node));
    if !role.may_write_public() {
        if let Some(lease) = held_lease {
            if lease.epoch() < range.epoch() {
                return Err(DurableWriteReject::StaleOwnership {
                    collection: collection.clone(),
                    range_id: range.range_id(),
                    attempted_owner: node.clone(),
                    current_owner: range.owner().clone(),
                    attempted_epoch: lease.epoch(),
                    current_epoch: range.epoch(),
                });
            }
        }
        return Err(DurableWriteReject::NotOwner {
            collection: collection.clone(),
            range_id: range.range_id(),
            role,
            owner: range.owner().clone(),
            epoch: range.epoch(),
            version: range.version(),
        });
    }

    // The lease must cover *this* range and *this* owner; a held lease for a
    // different range or owner does not authorise the write (treated as unleased
    // for this range).
    let covered = held_lease.is_some();

    let mode = if covered {
        holder.evaluate(current_term, range.epoch(), now_ms)
    } else {
        OwnerWriteMode::Fenced(FenceReason::Unleased)
    };

    match mode {
        OwnerWriteMode::Durable => Ok(range),
        OwnerWriteMode::Fenced(reason) => Err(DurableWriteReject::Fenced {
            collection: collection.clone(),
            range_id: range.range_id(),
            reason,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ownership::{PlacementMetadata, RangeBounds, ShardKeyMode};

    fn collection(name: &str) -> CollectionId {
        CollectionId::new(name).unwrap()
    }

    fn ident(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).unwrap()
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

    fn next_epoch() -> OwnershipEpoch {
        RangeOwnership::establish(
            collection("orders"),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            ident("CN=node-a"),
            [ident("CN=node-b")],
            PlacementMetadata::with_replication_factor(3),
        )
        .transfer_to(ident("CN=node-b"), [])
        .epoch()
    }

    fn grant_lease(
        orders: &CollectionId,
        range_id: u64,
        owner: &str,
        epoch: OwnershipEpoch,
        at: u64,
        ttl_ms: u64,
    ) -> OwnershipLease {
        OwnershipLease::grant(
            SupervisorTerm::genesis(),
            orders.clone(),
            RangeId::new(range_id),
            ident(owner),
            epoch,
            at,
            ttl_ms,
        )
    }

    fn lease_for(orders: &CollectionId, owner: &str, ttl_ms: u64) -> OwnershipLease {
        grant_lease(orders, 1, owner, OwnershipEpoch::initial(), 0, ttl_ms)
    }

    fn admit<'c>(
        catalog: &'c ShardOwnershipCatalog,
        holder: &LeasedOwner,
        node: &str,
        orders: &CollectionId,
        now_ms: u64,
    ) -> Result<&'c RangeOwnership, DurableWriteReject> {
        admit_durable_write(catalog, holder, &ident(node), orders, b"k", SupervisorTerm::genesis(), now_ms)
    }

    #[test]
    fn lease_window_bindings_monotonic_clock_and_config_validation() {
        let orders = collection("orders");
        let lease = lease_for(&orders, "CN=node-a", 1_000);
        assert_eq!(
            (lease.granted_at_ms(), lease.expires_at_ms(), lease.supervisor_term(), lease.collection(), lease.range_id(), lease.owner(), lease.epoch()),
            (0, 1_000, SupervisorTerm::genesis(), &orders, RangeId::new(1), &ident("CN=node-a"), OwnershipEpoch::initial())
        );
        assert!(!lease.is_expired(0) && !lease.is_expired(999) && lease.is_expired(1_000) && lease.is_expired(1_001));
        assert_eq!((lease.remaining_ms(250), lease.remaining_ms(1_000), lease.remaining_ms(5_000)), (750, 0, 0));

        // Wall-clock jumps never alter monotonic lease expiry.
        let owner = LeasedOwner::with_lease(OwnershipLease::grant_at_clock(
            SupervisorTerm::genesis(),
            orders,
            RangeId::new(1),
            ident("CN=node-a"),
            OwnershipEpoch::initial(),
            LeaseClockSample::new(10_000, 1_000_000),
            1_000,
        ));
        assert_eq!(
            owner.evaluate_at_clock(SupervisorTerm::genesis(), OwnershipEpoch::initial(), LeaseClockSample::new(10_999, 86_401_000)),
            OwnerWriteMode::Durable
        );
        assert!(matches!(
            owner.evaluate_at_clock(SupervisorTerm::genesis(), OwnershipEpoch::initial(), LeaseClockSample::new(11_000, 1)),
            OwnerWriteMode::Fenced(FenceReason::Expired { .. })
        ));

        // Safety margin must be >= max_clock_drift.
        assert!(OwnershipLeaseClockConfig::new(10_000, 250, 250).is_ok());
        assert_eq!(
            OwnershipLeaseClockConfig::new(10_000, 249, 250).unwrap_err(),
            LeaseClockConfigError::SafetyMarginBelowMaxDrift { safety_margin_ms: 249, max_clock_drift_ms: 250 }
        );
    }

    #[test]
    fn evaluate_self_fence_precedence_and_renewal_transitions() {
        let orders = collection("orders");
        let term1 = SupervisorTerm::genesis();
        let term2 = term1.next();
        let epoch1 = OwnershipEpoch::initial();
        let epoch2 = next_epoch();

        // Valid, unleased, expired, epoch mismatch, term advance.
        let owner = LeasedOwner::with_lease(lease_for(&orders, "CN=node-a", 1_000));
        let valid = owner.evaluate(term1, epoch1, 500);
        assert!(valid == OwnerWriteMode::Durable && valid.may_write_durable() && !valid.is_fenced());
        assert_eq!(LeasedOwner::unleased().evaluate(term1, epoch1, 0), OwnerWriteMode::Fenced(FenceReason::Unleased));
        assert_eq!(owner.evaluate(term1, epoch1, 1_500), OwnerWriteMode::Fenced(FenceReason::Expired { now_ms: 1_500, expires_at_ms: 1_000 }));
        assert_eq!(owner.evaluate(term1, epoch2, 500), OwnerWriteMode::Fenced(FenceReason::EpochSuperseded { lease_epoch: epoch1, current_epoch: epoch2 }));
        assert_eq!(owner.evaluate(term2, epoch1, 500), OwnerWriteMode::Fenced(FenceReason::TermSuperseded { lease_term: term1, current_term: term2 }));

        // Revoke fences before expiry, takes precedence over all other causes, and clears on renewal.
        let mut rev = LeasedOwner::with_lease(lease_for(&orders, "CN=node-a", 1_000));
        rev.revoke();
        assert_eq!(rev.evaluate(term1, epoch1, 100), OwnerWriteMode::Fenced(FenceReason::Revoked));
        assert_eq!(rev.evaluate(term2, epoch2, 10_000), OwnerWriteMode::Fenced(FenceReason::Revoked));
        rev.grant(grant_lease(&orders, 1, "CN=node-a", epoch1, 900, 1_000));
        assert_eq!(rev.evaluate(term1, epoch1, 1_500), OwnerWriteMode::Durable);

        // Stale renewal racing an epoch bump stays fenced until renewed at the new epoch.
        let mut race = LeasedOwner::with_lease(lease_for(&orders, "CN=node-a", 1_000));
        race.grant(grant_lease(&orders, 1, "CN=node-a", epoch1, 900, 1_000));
        assert!(matches!(race.evaluate(term1, epoch2, 950), OwnerWriteMode::Fenced(FenceReason::EpochSuperseded { .. })));
        race.grant(grant_lease(&orders, 1, "CN=node-a", epoch2, 1_000, 1_000));
        assert_eq!(race.evaluate(term1, epoch2, 1_500), OwnerWriteMode::Durable);
    }

    #[test]
    fn admit_request_self_fenced_read_mode_semantics() {
        let orders = collection("orders");
        let (term, epoch) = (SupervisorTerm::genesis(), OwnershipEpoch::initial());
        let owner = LeasedOwner::with_lease(lease_for(&orders, "CN=node-a", 1_000));

        // Valid lease admits every request kind.
        for req in [RangeRequest::DurableWrite, RangeRequest::StaleRead, RangeRequest::ReplicationCatchUp] {
            assert!(owner.admit_request(req, term, epoch, 500).is_ok());
        }
        // Expired lease still serves StaleRead & ReplicationCatchUp, rejects DurableWrite.
        assert!(owner.admit_request(RangeRequest::StaleRead, term, epoch, 2_000).is_ok());
        assert!(owner.admit_request(RangeRequest::ReplicationCatchUp, term, epoch, 2_000).is_ok());
        let err = owner.admit_request(RangeRequest::DurableWrite, term, epoch, 2_000).unwrap_err();
        assert!(matches!(err.reason, FenceReason::Expired { .. }) && err.to_string().contains("self-fenced"));

        // Unleased owner rejects DurableWrite but allows catch-up.
        let unleased = LeasedOwner::unleased();
        assert_eq!(unleased.admit_request(RangeRequest::DurableWrite, term, epoch, 0).unwrap_err().reason, FenceReason::Unleased);
        assert!(unleased.admit_request(RangeRequest::ReplicationCatchUp, term, epoch, 0).is_ok());
    }

    #[test]
    fn admit_durable_write_enforces_catalog_ownership_epoch_and_lease() {
        let (catalog, orders) = catalog_with("CN=node-a", &["CN=node-b"]);
        let mut owner = LeasedOwner::with_lease(lease_for(&orders, "CN=node-a", 1_000));

        // Valid leased owner succeeds; lapses at t=2_000; renewal restores writes.
        let admitted = admit(&catalog, &owner, "CN=node-a", &orders, 500).unwrap();
        assert_eq!((admitted.owner(), admitted.range_id()), (&ident("CN=node-a"), RangeId::new(1)));
        assert!(matches!(
            admit(&catalog, &owner, "CN=node-a", &orders, 2_000).unwrap_err(),
            DurableWriteReject::Fenced { reason: FenceReason::Expired { .. }, .. }
        ));
        owner.grant(grant_lease(&orders, 1, "CN=node-a", OwnershipEpoch::initial(), 2_000, 1_000));
        assert!(admit(&catalog, &owner, "CN=node-a", &orders, 2_500).is_ok());

        // Catalog owner without lease or with wrong-range lease -> Fenced(Unleased).
        assert!(matches!(
            admit(&catalog, &LeasedOwner::unleased(), "CN=node-a", &orders, 0).unwrap_err(),
            DurableWriteReject::Fenced { reason: FenceReason::Unleased, .. }
        ));
        let wrong_range = LeasedOwner::with_lease(grant_lease(&orders, 2, "CN=node-a", OwnershipEpoch::initial(), 0, 1_000));
        assert!(matches!(
            admit(&catalog, &wrong_range, "CN=node-a", &orders, 500).unwrap_err(),
            DurableWriteReject::Fenced { reason: FenceReason::Unleased, .. }
        ));

        // Non-owner rejected before lease check; empty catalog -> NoRange.
        let rep_holder = LeasedOwner::with_lease(lease_for(&orders, "CN=node-b", 1_000));
        match admit(&catalog, &rep_holder, "CN=node-b", &orders, 500).unwrap_err() {
            DurableWriteReject::NotOwner { role, owner, .. } => {
                assert_eq!((role, owner), (RangeRole::Replica, ident("CN=node-a")));
            }
            other => panic!("expected NotOwner, got {other:?}"),
        }
        assert!(matches!(
            admit(&ShardOwnershipCatalog::new(), &owner, "CN=node-a", &orders, 500).unwrap_err(),
            DurableWriteReject::NoRange { .. }
        ));

        // After a -> b transfer: old owner gets StaleOwnership, new owner at bumped epoch succeeds.
        let (mut cat2, o2) = catalog_with("CN=node-a", &["CN=node-b"]);
        let old_a = LeasedOwner::with_lease(lease_for(&o2, "CN=node-a", 100_000));
        let v1 = cat2.range(&o2, RangeId::new(1)).unwrap().clone();
        let v2 = v1.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]);
        cat2.apply_update(v2.clone()).unwrap();
        let cur_epoch = cat2.range(&o2, RangeId::new(1)).unwrap().epoch();
        assert_eq!(cur_epoch.value(), 2);
        match admit(&cat2, &old_a, "CN=node-a", &o2, 500).unwrap_err() {
            DurableWriteReject::StaleOwnership { attempted_owner, current_owner, attempted_epoch, current_epoch, .. } => {
                assert_eq!(
                    (attempted_owner, current_owner, attempted_epoch, current_epoch),
                    (ident("CN=node-a"), ident("CN=node-b"), OwnershipEpoch::initial(), cur_epoch)
                );
            }
            other => panic!("expected StaleOwnership, got {other:?}"),
        }
        let new_b = LeasedOwner::with_lease(grant_lease(&o2, 1, "CN=node-b", cur_epoch, 0, 100_000));
        let ok_b = admit(&cat2, &new_b, "CN=node-b", &o2, 500).unwrap();
        assert_eq!((ok_b.owner(), ok_b.epoch()), (&ident("CN=node-b"), cur_epoch));

        // Transfer back b -> a (epoch 3): node-a with stale epoch-1 lease gets Fenced(EpochSuperseded).
        cat2.apply_update(v2.transfer_to(ident("CN=node-a"), [ident("CN=node-b")])).unwrap();
        assert_eq!(cat2.range(&o2, RangeId::new(1)).unwrap().epoch().value(), 3);
        match admit(&cat2, &old_a, "CN=node-a", &o2, 500).unwrap_err() {
            DurableWriteReject::Fenced { reason: FenceReason::EpochSuperseded { lease_epoch, .. }, .. } => {
                assert_eq!(lease_epoch, OwnershipEpoch::initial());
            }
            other => panic!("expected Fenced(EpochSuperseded), got {other:?}"),
        }
    }
}
