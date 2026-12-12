//! Any-node routing and stale-ownership responses (issue #993, PRD #987, ADR 0037).
//!
//! ADR 0037 makes any-node routing **mandatory**: a client may send a request to
//! *any* data member, and that member must do something correct even when it is
//! not the owner of the range the request targets. PRD #987 spells out the two
//! correct things a non-owner may do:
//!
//! * **Forward** a *simple, safe* operation internally to the range owner, so the
//!   client never has to learn the topology to make progress; or
//! * **Redirect** — return enough routing information (current owner, ownership
//!   epoch, catalog version) for the client/router to refresh its topology and
//!   retry against the owner itself.
//!
//! The split between the two is deliberate and is the heart of this module.
//! Hidden internal forwarding is only ever safe for operations whose semantics do
//! not depend on *where* they run: a single-key point read or write. Anything
//! whose correctness is bound to a session or a long-lived stream —
//! transactions, streaming/cursor operations, oversized payloads, or operations
//! the caller has explicitly marked unsafe — must **not** be silently relayed.
//! For those the only safe answer is an honest redirect so the client opens its
//! transaction / stream / large transfer directly against the owner. This mirrors
//! ADR 0037's "routing must consult ownership metadata with an epoch/version and
//! handle stale routing responses" — and crucially it never weakens the
//! fencing-below-routing guarantee, because a forwarded write still lands on the
//! owner's [`admit_public_write`](ShardOwnershipCatalog::admit_public_write) gate
//! (issue #990) at the owner's *current* epoch.
//!
//! Like the rest of the cluster module this is a pure decision layer with no I/O:
//! [`plan_route`](ShardOwnershipCatalog::plan_route) maps a
//! ([`RoutedRequest`], local [`NodeIdentity`], [`RoutingPolicy`]) triple to a
//! [`RouteDecision`], so the any-node routing contract is exercised
//! deterministically. The transport that actually forwards bytes or writes a
//! redirect onto the wire is a separate concern layered on top of this.

use super::identity::NodeIdentity;
use super::ownership::{
    CatalogVersion, CollectionId, OwnershipEpoch, RangeId, RangeOwnership, RangeRole,
    ShardOwnershipCatalog,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Default ceiling on the payload a non-owner will relay internally.
///
/// Forwarding copies the whole payload across an extra internal hop, so a large
/// transfer is cheaper and clearer to redirect: the client sends it once,
/// directly to the owner. The MVP budget is 1 MiB; operators can widen or narrow
/// it per [`RoutingPolicy`].
pub const DEFAULT_MAX_FORWARD_PAYLOAD: usize = 1024 * 1024;
pub const DEFAULT_MAX_FORWARD_HOPS: u8 = 1;
pub const DEFAULT_FORWARD_IN_FLIGHT_LIMIT: usize = 64;
pub const DEFAULT_FORWARD_PER_HOP_BUDGET_MS: u64 = 50;

/// What a request asks the cluster to do, reduced to just what routing needs to
/// decide forward-vs-redirect.
///
/// Only [`SafePointOp`](Self::SafePointOp) is eligible for hidden internal
/// forwarding. The other classes are exactly PRD #987's "must not be silently
/// forwarded" set: their correctness is tied to running on the owner directly, so
/// a non-owner must redirect rather than relay them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOperation {
    /// A single-key point read or write — the one class safe to forward to the
    /// owner, because its result does not depend on which node relays it.
    SafePointOp,
    /// A multi-statement transaction. Atomicity and session state must be
    /// established on the owner directly; never hidden-forwarded.
    Transaction,
    /// A streaming / cursor operation (scan, subscribe, change feed). The stream
    /// must originate on the owner; never hidden-forwarded.
    Streaming,
    /// An operation the caller has explicitly flagged as unsafe to forward.
    ExplicitlyUnsafe,
}

impl RequestOperation {
    /// `Ok` if this class is *in principle* forwardable (only
    /// [`SafePointOp`](Self::SafePointOp)); otherwise the [`RedirectReason`] that
    /// explains why it must be redirected instead.
    fn forwardable(self) -> Result<(), RedirectReason> {
        match self {
            RequestOperation::SafePointOp => Ok(()),
            RequestOperation::Transaction => Err(RedirectReason::Transaction),
            RequestOperation::Streaming => Err(RedirectReason::Streaming),
            RequestOperation::ExplicitlyUnsafe => Err(RedirectReason::ExplicitlyUnsafe),
        }
    }
}

/// A request as it arrives at some data member, abstracted to what routing reads:
/// which collection/key it targets, what kind of operation it is, and how large
/// its payload is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedRequest {
    collection: CollectionId,
    key: Vec<u8>,
    operation: RequestOperation,
    payload_len: usize,
}

impl RoutedRequest {
    /// A request with no meaningful payload (e.g. a point read or delete).
    pub fn new(
        collection: CollectionId,
        key: impl Into<Vec<u8>>,
        operation: RequestOperation,
    ) -> Self {
        Self {
            collection,
            key: key.into(),
            operation,
            payload_len: 0,
        }
    }

    /// Declare the request's payload size, so the forward-size budget can apply.
    pub fn with_payload_len(mut self, payload_len: usize) -> Self {
        self.payload_len = payload_len;
        self
    }

    pub fn collection(&self) -> &CollectionId {
        &self.collection
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn operation(&self) -> RequestOperation {
        self.operation
    }

    pub fn payload_len(&self) -> usize {
        self.payload_len
    }
}

/// How a data member handles requests it does not own.
///
/// "Any-node routing is mandatory" (ADR 0037), but *forwarding* is a policy
/// choice: a deployment (or a single node) may prefer to push routing work onto
/// topology-aware clients and redirect everything instead of relaying. When
/// forwarding is disabled, even a safe point op gets a redirect — this is PRD
/// #987's "when forwarding is not selected" path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoutingPolicy {
    forwarding_enabled: bool,
    max_forward_payload: usize,
    max_forward_hops: u8,
    forward_in_flight_limit: usize,
    forward_per_hop_budget_ms: u64,
}

impl RoutingPolicy {
    /// Forward safe point ops to the owner; redirect everything else. Uses the
    /// [`DEFAULT_MAX_FORWARD_PAYLOAD`] budget.
    pub fn forwarding() -> Self {
        Self {
            forwarding_enabled: true,
            max_forward_payload: DEFAULT_MAX_FORWARD_PAYLOAD,
            max_forward_hops: DEFAULT_MAX_FORWARD_HOPS,
            forward_in_flight_limit: DEFAULT_FORWARD_IN_FLIGHT_LIMIT,
            forward_per_hop_budget_ms: DEFAULT_FORWARD_PER_HOP_BUDGET_MS,
        }
    }

    /// Never forward — always redirect a non-owner request with a routing hint.
    /// The client/router refreshes topology and retries against the owner.
    pub fn redirect_only() -> Self {
        Self {
            forwarding_enabled: false,
            max_forward_payload: 0,
            ..Self::forwarding()
        }
    }

    /// Override the maximum payload eligible for internal forwarding.
    pub fn with_max_forward_payload(mut self, max_forward_payload: usize) -> Self {
        self.max_forward_payload = max_forward_payload;
        self
    }

    pub fn with_max_forward_hops(mut self, max_forward_hops: u8) -> Self {
        self.max_forward_hops = max_forward_hops;
        self
    }

    pub fn with_forward_in_flight_limit(mut self, forward_in_flight_limit: usize) -> Self {
        self.forward_in_flight_limit = forward_in_flight_limit;
        self
    }

    pub fn with_forward_per_hop_budget_ms(mut self, forward_per_hop_budget_ms: u64) -> Self {
        self.forward_per_hop_budget_ms = forward_per_hop_budget_ms;
        self
    }

    pub fn forwarding_enabled(&self) -> bool {
        self.forwarding_enabled
    }

    pub fn max_forward_payload(&self) -> usize {
        self.max_forward_payload
    }

    pub fn max_forward_hops(&self) -> u8 {
        self.max_forward_hops
    }

    pub fn forward_in_flight_limit(&self) -> usize {
        self.forward_in_flight_limit
    }

    pub fn forward_per_hop_budget_ms(&self) -> u64 {
        self.forward_per_hop_budget_ms
    }
}

impl Default for RoutingPolicy {
    fn default() -> Self {
        Self::forwarding()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForwardError {
    NotForwarded,
    HopLimitExceeded { attempted_hop: u8, max_hops: u8 },
    BudgetExhausted { required_ms: u64, remaining_ms: u64 },
    Overloaded { in_flight: usize, limit: usize },
}

impl std::fmt::Display for ForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotForwarded => write!(f, "request was not selected for forwarding"),
            Self::HopLimitExceeded {
                attempted_hop,
                max_hops,
            } => write!(
                f,
                "forward hop {attempted_hop} exceeds the {max_hops}-hop guard"
            ),
            Self::BudgetExhausted {
                required_ms,
                remaining_ms,
            } => write!(
                f,
                "forward hop needs {required_ms}ms but only {remaining_ms}ms remains"
            ),
            Self::Overloaded { in_flight, limit } => write!(
                f,
                "forward path overloaded: {in_flight} in-flight requests at limit {limit}"
            ),
        }
    }
}

impl std::error::Error for ForwardError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardContext {
    hop: u8,
    target_owner: NodeIdentity,
    range_id: RangeId,
    budget_ms: u64,
}

impl ForwardContext {
    pub fn hop(&self) -> u8 {
        self.hop
    }

    pub fn target_owner(&self) -> &NodeIdentity {
        &self.target_owner
    }

    pub fn range_id(&self) -> RangeId {
        self.range_id
    }

    pub fn budget_ms(&self) -> u64 {
        self.budget_ms
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardMetadata {
    hop: u8,
    target_owner: NodeIdentity,
    range_id: RangeId,
    budget_ms: u64,
    payload_len: usize,
}

impl ForwardMetadata {
    fn from_context(context: &ForwardContext, payload_len: usize) -> Self {
        Self {
            hop: context.hop,
            target_owner: context.target_owner.clone(),
            range_id: context.range_id,
            budget_ms: context.budget_ms,
            payload_len,
        }
    }

    pub fn hop(&self) -> u8 {
        self.hop
    }

    pub fn target_owner(&self) -> &NodeIdentity {
        &self.target_owner
    }

    pub fn range_id(&self) -> RangeId {
        self.range_id
    }

    pub fn budget_ms(&self) -> u64 {
        self.budget_ms
    }

    pub fn payload_len(&self) -> usize {
        self.payload_len
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardMetricsSnapshot {
    attempted: u64,
    succeeded: u64,
    shed_overloaded: u64,
    shed_hop_limit: u64,
    shed_budget: u64,
}

impl ForwardMetricsSnapshot {
    pub fn attempted(&self) -> u64 {
        self.attempted
    }

    pub fn succeeded(&self) -> u64 {
        self.succeeded
    }

    pub fn shed_overloaded(&self) -> u64 {
        self.shed_overloaded
    }

    pub fn shed_hop_limit(&self) -> u64 {
        self.shed_hop_limit
    }

    pub fn shed_budget(&self) -> u64 {
        self.shed_budget
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardOutcome<T> {
    response: T,
    metadata: ForwardMetadata,
    metrics: ForwardMetricsSnapshot,
}

impl<T> ForwardOutcome<T> {
    pub fn response(&self) -> &T {
        &self.response
    }

    pub fn into_response(self) -> T {
        self.response
    }

    pub fn metadata(&self) -> &ForwardMetadata {
        &self.metadata
    }

    pub fn metrics(&self) -> &ForwardMetricsSnapshot {
        &self.metrics
    }
}

#[derive(Debug, Default)]
struct ForwardMetrics {
    attempted: AtomicUsize,
    succeeded: AtomicUsize,
    shed_overloaded: AtomicUsize,
    shed_hop_limit: AtomicUsize,
    shed_budget: AtomicUsize,
}

impl ForwardMetrics {
    fn snapshot(&self) -> ForwardMetricsSnapshot {
        ForwardMetricsSnapshot {
            attempted: self.attempted.load(Ordering::Relaxed) as u64,
            succeeded: self.succeeded.load(Ordering::Relaxed) as u64,
            shed_overloaded: self.shed_overloaded.load(Ordering::Relaxed) as u64,
            shed_hop_limit: self.shed_hop_limit.load(Ordering::Relaxed) as u64,
            shed_budget: self.shed_budget.load(Ordering::Relaxed) as u64,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ForwardCoordinator {
    policy: RoutingPolicy,
    in_flight: Arc<AtomicUsize>,
    metrics: Arc<ForwardMetrics>,
}

impl ForwardCoordinator {
    pub fn new(policy: RoutingPolicy) -> Self {
        Self {
            policy,
            in_flight: Arc::new(AtomicUsize::new(0)),
            metrics: Arc::new(ForwardMetrics::default()),
        }
    }

    pub fn execute<T>(
        &self,
        decision: &RouteDecision,
        request: &RoutedRequest,
        incoming_hops: u8,
        remaining_budget_ms: u64,
        owner_call: impl FnOnce(&ForwardContext) -> T,
    ) -> Result<ForwardOutcome<T>, ForwardError> {
        let RouteDecision::Forward { hint } = decision else {
            return Err(ForwardError::NotForwarded);
        };

        self.metrics.attempted.fetch_add(1, Ordering::Relaxed);
        let hop = incoming_hops.saturating_add(1);
        if hop > self.policy.max_forward_hops() {
            self.metrics.shed_hop_limit.fetch_add(1, Ordering::Relaxed);
            return Err(ForwardError::HopLimitExceeded {
                attempted_hop: hop,
                max_hops: self.policy.max_forward_hops(),
            });
        }
        if remaining_budget_ms < self.policy.forward_per_hop_budget_ms() {
            self.metrics.shed_budget.fetch_add(1, Ordering::Relaxed);
            return Err(ForwardError::BudgetExhausted {
                required_ms: self.policy.forward_per_hop_budget_ms(),
                remaining_ms: remaining_budget_ms,
            });
        }

        let _permit = self.acquire_permit()?;
        let context = ForwardContext {
            hop,
            target_owner: hint.owner().clone(),
            range_id: hint.range_id(),
            budget_ms: self.policy.forward_per_hop_budget_ms(),
        };
        let response = owner_call(&context);
        self.metrics.succeeded.fetch_add(1, Ordering::Relaxed);
        Ok(ForwardOutcome {
            response,
            metadata: ForwardMetadata::from_context(&context, request.payload_len()),
            metrics: self.metrics.snapshot(),
        })
    }

    pub fn metrics(&self) -> ForwardMetricsSnapshot {
        self.metrics.snapshot()
    }

    fn acquire_permit(&self) -> Result<ForwardPermit<'_>, ForwardError> {
        let limit = self.policy.forward_in_flight_limit();
        loop {
            let current = self.in_flight.load(Ordering::Acquire);
            if current >= limit {
                self.metrics.shed_overloaded.fetch_add(1, Ordering::Relaxed);
                return Err(ForwardError::Overloaded {
                    in_flight: current,
                    limit,
                });
            }
            if self
                .in_flight
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(ForwardPermit {
                    in_flight: &self.in_flight,
                });
            }
        }
    }
}

struct ForwardPermit<'a> {
    in_flight: &'a AtomicUsize,
}

impl Drop for ForwardPermit<'_> {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The routing information a non-owner hands back so the caller can reach the
/// owner — the payload of both a forward (where to relay) and a redirect (where
/// to retry).
///
/// It carries the owner's [`NodeIdentity`] plus the [`OwnershipEpoch`] and
/// [`CatalogVersion`] the decision was made at. The epoch/version let a
/// topology-aware client tell *stale* hints from fresh ones and avoid retry loops
/// against ownership that has since moved again (ADR 0037: routing "must consult
/// ownership metadata with an epoch/version").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingHint {
    collection: CollectionId,
    range_id: RangeId,
    owner: NodeIdentity,
    epoch: OwnershipEpoch,
    version: CatalogVersion,
}

impl RoutingHint {
    fn from_range(collection: &CollectionId, range: &RangeOwnership) -> Self {
        Self {
            collection: collection.clone(),
            range_id: range.range_id(),
            owner: range.owner().clone(),
            epoch: range.epoch(),
            version: range.version(),
        }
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

    pub fn version(&self) -> CatalogVersion {
        self.version
    }

    pub fn to_moved_redirect(
        &self,
        slot: Option<u64>,
        reason: RedirectReason,
    ) -> reddb_wire::MovedRedirect {
        reddb_wire::MovedRedirect {
            slot,
            collection: self.collection.as_str().to_string(),
            range_id: self.range_id.value(),
            owner_addr: self.owner.as_str().to_string(),
            ownership_epoch: self.epoch.value(),
            catalog_version: self.version.value(),
            reason: reason.code().to_string(),
        }
    }
}

impl std::fmt::Display for RoutingHint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{} owned by {} at epoch {} (catalog version {})",
            self.collection, self.range_id, self.owner, self.epoch, self.version
        )
    }
}

/// Why a non-owner redirected a request instead of forwarding it.
///
/// Every redirect happens because the local node is not the owner; the reason
/// explains why the safe-forward path was *not* taken for this particular
/// request, so an operator (or a client deciding how to retry) can tell a routine
/// "open your transaction on the owner" from a "this node won't relay" policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedirectReason {
    /// This node's [`RoutingPolicy`] does not forward; the client must route to
    /// the owner itself. (PRD #987 "when forwarding is not selected".)
    ForwardingDisabled,
    /// A multi-statement transaction — must be opened on the owner directly.
    Transaction,
    /// A streaming / cursor operation — must originate on the owner.
    Streaming,
    /// The payload exceeds the forward budget; send it once, directly to the
    /// owner, rather than copying it across an extra internal hop.
    LargePayload { len: usize, limit: usize },
    /// The caller explicitly marked the operation unsafe to forward.
    ExplicitlyUnsafe,
}

impl std::fmt::Display for RedirectReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ForwardingDisabled => write!(f, "forwarding not selected on this node"),
            Self::Transaction => write!(f, "transactions must be opened on the owner"),
            Self::Streaming => write!(f, "streaming operations must originate on the owner"),
            Self::LargePayload { len, limit } => write!(
                f,
                "payload {len} bytes exceeds the {limit}-byte forward budget; send directly to the owner"
            ),
            Self::ExplicitlyUnsafe => {
                write!(f, "operation explicitly marked unsafe to forward")
            }
        }
    }
}

impl RedirectReason {
    pub fn code(self) -> &'static str {
        match self {
            Self::ForwardingDisabled => "forwarding_disabled",
            Self::Transaction => "transaction",
            Self::Streaming => "streaming",
            Self::LargePayload { .. } => "large_payload",
            Self::ExplicitlyUnsafe => "explicitly_unsafe",
        }
    }
}

/// What a data member decides to do with a request under any-node routing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    /// The local node owns the range — execute locally. Carries the range and the
    /// current ownership epoch the write should be stamped/fenced with (the same
    /// epoch [`admit_public_write`](ShardOwnershipCatalog::admit_public_write)
    /// will check).
    Local {
        range_id: RangeId,
        epoch: OwnershipEpoch,
    },
    /// A safe point op the local node may forward internally to the owner named
    /// in the hint. The forwarded write still passes the owner's public-write
    /// gate at the owner's current epoch, so forwarding never bypasses fencing.
    Forward { hint: RoutingHint },
    /// The request is not eligible for hidden forwarding (unsafe class, oversized
    /// payload, or forwarding disabled). Return the hint so the client refreshes
    /// topology and retries against the owner. This is the stale/misrouted
    /// response of acceptance criterion #2.
    Redirect {
        hint: RoutingHint,
        reason: RedirectReason,
    },
    /// No range of the collection covers the key. The catalog the request
    /// resolved against is empty or stale for this collection; the client must
    /// refresh its catalog and retry — there is no owner to name yet.
    Unroutable { collection: CollectionId },
}

impl RouteDecision {
    /// The routing hint, if this decision carries one (forward or redirect).
    pub fn hint(&self) -> Option<&RoutingHint> {
        match self {
            RouteDecision::Forward { hint } | RouteDecision::Redirect { hint, .. } => Some(hint),
            RouteDecision::Local { .. } | RouteDecision::Unroutable { .. } => None,
        }
    }

    /// Whether the local node should execute the request itself.
    pub fn is_local(&self) -> bool {
        matches!(self, RouteDecision::Local { .. })
    }
}

impl ShardOwnershipCatalog {
    /// Plan how `local` should handle `request` under `policy` — the any-node
    /// routing decision (issue #993).
    ///
    /// Resolves the target range from the catalog, then:
    ///
    /// * owner of the range → [`Local`](RouteDecision::Local);
    /// * non-owner, forwarding enabled, safe point op within budget →
    ///   [`Forward`](RouteDecision::Forward) to the owner;
    /// * non-owner but the op is unsafe to forward / oversized / forwarding
    ///   disabled → [`Redirect`](RouteDecision::Redirect) with the owner+epoch
    ///   hint;
    /// * no range covers the key → [`Unroutable`](RouteDecision::Unroutable).
    ///
    /// The decision is pure: it reads the catalog and returns intent. Fencing is
    /// still enforced below routing — a forwarded or locally-executed write lands
    /// on [`admit_public_write`](Self::admit_public_write) at the owner's current
    /// epoch, so a stale routing decision cannot smuggle a write past ownership.
    pub fn plan_route(
        &self,
        local: &NodeIdentity,
        request: &RoutedRequest,
        policy: &RoutingPolicy,
    ) -> RouteDecision {
        let range = match self.route_shard_key(request.collection(), request.key()) {
            Some(range) => range,
            None => {
                return RouteDecision::Unroutable {
                    collection: request.collection().clone(),
                }
            }
        };

        if range.role_of(local) == RangeRole::Owner {
            return RouteDecision::Local {
                range_id: range.range_id(),
                epoch: range.epoch(),
            };
        }

        let hint = RoutingHint::from_range(request.collection(), range);

        // Non-owner. Forward only if policy allows AND the op is a safe point op
        // within the forward-size budget; otherwise hand back a routing hint.
        if !policy.forwarding_enabled() {
            return RouteDecision::Redirect {
                hint,
                reason: RedirectReason::ForwardingDisabled,
            };
        }
        if let Err(reason) = request.operation().forwardable() {
            return RouteDecision::Redirect { hint, reason };
        }
        if request.payload_len() > policy.max_forward_payload() {
            return RouteDecision::Redirect {
                hint,
                reason: RedirectReason::LargePayload {
                    len: request.payload_len(),
                    limit: policy.max_forward_payload(),
                },
            };
        }
        RouteDecision::Forward { hint }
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

    fn range_with(coll: &CollectionId, id: u64, owner: &str, replicas: &[&str]) -> RangeOwnership {
        RangeOwnership::establish(
            coll.clone(),
            RangeId::new(id),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            ident(owner),
            replicas.iter().map(|r| ident(r)).collect(),
            PlacementMetadata::with_replication_factor(3),
        )
    }

    fn default_catalog() -> (CollectionId, ShardOwnershipCatalog) {
        let orders = collection("orders");
        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]))
            .unwrap();
        (orders, catalog)
    }

    fn req(orders: &CollectionId, op: RequestOperation) -> RoutedRequest {
        RoutedRequest::new(orders.clone(), b"k".to_vec(), op)
    }

    #[test]
    fn owner_local_any_node_forward_and_public_gate() {
        let (orders, catalog) = default_catalog();
        let request = req(&orders, RequestOperation::SafePointOp);
        let fwd = RoutingPolicy::forwarding();

        // Owner executes locally.
        let local = catalog.plan_route(&ident("CN=node-a"), &request, &fwd);
        assert_eq!(
            local,
            RouteDecision::Local {
                range_id: RangeId::new(1),
                epoch: OwnershipEpoch::initial(),
            }
        );
        assert!(local.is_local() && local.hint().is_none());

        // Non-replica node-c resolves owner from catalog.
        let hint_c = catalog
            .plan_route(&ident("CN=node-c"), &request, &fwd)
            .hint()
            .cloned()
            .expect("non-owner carries a hint");
        assert_eq!(
            (hint_c.owner(), hint_c.range_id(), hint_c.epoch()),
            (&ident("CN=node-a"), RangeId::new(1), OwnershipEpoch::initial())
        );

        // Replica node-b forwards safe point op, and forwarded write still passes owner's gate.
        let hint_b = match catalog.plan_route(&ident("CN=node-b"), &request, &fwd) {
            RouteDecision::Forward { hint } => hint,
            other => panic!("expected Forward, got {other:?}"),
        };
        assert_eq!((hint_b.owner(), hint_b.epoch()), (&ident("CN=node-a"), OwnershipEpoch::initial()));
        let admitted = catalog
            .admit_public_write(&ident("CN=node-a"), &orders, b"k", hint_b.epoch())
            .expect("owner admits forwarded write at current epoch");
        assert_eq!(admitted.owner(), &ident("CN=node-a"));

        // Unroutable key on empty catalog.
        let empty = ShardOwnershipCatalog::new();
        let unroutable = empty.plan_route(&ident("CN=node-a"), &request, &fwd);
        assert_eq!(unroutable, RouteDecision::Unroutable { collection: orders });
        assert!(unroutable.hint().is_none());
    }

    #[test]
    fn non_owner_redirects_unsafe_oversized_and_disabled_forwarding() {
        let (orders, catalog) = default_catalog();
        let fwd = RoutingPolicy::forwarding();
        let capped = RoutingPolicy::forwarding().with_max_forward_payload(64);
        let redir_only = RoutingPolicy::redirect_only();

        let cases = [
            (req(&orders, RequestOperation::Transaction), fwd, RedirectReason::Transaction),
            (req(&orders, RequestOperation::Streaming), fwd, RedirectReason::Streaming),
            (req(&orders, RequestOperation::ExplicitlyUnsafe), fwd, RedirectReason::ExplicitlyUnsafe),
            (
                req(&orders, RequestOperation::SafePointOp).with_payload_len(65),
                capped,
                RedirectReason::LargePayload { len: 65, limit: 64 },
            ),
            (req(&orders, RequestOperation::SafePointOp), redir_only, RedirectReason::ForwardingDisabled),
        ];
        for (request, policy, expected_reason) in cases {
            match catalog.plan_route(&ident("CN=node-b"), &request, &policy) {
                RouteDecision::Redirect { hint, reason } => {
                    assert_eq!(reason, expected_reason);
                    assert_eq!((hint.owner(), hint.epoch()), (&ident("CN=node-a"), OwnershipEpoch::initial()));
                }
                other => panic!("expected Redirect({expected_reason:?}), got {other:?}"),
            }
        }

        // Payload exactly at the budget is still forwarded.
        let at_budget = req(&orders, RequestOperation::SafePointOp).with_payload_len(64);
        assert!(matches!(
            catalog.plan_route(&ident("CN=node-b"), &at_budget, &capped),
            RouteDecision::Forward { .. }
        ));

        // Display names owner and epoch.
        let mut c4 = ShardOwnershipCatalog::new();
        c4.apply_update(range_with(&orders, 4, "CN=node-a", &["CN=node-b"])).unwrap();
        let rendered = c4
            .plan_route(&ident("CN=node-b"), &req(&orders, RequestOperation::Transaction), &fwd)
            .hint()
            .expect("redirect carries a hint")
            .to_string();
        assert!(rendered.contains("CN=node-a") && rendered.contains("epoch 1"));
    }

    #[test]
    fn ownership_transfer_updates_redirect_moved_payload_and_forward_target() {
        let (orders, mut catalog) = default_catalog();
        let fwd = RoutingPolicy::forwarding();
        let v1 = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
        catalog.apply_update(v1.transfer_to(ident("CN=node-b"), [ident("CN=node-a")])).unwrap();

        // Stale client hitting old owner gets redirect with bumped epoch, then retries locally.
        let tx = req(&orders, RequestOperation::Transaction);
        let hint = match catalog.plan_route(&ident("CN=node-a"), &tx, &fwd) {
            RouteDecision::Redirect { hint, reason } => {
                assert_eq!(reason, RedirectReason::Transaction);
                hint
            }
            other => panic!("expected Redirect, got {other:?}"),
        };
        assert_eq!((hint.owner(), hint.epoch().value()), (&ident("CN=node-b"), 2));
        assert!(hint.epoch() > OwnershipEpoch::initial());
        assert_eq!(
            catalog.plan_route(hint.owner(), &tx, &fwd),
            RouteDecision::Local { range_id: RangeId::new(1), epoch: hint.epoch() }
        );

        // Safe op hitting old owner forwards to the new owner.
        match catalog.plan_route(&ident("CN=node-a"), &req(&orders, RequestOperation::SafePointOp), &fwd) {
            RouteDecision::Forward { hint } => {
                assert_eq!((hint.owner(), hint.epoch().value()), (&ident("CN=node-b"), 2));
            }
            other => panic!("expected Forward to new owner, got {other:?}"),
        }

        // Redirect converts to MovedRedirect payload with owner/epoch/version/reason.
        let mut addr_cat = ShardOwnershipCatalog::new();
        addr_cat.apply_update(range_with(&orders, 1, "node-a:5050", &["node-b:5050"])).unwrap();
        let v1 = addr_cat.range(&orders, RangeId::new(1)).unwrap().clone();
        addr_cat.apply_update(v1.transfer_to(ident("node-b:5050"), [ident("node-a:5050")])).unwrap();
        let (hint, reason) = match addr_cat.plan_route(&ident("node-a:5050"), &tx, &fwd) {
            RouteDecision::Redirect { hint, reason } => (hint, reason),
            other => panic!("expected Redirect, got {other:?}"),
        };
        let payload = hint.to_moved_redirect(Some(9), reason);
        assert_eq!(
            (
                payload.slot,
                payload.collection.as_str(),
                payload.range_id,
                payload.owner_addr.as_str(),
                payload.ownership_epoch,
                payload.catalog_version,
                payload.reason.as_str(),
            ),
            (Some(9), "orders", 1, "node-b:5050", 2, 2, "transaction")
        );
    }

    #[test]
    fn forward_coordinator_executes_rejects_redirects_and_enforces_guards() {
        let (orders, catalog) = default_catalog();
        let fwd = RoutingPolicy::forwarding();
        let safe_req = req(&orders, RequestOperation::SafePointOp).with_payload_len(32);
        let fwd_decision = catalog.plan_route(&ident("CN=node-b"), &safe_req, &fwd);

        // Successful forward populates metadata & metrics.
        let coord = ForwardCoordinator::new(fwd.with_forward_per_hop_budget_ms(25));
        let outcome = coord
            .execute(&fwd_decision, &safe_req, 0, 50, |ctx| {
                assert_eq!((ctx.hop(), ctx.target_owner()), (1, &ident("CN=node-a")));
                "owner response"
            })
            .expect("safe op forwards");
        assert_eq!(outcome.response(), &"owner response");
        let md = outcome.metadata();
        assert_eq!(
            (md.hop(), md.target_owner(), md.range_id(), md.budget_ms(), md.payload_len()),
            (1, &ident("CN=node-a"), RangeId::new(1), 25, 32)
        );
        let m = outcome.metrics();
        assert_eq!((m.attempted(), m.succeeded(), m.shed_overloaded()), (1, 1, 0));

        // Refuses Redirect without calling owner.
        let tx_req = req(&orders, RequestOperation::Transaction);
        let redir = catalog.plan_route(&ident("CN=node-b"), &tx_req, &fwd);
        assert!(matches!(redir, RouteDecision::Redirect { .. }));
        assert_eq!(
            ForwardCoordinator::new(fwd)
                .execute(&redir, &tx_req, 0, 50, |_| panic!("owner must not be called"))
                .unwrap_err(),
            ForwardError::NotForwarded
        );

        // Hop guard & budget exhaustion shedding.
        let guarded = ForwardCoordinator::new(fwd.with_max_forward_hops(1).with_forward_per_hop_budget_ms(20));
        assert_eq!(
            guarded
                .execute(&fwd_decision, &safe_req, 1, 50, |_| panic!("must not call"))
                .unwrap_err(),
            ForwardError::HopLimitExceeded { attempted_hop: 2, max_hops: 1 }
        );
        assert_eq!(
            guarded
                .execute(&fwd_decision, &safe_req, 0, 19, |_| panic!("must not call"))
                .unwrap_err(),
            ForwardError::BudgetExhausted { required_ms: 20, remaining_ms: 19 }
        );
        let gm = guarded.metrics();
        assert_eq!((gm.attempted(), gm.shed_hop_limit(), gm.shed_budget(), gm.succeeded()), (2, 1, 1, 0));

        // Overload shedding instead of cascading.
        let bounded = ForwardCoordinator::new(fwd.with_forward_in_flight_limit(1));
        let nested = bounded.clone();
        let outer = bounded
            .execute(&fwd_decision, &safe_req, 0, 50, |_| {
                nested.execute(&fwd_decision, &safe_req, 0, 50, |_| "unexpected")
            })
            .expect("outer holds sole forward slot");
        assert_eq!(
            outer.response().as_ref().unwrap_err(),
            &ForwardError::Overloaded { in_flight: 1, limit: 1 }
        );
        let bm = bounded.metrics();
        assert_eq!((bm.attempted(), bm.succeeded(), bm.shed_overloaded()), (2, 1, 1));
    }
}
