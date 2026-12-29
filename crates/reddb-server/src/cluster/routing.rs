use super::identity::NodeIdentity;
use super::ownership::{
    CatalogVersion, CollectionId, OwnershipEpoch, RangeId, RangeOwnership, RangeRole,
    ShardOwnershipCatalog,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

pub const DEFAULT_MAX_FORWARD_PAYLOAD: usize = 1024 * 1024;
pub const DEFAULT_MAX_FORWARD_HOPS: u8 = 1;
pub const DEFAULT_FORWARD_IN_FLIGHT_LIMIT: usize = 64;
pub const DEFAULT_FORWARD_PER_HOP_BUDGET_MS: u64 = 50;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOperation {
    SafePointOp,
    Transaction,
    Streaming,
    ExplicitlyUnsafe,
}

impl RequestOperation {
    fn forwardable(self) -> Result<(), RedirectReason> {
        match self {
            RequestOperation::SafePointOp => Ok(()),
            RequestOperation::Transaction => Err(RedirectReason::Transaction),
            RequestOperation::Streaming => Err(RedirectReason::Streaming),
            RequestOperation::ExplicitlyUnsafe => Err(RedirectReason::ExplicitlyUnsafe),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedRequest {
    collection: CollectionId,
    key: Vec<u8>,
    operation: RequestOperation,
    payload_len: usize,
}

impl RoutedRequest {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoutingPolicy {
    forwarding_enabled: bool,
    max_forward_payload: usize,
    max_forward_hops: u8,
    forward_in_flight_limit: usize,
    forward_per_hop_budget_ms: u64,
}

impl RoutingPolicy {
    pub fn forwarding() -> Self {
        Self {
            forwarding_enabled: true,
            max_forward_payload: DEFAULT_MAX_FORWARD_PAYLOAD,
            max_forward_hops: DEFAULT_MAX_FORWARD_HOPS,
            forward_in_flight_limit: DEFAULT_FORWARD_IN_FLIGHT_LIMIT,
            forward_per_hop_budget_ms: DEFAULT_FORWARD_PER_HOP_BUDGET_MS,
        }
    }

    pub fn redirect_only() -> Self {
        Self {
            forwarding_enabled: false,
            max_forward_payload: 0,
            max_forward_hops: DEFAULT_MAX_FORWARD_HOPS,
            forward_in_flight_limit: DEFAULT_FORWARD_IN_FLIGHT_LIMIT,
            forward_per_hop_budget_ms: DEFAULT_FORWARD_PER_HOP_BUDGET_MS,
        }
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedirectReason {
    ForwardingDisabled,
    Transaction,
    Streaming,
    LargePayload { len: usize, limit: usize },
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    Local {
        range_id: RangeId,
        epoch: OwnershipEpoch,
    },
    Forward {
        hint: RoutingHint,
    },
    Redirect {
        hint: RoutingHint,
        reason: RedirectReason,
    },
    Unroutable {
        collection: CollectionId,
    },
}

impl RouteDecision {
    pub fn hint(&self) -> Option<&RoutingHint> {
        match self {
            RouteDecision::Forward { hint } | RouteDecision::Redirect { hint, .. } => Some(hint),
            RouteDecision::Local { .. } | RouteDecision::Unroutable { .. } => None,
        }
    }

    pub fn is_local(&self) -> bool {
        matches!(self, RouteDecision::Local { .. })
    }
}

impl ShardOwnershipCatalog {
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
    use crate::cluster::ownership::{PlacementMetadata, RangeBound, RangeBounds, ShardKeyMode};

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
            replicas.iter().map(|r| ident(r)).collect::<Vec<_>>(),
            PlacementMetadata::with_replication_factor(3),
        )
    }

    fn catalog_with(range: RangeOwnership) -> ShardOwnershipCatalog {
        let mut catalog = ShardOwnershipCatalog::new();
        catalog.apply_update(range).unwrap();
        catalog
    }

    #[test]
    fn owner_executes_locally() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);

        let decision =
            catalog.plan_route(&ident("CN=node-a"), &request, &RoutingPolicy::forwarding());
        assert_eq!(
            decision,
            RouteDecision::Local {
                range_id: RangeId::new(1),
                epoch: OwnershipEpoch::initial(),
            }
        );
        assert!(decision.is_local());
        assert!(decision.hint().is_none());
    }

    #[test]
    fn any_node_resolves_owner_from_catalog() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);

        let decision =
            catalog.plan_route(&ident("CN=node-c"), &request, &RoutingPolicy::forwarding());
        let hint = decision.hint().expect("non-owner carries a hint");
        assert_eq!(hint.owner(), &ident("CN=node-a"));
        assert_eq!(hint.range_id(), RangeId::new(1));
        assert_eq!(hint.epoch(), OwnershipEpoch::initial());
    }

    #[test]
    fn safe_point_op_is_forwarded_from_non_owner() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);

        let decision =
            catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding());
        match decision {
            RouteDecision::Forward { hint } => {
                assert_eq!(hint.owner(), &ident("CN=node-a"));
                assert_eq!(hint.epoch(), OwnershipEpoch::initial());
            }
            other => panic!("expected Forward, got {other:?}"),
        }
    }

    #[test]
    fn forwarded_write_still_passes_owner_public_gate() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);

        let hint =
            match catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding()) {
                RouteDecision::Forward { hint } => hint,
                other => panic!("expected Forward, got {other:?}"),
            };
        let admitted = catalog
            .admit_public_write(&ident("CN=node-a"), &orders, b"k", hint.epoch())
            .expect("owner admits the forwarded write at the current epoch");
        assert_eq!(admitted.owner(), &ident("CN=node-a"));
    }

    #[test]
    fn transaction_from_non_owner_is_redirected() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::Transaction);

        let decision =
            catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding());
        match decision {
            RouteDecision::Redirect { hint, reason } => {
                assert_eq!(reason, RedirectReason::Transaction);
                assert_eq!(hint.owner(), &ident("CN=node-a"));
            }
            other => panic!("expected Redirect(Transaction), got {other:?}"),
        }
    }

    #[test]
    fn streaming_from_non_owner_is_redirected() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::Streaming);

        match catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding()) {
            RouteDecision::Redirect { reason, .. } => assert_eq!(reason, RedirectReason::Streaming),
            other => panic!("expected Redirect(Streaming), got {other:?}"),
        }
    }

    #[test]
    fn explicitly_unsafe_op_is_redirected() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request = RoutedRequest::new(
            orders.clone(),
            b"k".to_vec(),
            RequestOperation::ExplicitlyUnsafe,
        );

        match catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding()) {
            RouteDecision::Redirect { reason, .. } => {
                assert_eq!(reason, RedirectReason::ExplicitlyUnsafe)
            }
            other => panic!("expected Redirect(ExplicitlyUnsafe), got {other:?}"),
        }
    }

    #[test]
    fn large_payload_is_redirected_not_forwarded() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let policy = RoutingPolicy::forwarding().with_max_forward_payload(64);
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp)
                .with_payload_len(65);

        match catalog.plan_route(&ident("CN=node-b"), &request, &policy) {
            RouteDecision::Redirect { reason, .. } => {
                assert_eq!(reason, RedirectReason::LargePayload { len: 65, limit: 64 })
            }
            other => panic!("expected Redirect(LargePayload), got {other:?}"),
        }
        let at_budget =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp)
                .with_payload_len(64);
        assert!(matches!(
            catalog.plan_route(&ident("CN=node-b"), &at_budget, &policy),
            RouteDecision::Forward { .. }
        ));
    }

    #[test]
    fn redirect_only_policy_redirects_safe_op() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);

        match catalog.plan_route(
            &ident("CN=node-b"),
            &request,
            &RoutingPolicy::redirect_only(),
        ) {
            RouteDecision::Redirect { hint, reason } => {
                assert_eq!(reason, RedirectReason::ForwardingDisabled);
                assert_eq!(hint.owner(), &ident("CN=node-a"));
                assert_eq!(hint.epoch(), OwnershipEpoch::initial());
            }
            other => panic!("expected Redirect(ForwardingDisabled), got {other:?}"),
        }
    }

    #[test]
    fn key_with_no_range_is_unroutable() {
        let catalog = ShardOwnershipCatalog::new();
        let orders = collection("orders");
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);

        let decision =
            catalog.plan_route(&ident("CN=node-a"), &request, &RoutingPolicy::forwarding());
        assert_eq!(decision, RouteDecision::Unroutable { collection: orders });
        assert!(decision.hint().is_none());
    }

    #[test]
    fn stale_ownership_redirects_then_retry_succeeds() {
        let orders = collection("orders");

        let mut catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));

        let v1 = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
        let v2 = v1.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]);
        catalog.apply_update(v2).unwrap();

        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::Transaction);
        let redirect =
            catalog.plan_route(&ident("CN=node-a"), &request, &RoutingPolicy::forwarding());
        let hint = match redirect {
            RouteDecision::Redirect { hint, reason } => {
                assert_eq!(reason, RedirectReason::Transaction);
                hint
            }
            other => panic!("expected Redirect, got {other:?}"),
        };
        assert_eq!(hint.owner(), &ident("CN=node-b"));
        assert_eq!(hint.epoch().value(), 2);
        assert!(hint.epoch() > OwnershipEpoch::initial());

        let retry = catalog.plan_route(hint.owner(), &request, &RoutingPolicy::forwarding());
        assert_eq!(
            retry,
            RouteDecision::Local {
                range_id: RangeId::new(1),
                epoch: hint.epoch(),
            }
        );
    }

    #[test]
    fn redirect_builds_moved_payload_with_owner_epoch_and_catalog_version() {
        let orders = collection("orders");
        let mut catalog = catalog_with(range_with(&orders, 1, "node-a:5050", &["node-b:5050"]));
        let v1 = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
        catalog
            .apply_update(v1.transfer_to(ident("node-b:5050"), [ident("node-a:5050")]))
            .unwrap();

        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::Transaction);
        let (hint, reason) = match catalog.plan_route(
            &ident("node-a:5050"),
            &request,
            &RoutingPolicy::forwarding(),
        ) {
            RouteDecision::Redirect { hint, reason } => (hint, reason),
            other => panic!("expected Redirect, got {other:?}"),
        };
        let payload = hint.to_moved_redirect(Some(9), reason);

        assert_eq!(payload.slot, Some(9));
        assert_eq!(payload.collection, "orders");
        assert_eq!(payload.range_id, 1);
        assert_eq!(payload.owner_addr, "node-b:5050");
        assert_eq!(payload.ownership_epoch, 2);
        assert_eq!(payload.catalog_version, 2);
        assert_eq!(payload.reason, "transaction");
    }

    #[test]
    fn safe_op_forward_targets_current_owner_after_transfer() {
        let orders = collection("orders");
        let mut catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let v1 = catalog.range(&orders, RangeId::new(1)).unwrap().clone();
        catalog
            .apply_update(v1.transfer_to(ident("CN=node-b"), [ident("CN=node-a")]))
            .unwrap();

        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);
        match catalog.plan_route(&ident("CN=node-a"), &request, &RoutingPolicy::forwarding()) {
            RouteDecision::Forward { hint } => {
                assert_eq!(hint.owner(), &ident("CN=node-b"));
                assert_eq!(hint.epoch().value(), 2);
            }
            other => panic!("expected Forward to new owner, got {other:?}"),
        }
    }

    #[test]
    fn coordinator_forwards_safe_op_with_metadata_and_metrics() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp)
                .with_payload_len(32);
        let decision =
            catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding());
        let coordinator =
            ForwardCoordinator::new(RoutingPolicy::forwarding().with_forward_per_hop_budget_ms(25));

        let outcome = coordinator
            .execute(&decision, &request, 0, 50, |ctx| {
                assert_eq!(ctx.hop(), 1);
                assert_eq!(ctx.target_owner(), &ident("CN=node-a"));
                "owner response"
            })
            .expect("safe op forwards");

        assert_eq!(outcome.response(), &"owner response");
        assert_eq!(outcome.metadata().hop(), 1);
        assert_eq!(outcome.metadata().target_owner(), &ident("CN=node-a"));
        assert_eq!(outcome.metadata().range_id(), RangeId::new(1));
        assert_eq!(outcome.metadata().budget_ms(), 25);
        assert_eq!(outcome.metadata().payload_len(), 32);
        assert_eq!(outcome.metrics().attempted(), 1);
        assert_eq!(outcome.metrics().succeeded(), 1);
        assert_eq!(outcome.metrics().shed_overloaded(), 0);
    }

    #[test]
    fn coordinator_refuses_redirect_decisions_without_calling_owner() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::Transaction);
        let decision =
            catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding());
        assert!(matches!(decision, RouteDecision::Redirect { .. }));

        let err = ForwardCoordinator::new(RoutingPolicy::forwarding())
            .execute(&decision, &request, 0, 50, |_| {
                panic!("owner must not be called")
            })
            .expect_err("redirects are not forwarded");
        assert_eq!(err, ForwardError::NotForwarded);
    }

    #[test]
    fn coordinator_sheds_when_hop_guard_or_budget_is_exhausted() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);
        let decision =
            catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding());
        let coordinator = ForwardCoordinator::new(
            RoutingPolicy::forwarding()
                .with_max_forward_hops(1)
                .with_forward_per_hop_budget_ms(20),
        );

        let hop_err = coordinator
            .execute(&decision, &request, 1, 50, |_| {
                panic!("owner must not be called")
            })
            .expect_err("second hop is rejected");
        assert_eq!(
            hop_err,
            ForwardError::HopLimitExceeded {
                attempted_hop: 2,
                max_hops: 1,
            }
        );

        let budget_err = coordinator
            .execute(&decision, &request, 0, 19, |_| {
                panic!("owner must not be called")
            })
            .expect_err("under-budget hop is rejected");
        assert_eq!(
            budget_err,
            ForwardError::BudgetExhausted {
                required_ms: 20,
                remaining_ms: 19,
            }
        );
        let metrics = coordinator.metrics();
        assert_eq!(metrics.attempted(), 2);
        assert_eq!(metrics.shed_hop_limit(), 1);
        assert_eq!(metrics.shed_budget(), 1);
        assert_eq!(metrics.succeeded(), 0);
    }

    #[test]
    fn coordinator_sheds_overload_instead_of_cascading() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 1, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::SafePointOp);
        let decision =
            catalog.plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding());
        let coordinator =
            ForwardCoordinator::new(RoutingPolicy::forwarding().with_forward_in_flight_limit(1));
        let nested = coordinator.clone();

        let outcome = coordinator
            .execute(&decision, &request, 0, 50, |_| {
                nested.execute(&decision, &request, 0, 50, |_| "unexpected")
            })
            .expect("outer request holds the only forward slot");
        let inner = outcome.response();
        assert_eq!(
            inner.as_ref().expect_err("inner request sheds"),
            &ForwardError::Overloaded {
                in_flight: 1,
                limit: 1,
            }
        );

        let metrics = coordinator.metrics();
        assert_eq!(metrics.attempted(), 2);
        assert_eq!(metrics.succeeded(), 1);
        assert_eq!(metrics.shed_overloaded(), 1);
    }

    #[test]
    fn routing_hint_display_names_owner_and_epoch() {
        let orders = collection("orders");
        let catalog = catalog_with(range_with(&orders, 4, "CN=node-a", &["CN=node-b"]));
        let request =
            RoutedRequest::new(orders.clone(), b"k".to_vec(), RequestOperation::Transaction);
        let hint = catalog
            .plan_route(&ident("CN=node-b"), &request, &RoutingPolicy::forwarding())
            .hint()
            .cloned()
            .expect("redirect carries a hint");
        let rendered = hint.to_string();
        assert!(rendered.contains("CN=node-a"));
        assert!(rendered.contains("epoch 1"));
    }
}
