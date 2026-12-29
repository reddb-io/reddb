#![cfg(feature = "embedded")]

use std::time::Duration;

use reddb_client::bookmark_routing::{BookmarkTarget, CausalReadOptions, RouteKind, RoutingTable};
use reddb_client::topology::TopologyConsumer;
use reddb_server::auth::middleware::{AuthResult, AuthSource};
use reddb_server::auth::Role;
use reddb_server::replication::primary::ReplicaState;
use reddb_server::replication::swap_db::SwapDb;
use reddb_server::replication::topology_advertiser::{LagConfig, TopologyAdvertiser};
use reddb_server::replication::DEFAULT_REPLICA_TIMEOUT_MS;
use reddb_wire::topology::{encode_topology, Endpoint};

const NOW_MS: u128 = 1_700_000_000_000;

fn authed() -> AuthResult {
    AuthResult::Authenticated {
        principal: reddb_server::auth::UserId::platform("operator"),
        role: Role::Admin,
        source: AuthSource::Password,
    }
}

fn primary_ep() -> Endpoint {
    Endpoint {
        addr: "primary:5050".into(),
        region: "us-east-1".into(),
    }
}

fn lag() -> LagConfig {
    LagConfig {
        replica_timeout_ms: DEFAULT_REPLICA_TIMEOUT_MS,
        records_per_ms: None,
        now_unix_ms: NOW_MS,
    }
}

fn replica_state(id: &str, region: &str, frontier: u64, rebootstrapping: bool) -> ReplicaState {
    ReplicaState {
        id: id.to_string(),
        last_acked_lsn: frontier,
        last_sent_lsn: frontier,
        last_durable_lsn: frontier,
        apply_error_count: 0,
        divergence_count: 0,
        connected_at_unix_ms: NOW_MS,
        last_seen_at_unix_ms: NOW_MS,
        region: Some(region.to_string()),
        rebootstrapping,
    }
}

fn route_table_from(replicas: &[ReplicaState], epoch: u64, term: u64) -> RoutingTable {
    let topo =
        TopologyAdvertiser::advertise(replicas, &authed(), epoch, primary_ep(), 1_000, &lag());
    let bytes = encode_topology(&topo);
    let membership = TopologyConsumer::consume_bytes(&bytes, None).expect("decode advertisement");
    RoutingTable::from_membership(membership, term)
}

#[test]
fn rebootstrap_stay_readable_causal_bounce_then_atomic_swap() {
    let store: SwapDb<Vec<u32>> = SwapDb::new(vec![10, 20, 30]);

    store.begin_rebootstrap();
    assert!(store.is_rebootstrapping());
    assert_eq!(
        *store.read_noncausal(),
        vec![10, 20, 30],
        "must keep serving non-causal reads from old data during rebuild"
    );
    assert!(
        store.read_causal().is_err(),
        "must refuse causal reads while re-bootstrapping"
    );

    let rebuilding = replica_state("rebuild:5050", "us-east-1", 500, true);
    let peer = replica_state("peer:5050", "us-east-1", 300, false);
    let table = route_table_from(&[rebuilding.clone(), peer.clone()], 1, 1);

    let bookmark = BookmarkTarget::new(1, 100);
    let reads = table.read_endpoints(bookmark);
    let rebuild_read = reads.iter().find(|r| r.addr == "rebuild:5050").unwrap();
    assert!(rebuild_read.rebootstrapping, "flag must survive the wire");
    assert_eq!(rebuild_read.frontier_lsn, 500);
    assert!(
        !rebuild_read.bookmark_eligible,
        "rebuilding node must be ineligible despite a covering frontier"
    );

    let mut waiter = NeverPollWaiter::default();
    let decision = table.route_causal_read(
        bookmark,
        &CausalReadOptions::with_deadline(Duration::from_millis(500)),
        &mut waiter,
    );
    assert_eq!(
        decision.endpoint.addr, "peer:5050",
        "causal read bounced to the caught-up peer"
    );
    assert!(
        !decision.kind.is_fallback(),
        "peer is the chosen target, not a fallback"
    );
    assert!(
        waiter.polled.iter().all(|a| a != "rebuild:5050"),
        "must never wait/poll on the rebuilding node"
    );

    let peer_rebuilding = replica_state("peer:5050", "us-east-1", 300, true);
    let all_rebuilding = route_table_from(&[rebuilding.clone(), peer_rebuilding], 1, 1);
    let mut waiter2 = NeverPollWaiter::default();
    let fallback = all_rebuilding.route_causal_read(
        bookmark,
        &CausalReadOptions::with_deadline(Duration::from_millis(500)),
        &mut waiter2,
    );
    assert_eq!(fallback.kind, RouteKind::FallbackPrimary);
    assert_eq!(fallback.endpoint.addr, "primary:5050");

    let old = store.complete_rebootstrap(vec![11, 22, 33, 44]);
    assert_eq!(*old, vec![10, 20, 30], "swap returns the prior dataset");
    assert!(!store.is_rebootstrapping());
    assert_eq!(*store.read_noncausal(), vec![11, 22, 33, 44]);
    assert_eq!(
        *store.read_causal().expect("causal ok"),
        vec![11, 22, 33, 44]
    );

    let recovered = replica_state("rebuild:5050", "us-east-1", 500, false);
    let table_after = route_table_from(&[recovered, peer], 2, 1);
    let reads_after = table_after.read_endpoints(bookmark);
    let rebuilt = reads_after
        .iter()
        .find(|r| r.addr == "rebuild:5050")
        .unwrap();
    assert!(!rebuilt.rebootstrapping);
    assert!(
        rebuilt.bookmark_eligible,
        "after the swap the node is eligible for causal reads again"
    );

    let mut waiter3 = NeverPollWaiter::default();
    let decision_after = table_after.route_causal_read(
        bookmark,
        &CausalReadOptions::with_deadline(Duration::from_millis(500)),
        &mut waiter3,
    );
    assert_eq!(decision_after.kind, RouteKind::EligibleTarget);
    assert_eq!(decision_after.endpoint.addr, "rebuild:5050");
}

#[derive(Default)]
struct NeverPollWaiter {
    polled: Vec<String>,
}

impl reddb_client::bookmark_routing::BookmarkWaiter for NeverPollWaiter {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(3600)
    }
    fn poll(&mut self, target_addr: &str) -> u64 {
        self.polled.push(target_addr.to_string());
        0
    }
}
