//! Server-side `TopologyAdvertiser` (issue #167).
//!
//! Produces the canonical `Topology` payload (defined in
//! `reddb-wire::topology`) from the live primary replica registry,
//! gated by the `cluster:topology:read` capability per ADR 0008.
//!
//! ## Auth gate
//!
//! ADR 0008 §1–§3 specifies one capability — `cluster:topology:read` —
//! evaluated against the principal that opened the connection.
//! Authenticated principals get the capability by default, anonymous
//! callers do not. The advertiser collapses to a *primary-only* payload
//! when the gate denies (ADR 0008 §3) — a `Topology { primary, replicas: [] }`
//! that still carries the write-path endpoint so unauthenticated
//! bootstrap keeps working without leaking the replica fleet.
//!
//! ## Health + lag
//!
//! * `healthy = (now_ms - last_seen_at_unix_ms) <= replica_timeout_ms`
//! * `lag_ms = primary.current_lsn - replica.last_applied_lsn` mapped
//!   to milliseconds via the recent commit-rate estimate. When the
//!   estimate cannot be produced (no commit history yet), the field
//!   reports `u32::MAX` per the issue spec — the consumer side treats
//!   that as "lag unknown, fall back to URI-only routing for this
//!   replica".
//!
//! ## Module shape
//!
//! `TopologyAdvertiser` is the deep module: callers pass in the
//! replica snapshot, an auth context, the current epoch, the primary
//! endpoint, and a configuration knob for lag/health. It returns a
//! `Topology` ready for the wire encoder. The auth predicate is
//! extracted as `TopologyAuthGate` so it can be unit-tested in
//! isolation without booting the rest of the advertiser.

use crate::auth::middleware::AuthResult;
use crate::replication::primary::ReplicaState;
use reddb_wire::topology::{Endpoint, ReplicaInfo, Topology};

/// Default replica heartbeat timeout used when an operator hasn't
/// configured one explicitly. Matches the order of the `poll_interval_ms`
/// default in `ReplicationConfig` (100 ms) multiplied by a generous
/// fudge factor — five seconds without an ack flips a replica to
/// `healthy: false`. Operators tune this via `LagConfig`.
pub const DEFAULT_REPLICA_TIMEOUT_MS: u128 = 5_000;

/// Capability name from ADR 0008 §1.
///
/// Kept as a constant rather than scattered string literals so a
/// future capability-engine integration can grep for one symbol.
pub const TOPOLOGY_READ_CAPABILITY: &str = "cluster:topology:read";

// ---------------------------------------------------------------
// TopologyAuthGate
// ---------------------------------------------------------------

/// Predicate over the caller's auth context — answers "does this
/// principal have `cluster:topology:read`?".
///
/// Extracted so the gate can be unit-tested in isolation, the way
/// ADR 0008 §1 wants ("one capability, one check, one place to
/// grep"). The advertiser composes this gate, never reimplements it.
///
/// Until the capability engine lands, the policy is the one approved
/// in ADR 0008 §2: every authenticated principal carries the
/// capability by default; anonymous and denied callers do not.
pub struct TopologyAuthGate;

impl TopologyAuthGate {
    /// `true` if the principal carries `cluster:topology:read` and
    /// should receive the full topology. `false` collapses the
    /// advertiser output to primary-only per ADR 0008 §3.
    pub fn allows(auth: &AuthResult) -> bool {
        matches!(auth, AuthResult::Authenticated { .. })
    }
}

// ---------------------------------------------------------------
// LagConfig
// ---------------------------------------------------------------

/// Knobs for the lag/health computation. Kept as a small struct so
/// the call sites (gRPC `topology` RPC, RedWire HelloAck builder)
/// thread the same defaults without each one redeclaring constants.
#[derive(Debug, Clone, Copy)]
pub struct LagConfig {
    /// Replica heartbeats older than this flip `healthy` to `false`.
    pub replica_timeout_ms: u128,
    /// Recent-progress estimate: how many WAL records the cluster
    /// applies per millisecond on average. `None` → lag conversion
    /// degrades gracefully to `u32::MAX` (issue spec: "if not
    /// estimable").
    pub records_per_ms: Option<f64>,
    /// `now` in unix milliseconds. Threaded explicitly so tests can
    /// pin a deterministic clock without reaching for a global.
    pub now_unix_ms: u128,
}

impl LagConfig {
    /// Sensible default for production callers — `replica_timeout`
    /// at the module default, no progress estimate (so lag reports
    /// `u32::MAX`), `now` from the system clock.
    pub fn from_now() -> Self {
        Self {
            replica_timeout_ms: DEFAULT_REPLICA_TIMEOUT_MS,
            records_per_ms: None,
            now_unix_ms: crate::utils::now_unix_millis() as u128,
        }
    }
}

// ---------------------------------------------------------------
// TopologyAdvertiser
// ---------------------------------------------------------------

/// Server-side advertiser. Zero-sized — all state is threaded
/// through `advertise()`'s arguments so callers control the
/// snapshot semantics.
pub struct TopologyAdvertiser;

impl TopologyAdvertiser {
    /// Build the canonical `Topology` payload for the given caller.
    ///
    /// * `replicas` — snapshot of the primary's replica registry
    ///   (`PrimaryReplication::replica_snapshots()`).
    /// * `auth` — caller's resolved auth context. Drives the
    ///   capability gate (ADR 0008 §1).
    /// * `epoch` — registry-change epoch; clients use this to detect
    ///   stale advertisements.
    /// * `primary_endpoint` — what the primary advertises about
    ///   itself. Always returned regardless of auth (ADR 0008 §3).
    /// * `primary_current_lsn` — primary's current WAL LSN, used as
    ///   the reference for the per-replica lag computation.
    /// * `lag` — knobs for the lag/health translation.
    pub fn advertise(
        replicas: &[ReplicaState],
        auth: &AuthResult,
        epoch: u64,
        primary_endpoint: Endpoint,
        primary_current_lsn: u64,
        lag: &LagConfig,
    ) -> Topology {
        let replicas = if TopologyAuthGate::allows(auth) {
            replicas
                .iter()
                .map(|r| replica_to_info(r, primary_current_lsn, lag))
                .collect()
        } else {
            Vec::new()
        };
        Topology {
            epoch,
            primary: primary_endpoint,
            replicas,
        }
    }
}

// ---------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------

fn replica_to_info(state: &ReplicaState, primary_lsn: u64, lag: &LagConfig) -> ReplicaInfo {
    let healthy = is_healthy(state, lag);
    let lag_ms = compute_lag_ms(state, primary_lsn, lag);
    ReplicaInfo {
        // The replica `id` doubles as the gRPC address handed in at
        // registration time. Keeping the same field lets the consumer
        // dial the replica directly without a second lookup table.
        addr: state.id.clone(),
        region: state
            .region
            .clone()
            .unwrap_or_else(|| "unknown".to_string()),
        healthy,
        lag_ms,
        last_applied_lsn: state.last_acked_lsn,
        // Surface the replica's re-bootstrap state so the consumer's
        // routing table can exclude it from causal reads (issue #837).
        rebootstrapping: state.rebootstrapping,
    }
}

fn is_healthy(state: &ReplicaState, lag: &LagConfig) -> bool {
    lag.now_unix_ms.saturating_sub(state.last_seen_at_unix_ms) <= lag.replica_timeout_ms
}

fn compute_lag_ms(state: &ReplicaState, primary_lsn: u64, lag: &LagConfig) -> u32 {
    let lag_records = primary_lsn.saturating_sub(state.last_acked_lsn);
    if lag_records == 0 {
        return 0;
    }
    let Some(rate) = lag.records_per_ms.filter(|r| r.is_finite() && *r > 0.0) else {
        return u32::MAX;
    };
    let ms = (lag_records as f64) / rate;
    if !ms.is_finite() || ms < 0.0 || ms >= u32::MAX as f64 {
        u32::MAX
    } else {
        ms.round() as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::middleware::AuthSource;
    use crate::auth::{Role, UserId};

    const NOW_MS: u128 = 1_700_000_000_000;

    fn authed(principal: UserId, role: Role) -> AuthResult {
        AuthResult::Authenticated {
            principal,
            role,
            source: AuthSource::Password,
        }
    }
    fn tenant() -> AuthResult {
        authed(UserId::scoped("tenant", "alice"), Role::Read)
    }
    fn operator() -> AuthResult {
        authed(UserId::platform("operator-bob"), Role::Write)
    }
    fn admin() -> AuthResult {
        authed(UserId::platform("admin-root"), Role::Admin)
    }

    fn primary_ep() -> Endpoint {
        Endpoint {
            addr: "primary.example.com:5050".into(),
            region: "us-east-1".into(),
        }
    }

    fn replica(id: &str, region: Option<&str>, offset_ms: i128) -> ReplicaState {
        ReplicaState {
            id: id.to_string(),
            last_acked_lsn: 100,
            last_sent_lsn: 100,
            last_durable_lsn: 100,
            apply_error_count: 0,
            divergence_count: 0,
            connected_at_unix_ms: NOW_MS,
            last_seen_at_unix_ms: (NOW_MS as i128 + offset_ms).max(0) as u128,
            region: region.map(String::from),
            rebootstrapping: false,
        }
    }

    fn lag_default() -> LagConfig {
        LagConfig {
            replica_timeout_ms: DEFAULT_REPLICA_TIMEOUT_MS,
            records_per_ms: None,
            now_unix_ms: NOW_MS,
        }
    }

    fn shape_one() -> Vec<ReplicaState> {
        vec![replica("replica-a:5050", Some("us-east-1"), -100)]
    }

    fn shape_multi_region() -> Vec<ReplicaState> {
        vec![
            replica("replica-a:5050", Some("us-east-1"), -100),
            replica("replica-b:5050", Some("us-west-2"), -200),
            replica("replica-c:5050", Some("eu-central-1"), -300),
        ]
    }

    #[test]
    fn topology_advertiser_auth_gate_and_matrix() {
        for ctx in [tenant(), operator(), admin()] {
            assert!(TopologyAuthGate::allows(&ctx));
            let topo = TopologyAdvertiser::advertise(
                &shape_multi_region(),
                &ctx,
                7,
                primary_ep(),
                500,
                &lag_default(),
            );
            assert_eq!((topo.epoch, topo.replicas.len()), (7, 3));
            let regions: Vec<&str> = topo.replicas.iter().map(|r| r.region.as_str()).collect();
            assert_eq!(regions, vec!["us-east-1", "us-west-2", "eu-central-1"]);
        }

        for denied in [AuthResult::Anonymous, AuthResult::Denied("nope".into())] {
            assert!(!TopologyAuthGate::allows(&denied));
            for shape in [Vec::new(), shape_one(), shape_multi_region()] {
                let topo = TopologyAdvertiser::advertise(
                    &shape,
                    &denied,
                    42,
                    primary_ep(),
                    500,
                    &lag_default(),
                );
                assert_eq!(
                    (topo.epoch, topo.primary, topo.replicas.is_empty()),
                    (42, primary_ep(), true)
                );
            }
        }

        let empty =
            TopologyAdvertiser::advertise(&[], &admin(), 1, primary_ep(), 0, &lag_default());
        assert!(empty.replicas.is_empty() && empty.primary == primary_ep());
    }

    #[test]
    fn topology_advertiser_health_lag_and_epoch_propagation() {
        // Recent ack healthy, stale ack unhealthy.
        for (seen_age, expected_healthy) in [(100, true), (DEFAULT_REPLICA_TIMEOUT_MS + 1, false)] {
            let mut shape = shape_one();
            shape[0].last_seen_at_unix_ms = NOW_MS - seen_age;
            let topo = TopologyAdvertiser::advertise(
                &shape,
                &admin(),
                1,
                primary_ep(),
                100,
                &lag_default(),
            );
            assert_eq!(topo.replicas[0].healthy, expected_healthy);
        }

        // Lag: unknown rate -> u32::MAX, caught up -> 0, valid rate -> ms, zero rate -> u32::MAX.
        for (acked, rate, expected_lag) in [
            (50, None, u32::MAX),
            (500, None, 0),
            (400, Some(10.0), 10),
            (50, Some(0.0), u32::MAX),
        ] {
            let mut shape = shape_one();
            shape[0].last_acked_lsn = acked;
            let lag = LagConfig {
                records_per_ms: rate,
                ..lag_default()
            };
            let topo = TopologyAdvertiser::advertise(&shape, &admin(), 1, primary_ep(), 500, &lag);
            assert_eq!(topo.replicas[0].lag_ms, expected_lag);
        }

        // Epoch propagated verbatim.
        for epoch in [0, 1, 42, u64::MAX] {
            let topo = TopologyAdvertiser::advertise(
                &shape_one(),
                &admin(),
                epoch,
                primary_ep(),
                100,
                &lag_default(),
            );
            assert_eq!(topo.epoch, epoch);
        }
    }

    #[test]
    fn topology_advertiser_round_trips_canonical_and_hello_ack_encoders() {
        use reddb_wire::topology::{
            decode_topology, decode_topology_from_hello_ack, encode_topology,
            encode_topology_for_hello_ack,
        };
        let topo = TopologyAdvertiser::advertise(
            &shape_multi_region(),
            &admin(),
            13,
            primary_ep(),
            500,
            &lag_default(),
        );
        assert_eq!(
            decode_topology(&encode_topology(&topo)).unwrap().unwrap(),
            topo
        );

        let topo2 = TopologyAdvertiser::advertise(
            &shape_multi_region(),
            &operator(),
            21,
            primary_ep(),
            500,
            &lag_default(),
        );
        assert_eq!(
            decode_topology_from_hello_ack(&encode_topology_for_hello_ack(&topo2))
                .unwrap()
                .unwrap(),
            topo2
        );
    }
}
