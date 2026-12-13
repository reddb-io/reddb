//! Red UI cluster status snapshot (#738).
//!
//! Aggregates deployment shape, runtime health, storage, WAL, system
//! resources, and replication facts behind one stable contract so the
//! UI can render a cluster status page from a single payload.
//!
//! Per the #738 thread-discussion decision, telemetry RedDB cannot
//! reliably measure today is exposed as a structured
//! `{ "available": false, "reason": "..." }` object — never fabricated
//! and never silently absent. Renderers know the field exists and why
//! it is empty without probing every other endpoint.
//!
//! The builder is a pure function over `ClusterStatusInputs` so
//! handler wiring is trivial and contract tests can pin shape against
//! synthetic fixtures (standalone, degraded primary, ...).
//!
//! ## Honesty rules
//!
//! * Fields whose value the engine *cannot* observe in this build are
//!   `{ "available": false, "reason": "<short-token>" }`. Examples:
//!   CPU%, RAM%, WAL bytes, request throughput / latency aggregates,
//!   process container metadata, last-error capture — see #738 brief.
//! * Fields the engine *can* observe but which are 0/missing for a
//!   legitimate reason (e.g. `replica_count = 0` on a standalone)
//!   keep their natural type, not `unavailable`. Absence of data is
//!   different from inability to measure.
//! * `replication.degraded` is `true` when apply health is one of
//!   `stalled_gap`, `divergence`, `apply_error`. `false` on healthy /
//!   standalone. `"unknown"` only when the apply pump has not run
//!   yet (replica fresh attach with no health label).

use super::{json_array, json_obj};
use crate::json::{Map, Value as JsonValue};
use crate::runtime::node_load_telemetry::NodeLoadSnapshot;

/// What the snapshot can see at one moment in time.
///
/// All fields are either captured values or `None` to mean
/// "engine cannot measure". The presentation layer turns `None` into
/// an `unavailable` envelope with a stable reason so the UI never
/// sees a fabricated default.
#[derive(Debug, Clone)]
pub(crate) struct ClusterStatusInputs {
    pub(crate) snapshot_at_unix_ms: u64,
    pub(crate) version: String,
    pub(crate) phase: String,
    pub(crate) uptime_secs: f64,
    pub(crate) started_at_unix_ms: u64,
    pub(crate) ready_at_unix_ms: Option<u64>,
    pub(crate) read_only: bool,

    pub(crate) deployment_shape: DeploymentShapeView,
    pub(crate) process_role: ProcessRoleView,

    pub(crate) transport: TransportSnapshot,

    pub(crate) connections: ConnectionSnapshot,

    pub(crate) storage: StorageSnapshot,

    pub(crate) wal: WalSnapshot,

    pub(crate) system: SystemSnapshot,

    pub(crate) replication: ReplicationSnapshot,

    /// Query latency percentiles derived from the recorded histogram
    /// substrate (#1241). `None` when no query has been sampled yet —
    /// the field stays an honest `unavailable` envelope (§6) rather than
    /// reporting a fabricated zero.
    pub(crate) latency: Option<LatencySample>,

    /// Per-node load signals (#1245): active query gauge + connection churn
    /// counters. `None` when no connection has been seen yet — the field
    /// stays an honest `unavailable` envelope (§6).
    pub(crate) load: Option<NodeLoadSnapshot>,
}

/// Overall query latency percentiles for `/cluster/status`, derived from
/// the cross-kind histogram rollup. Seconds.
#[derive(Debug, Clone)]
pub(crate) struct LatencySample {
    pub(crate) p50_seconds: f64,
    pub(crate) p95_seconds: f64,
    pub(crate) p99_seconds: f64,
    /// Number of samples behind the percentiles, so the UI can show how
    /// much the window is backed by.
    pub(crate) sample_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeploymentShapeView {
    Server,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcessRoleView {
    Standalone,
    Primary,
    Replica,
    #[cfg(test)]
    Unknown,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TransportListenerView {
    pub(crate) transport: String,
    pub(crate) bind_addr: String,
    pub(crate) explicit: bool,
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TransportSnapshot {
    pub(crate) active: Vec<TransportListenerView>,
    pub(crate) failed: Vec<TransportListenerView>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ConnectionSnapshot {
    pub(crate) active: u64,
    pub(crate) idle: u64,
    pub(crate) total_checkouts: u64,
    pub(crate) max: Option<u64>,
}

#[derive(Debug, Clone)]
pub(crate) struct StorageSnapshot {
    /// `Some(bytes)` for file-backed runtimes where `fs::metadata`
    /// returned a length, `None` for remote / in-memory or when the
    /// runtime has no on-disk file at all.
    pub(crate) db_size_bytes: Option<u64>,
    /// Total and caller-available bytes on the local volume, sampled together.
    /// Other databases may share this volume.
    pub(crate) volume_bytes: Option<(u64, u64)>,
    /// Remote backend identifier (`s3`, `fs`, `http`, ...) when one
    /// is configured. `None` for purely local storage.
    pub(crate) remote_backend: Option<String>,
    pub(crate) encryption_state: String,
    pub(crate) encryption_error: Option<String>,
    pub(crate) paged_mode: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct WalSnapshot {
    pub(crate) current_lsn: u64,
    pub(crate) last_archived_lsn: u64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct SystemSnapshot {
    pub(crate) pid: u32,
    pub(crate) cpu_cores: usize,
    pub(crate) os: String,
    pub(crate) arch: String,
    pub(crate) hostname: String,
    /// `Some(bytes)` only on platforms where the engine reads it
    /// reliably (Linux). `None` everywhere else — the JSON envelope
    /// will mark it `unavailable` with a `reason` rather than report
    /// `0`.
    pub(crate) total_memory_bytes: Option<u64>,
    pub(crate) available_memory_bytes: Option<u64>,
    /// Issue #1244 — whole-node CPU utilisation occupancy. `Measured` once
    /// two samples establish a delta; `NotSampled` on a supported platform
    /// before then; `Unsupported` where the engine cannot probe it.
    pub(crate) cpu_usage: OccupancyView,
    /// Issue #1244 — whole-node RAM utilisation occupancy (used/total).
    pub(crate) ram_usage: OccupancyView,
}

/// Presentation-side view of a node occupancy gauge (#1244). Mirrors the
/// runtime sampler's three honest states without coupling the presentation
/// layer to the sampler type; the handler maps one to the other.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(crate) enum OccupancyView {
    /// Measured utilisation ratio in `0.0..=1.0`.
    Measured(f64),
    /// Supported platform, but no measured value yet (CPU needs a delta).
    /// The honest default — a snapshot built without an occupancy reading
    /// reports "not sampled", never a fabricated zero.
    #[default]
    NotSampled,
    /// Platform cannot measure this field.
    Unsupported,
}

#[derive(Debug, Clone)]
pub(crate) struct ReplicationSnapshot {
    pub(crate) role: ProcessRoleView,
    pub(crate) commit_policy: String,
    pub(crate) replicas: Vec<ReplicaView>,
    /// Replica-side apply pump health label. `None` on standalone /
    /// primary or when the apply pump has not run yet — the JSON
    /// envelope distinguishes "ok" / "degraded" / "unknown".
    pub(crate) apply_health: Option<String>,
    /// `(kind, count)` pairs sourced from
    /// `runtime.replica_apply_error_counts()`.
    pub(crate) apply_errors: Vec<(String, u64)>,
    /// Issue #1243 (PRD #1237 Phase B) — primary<->replica reconnects since
    /// process start, from `runtime.replication_reconnects_count()`. Lets
    /// the UI explain link instability instead of a last-error snapshot.
    /// Rendered as a number on a replica; `not_applicable` elsewhere.
    pub(crate) reconnects_total: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct ReplicaView {
    pub(crate) id: String,
    pub(crate) last_acked_lsn: u64,
    pub(crate) last_sent_lsn: u64,
    pub(crate) last_durable_lsn: u64,
    pub(crate) last_seen_at_unix_ms: u128,
    pub(crate) region: Option<String>,
}

/// Render a structured "cannot measure" envelope. Keeping the shape
/// stable lets the UI write one renderer for every unavailable field
/// instead of guessing per-call.
pub(crate) fn unavailable_json(reason: &str) -> JsonValue {
    json_obj! {
        "available": false,
        "reason": reason,
    }
}

fn opt_u64_or_unavailable(value: Option<u64>, reason: &str) -> JsonValue {
    value.map_or_else(|| unavailable_json(reason), |n| JsonValue::Number(n as f64))
}

fn process_role_json(role: ProcessRoleView) -> JsonValue {
    match role {
        ProcessRoleView::Standalone => JsonValue::String("standalone".to_string()),
        ProcessRoleView::Primary => JsonValue::String("primary".to_string()),
        ProcessRoleView::Replica => JsonValue::String("replica".to_string()),
        #[cfg(test)]
        ProcessRoleView::Unknown => unavailable_json("process_role_unknown"),
    }
}

/// Render the query latency field (#1241). Honest by construction: with
/// no recorded sample the field is the same `unavailable` envelope it was
/// before this slice (`latency_not_sampled`); once real samples exist it
/// carries the P50/P95/P99 derived from the histogram rollup.
fn latency_json(sample: Option<&LatencySample>) -> JsonValue {
    let Some(sample) = sample else {
        return unavailable_json("latency_not_sampled");
    };
    let round_us = |secs: f64| (secs * 1_000_000.0).round() / 1_000_000.0;
    json_obj! {
        "available": true,
        "p50_seconds": round_us(sample.p50_seconds),
        "p95_seconds": round_us(sample.p95_seconds),
        "p99_seconds": round_us(sample.p99_seconds),
        "sample_count": sample.sample_count,
    }
}

/// Render the node load field (#1245). Honest by construction: before any
/// connection is seen the field is an `unavailable` envelope
/// (`load_not_sampled`); once real samples exist it carries the three
/// occupancy signals.
fn load_json(snap: Option<&NodeLoadSnapshot>) -> JsonValue {
    let Some(snap) = snap else {
        return unavailable_json("load_not_sampled");
    };
    json_obj! {
        "available": true,
        "active_queries": snap.active_queries.max(0),
        "connects_total": snap.connects_total,
        "disconnects_total": snap.disconnects_total,
    }
}

/// Build the `/cluster/status` payload from a captured snapshot.
pub(crate) fn cluster_status_json(inputs: &ClusterStatusInputs) -> JsonValue {
    // Fields that have no carrier in this build go through the
    // honest `unavailable` envelope. Reasons are short stable tokens
    // — change them only if you also change the renderer.
    json_obj! {
        "snapshot_at_unix_ms": inputs.snapshot_at_unix_ms,
        "version": &inputs.version,
        "phase": &inputs.phase,
        "uptime_secs": (inputs.uptime_secs * 1000.0).round() / 1000.0,
        "started_at_unix_ms": inputs.started_at_unix_ms,
        ?"ready_at_unix_ms": inputs.ready_at_unix_ms,
        "read_only": inputs.read_only,
        "deployment": deployment_json(inputs),
        "transports": transport_json(&inputs.transport),
        "connections": connections_json(&inputs.connections),
        "storage": storage_json(&inputs.storage),
        "wal": wal_json(&inputs.wal),
        "system": system_json(&inputs.system),
        "throughput": unavailable_json("throughput_not_sampled"),
        "latency": latency_json(inputs.latency.as_ref()),
        "load": load_json(inputs.load.as_ref()),
        "last_error": unavailable_json("last_error_not_tracked"),
        "replication": replication_json(&inputs.replication, inputs.wal.current_lsn),
    }
}

fn deployment_json(inputs: &ClusterStatusInputs) -> JsonValue {
    let shape = match inputs.deployment_shape {
        DeploymentShapeView::Server => "server",
    };
    // Container / orchestrator metadata is not probed yet — the brief
    // explicitly forbids fabricating it.
    json_obj! {
        "shape": shape,
        "process_role": process_role_json(inputs.process_role),
        "container": unavailable_json("container_metadata_not_probed"),
    }
}

fn transport_listener_json(listener: &TransportListenerView) -> JsonValue {
    json_obj! {
        "transport": &listener.transport,
        "bind_addr": &listener.bind_addr,
        "explicit": listener.explicit,
        ?"reason": &listener.reason,
    }
}

fn transport_json(transport: &TransportSnapshot) -> JsonValue {
    json_obj! {
        "active": json_array(&transport.active, transport_listener_json),
        "failed": json_array(&transport.failed, transport_listener_json),
    }
}

fn connections_json(conn: &ConnectionSnapshot) -> JsonValue {
    json_obj! {
        "active": conn.active,
        "idle": conn.idle,
        "total_checkouts": conn.total_checkouts,
        "max": opt_u64_or_unavailable(conn.max, "max_connections_unconfigured"),
    }
}

fn storage_json(storage: &StorageSnapshot) -> JsonValue {
    json_obj! {
        "db_size_bytes": opt_u64_or_unavailable(storage.db_size_bytes, "db_size_not_file_backed"),
        "remote_backend": &storage.remote_backend,
        "paged_mode": storage.paged_mode,
        "encryption_at_rest": json_obj! {
            "state": &storage.encryption_state,
            ?"error": &storage.encryption_error,
        },
        "volume_total_bytes": opt_u64_or_unavailable(storage.volume_bytes.map(|v| v.0), "local_volume_not_measured"),
        "volume_available_bytes": opt_u64_or_unavailable(storage.volume_bytes.map(|v| v.1), "local_volume_not_measured"),
    }
}

fn wal_json(wal: &WalSnapshot) -> JsonValue {
    json_obj! {
        "current_lsn": wal.current_lsn,
        "last_archived_lsn": wal.last_archived_lsn,
        "archive_lag_records": wal.current_lsn.saturating_sub(wal.last_archived_lsn),
        "bytes": unavailable_json("wal_bytes_not_tracked"),
    }
}

fn system_json(system: &SystemSnapshot) -> JsonValue {
    json_obj! {
        "pid": system.pid,
        "cpu_cores": system.cpu_cores,
        "os": &system.os,
        "arch": &system.arch,
        "hostname": &system.hostname,
        "total_memory_bytes": opt_u64_or_unavailable(
            system.total_memory_bytes,
            "memory_probe_not_supported",
        ),
        "available_memory_bytes": opt_u64_or_unavailable(
            system.available_memory_bytes,
            "memory_probe_not_supported",
        ),
        "cpu_usage": occupancy_json(
            system.cpu_usage,
            "cpu_usage_not_sampled",
            "cpu_usage_not_supported",
        ),
        "ram_usage": occupancy_json(
            system.ram_usage,
            "ram_usage_not_sampled",
            "ram_usage_not_supported",
        ),
    }
}

/// Render a node occupancy gauge (#1244). A measured value carries both the
/// raw ratio (`0..=1`) and a convenience percent; the unmeasured states fall
/// through to the stable `unavailable` envelope (§6) with a reason that
/// distinguishes "no sample yet" from "platform cannot measure".
fn occupancy_json(
    view: OccupancyView,
    not_sampled_reason: &str,
    unsupported_reason: &str,
) -> JsonValue {
    match view {
        OccupancyView::Measured(ratio) => {
            // Round the ratio to 4 decimals; percent is derived from the
            // same rounded value so the two never disagree.
            let ratio = (ratio.clamp(0.0, 1.0) * 10_000.0).round() / 10_000.0;
            json_obj! {
                "available": true,
                "usage_ratio": ratio,
                "usage_percent": (ratio * 1_000.0).round() / 10.0,
            }
        }
        OccupancyView::NotSampled => unavailable_json(not_sampled_reason),
        OccupancyView::Unsupported => unavailable_json(unsupported_reason),
    }
}

fn replication_json(repl: &ReplicationSnapshot, current_lsn: u64) -> JsonValue {
    // apply_health: distinguish "ok", a known-degraded label, and
    // the "no apply pump observed yet" case. Per-thread #738 we will
    // not fabricate a green health on a non-replica process — return
    // `"not_applicable"` so the UI knows the field is intentionally
    // empty rather than measurement-unreachable.
    let (apply_health_json, degraded_json) = match repl.role {
        ProcessRoleView::Replica => match repl.apply_health.as_deref() {
            Some(label) => {
                let degraded = matches!(label, "stalled_gap" | "divergence" | "apply_error");
                (
                    JsonValue::String(label.to_string()),
                    JsonValue::Bool(degraded),
                )
            }
            None => (
                unavailable_json("apply_health_not_observed"),
                unavailable_json("apply_health_not_observed"),
            ),
        },
        ProcessRoleView::Standalone | ProcessRoleView::Primary => (
            JsonValue::String("not_applicable".to_string()),
            JsonValue::Bool(false),
        ),
        #[cfg(test)]
        ProcessRoleView::Unknown => (
            unavailable_json("process_role_unknown"),
            unavailable_json("process_role_unknown"),
        ),
    };

    let errors_obj: Map<String, JsonValue> = repl
        .apply_errors
        .iter()
        .map(|(kind, count)| (kind.clone(), JsonValue::Number(*count as f64)))
        .collect();

    // Issue #1243 — reconnect count. Honest by role: a number on a replica
    // (the loop that produces it ran), `not_applicable` on standalone /
    // primary where there is no upstream link to reconnect to.
    let reconnects_json = match repl.role {
        ProcessRoleView::Replica => JsonValue::Number(repl.reconnects_total as f64),
        ProcessRoleView::Standalone | ProcessRoleView::Primary => {
            JsonValue::String("not_applicable".to_string())
        }
        #[cfg(test)]
        ProcessRoleView::Unknown => unavailable_json("process_role_unknown"),
    };

    json_obj! {
        "role": process_role_json(repl.role),
        "commit_policy": &repl.commit_policy,
        "replica_count": repl.replicas.len(),
        "replicas": json_array(&repl.replicas, |r| json_obj! {
            "id": &r.id,
            "last_acked_lsn": r.last_acked_lsn,
            "last_sent_lsn": r.last_sent_lsn,
            "last_durable_lsn": r.last_durable_lsn,
            "last_seen_at_unix_ms": r.last_seen_at_unix_ms,
            "lag_records": current_lsn.saturating_sub(r.last_acked_lsn),
            "region": &r.region,
        }),
        "apply_health": apply_health_json,
        "degraded": degraded_json,
        "apply_errors": errors_obj,
        "reconnects_total": reconnects_json,
    }
}

#[cfg(test)]
mod tests {
    //! #738 — contract tests for the Red UI cluster status snapshot.
    //!
    //! Each test pins the public envelope shape against a synthetic
    //! `ClusterStatusInputs`. The two acceptance scenarios — standalone
    //! and a degraded/partial-data fixture — both live here.
    use super::*;

    fn base_inputs() -> ClusterStatusInputs {
        ClusterStatusInputs {
            snapshot_at_unix_ms: 1_700_000_000_000,
            version: "0.0.0-test".to_string(),
            phase: "ready".to_string(),
            uptime_secs: 12.5,
            started_at_unix_ms: 1_699_999_987_500,
            ready_at_unix_ms: Some(1_699_999_990_000),
            read_only: false,
            deployment_shape: DeploymentShapeView::Server,
            process_role: ProcessRoleView::Standalone,
            transport: TransportSnapshot {
                active: vec![TransportListenerView {
                    transport: "http".to_string(),
                    bind_addr: "127.0.0.1:5000".to_string(),
                    explicit: true,
                    reason: None,
                }],
                failed: vec![],
            },
            connections: ConnectionSnapshot {
                active: 1,
                idle: 4,
                total_checkouts: 17,
                max: Some(50),
            },
            storage: StorageSnapshot {
                db_size_bytes: Some(4096),
                volume_bytes: Some((50_000_000_000, 0)),
                remote_backend: None,
                encryption_state: "off".to_string(),
                encryption_error: None,
                paged_mode: false,
            },
            wal: WalSnapshot {
                current_lsn: 100,
                last_archived_lsn: 100,
            },
            system: SystemSnapshot {
                pid: 4242,
                cpu_cores: 8,
                os: "linux".to_string(),
                arch: "x86_64".to_string(),
                hostname: "test-host".to_string(),
                total_memory_bytes: Some(16 * 1024 * 1024 * 1024),
                available_memory_bytes: Some(8 * 1024 * 1024 * 1024),
                cpu_usage: OccupancyView::NotSampled,
                ram_usage: OccupancyView::NotSampled,
            },
            replication: ReplicationSnapshot {
                role: ProcessRoleView::Standalone,
                commit_policy: "local".to_string(),
                replicas: vec![],
                apply_health: None,
                apply_errors: vec![],
                reconnects_total: 0,
            },
            latency: None,
            load: None,
        }
    }

    fn obj<'a>(v: &'a JsonValue) -> &'a Map<String, JsonValue> {
        v.as_object().unwrap()
    }
    fn s<'a>(v: &'a JsonValue) -> &'a str {
        v.as_str().unwrap()
    }
    fn n(v: &JsonValue) -> f64 {
        v.as_f64().unwrap()
    }
    fn unavail_reason<'a>(v: &'a JsonValue) -> &'a str {
        assert_eq!(v["available"].as_bool(), Some(false));
        s(&v["reason"])
    }

    #[test]
    fn cluster_status_standalone_classifies_server_and_marks_unmeasurable_fields() {
        let json = cluster_status_json(&base_inputs());
        let root = obj(&json);

        // Top-level envelope shape.
        for key in [
            "snapshot_at_unix_ms",
            "version",
            "phase",
            "uptime_secs",
            "started_at_unix_ms",
            "ready_at_unix_ms",
            "read_only",
            "deployment",
            "transports",
            "connections",
            "storage",
            "wal",
            "system",
            "throughput",
            "latency",
            "load",
            "last_error",
            "replication",
        ] {
            assert!(root.contains_key(key), "missing key {key}");
        }

        assert_eq!(s(&json["phase"]), "ready");
        assert_eq!(s(&json["version"]), "0.0.0-test");

        // Deployment shape + process role are known; container metadata is honestly unavailable.
        let dep = &json["deployment"];
        assert_eq!(s(&dep["shape"]), "server");
        assert_eq!(s(&dep["process_role"]), "standalone");
        assert_eq!(
            unavail_reason(&dep["container"]),
            "container_metadata_not_probed"
        );

        // Transports.
        let active = json["transports"]["active"].as_array().unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(s(&active[0]["transport"]), "http");
        assert_eq!(s(&active[0]["bind_addr"]), "127.0.0.1:5000");

        // Connections — measurable values keep their natural type.
        assert_eq!(n(&json["connections"]["active"]), 1.0);
        assert_eq!(n(&json["connections"]["max"]), 50.0);

        // Storage — file-backed, encryption_at_rest object present.
        let st = &json["storage"];
        assert_eq!(n(&st["db_size_bytes"]), 4096.0);
        assert!(matches!(st["remote_backend"], JsonValue::Null));
        assert_eq!(s(&st["encryption_at_rest"]["state"]), "off");
        assert_eq!(n(&st["volume_total_bytes"]), 50_000_000_000.0);
        assert_eq!(n(&st["volume_available_bytes"]), 0.0);

        // WAL — current/last_archived numeric, bytes unavailable.
        let wal = &json["wal"];
        assert_eq!(n(&wal["current_lsn"]), 100.0);
        assert_eq!(n(&wal["archive_lag_records"]), 0.0);
        assert_eq!(unavail_reason(&wal["bytes"]), "wal_bytes_not_tracked");

        // System — total/available memory measurable, cpu/ram usage not.
        let sys = &json["system"];
        assert_eq!(n(&sys["cpu_cores"]), 8.0);
        assert!(matches!(
            sys["total_memory_bytes"],
            JsonValue::Number(_) | JsonValue::Integer(_)
        ));
        assert_eq!(unavail_reason(&sys["cpu_usage"]), "cpu_usage_not_sampled");
        assert_eq!(unavail_reason(&sys["ram_usage"]), "ram_usage_not_sampled");

        // Throughput / latency / last_error are honest "unavailable".
        assert_eq!(
            unavail_reason(&json["throughput"]),
            "throughput_not_sampled"
        );
        assert_eq!(unavail_reason(&json["latency"]), "latency_not_sampled");
        assert_eq!(
            unavail_reason(&json["last_error"]),
            "last_error_not_tracked"
        );

        // Replication — standalone, zero replicas, apply_health "not_applicable", degraded=false.
        let repl = &json["replication"];
        assert_eq!(s(&repl["role"]), "standalone");
        assert_eq!(s(&repl["commit_policy"]), "local");
        assert_eq!(n(&repl["replica_count"]), 0.0);
        assert!(repl["replicas"].as_array().unwrap().is_empty());
        assert_eq!(s(&repl["apply_health"]), "not_applicable");
        assert_eq!(repl["degraded"].as_bool(), Some(false));
    }

    #[test]
    fn cluster_status_distinguishes_unknown_volume_from_zero_space() {
        let mut storage = base_inputs().storage;
        storage.volume_bytes = None;
        let status = storage_json(&storage);
        for key in ["volume_total_bytes", "volume_available_bytes"] {
            assert_eq!(
                unavail_reason(obj(&status).get(key).unwrap()),
                "local_volume_not_measured"
            );
        }
    }

    #[test]
    fn cluster_status_degraded_replica_reports_degraded_true_and_unavailable_memory() {
        // Replica with `stalled_gap` apply health, no memory probe
        // (non-linux host), one observed replica peer with lag, and
        // failed transport listener.
        let mut inputs = base_inputs();
        inputs.process_role = ProcessRoleView::Replica;
        inputs.system.total_memory_bytes = None;
        inputs.system.available_memory_bytes = None;
        inputs.system.os = "macos".to_string();
        inputs.transport.failed.push(TransportListenerView {
            transport: "grpc".to_string(),
            bind_addr: "0.0.0.0:5000".to_string(),
            explicit: true,
            reason: Some("port_in_use".to_string()),
        });
        inputs.wal.current_lsn = 200;
        inputs.wal.last_archived_lsn = 150;
        inputs.replication = ReplicationSnapshot {
            role: ProcessRoleView::Replica,
            commit_policy: "ack_n=2".to_string(),
            replicas: vec![ReplicaView {
                id: "replica-a".to_string(),
                last_acked_lsn: 180,
                last_sent_lsn: 195,
                last_durable_lsn: 175,
                last_seen_at_unix_ms: 1_700_000_000_000,
                region: Some("us-east-1".to_string()),
            }],
            apply_health: Some("stalled_gap".to_string()),
            apply_errors: vec![("gap".to_string(), 3), ("apply".to_string(), 0)],
            reconnects_total: 4,
        };

        let json = cluster_status_json(&inputs);

        assert_eq!(s(&json["deployment"]["process_role"]), "replica");

        // Transports: failed listener carries a reason.
        let failed = json["transports"]["failed"].as_array().unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(s(&failed[0]["reason"]), "port_in_use");

        // WAL — archive lag is non-zero.
        assert_eq!(n(&json["wal"]["archive_lag_records"]), 50.0);

        // System — memory probe unavailable on this host, never `0`.
        let sys = &json["system"];
        assert_eq!(
            unavail_reason(&sys["total_memory_bytes"]),
            "memory_probe_not_supported"
        );
        assert_eq!(
            unavail_reason(&sys["available_memory_bytes"]),
            "memory_probe_not_supported"
        );

        // Replication — degraded apply health, real replicas array with lag, apply_errors map.
        let repl = &json["replication"];
        assert_eq!(s(&repl["role"]), "replica");
        assert_eq!(s(&repl["apply_health"]), "stalled_gap");
        assert_eq!(repl["degraded"].as_bool(), Some(true));
        let replicas = repl["replicas"].as_array().unwrap();
        assert_eq!(replicas.len(), 1);
        assert_eq!(s(&replicas[0]["id"]), "replica-a");
        // lag_records = current_lsn - last_acked_lsn = 200 - 180 = 20.
        assert_eq!(n(&replicas[0]["lag_records"]), 20.0);
        assert_eq!(s(&replicas[0]["region"]), "us-east-1");
        assert_eq!(n(&repl["apply_errors"]["gap"]), 3.0);
        assert_eq!(n(&repl["apply_errors"]["apply"]), 0.0);
        // Issue #1243 — reconnect count rendered as a number on a replica.
        assert_eq!(n(&repl["reconnects_total"]), 4.0);
    }

    #[test]
    fn cluster_status_unknown_role_marks_role_and_apply_health_unavailable() {
        let mut inputs = base_inputs();
        inputs.process_role = ProcessRoleView::Unknown;
        inputs.replication.role = ProcessRoleView::Unknown;
        inputs.replication.apply_health = None;

        let json = cluster_status_json(&inputs);
        let repl = &json["replication"];
        for field in ["role", "apply_health", "degraded"] {
            assert_eq!(unavail_reason(&repl[field]), "process_role_unknown");
        }
    }

    #[test]
    fn latency_flips_from_unavailable_to_percentiles_once_sampled() {
        let json = cluster_status_json(&base_inputs());
        assert_eq!(unavail_reason(&json["latency"]), "latency_not_sampled");

        let mut inputs = base_inputs();
        inputs.latency = Some(LatencySample {
            p50_seconds: 0.01,
            p95_seconds: 0.2,
            p99_seconds: 0.9,
            sample_count: 100,
        });
        let json = cluster_status_json(&inputs);
        let lat = &json["latency"];
        assert_eq!(lat["available"].as_bool(), Some(true));
        assert_eq!(n(&lat["p50_seconds"]), 0.01);
        assert_eq!(n(&lat["p95_seconds"]), 0.2);
        assert_eq!(n(&lat["p99_seconds"]), 0.9);
        assert_eq!(n(&lat["sample_count"]), 100.0);
    }

    #[test]
    fn occupancy_measured_carries_ratio_and_percent() {
        let mut inputs = base_inputs();
        inputs.system.cpu_usage = OccupancyView::Measured(0.4237);
        inputs.system.ram_usage = OccupancyView::Measured(0.75);
        let json = cluster_status_json(&inputs);

        let cpu = &json["system"]["cpu_usage"];
        assert_eq!(cpu["available"].as_bool(), Some(true));
        assert_eq!(n(&cpu["usage_ratio"]), 0.4237);
        assert_eq!(n(&cpu["usage_percent"]), 42.4);

        let ram = &json["system"]["ram_usage"];
        assert_eq!(ram["available"].as_bool(), Some(true));
        assert_eq!(n(&ram["usage_ratio"]), 0.75);
        assert_eq!(n(&ram["usage_percent"]), 75.0);
    }

    #[test]
    fn occupancy_not_sampled_is_honest_envelope() {
        let json = cluster_status_json(&base_inputs());
        let sys = &json["system"];
        assert_eq!(unavail_reason(&sys["cpu_usage"]), "cpu_usage_not_sampled");
        assert_eq!(unavail_reason(&sys["ram_usage"]), "ram_usage_not_sampled");
    }

    #[test]
    fn occupancy_unsupported_platform_is_honest_envelope() {
        let mut inputs = base_inputs();
        inputs.system.cpu_usage = OccupancyView::Unsupported;
        inputs.system.ram_usage = OccupancyView::Unsupported;
        let json = cluster_status_json(&inputs);
        let sys = &json["system"];
        assert_eq!(unavail_reason(&sys["cpu_usage"]), "cpu_usage_not_supported");
        assert_eq!(unavail_reason(&sys["ram_usage"]), "ram_usage_not_supported");
    }

    #[test]
    fn load_flips_from_unavailable_to_counters_once_connected() {
        let json = cluster_status_json(&base_inputs());
        assert_eq!(unavail_reason(&json["load"]), "load_not_sampled");

        let mut inputs = base_inputs();
        inputs.load = Some(NodeLoadSnapshot {
            active_queries: 3,
            connects_total: 10,
            disconnects_total: 7,
        });
        let json = cluster_status_json(&inputs);
        let load = &json["load"];
        assert_eq!(load["available"].as_bool(), Some(true));
        assert_eq!(n(&load["active_queries"]), 3.0);
        assert_eq!(n(&load["connects_total"]), 10.0);
        assert_eq!(n(&load["disconnects_total"]), 7.0);
    }

    #[test]
    fn load_clamps_negative_active_queries_to_zero() {
        let mut inputs = base_inputs();
        inputs.load = Some(NodeLoadSnapshot {
            active_queries: -1,
            connects_total: 5,
            disconnects_total: 5,
        });
        let json = cluster_status_json(&inputs);
        assert_eq!(
            n(&json["load"]["active_queries"]),
            0.0,
            "transient negative gauge must clamp to zero at the presentation layer"
        );
    }

    #[test]
    fn unavailable_envelope_is_stable() {
        let v = unavailable_json("foo");
        assert_eq!(unavail_reason(&v), "foo");
        assert_eq!(obj(&v).len(), 2);
    }
}
