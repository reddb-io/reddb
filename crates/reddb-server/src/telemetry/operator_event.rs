use std::sync::{Arc, Weak};

use parking_lot::RwLock;

use crate::runtime::audit_log::{
    AuditAuthSource, AuditEvent, AuditField, AuditFieldEscaper, AuditLogger, Outcome,
};

static GLOBAL_SINK: RwLock<Option<Weak<AuditLogger>>> = RwLock::new(None);

fn install_sink_slot(slot: &RwLock<Option<Weak<AuditLogger>>>, logger: Arc<AuditLogger>) {
    let mut guard = slot.write();
    if guard.as_ref().map_or(0, Weak::strong_count) == 0 {
        *guard = Some(Arc::downgrade(&logger));
    }
}

pub fn install_global_audit_sink(logger: Arc<AuditLogger>) {
    install_sink_slot(&GLOBAL_SINK, logger);
}

#[derive(Debug)]
pub enum OperatorEvent {
    ReplicationBroken {
        peer: String,
        reason: String,
    },
    Divergence {
        peer: String,
        leader_lsn: u64,
        follower_lsn: u64,
    },
    WalFsyncFailed {
        path: String,
        error: String,
    },
    DiskSpaceCritical {
        path: String,
        available_bytes: u64,
        threshold_bytes: u64,
    },
    AuthBypass {
        principal: String,
        resource: String,
        detail: String,
    },
    AdminCapabilityGranted {
        granted_to: String,
        capability: String,
        granted_by: String,
    },
    SecretRotationFailed {
        secret_ref: String,
        error: String,
    },
    ConfigChanged {
        key: String,
        old_value: String,
        new_value: String,
        changed_by: String,
    },
    FailoverProfileChanged {
        old_profile: String,
        new_profile: String,
        changed_by: String,
    },
    StartupFailed {
        phase: String,
        error: String,
    },
    ShutdownForced {
        reason: String,
    },
    SchemaCorruption {
        collection: String,
        detail: String,
    },
    CheckpointFailed {
        lsn: u64,
        error: String,
    },
    DanglingAdminIntent {
        id: crate::crypto::uuid::Uuid,
        op: crate::telemetry::admin_intent_log::IntentOp,
        started_at_ms: u64,
        last_phase: crate::telemetry::admin_intent_log::IntentPhase,
    },
    ConfigChangeRequiresRestart {
        fields_changed: String,
    },
    SubscriptionSchemaChange {
        collection: String,
        subscription_names: String,
        fields_added: String,
        fields_removed: String,
        lsn: u64,
    },
    OutboxDlqActivated {
        queue: String,
        dlq: String,
        reason: String,
    },
    QueueDlqPromoted {
        queue: String,
        group: String,
        dlq: String,
        message_id: u64,
        attempts: u32,
        reason: String,
    },
    DeposedPrimaryRollback {
        common_point_lsn: u64,
        tail_to_lsn: u64,
        tail_lsns: u64,
        commit_watermark: u64,
        rollback_file: String,
        new_primary_addr: String,
        new_term: u64,
    },
    OwnershipFenced {
        reason: String,
        ownership_epoch: u64,
        range_identity: String,
    },
    CooperativeLeaseHandoff {
        range_identity: String,
        previous_owner: String,
        new_owner: String,
        previous_epoch: u64,
        new_epoch: u64,
        commit_watermark: u64,
        target_lsn: u64,
    },
    ReplicaAuthorityDivergence {
        range_identity: String,
        expected_term: u64,
        expected_ownership_epoch: u64,
        observed_term: u64,
        observed_ownership_epoch: u64,
        lsn: u64,
    },
}

impl OperatorEvent {
    pub fn all_variant_names() -> &'static [&'static str] {
        &[
            "ReplicationBroken",
            "Divergence",
            "WalFsyncFailed",
            "DiskSpaceCritical",
            "AuthBypass",
            "AdminCapabilityGranted",
            "SecretRotationFailed",
            "ConfigChanged",
            "FailoverProfileChanged",
            "StartupFailed",
            "ShutdownForced",
            "SchemaCorruption",
            "CheckpointFailed",
            "DanglingAdminIntent",
            "ConfigChangeRequiresRestart",
            "SubscriptionSchemaChange",
            "OutboxDlqActivated",
            "QueueDlqPromoted",
            "DeposedPrimaryRollback",
            "OwnershipFenced",
            "CooperativeLeaseHandoff",
            "ReplicaAuthorityDivergence",
        ]
    }
    pub(super) fn variant_name(&self) -> &'static str {
        match self {
            Self::ReplicationBroken { .. } => "ReplicationBroken",
            Self::Divergence { .. } => "Divergence",
            Self::WalFsyncFailed { .. } => "WalFsyncFailed",
            Self::DiskSpaceCritical { .. } => "DiskSpaceCritical",
            Self::AuthBypass { .. } => "AuthBypass",
            Self::AdminCapabilityGranted { .. } => "AdminCapabilityGranted",
            Self::SecretRotationFailed { .. } => "SecretRotationFailed",
            Self::ConfigChanged { .. } => "ConfigChanged",
            Self::FailoverProfileChanged { .. } => "FailoverProfileChanged",
            Self::StartupFailed { .. } => "StartupFailed",
            Self::ShutdownForced { .. } => "ShutdownForced",
            Self::SchemaCorruption { .. } => "SchemaCorruption",
            Self::CheckpointFailed { .. } => "CheckpointFailed",
            Self::DanglingAdminIntent { .. } => "DanglingAdminIntent",
            Self::ConfigChangeRequiresRestart { .. } => "ConfigChangeRequiresRestart",
            Self::SubscriptionSchemaChange { .. } => "SubscriptionSchemaChange",
            Self::OutboxDlqActivated { .. } => "OutboxDlqActivated",
            Self::QueueDlqPromoted { .. } => "QueueDlqPromoted",
            Self::DeposedPrimaryRollback { .. } => "DeposedPrimaryRollback",
            Self::OwnershipFenced { .. } => "OwnershipFenced",
            Self::CooperativeLeaseHandoff { .. } => "CooperativeLeaseHandoff",
            Self::ReplicaAuthorityDivergence { .. } => "ReplicaAuthorityDivergence",
        }
    }
    pub fn emit_global(self) {
        let logger = GLOBAL_SINK.read().as_ref().and_then(Weak::upgrade);
        match logger {
            Some(logger) => self.emit(logger.as_ref()),
            None => {
                let (_, _, summary) = self.decompose();
                tracing::warn!(target: "reddb::operator", "{summary}");
                eprintln!("[reddb::operator] (no audit sink) {summary}");
            }
        }
    }
    pub fn emit(self, audit: &AuditLogger) {
        let (action, fields, summary) = self.decompose();
        let ev = AuditEvent::builder(action)
            .source(AuditAuthSource::System)
            .outcome(Outcome::Error)
            .fields(fields)
            .build();
        let audit_ok = {
            audit.record_event(ev);
            true
        };
        tracing::warn!(target: "reddb::operator", "{summary}");
        if !audit_ok {
            eprintln!("[reddb::operator] {summary}");
        }
    }
    pub(super) fn decompose(self) -> (&'static str, Vec<AuditField>, String) {
        match self {
            Self::ReplicationBroken { peer, reason } => {
                let summary = format!("replication broken: peer={peer} reason={reason}");
                let fields = vec![
                    AuditFieldEscaper::field("peer", peer),
                    AuditFieldEscaper::field("reason", reason),
                ];
                ("operator/replication_broken", fields, summary)
            }
            Self::Divergence {
                peer,
                leader_lsn,
                follower_lsn,
            } => {
                let summary = format!(
                    "replication divergence: peer={peer} leader_lsn={leader_lsn} follower_lsn={follower_lsn}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("peer", peer),
                    AuditFieldEscaper::field("leader_lsn", leader_lsn),
                    AuditFieldEscaper::field("follower_lsn", follower_lsn),
                ];
                ("operator/divergence", fields, summary)
            }
            Self::WalFsyncFailed { path, error } => {
                let summary = format!("WAL fsync failed: path={path} error={error}");
                let fields = vec![
                    AuditFieldEscaper::field("path", path),
                    AuditFieldEscaper::field("error", error),
                ];
                ("operator/wal_fsync_failed", fields, summary)
            }
            Self::DiskSpaceCritical {
                path,
                available_bytes,
                threshold_bytes,
            } => {
                let summary = format!(
                    "disk space critical: path={path} available={available_bytes} threshold={threshold_bytes}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("path", path),
                    AuditFieldEscaper::field("available_bytes", available_bytes),
                    AuditFieldEscaper::field("threshold_bytes", threshold_bytes),
                ];
                ("operator/disk_space_critical", fields, summary)
            }
            Self::AuthBypass {
                principal,
                resource,
                detail,
            } => {
                let summary =
                    format!("auth bypass detected: principal={principal} resource={resource}");
                let fields = vec![
                    AuditFieldEscaper::field("principal", principal),
                    AuditFieldEscaper::field("resource", resource),
                    AuditFieldEscaper::field("detail", detail),
                ];
                ("operator/auth_bypass", fields, summary)
            }
            Self::AdminCapabilityGranted {
                granted_to,
                capability,
                granted_by,
            } => {
                let summary = format!(
                    "admin capability granted: to={granted_to} capability={capability} by={granted_by}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("granted_to", granted_to),
                    AuditFieldEscaper::field("capability", capability),
                    AuditFieldEscaper::field("granted_by", granted_by),
                ];
                ("operator/admin_capability_granted", fields, summary)
            }
            Self::SecretRotationFailed { secret_ref, error } => {
                let summary = format!("secret rotation failed: ref={secret_ref} error={error}");
                let fields = vec![
                    AuditFieldEscaper::field("secret_ref", secret_ref),
                    AuditFieldEscaper::field("error", error),
                ];
                ("operator/secret_rotation_failed", fields, summary)
            }
            Self::ConfigChanged {
                key,
                old_value,
                new_value,
                changed_by,
            } => {
                let summary = format!(
                    "config changed: key={key} old={old_value} new={new_value} by={changed_by}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("key", key),
                    AuditFieldEscaper::field("old_value", old_value),
                    AuditFieldEscaper::field("new_value", new_value),
                    AuditFieldEscaper::field("changed_by", changed_by),
                ];
                ("operator/config_changed", fields, summary)
            }
            Self::FailoverProfileChanged {
                old_profile,
                new_profile,
                changed_by,
            } => {
                let summary = format!(
                    "failover profile changed: old={old_profile} new={new_profile} by={changed_by}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("old_profile", old_profile),
                    AuditFieldEscaper::field("new_profile", new_profile),
                    AuditFieldEscaper::field("changed_by", changed_by),
                ];
                ("operator/failover_profile_changed", fields, summary)
            }
            Self::StartupFailed { phase, error } => {
                let summary = format!("startup failed: phase={phase} error={error}");
                let fields = vec![
                    AuditFieldEscaper::field("phase", phase),
                    AuditFieldEscaper::field("error", error),
                ];
                ("operator/startup_failed", fields, summary)
            }
            Self::ShutdownForced { reason } => {
                let summary = format!("shutdown forced: reason={reason}");
                let fields = vec![AuditFieldEscaper::field("reason", reason)];
                ("operator/shutdown_forced", fields, summary)
            }
            Self::SchemaCorruption { collection, detail } => {
                let summary = format!("schema corruption: collection={collection} detail={detail}");
                let fields = vec![
                    AuditFieldEscaper::field("collection", collection),
                    AuditFieldEscaper::field("detail", detail),
                ];
                ("operator/schema_corruption", fields, summary)
            }
            Self::CheckpointFailed { lsn, error } => {
                let summary = format!("checkpoint failed: lsn={lsn} error={error}");
                let fields = vec![
                    AuditFieldEscaper::field("lsn", lsn),
                    AuditFieldEscaper::field("error", error),
                ];
                ("operator/checkpoint_failed", fields, summary)
            }
            Self::DanglingAdminIntent {
                id,
                op,
                started_at_ms,
                last_phase,
            } => {
                let summary = format!(
                    "dangling admin intent: id={id} op={op} started_at_ms={started_at_ms} last_phase={last_phase}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("id", id.to_string()),
                    AuditFieldEscaper::field("op", op.to_string()),
                    AuditFieldEscaper::field("started_at_ms", started_at_ms),
                    AuditFieldEscaper::field("last_phase", last_phase.to_string()),
                ];
                ("operator/dangling_admin_intent", fields, summary)
            }
            Self::ConfigChangeRequiresRestart { fields_changed } => {
                let summary = format!("config change requires restart: fields={fields_changed}");
                let fields = vec![AuditFieldEscaper::field("fields_changed", fields_changed)];
                ("operator/config_change_requires_restart", fields, summary)
            }
            Self::SubscriptionSchemaChange {
                collection,
                subscription_names,
                fields_added,
                fields_removed,
                lsn,
            } => {
                let summary = format!(
                    "subscription schema change: collection={collection} subscriptions=[{subscription_names}] added=[{fields_added}] removed=[{fields_removed}] lsn={lsn}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("collection", collection),
                    AuditFieldEscaper::field("subscription_names", subscription_names),
                    AuditFieldEscaper::field("fields_added", fields_added),
                    AuditFieldEscaper::field("fields_removed", fields_removed),
                    AuditFieldEscaper::field("lsn", lsn),
                ];
                ("operator/subscription_schema_change", fields, summary)
            }
            Self::OutboxDlqActivated { queue, dlq, reason } => {
                let summary =
                    format!("outbox DLQ activated: queue={queue} dlq={dlq} reason={reason}");
                let fields = vec![
                    AuditFieldEscaper::field("queue", queue),
                    AuditFieldEscaper::field("dlq", dlq),
                    AuditFieldEscaper::field("reason", reason),
                ];
                ("operator/outbox_dlq_activated", fields, summary)
            }
            Self::QueueDlqPromoted {
                queue,
                group,
                dlq,
                message_id,
                attempts,
                reason,
            } => {
                let summary = format!(
                    "queue DLQ promoted: queue={queue} group={group} dlq={dlq} message_id={message_id} attempts={attempts} reason={reason}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("queue", queue),
                    AuditFieldEscaper::field("group", group),
                    AuditFieldEscaper::field("dlq", dlq),
                    AuditFieldEscaper::field("message_id", message_id),
                    AuditFieldEscaper::field("attempts", attempts as u64),
                    AuditFieldEscaper::field("reason", reason),
                ];
                ("operator/queue_dlq_promoted", fields, summary)
            }
            Self::DeposedPrimaryRollback {
                common_point_lsn,
                tail_to_lsn,
                tail_lsns,
                commit_watermark,
                rollback_file,
                new_primary_addr,
                new_term,
            } => {
                let summary = format!(
                    "deposed primary auto-rollback: recovered to common_point_lsn={common_point_lsn} \
                     (commit_watermark={commit_watermark}); discarded divergent tail of {tail_lsns} LSN(s) \
                     up to {tail_to_lsn} saved to {rollback_file}; rejoining as replica of \
                     {new_primary_addr} under term {new_term}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("common_point_lsn", common_point_lsn),
                    AuditFieldEscaper::field("tail_to_lsn", tail_to_lsn),
                    AuditFieldEscaper::field("tail_lsns", tail_lsns),
                    AuditFieldEscaper::field("commit_watermark", commit_watermark),
                    AuditFieldEscaper::field("rollback_file", rollback_file),
                    AuditFieldEscaper::field("new_primary_addr", new_primary_addr),
                    AuditFieldEscaper::field("new_term", new_term),
                ];
                ("operator/deposed_primary_rollback", fields, summary)
            }
            Self::OwnershipFenced {
                reason,
                ownership_epoch,
                range_identity,
            } => {
                let summary = format!(
                    "ownership fenced: reason={reason} ownership_epoch={ownership_epoch} range={range_identity}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("reason", reason),
                    AuditFieldEscaper::field("ownership_epoch", ownership_epoch),
                    AuditFieldEscaper::field("range_identity", range_identity),
                ];
                ("operator/ownership_fenced", fields, summary)
            }
            Self::CooperativeLeaseHandoff {
                range_identity,
                previous_owner,
                new_owner,
                previous_epoch,
                new_epoch,
                commit_watermark,
                target_lsn,
            } => {
                let summary = format!(
                    "cooperative lease handoff: range={range_identity} previous_owner={previous_owner} \
                     new_owner={new_owner} epoch={previous_epoch}->{new_epoch} \
                     commit_watermark={commit_watermark} target_lsn={target_lsn}"
                );
                let fields = vec![
                    AuditFieldEscaper::field("range_identity", range_identity),
                    AuditFieldEscaper::field("previous_owner", previous_owner),
                    AuditFieldEscaper::field("new_owner", new_owner),
                    AuditFieldEscaper::field("previous_epoch", previous_epoch),
                    AuditFieldEscaper::field("new_epoch", new_epoch),
                    AuditFieldEscaper::field("commit_watermark", commit_watermark),
                    AuditFieldEscaper::field("target_lsn", target_lsn),
                ];
                ("operator/cooperative_lease_handoff", fields, summary)
            }
            Self::ReplicaAuthorityDivergence {
                range_identity,
                expected_term,
                expected_ownership_epoch,
                observed_term,
                observed_ownership_epoch,
                lsn,
            } => {
                let summary = format!(
                    "replica authority divergence: range={range_identity} lsn={lsn} \
                     expected=({expected_term},{expected_ownership_epoch}) \
                     observed=({observed_term},{observed_ownership_epoch})"
                );
                let fields = vec![
                    AuditFieldEscaper::field("range_identity", range_identity),
                    AuditFieldEscaper::field("expected_term", expected_term),
                    AuditFieldEscaper::field("expected_ownership_epoch", expected_ownership_epoch),
                    AuditFieldEscaper::field("observed_term", observed_term),
                    AuditFieldEscaper::field("observed_ownership_epoch", observed_ownership_epoch),
                    AuditFieldEscaper::field("lsn", lsn),
                ];
                ("operator/replica_authority_divergence", fields, summary)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::audit_log::AuditLogger;
    use std::time::Duration;
    struct TempAuditPath(std::path::PathBuf);
    impl std::ops::Deref for TempAuditPath {
        type Target = std::path::PathBuf;
        fn deref(&self) -> &std::path::PathBuf {
            &self.0
        }
    }
    impl AsRef<std::path::Path> for TempAuditPath {
        fn as_ref(&self) -> &std::path::Path {
            &self.0
        }
    }
    impl Drop for TempAuditPath {
        fn drop(&mut self) {
            if let Some(parent) = self.0.parent() {
                let _ = std::fs::remove_dir_all(parent);
            }
        }
    }
    fn make_logger() -> (AuditLogger, TempAuditPath) {
        let dir = std::env::temp_dir().join(format!(
            "reddb-op-event-{}-{}",
            std::process::id(),
            crate::utils::now_unix_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".audit.log");
        let logger = AuditLogger::with_path(path.clone());
        (logger, TempAuditPath(path))
    }
    fn drain(logger: &AuditLogger) {
        assert!(logger.wait_idle(Duration::from_secs(2)));
    }
    fn read_last_line(path: &std::path::Path) -> crate::json::Value {
        let body = std::fs::read_to_string(path).unwrap();
        let line = body.lines().last().expect("");
        crate::json::from_str(line).expect("")
    }
    #[test]
    fn replication_broken_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::ReplicationBroken {
            peer: "replica-1".into(),
            reason: "TCP reset".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/replication_broken")
        );
        let peer = v
            .get("detail")
            .and_then(|d| d.get("peer"))
            .and_then(|x| x.as_str());
        assert_eq!(peer, Some("replica-1"));
    }
    #[test]
    fn divergence_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::Divergence {
            peer: "replica-2".into(),
            leader_lsn: 1000,
            follower_lsn: 999,
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/divergence")
        );
        let lsn = v
            .get("detail")
            .and_then(|d| d.get("leader_lsn"))
            .and_then(|x| x.as_i64());
        assert_eq!(lsn, Some(1000));
    }
    #[test]
    fn wal_fsync_failed_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::WalFsyncFailed {
            path: "/data/wal".into(),
            error: "EIO".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/wal_fsync_failed")
        );
        let err = v
            .get("detail")
            .and_then(|d| d.get("error"))
            .and_then(|x| x.as_str());
        assert_eq!(err, Some("EIO"));
    }
    #[test]
    fn disk_space_critical_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::DiskSpaceCritical {
            path: "/data".into(),
            available_bytes: 1024,
            threshold_bytes: 10240,
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/disk_space_critical")
        );
        let avail = v
            .get("detail")
            .and_then(|d| d.get("available_bytes"))
            .and_then(|x| x.as_i64());
        assert_eq!(avail, Some(1024));
    }
    #[test]
    fn auth_bypass_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::AuthBypass {
            principal: "alice".into(),
            resource: "/admin/drop".into(),
            detail: "scope check skipped".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/auth_bypass")
        );
        let res = v
            .get("detail")
            .and_then(|d| d.get("resource"))
            .and_then(|x| x.as_str());
        assert_eq!(res, Some("/admin/drop"));
    }
    #[test]
    fn admin_capability_granted_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::AdminCapabilityGranted {
            granted_to: "bob".into(),
            capability: "ADMIN_WRITE".into(),
            granted_by: "root".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/admin_capability_granted")
        );
        let cap = v
            .get("detail")
            .and_then(|d| d.get("capability"))
            .and_then(|x| x.as_str());
        assert_eq!(cap, Some("ADMIN_WRITE"));
    }
    #[test]
    fn secret_rotation_failed_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::SecretRotationFailed {
            secret_ref: "jwt-signing-key".into(),
            error: "HSM unreachable".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/secret_rotation_failed")
        );
        let r = v
            .get("detail")
            .and_then(|d| d.get("secret_ref"))
            .and_then(|x| x.as_str());
        assert_eq!(r, Some("jwt-signing-key"));
    }
    #[test]
    fn config_changed_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::ConfigChanged {
            key: "max_connections".into(),
            old_value: "100".into(),
            new_value: "200".into(),
            changed_by: "ops-bot".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/config_changed")
        );
        let nv = v
            .get("detail")
            .and_then(|d| d.get("new_value"))
            .and_then(|x| x.as_str());
        assert_eq!(nv, Some("200"));
    }
    #[test]
    fn failover_profile_changed_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::FailoverProfileChanged {
            old_profile: "balanced".into(),
            new_profile: "aggressive".into(),
            changed_by: "operator".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/failover_profile_changed")
        );
        let new_profile = v
            .get("detail")
            .and_then(|d| d.get("new_profile"))
            .and_then(|x| x.as_str());
        assert_eq!(new_profile, Some("aggressive"));
    }
    #[test]
    fn startup_failed_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::StartupFailed {
            phase: "wal_recovery".into(),
            error: "corrupt frame".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/startup_failed")
        );
        let phase = v
            .get("detail")
            .and_then(|d| d.get("phase"))
            .and_then(|x| x.as_str());
        assert_eq!(phase, Some("wal_recovery"));
    }
    #[test]
    fn shutdown_forced_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::ShutdownForced {
            reason: "OOM".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/shutdown_forced")
        );
        let r = v
            .get("detail")
            .and_then(|d| d.get("reason"))
            .and_then(|x| x.as_str());
        assert_eq!(r, Some("OOM"));
    }
    #[test]
    fn schema_corruption_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::SchemaCorruption {
            collection: "users".into(),
            detail: "unknown type tag 0xFF".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/schema_corruption")
        );
        let coll = v
            .get("detail")
            .and_then(|d| d.get("collection"))
            .and_then(|x| x.as_str());
        assert_eq!(coll, Some("users"));
    }
    #[test]
    fn checkpoint_failed_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::CheckpointFailed {
            lsn: 42_000,
            error: "write stall".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/checkpoint_failed")
        );
        let lsn = v
            .get("detail")
            .and_then(|d| d.get("lsn"))
            .and_then(|x| x.as_i64());
        assert_eq!(lsn, Some(42_000));
    }
    #[test]
    fn deposed_primary_rollback_emits() {
        let (logger, path) = make_logger();
        OperatorEvent::DeposedPrimaryRollback {
            common_point_lsn: 200,
            tail_to_lsn: 230,
            tail_lsns: 30,
            commit_watermark: 200,
            rollback_file: "/data/rollback/term7-lsn200-230.rbk".into(),
            new_primary_addr: "http://node-b:55055".into(),
            new_term: 8,
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/deposed_primary_rollback")
        );
        let cp = v
            .get("detail")
            .and_then(|d| d.get("common_point_lsn"))
            .and_then(|x| x.as_i64());
        assert_eq!(cp, Some(200));
        let file = v
            .get("detail")
            .and_then(|d| d.get("rollback_file"))
            .and_then(|x| x.as_str());
        assert_eq!(file, Some("/data/rollback/term7-lsn200-230.rbk"));
    }
    #[test]
    fn ownership_fenced_emits_reason_epoch_and_range() {
        let (logger, path) = make_logger();
        OperatorEvent::OwnershipFenced {
            reason: "stale_ownership".into(),
            ownership_epoch: 2,
            range_identity: "system.global/0".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/ownership_fenced")
        );
        let detail = v.get("detail").expect("");
        assert_eq!(
            detail.get("reason").and_then(|x| x.as_str()),
            Some("stale_ownership")
        );
        assert_eq!(
            detail.get("ownership_epoch").and_then(|x| x.as_i64()),
            Some(2)
        );
        assert_eq!(
            detail.get("range_identity").and_then(|x| x.as_str()),
            Some("system.global/0")
        );
    }
    #[test]
    fn cooperative_lease_handoff_emits_epoch_watermark_and_owners() {
        let (logger, path) = make_logger();
        OperatorEvent::CooperativeLeaseHandoff {
            range_identity: "system.global/0".into(),
            previous_owner: "CN=node-a,O=reddb".into(),
            new_owner: "CN=node-b,O=reddb".into(),
            previous_epoch: 1,
            new_epoch: 2,
            commit_watermark: 12,
            target_lsn: 12,
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/cooperative_lease_handoff")
        );
        let detail = v.get("detail").expect("");
        assert_eq!(
            detail.get("range_identity").and_then(|x| x.as_str()),
            Some("system.global/0")
        );
        assert_eq!(
            detail.get("previous_owner").and_then(|x| x.as_str()),
            Some("CN=node-a,O=reddb")
        );
        assert_eq!(
            detail.get("new_owner").and_then(|x| x.as_str()),
            Some("CN=node-b,O=reddb")
        );
        assert_eq!(
            detail.get("previous_epoch").and_then(|x| x.as_i64()),
            Some(1)
        );
        assert_eq!(detail.get("new_epoch").and_then(|x| x.as_i64()), Some(2));
        assert_eq!(
            detail.get("commit_watermark").and_then(|x| x.as_i64()),
            Some(12)
        );
        assert_eq!(detail.get("target_lsn").and_then(|x| x.as_i64()), Some(12));
    }
    #[test]
    fn replica_authority_divergence_emits_range_and_term_epoch_pairs() {
        let (logger, path) = make_logger();
        OperatorEvent::ReplicaAuthorityDivergence {
            range_identity: "system.global/0".into(),
            expected_term: 8,
            expected_ownership_epoch: 2,
            observed_term: 7,
            observed_ownership_epoch: 1,
            lsn: 42,
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(
            v.get("action").and_then(|x| x.as_str()),
            Some("operator/replica_authority_divergence")
        );
        let detail = v.get("detail").expect("");
        assert_eq!(
            detail.get("range_identity").and_then(|x| x.as_str()),
            Some("system.global/0")
        );
        assert_eq!(
            detail.get("expected_term").and_then(|x| x.as_i64()),
            Some(8)
        );
        assert_eq!(
            detail
                .get("expected_ownership_epoch")
                .and_then(|x| x.as_i64()),
            Some(2)
        );
        assert_eq!(
            detail.get("observed_term").and_then(|x| x.as_i64()),
            Some(7)
        );
        assert_eq!(
            detail
                .get("observed_ownership_epoch")
                .and_then(|x| x.as_i64()),
            Some(1)
        );
        assert_eq!(detail.get("lsn").and_then(|x| x.as_i64()), Some(42));
    }
    #[test]
    fn adversarial_fields_are_escape_safe() {
        let payloads: &[(&str, &str)] = &[
            ("crlf", "line1\r\nline2"),
            ("nul", "before\0after"),
            ("quote", r#"she said "hi""#),
            ("json_inject", r#"{"injected":true}"#),
            ("low_ctrl", "\x01\x02\x07\x1f"),
            ("backslash", "C:\\path\\file"),
            ("mixed", "name=\"x\"\n\\path\t\x01end"),
        ];
        for (label, payload) in payloads {
            let (logger, path) = make_logger();
            OperatorEvent::SchemaCorruption {
                collection: payload.to_string(),
                detail: payload.to_string(),
            }
            .emit(&logger);
            drain(&logger);
            let body = std::fs::read_to_string(&path).unwrap();
            let line = body.lines().last().unwrap_or("");
            assert!(!line.contains('\n'));
            let v: crate::json::Value =
                crate::json::from_str(line).unwrap_or_else(|e| panic!("{label} {e} {line:?}"));
            let recovered = v
                .get("detail")
                .and_then(|d| d.get("collection"))
                .and_then(|x| x.as_str())
                .unwrap_or("");
            assert_eq!(recovered, *payload);
        }
    }
    #[test]
    fn emit_sets_outcome_error_and_source_system() {
        let (logger, path) = make_logger();
        OperatorEvent::ShutdownForced {
            reason: "test".into(),
        }
        .emit(&logger);
        drain(&logger);
        let v = read_last_line(&path);
        assert_eq!(v.get("outcome").and_then(|x| x.as_str()), Some("error"));
        assert_eq!(v.get("source").and_then(|x| x.as_str()), Some("system"));
    }
    #[test]
    fn global_audit_sink_does_not_pin_dropped_logger() {
        let slot: RwLock<Option<Weak<AuditLogger>>> = RwLock::new(None);
        let (first, _first_path) = make_logger();
        let first = Arc::new(first);
        let first_weak = Arc::downgrade(&first);
        install_sink_slot(&slot, Arc::clone(&first));
        assert!(slot.read().as_ref().and_then(Weak::upgrade).is_some());
        drop(first);
        assert!(
            first_weak.upgrade().is_none(),
            "sink slot must not keep a closed AuditLogger alive"
        );
        let (second, _second_path) = make_logger();
        let second = Arc::new(second);
        install_sink_slot(&slot, Arc::clone(&second));
        let upgraded = slot
            .read()
            .as_ref()
            .and_then(Weak::upgrade)
            .expect("replacement logger installed after first dropped");
        assert!(Arc::ptr_eq(&upgraded, &second));
    }
}
