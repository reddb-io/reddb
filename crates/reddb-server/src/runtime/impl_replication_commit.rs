use super::*;
use crate::replication::commit_resolution::{self, CommitPolicyResolution, CommitPolicyViolation};
use crate::replication::logical::ApplyErrorKind;
use crate::replication::primary::ReplicaState;
use crate::replication::AwaitOutcome;

impl RedDBRuntime {
    pub fn primary_replica_snapshots(&self) -> Vec<ReplicaState> {
        self.primary_replication()
            .map(|repl| repl.replica_snapshots())
            .unwrap_or_default()
    }
    pub fn primary_logical_head_lsn(&self) -> u64 {
        self.primary_replication()
            .map(|repl| repl.current_logical_lsn())
            .unwrap_or(0)
    }
    pub fn replication_full_resync_count(&self) -> u64 {
        self.primary_replication()
            .map(|repl| repl.full_resync_count())
            .unwrap_or(0)
    }
    pub fn replication_partial_resync_count(&self) -> u64 {
        self.primary_replication()
            .map(|repl| repl.partial_resync_count())
            .unwrap_or(0)
    }
    pub fn replication_reconnects_count(&self) -> u64 {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        {
            self.inner.replica_link_metrics.reconnects_total()
        }
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        {
            0
        }
    }
    pub fn replication_replica_id(&self) -> String {
        self.config_string("replication.replica_id", "")
    }
    pub fn observe_replica_link_state(&self, state: &str) {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        {
            self.inner.replica_link_metrics.observe_state(state);
        }
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        {
            let _ = state;
        }
    }
    pub fn enforce_primary_replica_retention_limits(
        &self,
    ) -> Vec<(String, reddb_file::ReplicationSlotInvalidationCause)> {
        self.primary_replication()
            .map(|repl| repl.enforce_retention_limits(crate::utils::now_unix_millis() as u128))
            .unwrap_or_default()
    }
    pub fn node_id(&self) -> String {
        self.resolve_replica_id()
    }
    pub fn refresh_replication_flow_control(&self) -> bool {
        let flow = self.inner.write_gate.flow_control();
        if !flow.is_enabled() {
            return false;
        }
        let Some(repl) = self.primary_replication() else {
            return false;
        };
        let primary_lsn = repl.current_logical_lsn();
        let replicas = repl.replica_snapshots();
        flow.observe(&replicas, primary_lsn)
    }
    pub fn commit_policy(&self) -> crate::replication::CommitPolicy {
        self.configured_commit_policy().unwrap_or_default()
    }
    fn configured_commit_policy(&self) -> RedDBResult<crate::replication::CommitPolicy> {
        self.inner
            .commit_settings
            .policy
            .clone()
            .map_err(RedDBError::InvalidConfig)
    }
    pub fn resolve_commit_policy(
        &self,
        model: commit_resolution::CollectionDataModel,
        collection_override: Option<crate::replication::CommitPolicy>,
    ) -> Result<CommitPolicyResolution, CommitPolicyViolation> {
        commit_resolution::resolve_commit_policy(
            self.commit_policy(),
            collection_override,
            model,
            commit_resolution::HaIntent::from_env(),
        )
    }
    pub fn resolve_request_commit_policy(
        &self,
        request_override: Option<crate::replication::CommitPolicy>,
    ) -> Result<CommitPolicyResolution, CommitPolicyViolation> {
        let floor = CommitPolicyResolution {
            effective: self.commit_policy(),
            source: commit_resolution::ResolutionSource::ClusterDefault,
            guardrail: commit_resolution::GuardrailDisposition::NotApplicable,
        };
        commit_resolution::resolve_request_commit_policy(floor, request_override)
    }
    pub fn primary_replica_durability(&self) -> reddb_file::ReplicationDurability {
        Self::primary_replica_durability_for_policy(self.commit_policy())
    }
    pub(crate) fn primary_replica_durability_for_policy(
        policy: crate::replication::CommitPolicy,
    ) -> reddb_file::ReplicationDurability {
        match policy {
            crate::replication::CommitPolicy::AckN(n) if n > 0 => {
                reddb_file::ReplicationDurability::RemoteFlush {
                    quorum: u16::try_from(n).unwrap_or(u16::MAX),
                }
            }
            _ => reddb_file::ReplicationDurability::Async,
        }
    }
    pub fn replica_apply_error_counts(&self) -> [(ApplyErrorKind, u64); 6] {
        self.inner.replica_apply_metrics.snapshot()
    }
    pub fn replica_apply_throughput_counts(&self) -> (u64, u64) {
        self.inner.replica_apply_metrics.snapshot_throughput()
    }
    pub fn commit_waiter_snapshot(&self) -> Vec<(String, u64)> {
        self.primary_replication()
            .map(|repl| repl.commit_waiter.snapshot())
            .unwrap_or_default()
    }
    pub fn commit_waiter_metrics_snapshot(&self) -> (u64, u64, u64, u64) {
        self.primary_replication()
            .map(|repl| repl.commit_waiter.metrics_snapshot())
            .unwrap_or((0, 0, 0, 0))
    }
    pub fn commit_watermark(&self) -> u64 {
        match self.primary_replica_durability() {
            reddb_file::ReplicationDurability::RemoteWrite { quorum }
            | reddb_file::ReplicationDurability::RemoteFlush { quorum }
            | reddb_file::ReplicationDurability::RemoteApply { quorum }
                if quorum > 0 =>
            {
                self.primary_replication()
                    .map(|repl| repl.commit_waiter.commit_watermark(u32::from(quorum)))
                    .unwrap_or(0)
            }
            _ if matches!(
                self.commit_policy(),
                crate::replication::CommitPolicy::Quorum
            ) =>
            {
                self.quorum_coordinator()
                    .map(|q| q.commit_watermark())
                    .unwrap_or(0)
            }
            _ => 0,
        }
    }
    pub fn await_replica_acks(
        &self,
        target_lsn: u64,
        count: u32,
        timeout: std::time::Duration,
    ) -> AwaitOutcome {
        match self.primary_replication() {
            Some(repl) => repl.commit_waiter.await_acks(target_lsn, count, timeout),
            None => AwaitOutcome::NotRequired,
        }
    }
    pub(crate) fn policy_to_wait_for(&self) -> Option<crate::replication::CommitPolicy> {
        use crate::replication::CommitPolicy;
        let policy = match self.validated_request_commit_policy(None) {
            Ok(CommitPolicy::Local | CommitPolicy::AckN(0)) | Err(_) => return None,
            Ok(policy) => policy,
        };
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.cluster_coordinator().is_some() {
            return None;
        }
        Some(policy)
    }
    pub(crate) fn write_under_commit_policy<T>(
        &self,
        write: impl FnOnce() -> T,
        stored: impl FnOnce(&T) -> bool,
    ) -> RedDBResult<T> {
        let policy = match self.policy_to_wait_for() {
            Some(policy) if self.current_xid().is_none() => policy,
            _ => return Ok(write()),
        };
        let (answer, lsn) = self.with_commit_lsn(write);
        if stored(&answer) {
            self.enforce_commit_policy_for_policy(lsn, policy)?;
        }
        Ok(answer)
    }
    pub fn enforce_commit_policy(&self, post_lsn: u64) -> RedDBResult<AwaitOutcome> {
        let policy = self.configured_commit_policy()?;
        self.enforce_commit_policy_for_policy(post_lsn, policy)
    }
    pub fn enforce_commit_policy_for_request(
        &self,
        post_lsn: u64,
        request_override: Option<crate::replication::CommitPolicy>,
    ) -> RedDBResult<AwaitOutcome> {
        let policy = self.validated_request_commit_policy(request_override)?;
        self.enforce_commit_policy_for_policy(post_lsn, policy)
    }
    pub(crate) fn enforce_commit_policy_for_policy(
        &self,
        post_lsn: u64,
        policy: crate::replication::CommitPolicy,
    ) -> RedDBResult<AwaitOutcome> {
        self.validate_commit_policy(policy)?;
        if post_lsn == 0 {
            return Ok(AwaitOutcome::NotRequired);
        }
        if matches!(policy, crate::replication::CommitPolicy::Quorum) {
            let waited = match self.quorum_coordinator() {
                Some(quorum) => quorum
                    .wait_for_quorum(post_lsn)
                    .map_err(|err| err.to_string()),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                None if self.cluster_coordinator().is_some() => {
                    return Ok(AwaitOutcome::NotRequired)
                }
                None => Err("this node is no longer a replication primary".to_string()),
            };
            return match waited {
                Ok(()) => Ok(AwaitOutcome::Reached(0)),
                Err(detail) => {
                    tracing::warn!(
                        target: "reddb::commit",
                        post_lsn,
                        error = %detail,
                        "quorum: commit watermark not reached"
                    );
                    Err(RedDBError::CommitUncertain {
                        lsn: post_lsn,
                        detail,
                    })
                }
            };
        }
        let n = match policy {
            crate::replication::CommitPolicy::AckN(n) if n > 0 => n,
            _ => return Ok(AwaitOutcome::NotRequired),
        };
        let timeout = self.inner.commit_settings.ack_timeout;
        let timeout_ms = timeout.as_millis() as u64;
        let outcome = self.await_replica_acks(post_lsn, n, timeout);
        if let AwaitOutcome::TimedOut { observed, required } = &outcome {
            use crate::runtime::control_events::{EventKind, Outcome, Sensitivity};
            let fields = vec![
                (
                    "post_lsn".to_string(),
                    Sensitivity::raw(post_lsn.to_string()),
                ),
                (
                    "required".to_string(),
                    Sensitivity::raw(required.to_string()),
                ),
                (
                    "observed".to_string(),
                    Sensitivity::raw(observed.to_string()),
                ),
                (
                    "timeout_ms".to_string(),
                    Sensitivity::raw(timeout_ms.to_string()),
                ),
            ];
            self.emit_control_event(
                EventKind::ReplicationSafety,
                Outcome::Error,
                "replication_commit_policy",
                Some(format!("replication:lsn:{post_lsn}")),
                None,
                fields,
            )
            .map_err(|error| RedDBError::CommitUncertain {
                lsn: post_lsn,
                detail: format!(
                    "replica ACK threshold missed; recording the outcome also failed: {error}"
                ),
            })?;
            tracing::warn!(
                target: "reddb::commit",
                post_lsn,
                observed = *observed,
                required = *required,
                timeout_ms,
                "ack_n: timed out waiting for replicas"
            );
            return Err(RedDBError::CommitUncertain {
                lsn: post_lsn,
                detail: format!("observed={observed} required={required}"),
            });
        }
        Ok(outcome)
    }
    pub(crate) fn validate_commit_policy(
        &self,
        policy: crate::replication::CommitPolicy,
    ) -> RedDBResult<()> {
        use crate::replication::CommitPolicy;
        match policy {
            CommitPolicy::Local | CommitPolicy::AckN(0) => Ok(()),
            CommitPolicy::RemoteWal => Err(RedDBError::invalid_config(
                "remote_wal commit acknowledgement is not implemented",
            )),
            CommitPolicy::AckN(n) if n > u32::from(u16::MAX) => Err(RedDBError::invalid_config(
                "ack_n exceeds the supported replica quorum size",
            )),
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            _ if self.cluster_coordinator().is_some() => Ok(()),
            _ if self.primary_replication().is_none() => Err(RedDBError::invalid_config(
                "synchronous commit policy requires a replication primary",
            )),
            CommitPolicy::Quorum
                if self
                    .quorum_coordinator()
                    .is_none_or(|q| q.config().is_async()) =>
            {
                Err(RedDBError::invalid_config(
                    "quorum commit policy requires a synchronous quorum configuration",
                ))
            }
            _ => Ok(()),
        }
    }
    pub(crate) fn validated_request_commit_policy(
        &self,
        request: Option<crate::replication::CommitPolicy>,
    ) -> RedDBResult<crate::replication::CommitPolicy> {
        let configured = self.configured_commit_policy()?;
        if let Some(request) = request {
            reject_incomparable_commit_policies(configured, request)?;
        }
        let floor = CommitPolicyResolution {
            effective: configured,
            source: commit_resolution::ResolutionSource::ClusterDefault,
            guardrail: commit_resolution::GuardrailDisposition::NotApplicable,
        };
        let effective = commit_resolution::resolve_request_commit_policy(floor, request)
            .map_err(commit_policy_violation_error)?
            .effective;
        self.validate_commit_policy(effective)?;
        Ok(effective)
    }
}

pub(crate) fn commit_policy_violation_error(
    violation: commit_resolution::CommitPolicyViolation,
) -> RedDBError {
    let code = violation.code();
    let detail = violation.message();
    let mut validation = crate::json::Map::new();
    validation.insert(
        "code".to_string(),
        crate::json::Value::String(code.to_string()),
    );
    validation.insert(
        "message".to_string(),
        crate::json::Value::String(detail.clone()),
    );
    RedDBError::Validation {
        message: format!("{code}: {detail}"),
        validation: crate::json::Value::Object(validation),
    }
}

pub(super) fn reject_incomparable_commit_policies(
    prior: crate::replication::CommitPolicy,
    next: crate::replication::CommitPolicy,
) -> RedDBResult<()> {
    use crate::replication::CommitPolicy;
    crate::bail_if!(
        matches!((prior, next), (CommitPolicy::AckN(n), CommitPolicy::Quorum) | (CommitPolicy::Quorum, CommitPolicy::AckN(n)) if n > 0),
        RedDBError::invalid_config("cannot mix AckN and Quorum commit requirements")
    );
    Ok(())
}
