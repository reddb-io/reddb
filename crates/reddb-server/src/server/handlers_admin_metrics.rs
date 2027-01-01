use std::time::{Duration, Instant};

use super::*;
use crate::runtime::lifecycle::Phase;
use crate::runtime::probe_answers::Kept;
use crate::server::handlers_admin::sanitize_label;

pub(crate) type KeptMetrics = Kept<(Instant, HttpResponse)>;

impl RedDBServer {
    pub(crate) fn metrics_for_probe(&self, wait: Duration) -> HttpResponse {
        let server = self.clone();
        let kept = self.kept_metrics.get(wait, move || {
            let begun = Instant::now();
            (begun, server.handle_metrics())
        });
        let Some(kept) = kept.last else {
            return json_error(503, "the first metrics are not ready yet, ask again");
        };
        let (begun, page) = &*kept;
        let mut body = page.body.to_vec();
        body.extend_from_slice(
            format!(
                "# HELP reddb_metrics_age_seconds Age of the numbers on this page.\n\
                 # TYPE reddb_metrics_age_seconds gauge\n\
                 reddb_metrics_age_seconds {:.3}\n",
                begun.elapsed().as_secs_f64()
            )
            .as_bytes(),
        );
        HttpResponse {
            status: page.status,
            body: body.into(),
            content_type: page.content_type,
            extra_headers: page.extra_headers.clone(),
        }
    }
    pub(crate) fn handle_metrics(&self) -> HttpResponse {
        use std::fmt::Write;
        let lifecycle = self.runtime.lifecycle();
        let phase = lifecycle.phase();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let uptime_secs = (now_ms.saturating_sub(lifecycle.started_at_ms()) as f64) / 1000.0;
        let cold_start_secs = lifecycle
            .ready_at_ms()
            .map(|ready_ms| (ready_ms.saturating_sub(lifecycle.started_at_ms()) as f64) / 1000.0);
        let health_status: u8 = match phase {
            Phase::Stopped => 0,
            Phase::Starting | Phase::ShuttingDown => 0,
            Phase::Draining => 1,
            Phase::Ready => 2,
        };
        let read_only = self.runtime.write_gate().is_read_only();
        let role = match self.runtime.write_gate().role() {
            crate::replication::ReplicationRole::Standalone => "standalone",
            crate::replication::ReplicationRole::Primary => "primary",
            crate::replication::ReplicationRole::Replica { .. } => "replica",
        };
        let db_size_bytes = self
            .runtime
            .db()
            .path()
            .and_then(|p| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .unwrap_or(0);
        let runtime_stats = self.runtime.stats();
        let result_blob_stats = runtime_stats.result_blob_cache;
        let kv_stats = runtime_stats.kv;
        let metrics_ingest = runtime_stats.metrics_ingest;
        let mut body = String::with_capacity(1024);
        let _ = writeln!(
            body,
            "# HELP reddb_uptime_seconds Seconds since the runtime was constructed."
        );
        let _ = writeln!(body, "# TYPE reddb_uptime_seconds gauge");
        let _ = writeln!(body, "reddb_uptime_seconds {}", uptime_secs);
        let _ = writeln!(
            body,
            "# HELP reddb_health_status 0=down/starting, 1=degraded/draining, 2=ready."
        );
        let _ = writeln!(body, "# TYPE reddb_health_status gauge");
        let _ = writeln!(body, "reddb_health_status {}", health_status);
        let _ = writeln!(
            body,
            "# HELP reddb_phase Lifecycle phase as a labeled gauge (always 1; phase in label)."
        );
        let _ = writeln!(body, "# TYPE reddb_phase gauge");
        let _ = writeln!(body, "reddb_phase{{phase=\"{}\"}} 1", phase.as_str());
        let _ = writeln!(
            body,
            "# HELP reddb_read_only 1 when public mutations are gated, 0 otherwise."
        );
        let _ = writeln!(body, "# TYPE reddb_read_only gauge");
        let _ = writeln!(body, "reddb_read_only {}", if read_only { 1 } else { 0 });
        let _ = writeln!(
            body,
            "# HELP reddb_replication_role Replication role of this instance."
        );
        let _ = writeln!(body, "# TYPE reddb_replication_role gauge");
        let _ = writeln!(body, "reddb_replication_role{{role=\"{}\"}} 1", role);
        let lease_state = self.runtime.write_gate().lease_state();
        let _ = writeln!(
            body,
            "# HELP reddb_writer_lease_state Serverless writer-lease gate state (label)."
        );
        let _ = writeln!(body, "# TYPE reddb_writer_lease_state gauge");
        let _ = writeln!(
            body,
            "reddb_writer_lease_state{{state=\"{}\"}} 1",
            lease_state.label()
        );
        let backup_status = self.runtime.backup_status();
        if let Some(last) = backup_status.last_backup.as_ref() {
            let last_ts_secs = (last.timestamp as f64) / 1000.0;
            let _ = writeln!(
                body,
                "# HELP reddb_backup_last_success_timestamp_seconds Unix ts (s) of the most recent successful backup."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_backup_last_success_timestamp_seconds gauge"
            );
            let _ = writeln!(
                body,
                "reddb_backup_last_success_timestamp_seconds {}",
                last_ts_secs
            );
            let age_secs = ((now_ms.saturating_sub(last.timestamp)) as f64) / 1000.0;
            let _ = writeln!(
                body,
                "# HELP reddb_backup_age_seconds Seconds since last successful backup."
            );
            let _ = writeln!(body, "# TYPE reddb_backup_age_seconds gauge");
            let _ = writeln!(body, "reddb_backup_age_seconds {}", age_secs);
            let _ = writeln!(
                body,
                "# HELP reddb_backup_last_duration_seconds Wall-clock duration of the most recent backup."
            );
            let _ = writeln!(body, "# TYPE reddb_backup_last_duration_seconds gauge");
            let _ = writeln!(
                body,
                "reddb_backup_last_duration_seconds {}",
                (last.duration_ms as f64) / 1000.0
            );
        }
        let _ = writeln!(
            body,
            "# HELP reddb_backup_failures_total Total backup failures since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_backup_failures_total counter");
        let _ = writeln!(
            body,
            "reddb_backup_failures_total {}",
            backup_status.total_failures
        );
        let _ = writeln!(
            body,
            "# HELP reddb_backup_total_total Total successful backups since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_backup_total_total counter");
        let _ = writeln!(
            body,
            "reddb_backup_total_total {}",
            backup_status.total_backups
        );
        let (current_lsn, last_archived_lsn) = self.runtime.wal_archive_progress();
        let lag = current_lsn.saturating_sub(last_archived_lsn);
        let _ = writeln!(
            body,
            "# HELP reddb_wal_current_lsn Current local LSN (most recent record visible to writers)."
        );
        let _ = writeln!(body, "# TYPE reddb_wal_current_lsn gauge");
        let _ = writeln!(body, "reddb_wal_current_lsn {}", current_lsn);
        let _ = writeln!(
            body,
            "# HELP reddb_wal_last_archived_lsn LSN of the most recently archived WAL segment."
        );
        let _ = writeln!(body, "# TYPE reddb_wal_last_archived_lsn gauge");
        let _ = writeln!(body, "reddb_wal_last_archived_lsn {}", last_archived_lsn);
        let _ = writeln!(
            body,
            "# HELP reddb_wal_archive_lag_records Records between current LSN and last archived LSN."
        );
        let _ = writeln!(body, "# TYPE reddb_wal_archive_lag_records gauge");
        let _ = writeln!(body, "reddb_wal_archive_lag_records {}", lag);
        let deferrals = self.runtime.db().store().checkpoint_deferral_stats();
        for (name, kind, help, value) in [
            (
                "reddb_checkpoint_reader_deferrals_total",
                "counter",
                "Collections a checkpoint left unpublished because a reader held them.",
                deferrals.deferrals_total,
            ),
            (
                "reddb_checkpoint_forced_publications_total",
                "counter",
                "Collections a deferring checkpoint copied whole because the WAL kept for deferrals was at its bound.",
                deferrals.forced_publications_total,
            ),
            (
                "reddb_checkpoint_deferred_collections",
                "gauge",
                "Collections the last checkpoint left unpublished for a reader.",
                deferrals.deferred_collections,
            ),
            (
                "reddb_checkpoint_deferred_wal_bytes",
                "gauge",
                "WAL bytes the last checkpoint kept, instead of cutting, for deferred collections.",
                deferrals.retained_wal_bytes,
            ),
        ] {
            let _ = writeln!(body, "# HELP {name} {help}");
            let _ = writeln!(body, "# TYPE {name} {kind}");
            let _ = writeln!(body, "{name} {value}");
        }
        if let Some(archive) = self.runtime.serverless_wal_archive() {
            write_serverless_archive_metrics(&mut body, archive);
        }
        let primary_replica_retention_result = self.runtime.primary_replica_wal_retention_plan();
        let primary_replica_retention_error = u8::from(primary_replica_retention_result.is_err());
        let primary_replica_retention = primary_replica_retention_result.ok().flatten();
        let retained_bytes = primary_replica_retention
            .as_ref()
            .map(|plan| plan.retained_bytes_before_prune)
            .unwrap_or(0);
        let retained_bytes_after_prune = primary_replica_retention
            .as_ref()
            .map(|plan| plan.retained_bytes_after_prune)
            .unwrap_or(0);
        let oldest_required_lsn = primary_replica_retention
            .as_ref()
            .and_then(|plan| plan.oldest_required_lsn)
            .unwrap_or(0);
        let removable_segments = primary_replica_retention
            .as_ref()
            .map(|plan| plan.removable_segments.len())
            .unwrap_or(0);
        let _ = writeln!(
            body,
            "# HELP reddb_primary_replica_wal_retained_bytes Bytes currently retained in primary-replica WAL segments before pruning."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_replica_wal_retained_bytes gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_replica_wal_retained_bytes {}",
            retained_bytes
        );
        let _ = writeln!(
            body,
            "# HELP reddb_primary_replica_wal_retained_after_prune_bytes Bytes expected to remain in primary-replica WAL segments after pruning eligible files."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_replica_wal_retained_after_prune_bytes gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_replica_wal_retained_after_prune_bytes {}",
            retained_bytes_after_prune
        );
        let _ = writeln!(
            body,
            "# HELP reddb_primary_replica_wal_oldest_required_lsn Oldest LSN still required by replication slots; zero means unavailable."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_replica_wal_oldest_required_lsn gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_replica_wal_oldest_required_lsn {}",
            oldest_required_lsn
        );
        let _ = writeln!(
            body,
            "# HELP reddb_primary_replica_wal_removable_segments Primary-replica WAL segment files eligible for pruning."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_replica_wal_removable_segments gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_replica_wal_removable_segments {}",
            removable_segments
        );
        let _ = writeln!(
            body,
            "# HELP reddb_primary_replica_wal_retention_error 1 when primary-replica WAL retention metrics could not be computed."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_primary_replica_wal_retention_error gauge"
        );
        let _ = writeln!(
            body,
            "reddb_primary_replica_wal_retention_error {}",
            primary_replica_retention_error
        );
        let _ = writeln!(
            body,
            "# HELP reddb_metrics_remote_write_samples_accepted_total Metrics remote-write samples accepted since process start."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_metrics_remote_write_samples_accepted_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_metrics_remote_write_samples_accepted_total {}",
            metrics_ingest.samples_accepted
        );
        let _ = writeln!(
            body,
            "# HELP reddb_metrics_remote_write_series_accepted_total Metrics remote-write series accepted since process start."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_metrics_remote_write_series_accepted_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_metrics_remote_write_series_accepted_total {}",
            metrics_ingest.series_accepted
        );
        let _ = writeln!(
            body,
            "# HELP reddb_metrics_remote_write_samples_rejected_total Metrics remote-write samples rejected since process start."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_metrics_remote_write_samples_rejected_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_metrics_remote_write_samples_rejected_total {}",
            metrics_ingest.samples_rejected
        );
        let _ = writeln!(
            body,
            "# HELP reddb_metrics_remote_write_series_rejected_total Metrics remote-write series rejected since process start."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_metrics_remote_write_series_rejected_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_metrics_remote_write_series_rejected_total {}",
            metrics_ingest.series_rejected
        );
        let _ = writeln!(
            body,
            "# HELP reddb_metrics_remote_write_series_rejected_by_reason_total Metrics remote-write series rejected since process start by reason."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_metrics_remote_write_series_rejected_by_reason_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_metrics_remote_write_series_rejected_by_reason_total{{reason=\"cardinality_budget\"}} {}",
            metrics_ingest.series_rejected_cardinality_budget
        );
        let _ = writeln!(
            body,
            "# HELP reddb_metrics_tenant_activity_total Metrics adapter requests by tenant, namespace, and operation since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_metrics_tenant_activity_total counter");
        for activity in self.runtime.metrics_tenant_activity_snapshot() {
            let _ = writeln!(
                body,
                "reddb_metrics_tenant_activity_total{{tenant=\"{}\",namespace=\"{}\",operation=\"{}\"}} {}",
                sanitize_label(&activity.tenant),
                sanitize_label(&activity.namespace),
                sanitize_label(&activity.operation),
                activity.count
            );
        }
        let replicas = self.runtime.primary_replica_snapshots();
        let _ = writeln!(
            body,
            "# HELP reddb_replica_count Currently registered replicas."
        );
        let _ = writeln!(body, "# TYPE reddb_replica_count gauge");
        let _ = writeln!(body, "reddb_replica_count {}", replicas.len());
        if !replicas.is_empty() {
            let replica_lag_budget_secs = std::env::var("RED_SLO_REPLICA_LAG_BUDGET_SECONDS")
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|value| value.is_finite() && *value >= 0.0)
                .unwrap_or(60.0);
            let _ = writeln!(
                body,
                "# HELP reddb_replica_ack_lsn Most recent LSN acked by each replica."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_ack_lsn gauge");
            for r in &replicas {
                let _ = writeln!(
                    body,
                    "reddb_replica_ack_lsn{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    r.last_acked_lsn
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_replica_applied_lsn Most recent LSN applied by each replica."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_applied_lsn gauge");
            for r in &replicas {
                let _ = writeln!(
                    body,
                    "reddb_replica_applied_lsn{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    r.last_acked_lsn
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_replica_durable_lsn Most recent LSN durably persisted by each replica."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_durable_lsn gauge");
            for r in &replicas {
                let _ = writeln!(
                    body,
                    "reddb_replica_durable_lsn{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    r.last_durable_lsn
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_replica_lag_records Real LSN distance from last sent LSN to applied LSN."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_lag_records gauge");
            for r in &replicas {
                let _ = writeln!(
                    body,
                    "reddb_replica_lag_records{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    r.last_sent_lsn.saturating_sub(r.last_acked_lsn)
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_replica_divergence_total Replica-reported WAL divergence errors since process start."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_divergence_total counter");
            for r in &replicas {
                let _ = writeln!(
                    body,
                    "reddb_replica_divergence_total{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    r.divergence_count
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_replica_lag_seconds Wall-clock seconds since the replica was last seen."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_lag_seconds gauge");
            let _ = writeln!(
                body,
                "# HELP reddb_slo_lag_budget_remaining_seconds Remaining per-replica lag budget; negative means SLO breach."
            );
            let _ = writeln!(body, "# TYPE reddb_slo_lag_budget_remaining_seconds gauge");
            for r in &replicas {
                let lag_ms = (now_ms as u128).saturating_sub(r.last_seen_at_unix_ms);
                let lag_secs = (lag_ms as f64) / 1000.0;
                let _ = writeln!(
                    body,
                    "reddb_replica_lag_seconds{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    lag_secs
                );
                let _ = writeln!(
                    body,
                    "reddb_slo_lag_budget_remaining_seconds{{replica_id=\"{}\"}} {}",
                    sanitize_label(&r.id),
                    replica_lag_budget_secs - lag_secs
                );
            }
        }
        self.runtime.refresh_replication_flow_control();
        let flow = self.runtime.write_gate().flow_control();
        let _ = writeln!(
            body,
            "# HELP reddb_replication_flow_control_throttled 1 when write admission is throttled by in-quorum replica lag."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_replication_flow_control_throttled gauge"
        );
        let _ = writeln!(
            body,
            "reddb_replication_flow_control_throttled {}",
            u8::from(flow.is_throttled())
        );
        let _ = writeln!(
            body,
            "# HELP reddb_replication_flow_control_soft_target_lsn Soft target lag (LSN records) above which writes throttle; 0 disables."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_replication_flow_control_soft_target_lsn gauge"
        );
        let _ = writeln!(
            body,
            "reddb_replication_flow_control_soft_target_lsn {}",
            flow.soft_target_lsn()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_replication_flow_control_in_quorum_lag_lsn Most recent max lag (LSN records) across in-quorum replicas; excludes async read-replicas."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_replication_flow_control_in_quorum_lag_lsn gauge"
        );
        let _ = writeln!(
            body,
            "reddb_replication_flow_control_in_quorum_lag_lsn {}",
            flow.observed_lag_lsn()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_replication_full_resync_total Pulls that forced a replica full re-bootstrap since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_replication_full_resync_total counter");
        let _ = writeln!(
            body,
            "reddb_replication_full_resync_total {}",
            self.runtime.replication_full_resync_count()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_replication_partial_resync_total Pulls served as an incremental partial resync since process start."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_replication_partial_resync_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_replication_partial_resync_total {}",
            self.runtime.replication_partial_resync_count()
        );
        let replica_id = self.runtime.replication_replica_id();
        let _ = writeln!(
            body,
            "# HELP reddb_replication_reconnects_total Primary<->replica link reconnects since process start (initial connect excluded)."
        );
        let _ = writeln!(body, "# TYPE reddb_replication_reconnects_total counter");
        if replica_id.is_empty() {
            let _ = writeln!(
                body,
                "reddb_replication_reconnects_total {}",
                self.runtime.replication_reconnects_count()
            );
        } else {
            let _ = writeln!(
                body,
                "reddb_replication_reconnects_total{{replica_id=\"{}\"}} {}",
                sanitize_label(&replica_id),
                self.runtime.replication_reconnects_count()
            );
        }
        let _ = writeln!(
            body,
            "# HELP reddb_replica_apply_errors_total Replica WAL apply errors since process start, by replica or local error kind."
        );
        let _ = writeln!(body, "# TYPE reddb_replica_apply_errors_total counter");
        for r in &replicas {
            let _ = writeln!(
                body,
                "reddb_replica_apply_errors_total{{replica_id=\"{}\"}} {}",
                sanitize_label(&r.id),
                r.apply_error_count
            );
        }
        for (kind, count) in self.runtime.replica_apply_error_counts() {
            let _ = writeln!(
                body,
                "reddb_replica_apply_errors_total{{kind=\"{}\"}} {}",
                kind.label(),
                count
            );
        }
        if let Some(health) = self.runtime.replica_apply_health() {
            let _ = writeln!(
                body,
                "# HELP reddb_replica_apply_health Replica apply state (label, value=1)."
            );
            let _ = writeln!(body, "# TYPE reddb_replica_apply_health gauge");
            let _ = writeln!(
                body,
                "reddb_replica_apply_health{{state=\"{}\"}} 1",
                sanitize_label(&health)
            );
        }
        let (apply_bytes, apply_records) = self.runtime.replica_apply_throughput_counts();
        let _ = writeln!(
            body,
            "# HELP reddb_replication_apply_bytes_total Entity-payload bytes applied from the primary WAL since process start (insert/update payload; refresh payload; deletes contribute 0)."
        );
        let _ = writeln!(body, "# TYPE reddb_replication_apply_bytes_total counter");
        let _ = writeln!(body, "reddb_replication_apply_bytes_total {apply_bytes}");
        let _ = writeln!(
            body,
            "# HELP reddb_replication_apply_records_total Logical WAL records successfully applied from the primary since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_replication_apply_records_total counter");
        let _ = writeln!(
            body,
            "reddb_replication_apply_records_total {apply_records}"
        );
        self.runtime.quota_bucket().evict_idle();
        let rejections = self.runtime.quota_bucket().rejection_snapshot();
        if !rejections.is_empty() {
            let _ = writeln!(
                body,
                "# HELP reddb_quota_rejected_total Requests rejected by per-caller QPS quota."
            );
            let _ = writeln!(body, "# TYPE reddb_quota_rejected_total counter");
            for (principal, count) in &rejections {
                let _ = writeln!(
                    body,
                    "reddb_quota_rejected_total{{principal=\"{}\"}} {}",
                    sanitize_label(principal),
                    count
                );
            }
        }
        if let Some(auth_store) = self.auth_store.as_ref() {
            use crate::auth::login_rate_limit::LoginRateScope;
            let limiter = auth_store.login_rate_limiter();
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_rate_limited_total Password logins refused by the login rate limit, by bucket scope."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_rate_limited_total counter");
            for scope in [LoginRateScope::Principal, LoginRateScope::Source] {
                let _ = writeln!(
                    body,
                    "reddb_auth_login_rate_limited_total{{scope=\"{}\"}} {}",
                    scope.as_str(),
                    limiter.rejected_total(scope)
                );
            }
            use crate::auth::login_guard::LoginGuardCounter as C;
            let guard = auth_store.login_guard();
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_guard_refused_total Logins refused by the failed-login guard before any credential check, by scope."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_guard_refused_total counter");
            for (scope, counter) in [
                ("source_ban", C::RefusedSourceBan),
                ("account_delay", C::RefusedAccountDelay),
                ("account_lock", C::RefusedAccountLock),
            ] {
                let _ = writeln!(
                    body,
                    "reddb_auth_login_guard_refused_total{{scope=\"{scope}\"}} {}",
                    guard.counter(counter)
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_failures_total Failed password and SCRAM logins recorded by the failed-login guard."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_failures_total counter");
            let _ = writeln!(
                body,
                "reddb_auth_login_failures_total {}",
                guard.counter(C::Failures)
            );
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_bans_total Bans started by repeated failed logins, by kind."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_bans_total counter");
            let source_bans = guard.counter(C::SourceBans);
            let recidive_bans = guard.counter(C::RecidiveBans);
            for (kind, value) in [
                ("source", source_bans.saturating_sub(recidive_bans)),
                ("source_recidive", recidive_bans),
                ("account_lock", guard.counter(C::AccountLocks)),
            ] {
                let _ = writeln!(
                    body,
                    "reddb_auth_login_bans_total{{kind=\"{kind}\"}} {value}"
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_ban_audits_suppressed_total Bans not written to the control-event ledger because of the ban audit rate limit."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_auth_login_ban_audits_suppressed_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_auth_login_ban_audits_suppressed_total {}",
                guard.counter(C::BanAuditsSuppressed)
            );
            let (banned_sources, locked_accounts) = guard.active_bans();
            let (tracked_sources, tracked_accounts) = guard.tracked_keys();
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_bans_active Bans in force now, by scope."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_bans_active gauge");
            let _ = writeln!(
                body,
                "reddb_auth_login_bans_active{{scope=\"source\"}} {banned_sources}"
            );
            let _ = writeln!(
                body,
                "reddb_auth_login_bans_active{{scope=\"account\"}} {locked_accounts}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_guard_tracked_keys Entries held by the failed-login guard, by scope."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_guard_tracked_keys gauge");
            let _ = writeln!(
                body,
                "reddb_auth_login_guard_tracked_keys{{scope=\"source\"}} {tracked_sources}"
            );
            let _ = writeln!(
                body,
                "reddb_auth_login_guard_tracked_keys{{scope=\"account\"}} {tracked_accounts}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_auth_login_settings_invalid_env Login-protection environment variables with an invalid value (key locked at its default), by key."
            );
            let _ = writeln!(body, "# TYPE reddb_auth_login_settings_invalid_env gauge");
            for setting in auth_store.login_settings().iter() {
                if setting.source == crate::auth::login_config::SettingSource::EnvInvalid {
                    let _ = writeln!(
                        body,
                        "reddb_auth_login_settings_invalid_env{{key=\"{}\"}} 1",
                        setting.key
                    );
                }
            }
        }
        let _ = writeln!(
            body,
            "# HELP reddb_storage_retired_collection_present Physical collections under a retired name that this release no longer migrates (1 = present; upgrade through the last migrating release)."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_storage_retired_collection_present gauge"
        );
        let present = self.runtime.db().store().retired_collections_present();
        for &(retired, _, _) in reddb_engine::storage::system_collection_names::RETIRED_NAMES {
            let _ = writeln!(
                body,
                "reddb_storage_retired_collection_present{{collection=\"{}\"}} {}",
                retired,
                u8::from(present.contains(&retired))
            );
        }
        let (reached, timed_out, not_required, last_micros) =
            self.runtime.commit_waiter_metrics_snapshot();
        let _ = writeln!(
            body,
            "# HELP reddb_commit_wait_total Commit-wait outcomes by kind."
        );
        let _ = writeln!(body, "# TYPE reddb_commit_wait_total counter");
        let _ = writeln!(
            body,
            "reddb_commit_wait_total{{outcome=\"reached\"}} {}",
            reached
        );
        let _ = writeln!(
            body,
            "reddb_commit_wait_total{{outcome=\"timed_out\"}} {}",
            timed_out
        );
        let _ = writeln!(
            body,
            "reddb_commit_wait_total{{outcome=\"not_required\"}} {}",
            not_required
        );
        let _ = writeln!(
            body,
            "# HELP reddb_commit_wait_last_seconds Wall-clock seconds of the most recent commit wait."
        );
        let _ = writeln!(body, "# TYPE reddb_commit_wait_last_seconds gauge");
        let _ = writeln!(
            body,
            "reddb_commit_wait_last_seconds {}",
            (last_micros as f64) / 1_000_000.0
        );
        let _ = writeln!(
            body,
            "# HELP reddb_commit_watermark_lsn Highest LSN durable on the active synchronous commit quorum."
        );
        let _ = writeln!(body, "# TYPE reddb_commit_watermark_lsn gauge");
        let _ = writeln!(
            body,
            "reddb_commit_watermark_lsn {}",
            self.runtime.commit_watermark()
        );
        let policy = self.runtime.commit_policy();
        let _ = writeln!(
            body,
            "# HELP reddb_primary_commit_policy Active commit policy on the primary."
        );
        let _ = writeln!(body, "# TYPE reddb_primary_commit_policy gauge");
        let _ = writeln!(
            body,
            "reddb_primary_commit_policy{{policy=\"{}\"}} 1",
            policy.label()
        );
        let blob_ns = "__all__";
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_get_total Aggregate Blob Cache get outcomes."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_get_total counter");
        let _ = writeln!(
            body,
            "reddb_cache_blob_get_total{{namespace=\"{}\",result=\"hit_l1\"}} {}",
            blob_ns,
            result_blob_stats.hits()
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_get_total{{namespace=\"{}\",result=\"hit_l2\"}} 0",
            blob_ns
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_get_total{{namespace=\"{}\",result=\"miss\"}} {}",
            blob_ns,
            result_blob_stats.misses()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_put_total Aggregate Blob Cache put outcomes."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_put_total counter");
        let _ = writeln!(
            body,
            "reddb_cache_blob_put_total{{namespace=\"{}\",outcome=\"ok\"}} {}",
            blob_ns,
            result_blob_stats.insertions()
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_put_total{{namespace=\"{}\",outcome=\"version_mismatch\"}} {}",
            blob_ns,
            result_blob_stats.version_mismatches()
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_put_total{{namespace=\"{}\",outcome=\"too_large\"}} 0",
            blob_ns
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_put_total{{namespace=\"{}\",outcome=\"metadata_too_large\"}} 0",
            blob_ns
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_invalidate_total Aggregate Blob Cache invalidations by kind."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_invalidate_total counter");
        for (kind, count) in [
            ("all", result_blob_stats.invalidations()),
            ("namespace", result_blob_stats.namespace_flushes()),
        ] {
            let _ = writeln!(
                body,
                "reddb_cache_blob_invalidate_total{{namespace=\"{}\",kind=\"{}\"}} {}",
                blob_ns, kind, count
            );
        }
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_evict_total Aggregate Blob Cache evictions by reason."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_evict_total counter");
        for (reason, count) in [
            ("capacity", result_blob_stats.evictions()),
            ("expiry", result_blob_stats.expirations()),
            ("policy", 0),
        ] {
            let _ = writeln!(
                body,
                "reddb_cache_blob_evict_total{{namespace=\"{}\",reason=\"{}\"}} {}",
                blob_ns, reason, count
            );
        }
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_l1_bytes_in_use Estimated resident L1 bytes currently used by Blob Cache."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_l1_bytes_in_use gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_l1_bytes_in_use{{namespace=\"{}\"}} {}",
            blob_ns,
            result_blob_stats.bytes_in_use()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_l1_bytes_max Configured estimated L1 memory limit after the process memory-budget cap."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_l1_bytes_max gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_l1_bytes_max {}",
            result_blob_stats.l1_bytes_max()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_namespace_bytes_max Configured estimated L1 memory limit per namespace."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_namespace_bytes_max gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_namespace_bytes_max {}",
            result_blob_stats.namespace_bytes_max()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_l1_entries Aggregate L1 entries currently held by Blob Cache."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_l1_entries gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_l1_entries{{namespace=\"{}\"}} {}",
            blob_ns,
            result_blob_stats.entries()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_namespaces Current Blob Cache namespaces."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_namespaces gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_namespaces {}",
            result_blob_stats.namespaces()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_namespaces_max Configured namespace limit."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_namespaces_max gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_namespaces_max {}",
            result_blob_stats.max_namespaces()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_l2_bytes_in_use Aggregate L2 bytes currently used by Blob Cache."
        );
        let _ = writeln!(body, "# TYPE reddb_cache_blob_l2_bytes_in_use gauge");
        let _ = writeln!(
            body,
            "reddb_cache_blob_l2_bytes_in_use{{namespace=\"{}\"}} {}",
            blob_ns,
            result_blob_stats.l2_bytes_in_use()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_l2_full_rejections_total Blob Cache puts rejected because L2 is full."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_cache_blob_l2_full_rejections_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_l2_full_rejections_total{{namespace=\"{}\"}} {}",
            blob_ns,
            result_blob_stats.l2_full_rejections()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_cache_blob_version_mismatch_total Aggregate Blob Cache CAS version mismatches."
        );
        let _ = writeln!(
            body,
            "# TYPE reddb_cache_blob_version_mismatch_total counter"
        );
        let _ = writeln!(
            body,
            "reddb_cache_blob_version_mismatch_total{{namespace=\"{}\"}} {}",
            blob_ns,
            result_blob_stats.version_mismatches()
        );
        let _ = writeln!(
            body,
            "# HELP reddb_kv_ops_total Normal-KV operations since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_kv_ops_total counter");
        for (verb, count) in [
            ("put", kv_stats.puts),
            ("get", kv_stats.gets),
            ("delete", kv_stats.deletes),
            ("incr", kv_stats.incrs),
        ] {
            let _ = writeln!(body, "reddb_kv_ops_total{{verb=\"{}\"}} {}", verb, count);
        }
        let _ = writeln!(
            body,
            "# HELP reddb_kv_cas_total Normal-KV CAS outcomes since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_kv_cas_total counter");
        let _ = writeln!(
            body,
            "reddb_kv_cas_total{{outcome=\"success\"}} {}",
            kv_stats.cas_success
        );
        let _ = writeln!(
            body,
            "reddb_kv_cas_total{{outcome=\"conflict\"}} {}",
            kv_stats.cas_conflict
        );
        let _ = writeln!(
            body,
            "# HELP reddb_kv_watch_streams_active Active normal-KV WATCH streams."
        );
        let _ = writeln!(body, "# TYPE reddb_kv_watch_streams_active gauge");
        let _ = writeln!(
            body,
            "reddb_kv_watch_streams_active {}",
            kv_stats.watch_streams_active
        );
        let _ = writeln!(
            body,
            "# HELP reddb_kv_watch_events_emitted_total Normal-KV WATCH events emitted since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_kv_watch_events_emitted_total counter");
        let _ = writeln!(
            body,
            "reddb_kv_watch_events_emitted_total {}",
            kv_stats.watch_events_emitted
        );
        let _ = writeln!(
            body,
            "# HELP reddb_kv_watch_drops_total Normal-KV WATCH events dropped by bounded subscriber buffers."
        );
        let _ = writeln!(body, "# TYPE reddb_kv_watch_drops_total counter");
        let _ = writeln!(body, "reddb_kv_watch_drops_total {}", kv_stats.watch_drops);
        let _ = writeln!(
            body,
            "# HELP reddb_db_size_bytes On-disk size of the primary database file."
        );
        let _ = writeln!(body, "# TYPE reddb_db_size_bytes gauge");
        let _ = writeln!(body, "reddb_db_size_bytes {}", db_size_bytes);
        let disk_used = self.runtime.disk_used_bytes();
        if !disk_used.is_empty() {
            let _ = writeln!(
                body,
                "# HELP reddb_disk_used_bytes Bytes on disk by kind of file."
            );
            let _ = writeln!(body, "# TYPE reddb_disk_used_bytes gauge");
            for (kind, bytes) in disk_used {
                let _ = writeln!(body, "reddb_disk_used_bytes{{kind=\"{kind}\"}} {bytes}");
            }
        }
        if let Some((total, available)) = self.runtime.local_volume_bytes() {
            let _ = writeln!(
                body,
                "# HELP reddb_volume_total_bytes Size of the volume with the database file."
            );
            let _ = writeln!(body, "# TYPE reddb_volume_total_bytes gauge");
            let _ = writeln!(body, "reddb_volume_total_bytes {total}");
            let _ = writeln!(
                body,
                "# HELP reddb_volume_available_bytes Free bytes on the volume with the database file."
            );
            let _ = writeln!(body, "# TYPE reddb_volume_available_bytes gauge");
            let _ = writeln!(body, "reddb_volume_available_bytes {available}");
        }
        if let Some(pager) = self.runtime.db().store().pager() {
            let total_pages = pager.page_count().unwrap_or(0);
            let free_pages = pager.free_page_count().unwrap_or(0);
            let _ = writeln!(
                body,
                "# HELP reddb_storage_pages Physical pages by allocation state."
            );
            let _ = writeln!(body, "# TYPE reddb_storage_pages gauge");
            let _ = writeln!(body, "reddb_storage_pages{{state=\"total\"}} {total_pages}");
            let _ = writeln!(body, "reddb_storage_pages{{state=\"free\"}} {free_pages}");
        }
        let retention = self.runtime.retention_sweeper_snapshot();
        let ttl_rows_swept = retention.iter().fold(0u64, |total, (_, state)| {
            total.saturating_add(state.ttl_rows_swept_total)
        });
        let ttl_pending = retention.iter().fold(0u64, |total, (_, state)| {
            total.saturating_add(state.ttl_pending_estimate)
        });
        let ttl_last_duration_ms = retention
            .iter()
            .map(|(_, state)| state.ttl_last_sweep_duration_ms)
            .max()
            .unwrap_or(0);
        let _ = writeln!(
            body,
            "# HELP reddb_ttl_rows_swept_total Individual-TTL rows reclaimed since process start."
        );
        let _ = writeln!(body, "# TYPE reddb_ttl_rows_swept_total counter");
        let _ = writeln!(body, "reddb_ttl_rows_swept_total {ttl_rows_swept}");
        let _ = writeln!(
            body,
            "# HELP reddb_ttl_pending_sweep_estimate Conservative due-TTL backlog signal."
        );
        let _ = writeln!(body, "# TYPE reddb_ttl_pending_sweep_estimate gauge");
        let _ = writeln!(body, "reddb_ttl_pending_sweep_estimate {ttl_pending}");
        let _ = writeln!(
            body,
            "# HELP reddb_ttl_last_sweep_duration_seconds Longest latest per-collection TTL sweep."
        );
        let _ = writeln!(body, "# TYPE reddb_ttl_last_sweep_duration_seconds gauge");
        let _ = writeln!(
            body,
            "reddb_ttl_last_sweep_duration_seconds {}",
            ttl_last_duration_ms as f64 / 1_000.0
        );
        if let Some(secs) = cold_start_secs {
            let _ = writeln!(
                body,
                "# HELP reddb_cold_start_duration_seconds Seconds from runtime initialization to internal readiness."
            );
            let _ = writeln!(body, "# TYPE reddb_cold_start_duration_seconds gauge");
            let _ = writeln!(body, "reddb_cold_start_duration_seconds {}", secs);
        }
        let phases = lifecycle.cold_start_phases().durations_ms();
        if !phases.is_empty() {
            let _ = writeln!(
                body,
                "# HELP reddb_cold_start_phase_seconds Runtime startup durations. Restore and WAL replay cover the local store."
            );
            let _ = writeln!(body, "# TYPE reddb_cold_start_phase_seconds gauge");
            for (name, dur_ms) in phases {
                let _ = writeln!(
                    body,
                    "reddb_cold_start_phase_seconds{{phase=\"{}\"}} {}",
                    name,
                    (dur_ms as f64) / 1000.0
                );
            }
        }
        let limits = self.runtime.resource_limits();
        if let Some(v) = limits.max_db_size_bytes {
            let _ = writeln!(
                body,
                "# HELP reddb_limit_db_size_bytes Operator-pinned cap on the primary DB file size."
            );
            let _ = writeln!(body, "# TYPE reddb_limit_db_size_bytes gauge");
            let _ = writeln!(body, "reddb_limit_db_size_bytes {}", v);
        }
        if let Some(v) = limits.max_connections {
            let _ = writeln!(body, "# TYPE reddb_limit_connections gauge");
            let _ = writeln!(body, "reddb_limit_connections {}", v);
        }
        if let Some(v) = limits.max_qps {
            let _ = writeln!(body, "# TYPE reddb_limit_qps gauge");
            let _ = writeln!(body, "reddb_limit_qps {}", v);
        }
        if let Some(v) = limits.max_batch_size {
            let _ = writeln!(body, "# TYPE reddb_limit_batch_size gauge");
            let _ = writeln!(body, "reddb_limit_batch_size {}", v);
        }
        if let Some(v) = limits.max_memory_bytes {
            let _ = writeln!(body, "# TYPE reddb_limit_memory_bytes gauge");
            let _ = writeln!(body, "reddb_limit_memory_bytes {}", v);
        }
        {
            let queue_telemetry = self.runtime.queue_telemetry_snapshot();
            let _ = writeln!(
                body,
                "# HELP queue_delivered_total Messages handed to a consumer (per queue/group/mode)."
            );
            let _ = writeln!(body, "# TYPE queue_delivered_total counter");
            for ((queue, group, mode), n) in &queue_telemetry.delivered {
                let _ = writeln!(
                    body,
                    "queue_delivered_total{{queue=\"{}\",group=\"{}\",mode=\"{}\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(group),
                    sanitize_label(mode),
                    n
                );
            }
            let _ = writeln!(
                body,
                "# HELP queue_acked_total Messages acknowledged (per queue/group/mode)."
            );
            let _ = writeln!(body, "# TYPE queue_acked_total counter");
            for ((queue, group, mode), n) in &queue_telemetry.acked {
                let _ = writeln!(
                    body,
                    "queue_acked_total{{queue=\"{}\",group=\"{}\",mode=\"{}\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(group),
                    sanitize_label(mode),
                    n
                );
            }
            let _ = writeln!(
                body,
                "# HELP queue_nacked_total Messages negatively-acknowledged (per queue/group/mode/outcome)."
            );
            let _ = writeln!(body, "# TYPE queue_nacked_total counter");
            for ((queue, group, mode, outcome), n) in &queue_telemetry.nacked {
                let _ = writeln!(
                    body,
                    "queue_nacked_total{{queue=\"{}\",group=\"{}\",mode=\"{}\",outcome=\"{}\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(group),
                    sanitize_label(mode),
                    outcome,
                    n
                );
            }
            let pending = self.runtime.queue_pending_counts();
            let _ = writeln!(
                body,
                "# HELP queue_pending_gauge In-flight (delivered, not yet acked) messages per queue/group."
            );
            let _ = writeln!(body, "# TYPE queue_pending_gauge gauge");
            for ((queue, group), n) in &pending {
                let _ = writeln!(
                    body,
                    "queue_pending_gauge{{queue=\"{}\",group=\"{}\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(group),
                    n
                );
            }
            let render_wait_counter =
                |body: &mut String, name: &str, help: &str, samples: &[((String, String), u64)]| {
                    let _ = writeln!(body, "# HELP {} {}", name, help);
                    let _ = writeln!(body, "# TYPE {} counter", name);
                    for ((scope, queue), n) in samples {
                        let _ = writeln!(
                            body,
                            "{}{{queue=\"{}\",scope=\"{}\"}} {}",
                            name,
                            sanitize_label(queue),
                            sanitize_label(scope),
                            n
                        );
                    }
                };
            render_wait_counter(
                &mut body,
                "queue_wait_started_total",
                "QUEUE READ ... WAIT lifecycles that entered the park loop.",
                &queue_telemetry.wait_started,
            );
            render_wait_counter(
                &mut body,
                "queue_wait_woken_total",
                "QUEUE READ ... WAIT lifecycles that resolved by wake + delivery.",
                &queue_telemetry.wait_woken,
            );
            render_wait_counter(
                &mut body,
                "queue_wait_timed_out_total",
                "QUEUE READ ... WAIT lifecycles that resolved by WAIT budget expiry.",
                &queue_telemetry.wait_timed_out,
            );
            render_wait_counter(
                &mut body,
                "queue_wait_cancelled_total",
                "QUEUE READ ... WAIT lifecycles that resolved by registry cancellation.",
                &queue_telemetry.wait_cancelled,
            );
            let _ = writeln!(
                body,
                "# HELP queue_wait_duration_ms Wall-clock duration of QUEUE READ ... WAIT park lifecycles, milliseconds."
            );
            let _ = writeln!(body, "# TYPE queue_wait_duration_ms histogram");
            for ((scope, queue), hist) in &queue_telemetry.wait_duration {
                for (i, upper) in crate::runtime::queue_telemetry::WAIT_DURATION_BUCKETS_MS
                    .iter()
                    .enumerate()
                {
                    let count = hist.bucket_counts.get(i).copied().unwrap_or(0);
                    let _ = writeln!(
                        body,
                        "queue_wait_duration_ms_bucket{{queue=\"{}\",scope=\"{}\",le=\"{}\"}} {}",
                        sanitize_label(queue),
                        sanitize_label(scope),
                        upper,
                        count
                    );
                }
                let _ = writeln!(
                    body,
                    "queue_wait_duration_ms_bucket{{queue=\"{}\",scope=\"{}\",le=\"+Inf\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(scope),
                    hist.count
                );
                let _ = writeln!(
                    body,
                    "queue_wait_duration_ms_sum{{queue=\"{}\",scope=\"{}\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(scope),
                    hist.sum_ms
                );
                let _ = writeln!(
                    body,
                    "queue_wait_duration_ms_count{{queue=\"{}\",scope=\"{}\"}} {}",
                    sanitize_label(queue),
                    sanitize_label(scope),
                    hist.count
                );
            }
        }
        {
            let stream_stats = self.runtime.stream_coordinator().telemetry.snapshot();
            let _ = writeln!(
                body,
                "# HELP reddb_stream_appends_total Total durable stream records appended."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_appends_total counter");
            let _ = writeln!(
                body,
                "reddb_stream_appends_total {}",
                stream_stats.appends_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_stream_append_bytes_total Total estimated bytes appended to durable streams."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_append_bytes_total counter");
            let _ = writeln!(
                body,
                "reddb_stream_append_bytes_total {}",
                stream_stats.append_bytes_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_stream_reads_total Total durable stream records delivered to readers."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_reads_total counter");
            let _ = writeln!(
                body,
                "reddb_stream_reads_total {}",
                stream_stats.reads_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_stream_dedup_hits_total Producer idempotency dedup hits on durable streams."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_dedup_hits_total counter");
            let _ = writeln!(
                body,
                "reddb_stream_dedup_hits_total {}",
                stream_stats.dedup_hits_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_stream_retention_trimmed_total Records trimmed from durable streams by retention."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_retention_trimmed_total counter");
            let _ = writeln!(
                body,
                "reddb_stream_retention_trimmed_total {}",
                stream_stats.retention_trimmed_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_stream_compacted_total Superseded keyed records removed by stream compaction."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_compacted_total counter");
            let _ = writeln!(
                body,
                "reddb_stream_compacted_total {}",
                stream_stats.compacted_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_stream_wait_active Currently parked STREAM READ ... WAIT readers."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_wait_active gauge");
            let _ = writeln!(
                body,
                "reddb_stream_wait_active {}",
                stream_stats.wait_active
            );
            let lag_rows = self.runtime.stream_group_lag_snapshot(None);
            let _ = writeln!(
                body,
                "# HELP reddb_stream_consumer_lag Unread events (last_stable_offset - committed_offset) per stream, group, and partition."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_consumer_lag gauge");
            for row in &lag_rows {
                let _ = writeln!(
                    body,
                    "reddb_stream_consumer_lag{{stream=\"{}\",group=\"{}\",partition=\"{}\"}} {}",
                    sanitize_label(&row.stream),
                    sanitize_label(&row.group),
                    row.partition,
                    row.lag
                );
            }
            let _ = writeln!(
                body,
                "# HELP reddb_stream_consumer_expired_gap Retained head events skipped past a consumer group's committed offset."
            );
            let _ = writeln!(body, "# TYPE reddb_stream_consumer_expired_gap gauge");
            for row in &lag_rows {
                let _ = writeln!(
                    body,
                    "reddb_stream_consumer_expired_gap{{stream=\"{}\",group=\"{}\",partition=\"{}\"}} {}",
                    sanitize_label(&row.stream),
                    sanitize_label(&row.group),
                    row.partition,
                    row.expired_gap
                );
            }
        }
        {
            let claim_telemetry = self.runtime.claim_telemetry_snapshot();
            let render_claim_counter =
                |body: &mut String, name: &str, help: &str, samples: &[((String, String), u64)]| {
                    let _ = writeln!(body, "# HELP {} {}", name, help);
                    let _ = writeln!(body, "# TYPE {} counter", name);
                    for ((collection, model), n) in samples {
                        let _ = writeln!(
                            body,
                            "{}{{collection=\"{}\",model=\"{}\"}} {}",
                            name,
                            sanitize_label(collection),
                            sanitize_label(model),
                            n
                        );
                    }
                };
            render_claim_counter(
                &mut body,
                "reddb_claim_attempts_total",
                "UPDATE ... CLAIM statements attempted since process start.",
                &claim_telemetry.attempts,
            );
            render_claim_counter(
                &mut body,
                "reddb_claim_successful_total",
                "Rows successfully claimed by UPDATE ... CLAIM since process start.",
                &claim_telemetry.successful,
            );
            render_claim_counter(
                &mut body,
                "reddb_claim_misses_total",
                "UPDATE ... CLAIM statements that found no claimable rows since process start.",
                &claim_telemetry.misses,
            );
            render_claim_counter(
                &mut body,
                "reddb_claim_skipped_locked_candidates_total",
                "UPDATE ... CLAIM candidates skipped because another claim held the lock.",
                &claim_telemetry.skipped_locked,
            );
        }
        {
            let latency = self.runtime.query_latency_snapshot();
            if !latency.is_empty() {
                let _ = writeln!(
                    body,
                    "# HELP reddb_query_duration_seconds Query execution latency by kind, seconds."
                );
                let _ = writeln!(body, "# TYPE reddb_query_duration_seconds histogram");
                for hist in &latency {
                    for (i, le) in
                        crate::runtime::query_latency_telemetry::QUERY_DURATION_BUCKETS_SECONDS
                            .iter()
                            .enumerate()
                    {
                        let count = hist.bucket_counts.get(i).copied().unwrap_or(0);
                        let _ = writeln!(
                            body,
                            "reddb_query_duration_seconds_bucket{{kind=\"{}\",le=\"{}\"}} {}",
                            sanitize_label(hist.kind),
                            le,
                            count
                        );
                    }
                    let _ = writeln!(
                        body,
                        "reddb_query_duration_seconds_bucket{{kind=\"{}\",le=\"+Inf\"}} {}",
                        sanitize_label(hist.kind),
                        hist.count
                    );
                    let _ = writeln!(
                        body,
                        "reddb_query_duration_seconds_sum{{kind=\"{}\"}} {}",
                        sanitize_label(hist.kind),
                        hist.sum_seconds
                    );
                    let _ = writeln!(
                        body,
                        "reddb_query_duration_seconds_count{{kind=\"{}\"}} {}",
                        sanitize_label(hist.kind),
                        hist.count
                    );
                }
            }
        }
        {
            let load = self.runtime.node_load_snapshot();
            let node_id = &runtime_stats.system.hostname;
            let active = load.active_queries.max(0);
            let _ = writeln!(
                body,
                "# HELP reddb_node_active_queries Current number of queries executing on this node."
            );
            let _ = writeln!(body, "# TYPE reddb_node_active_queries gauge");
            let _ = writeln!(
                body,
                "reddb_node_active_queries{{node_id=\"{}\"}} {}",
                sanitize_label(node_id),
                active
            );
            let _ = writeln!(
                body,
                "# HELP reddb_node_connects_total Lifetime pool acquisitions on this node (connection churn numerator)."
            );
            let _ = writeln!(body, "# TYPE reddb_node_connects_total counter");
            let _ = writeln!(
                body,
                "reddb_node_connects_total{{node_id=\"{}\"}} {}",
                sanitize_label(node_id),
                load.connects_total
            );
            let _ = writeln!(
                body,
                "# HELP reddb_node_disconnects_total Lifetime pool releases on this node (connection churn denominator)."
            );
            let _ = writeln!(body, "# TYPE reddb_node_disconnects_total counter");
            let _ = writeln!(
                body,
                "reddb_node_disconnects_total{{node_id=\"{}\"}} {}",
                sanitize_label(node_id),
                load.disconnects_total
            );
        }
        self.runtime
            .node_load_telemetry()
            .render_ingress_metrics(&mut body);
        {
            use crate::runtime::impl_queue::{
                EVENTS_DLQ_TOTAL, EVENTS_DRAIN_RETRIES_TOTAL, EVENTS_ENQUEUED_TOTAL,
            };
            let enqueued = EVENTS_ENQUEUED_TOTAL.load(std::sync::atomic::Ordering::Relaxed);
            let retries = EVENTS_DRAIN_RETRIES_TOTAL.load(std::sync::atomic::Ordering::Relaxed);
            let dlq_total = EVENTS_DLQ_TOTAL.load(std::sync::atomic::Ordering::Relaxed);
            let _ = writeln!(
                body,
                "# HELP reddb_events_enqueued_total Total events successfully pushed to target queues."
            );
            let _ = writeln!(body, "# TYPE reddb_events_enqueued_total counter");
            let _ = writeln!(body, "reddb_events_enqueued_total {enqueued}");
            let _ = writeln!(
                body,
                "# HELP reddb_events_drain_retries_total Total event push failures that triggered DLQ routing."
            );
            let _ = writeln!(body, "# TYPE reddb_events_drain_retries_total counter");
            let _ = writeln!(
                body,
                "reddb_events_drain_retries_total{{reason=\"queue_full\"}} {retries}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_events_dlq_total Total events routed to dead-letter queues."
            );
            let _ = writeln!(body, "# TYPE reddb_events_dlq_total counter");
            let _ = writeln!(body, "reddb_events_dlq_total {dlq_total}");
        }
        crate::runtime::insert_table_lock::render(&mut body);
        crate::runtime::ai::metrics::render_ai_metrics(&mut body);
        {
            let (hits, misses, evicts) = self.runtime.result_cache_metrics();
            let _ = writeln!(
                body,
                "# HELP reddb_result_cache_hit_total Result cache hits (incl. graph-analytics TVFs)."
            );
            let _ = writeln!(body, "# TYPE reddb_result_cache_hit_total counter");
            let _ = writeln!(body, "reddb_result_cache_hit_total {hits}");
            let _ = writeln!(
                body,
                "# HELP reddb_result_cache_miss_total Result cache misses (cold computes)."
            );
            let _ = writeln!(body, "# TYPE reddb_result_cache_miss_total counter");
            let _ = writeln!(body, "reddb_result_cache_miss_total {misses}");
            let _ = writeln!(
                body,
                "# HELP reddb_result_cache_evict_total Result cache entries evicted by capacity."
            );
            let _ = writeln!(body, "# TYPE reddb_result_cache_evict_total counter");
            let _ = writeln!(body, "reddb_result_cache_evict_total {evicts}");
        }
        self.http_metrics().render_with_execution(
            &mut body,
            self.http_limiter(),
            self.execution_admission(),
        );
        self.http_request_metrics().render(&mut body);
        crate::server::resource_metrics::render_resource_metrics(&mut body, &self.runtime);
        {
            let cluster_coord = self.runtime.cluster_coordinator();
            let (local_handled, forwarded_requests, doc_direct_partial_agg_legs) = cluster_coord
                .as_ref()
                .map(|coord| {
                    (
                        coord.local_handled_total(),
                        coord.forwarded_requests_total(),
                        coord.document_direct_partial_agg_legs_total(),
                    )
                })
                .unwrap_or((0, 0, 0));
            let _ = writeln!(
                body,
                "# HELP reddb_cluster_local_handled_total Direct client-ingress cluster requests handled locally by the range owner."
            );
            let _ = writeln!(body, "# TYPE reddb_cluster_local_handled_total counter");
            let _ = writeln!(body, "reddb_cluster_local_handled_total {local_handled}");
            let _ = writeln!(
                body,
                "# HELP reddb_cluster_forwarded_requests_total Cluster requests forwarded over RPC to a remote range owner."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_cluster_forwarded_requests_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_cluster_forwarded_requests_total {forwarded_requests}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_document_direct_partial_agg_legs_total Local/owner document partial-aggregation legs served via zero-copy borrowed RDOC fast path."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_document_direct_partial_agg_legs_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_document_direct_partial_agg_legs_total {doc_direct_partial_agg_legs}"
            );
            if let Some(coord) = cluster_coord.as_deref() {
                write_cluster_metrics(&mut body, coord);
            }
            let (
                ht_zone_blocks_total,
                ht_zone_blocks_candidate_total,
                ht_projection_hits,
                ht_projection_rebuilds,
            ) = self.runtime.hypertable_metrics_counters();
            let _ = writeln!(
                body,
                "# HELP reddb_hypertable_zone_blocks_total Total physical time blocks evaluated by hypertable zone-map pruning."
            );
            let _ = writeln!(body, "# TYPE reddb_hypertable_zone_blocks_total counter");
            let _ = writeln!(
                body,
                "reddb_hypertable_zone_blocks_total {ht_zone_blocks_total}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_hypertable_zone_blocks_candidate_total Surviving candidate physical blocks scanned after hypertable zone-map pruning."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_hypertable_zone_blocks_candidate_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_hypertable_zone_blocks_candidate_total {ht_zone_blocks_candidate_total}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_hypertable_projection_hits_total Hypertable SQL projection and block-fence cache hits."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_hypertable_projection_hits_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_hypertable_projection_hits_total {ht_projection_hits}"
            );
            let _ = writeln!(
                body,
                "# HELP reddb_hypertable_projection_rebuilds_total Hypertable SQL projection and block-fence builds/rebuilds."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_hypertable_projection_rebuilds_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_hypertable_projection_rebuilds_total {ht_projection_rebuilds}"
            );
            let subtree = self.runtime.paged_btree_subtree_summary_stats();
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_hits_total Covering B-Tree subtree summary fast-path hits."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_hits_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_hits_total {}",
                subtree.hits
            );
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_grouped_hits_total Grouped covering B-Tree subtree summary hits."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_grouped_hits_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_grouped_hits_total {}",
                subtree.grouped_hits
            );
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_prefix_range_hits_total Prefix-range covering B-Tree subtree summary hits."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_prefix_range_hits_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_prefix_range_hits_total {}",
                subtree.prefix_range_hits
            );
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_interior_leaves_skipped_total Interior B-Tree leaves bypassed via subtree summaries."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_interior_leaves_skipped_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_interior_leaves_skipped_total {}",
                subtree.interior_leaves_skipped
            );
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_boundary_leaves_visited_total Boundary B-Tree leaves scanned during subtree summary evaluation."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_boundary_leaves_visited_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_boundary_leaves_visited_total {}",
                subtree.boundary_leaves_visited
            );
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_repaired_rows_total Overlay rows repaired on top of B-Tree subtree summaries."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_repaired_rows_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_repaired_rows_total {}",
                subtree.repaired_rows
            );
            let _ = writeln!(
                body,
                "# HELP reddb_btree_subtree_summary_fallbacks_total Total covering B-Tree subtree summary fallbacks across all reasons."
            );
            let _ = writeln!(
                body,
                "# TYPE reddb_btree_subtree_summary_fallbacks_total counter"
            );
            let _ = writeln!(
                body,
                "reddb_btree_subtree_summary_fallbacks_total {}",
                subtree.total_fallbacks()
            );
        }
        HttpResponse {
            status: 200,
            content_type: "text/plain; version=0.0.4",
            body: body.into_bytes().into(),
            extra_headers: Vec::new(),
        }
    }
}

fn write_serverless_archive_metrics(
    body: &mut String,
    archive: &crate::runtime::serverless_wal_archive::ServerlessWalArchive,
) {
    use std::fmt::Write as _;
    use std::sync::atomic::Ordering;
    let status = archive.status();
    let metrics = &archive.metrics;
    let gauges: [(&str, &str, String); 9] = [
        (
            "reddb_serverless_wal_archive_lag_seconds",
            "Age of the oldest committed WAL frame not yet in object storage.",
            format!("{:.3}", status.lag.as_secs_f64()),
        ),
        (
            "reddb_serverless_wal_archive_lag_bytes",
            "Captured WAL bytes not yet in object storage.",
            status.lag_bytes.to_string(),
        ),
        (
            "reddb_serverless_wal_archive_lag_bound_seconds",
            "Documented RPO bound: one archive window plus one upload.",
            format!("{:.3}", status.lag_bound.as_secs_f64()),
        ),
        (
            "reddb_serverless_wal_archive_over_bound",
            "1 while the archive lag exceeds the RPO bound.",
            u8::from(status.over_bound).to_string(),
        ),
        (
            "reddb_serverless_wal_archive_last_lsn",
            "Last archive-stream LSN durable in object storage.",
            status.last_archived_lsn.to_string(),
        ),
        (
            "reddb_serverless_wal_archive_captured_lsn",
            "Last archive-stream LSN captured from the local WAL.",
            status.captured_lsn.to_string(),
        ),
        (
            "reddb_serverless_wal_archive_epoch",
            "Writer claim epoch that owns new archive-stream LSNs.",
            status.epoch.to_string(),
        ),
        (
            "reddb_serverless_generation_wal_lsn",
            "Archive-stream LSN included in the current generation.",
            metrics
                .generation_wal_lsn
                .load(Ordering::Acquire)
                .to_string(),
        ),
        (
            "reddb_serverless_restore_duration_seconds",
            "Duration of the generation restore at boot.",
            format!(
                "{:.3}",
                metrics.restore_duration_ms.load(Ordering::Acquire) as f64 / 1000.0
            ),
        ),
    ];
    for (name, help, value) in gauges {
        let _ = writeln!(body, "# HELP {name} {help}");
        let _ = writeln!(body, "# TYPE {name} gauge");
        let _ = writeln!(body, "{name} {value}");
    }
    let counters: [(&str, &str, &std::sync::atomic::AtomicU64); 7] = [
        (
            "reddb_serverless_wal_archive_segments_total",
            "WAL segments uploaded.",
            &metrics.segments_uploaded_total,
        ),
        (
            "reddb_serverless_wal_archive_bytes_total",
            "WAL segment bytes uploaded.",
            &metrics.bytes_uploaded_total,
        ),
        (
            "reddb_serverless_object_put_requests_total",
            "Object-store PUT requests (R2 Class A) issued by archive and generations.",
            &metrics.put_requests_total,
        ),
        (
            "reddb_serverless_wal_archive_upload_errors_total",
            "Failed WAL segment uploads (retried).",
            &metrics.upload_errors_total,
        ),
        (
            "reddb_serverless_wal_archive_lag_over_bound_total",
            "Times the archive lag crossed the RPO bound.",
            &metrics.lag_over_bound_total,
        ),
        (
            "reddb_serverless_generations_published_total",
            "Physical generations made current.",
            &metrics.generations_published_total,
        ),
        (
            "reddb_serverless_generation_errors_total",
            "Failed generation publications.",
            &metrics.generation_errors_total,
        ),
    ];
    for (name, help, value) in counters {
        let _ = writeln!(body, "# HELP {name} {help}");
        let _ = writeln!(body, "# TYPE {name} counter");
        let _ = writeln!(body, "{name} {}", value.load(Ordering::Acquire));
    }
}

fn write_cluster_metrics(body: &mut String, coord: &crate::cluster::LiveClusterCoordinator) {
    let metrics = coord.prometheus_metrics_snapshot();
    render_cluster_prometheus_metrics(body, &metrics);
}

fn render_cluster_prometheus_metrics(
    body: &mut String,
    metrics: &crate::cluster::live_coordinator::ClusterPrometheusMetrics,
) {
    use std::fmt::Write as _;

    let usize_to_u64 = |v: usize| u64::try_from(v).unwrap_or(u64::MAX);
    let dj = metrics.distributed_join;
    let osc = metrics.online_schema_change;
    let mr = metrics.multi_raft;
    let cf = metrics.changefeed;
    let scalars: &[(&str, &str, &str, u64)] = &[
        (
            "reddb_cluster_supervisor_term",
            "gauge",
            "Current cluster supervisor consensus term observed by this node.",
            metrics.supervisor_term,
        ),
        (
            "reddb_cluster_is_leader",
            "gauge",
            "1 when this node holds cluster control-plane leadership, 0 otherwise.",
            u64::from(metrics.is_leader),
        ),
        (
            "reddb_cluster_lease_valid",
            "gauge",
            "1 when this node holds a valid cluster quorum lease, 0 otherwise.",
            u64::from(metrics.lease_valid),
        ),
        (
            "reddb_cluster_admitted",
            "gauge",
            "1 when this node is admitted into the active cluster membership, 0 otherwise.",
            u64::from(metrics.admitted),
        ),
        (
            "reddb_cluster_control_plane_commit_index",
            "gauge",
            "Highest committed cluster control-plane log index observed by this node.",
            metrics.control_plane_commit_index,
        ),
        (
            "reddb_cluster_control_plane_applied_index",
            "gauge",
            "Highest cluster control-plane log index applied to the local ownership catalog.",
            metrics.control_plane_applied_index,
        ),
        (
            "reddb_cluster_peers_total",
            "gauge",
            "Total admitted cluster peers currently tracked by this node.",
            usize_to_u64(metrics.peers_total),
        ),
        (
            "reddb_cluster_ranges_total",
            "gauge",
            "Total shard ranges currently present in the local ownership catalog.",
            usize_to_u64(metrics.ranges_total),
        ),
        (
            "reddb_cluster_degraded_ranges",
            "gauge",
            "Shard ranges currently below their desired replication factor.",
            usize_to_u64(metrics.degraded_ranges),
        ),
        (
            "reddb_cluster_healed_ranges_total",
            "counter",
            "Total degraded ranges healed by background repair since process start.",
            metrics.healed_ranges_total,
        ),
        (
            "reddb_cluster_evicted_range_rows_total",
            "counter",
            "Total stale range rows evicted after ownership moves or splits since process start.",
            metrics.evicted_range_rows_total,
        ),
        (
            "reddb_cluster_auto_splits_total",
            "counter",
            "Total automatic range splits completed since process start.",
            metrics.auto_splits_total,
        ),
        (
            "reddb_cluster_snapshot_apply_in_flight",
            "gauge",
            "Number of inbound range snapshot applies currently holding an apply slot.",
            usize_to_u64(metrics.snapshot_apply_in_flight),
        ),
        (
            "reddb_cluster_snapshot_apply_limit",
            "gauge",
            "Configured concurrency limit for simultaneous inbound range snapshot applies.",
            usize_to_u64(metrics.snapshot_apply_limit),
        ),
        (
            "reddb_cluster_parallel_commits_total",
            "counter",
            "Total distributed transactions committed via the 1-RTT parallel-commit fast path since process start.",
            metrics.parallel_commits_total,
        ),
        (
            "reddb_cluster_mirror_inflight_bytes",
            "gauge",
            "Current in-flight mirror replication payload bytes held against the bounded shipper budget.",
            usize_to_u64(metrics.mirror_inflight_bytes),
        ),
        (
            "reddb_cluster_mirror_backpressure_waits_total",
            "counter",
            "Total times mirror replication enqueue waited for inflight byte budget or queue capacity since process start.",
            metrics.mirror_backpressure_waits_total,
        ),
        (
            "reddb_cluster_autonomous_placement_cycles_total",
            "counter",
            "Total autonomous placement reconciler cycles evaluated since process start.",
            metrics.autonomous_placement_cycles_total,
        ),
        (
            "reddb_cluster_autonomous_placement_actions_applied_total",
            "counter",
            "Total range placement actions applied by the autonomous placement reconciler since process start.",
            metrics.autonomous_placement_actions_applied_total,
        ),
        (
            "reddb_cluster_autonomous_placement_circuit_open",
            "gauge",
            "1 when the autonomous placement reconciler circuit breaker is open, 0 otherwise.",
            u64::from(metrics.autonomous_placement_circuit_open),
        ),
        (
            "reddb_cluster_follower_reads_local_total",
            "counter",
            "Total AS OF SYSTEM TIME follower reads served locally by a caught-up hot mirror replica.",
            metrics.follower_reads_local_total,
        ),
        (
            "reddb_cluster_follower_reads_fallback_total",
            "counter",
            "Total AS OF SYSTEM TIME follower reads that fell back from a mirror replica to the range owner.",
            metrics.follower_reads_fallback_total,
        ),
        (
            "reddb_cluster_gossip_rounds_total",
            "counter",
            "Total advisory gossip rounds completed by this cluster node.",
            metrics.gossip_rounds_total,
        ),
        (
            "reddb_cluster_gossip_frames_sent_total",
            "counter",
            "Total advisory gossip ExchangeSignals frames sent to peers.",
            metrics.gossip_frames_sent_total,
        ),
        (
            "reddb_cluster_gossip_signals_received_total",
            "counter",
            "Total advisory gossip signal messages ingested from peers.",
            metrics.gossip_signals_received_total,
        ),
        (
            "reddb_cluster_gossip_catalog_sync_triggers_total",
            "counter",
            "Total times an advisory gossip catalog hint triggered an authoritative supervisor log sync.",
            metrics.gossip_catalog_sync_triggers_total,
        ),
        (
            "reddb_cluster_backups_total",
            "counter",
            "Total cluster-wide HLC-consistent backups completed by this node.",
            metrics.backups_total,
        ),
        (
            "reddb_cluster_restores_total",
            "counter",
            "Total cluster-wide HLC-consistent restores completed by this node.",
            metrics.restores_total,
        ),
        (
            "reddb_cluster_dist_join_total",
            "counter",
            "Total distributed SQL join queries executed by this cluster coordinator.",
            dj.total,
        ),
        (
            "reddb_cluster_dist_join_colocated_total",
            "counter",
            "Total distributed SQL joins executed via zero-shuffle co-located range pairs.",
            dj.colocated_total,
        ),
        (
            "reddb_cluster_dist_join_broadcast_total",
            "counter",
            "Total distributed SQL joins executed via broadcast build-side replication.",
            dj.broadcast_total,
        ),
        (
            "reddb_cluster_dist_join_broadcast_fallback_to_shuffle_total",
            "counter",
            "Total broadcast join plans that degraded to hash-shuffle after exceeding build-side row or byte budgets.",
            dj.broadcast_fallback_to_shuffle_total,
        ),
        (
            "reddb_cluster_dist_join_hash_shuffle_total",
            "counter",
            "Total distributed SQL joins executed via deterministic blake3 hash-shuffle partitioning.",
            dj.hash_shuffle_total,
        ),
        (
            "reddb_cluster_dist_join_partial_agg_pushdown_total",
            "counter",
            "Total distributed SQL joins that pushed decomposable partial aggregations down to worker nodes.",
            dj.partial_agg_pushdown_total,
        ),
        (
            "reddb_cluster_dist_join_topn_pushdown_total",
            "counter",
            "Total distributed SQL joins that pushed bounded ORDER BY ... LIMIT truncation down to worker legs.",
            dj.topn_pushdown_total,
        ),
        (
            "reddb_cluster_dist_join_rows_shuffled_total",
            "counter",
            "Total rows transmitted across cluster shuffle partitions during distributed SQL joins.",
            dj.rows_shuffled_total,
        ),
        (
            "reddb_cluster_dist_join_errors_total",
            "counter",
            "Total distributed SQL join planning or execution errors.",
            dj.errors_total,
        ),
        (
            "reddb_cluster_online_schema_jobs_started_total",
            "counter",
            "Total Google F1 online schema change jobs started by this cluster coordinator.",
            osc.jobs_started_total,
        ),
        (
            "reddb_cluster_online_schema_jobs_completed_total",
            "counter",
            "Total Google F1 online schema change jobs that reached Completed status.",
            osc.jobs_completed_total,
        ),
        (
            "reddb_cluster_online_schema_jobs_cancelled_total",
            "counter",
            "Total Google F1 online schema change jobs rolled back to Cancelled status.",
            osc.jobs_cancelled_total,
        ),
        (
            "reddb_cluster_online_schema_jobs_failed_total",
            "counter",
            "Total Google F1 online schema change jobs rolled back to Failed status.",
            osc.jobs_failed_total,
        ),
        (
            "reddb_cluster_online_schema_phase_transitions_total",
            "counter",
            "Total Google F1 schema element phase transitions committed across the cluster.",
            osc.phase_transitions_total,
        ),
        (
            "reddb_cluster_online_schema_backfill_chunks_total",
            "counter",
            "Total resumable range backfill chunks executed by the online schema change coordinator.",
            osc.backfill_chunks_total,
        ),
        (
            "reddb_cluster_online_schema_backfill_rows_total",
            "counter",
            "Total rows backfilled by the online schema change coordinator across all ranges.",
            osc.backfill_rows_total,
        ),
        (
            "reddb_cluster_online_schema_active_jobs",
            "gauge",
            "Current number of non-terminal Google F1 online schema change jobs.",
            osc.active_jobs,
        ),
        (
            "reddb_cluster_online_schema_rollback_transitions_total",
            "counter",
            "Total Google F1 rollback phase transitions executed for cancelled or failed schema changes.",
            osc.rollback_transitions_total,
        ),
        (
            "reddb_cluster_multi_raft_groups_total",
            "gauge",
            "Current number of per-range Multi-Raft groups hosted by this node.",
            mr.groups_total,
        ),
        (
            "reddb_cluster_multi_raft_leaders_total",
            "gauge",
            "Current number of per-range Multi-Raft groups led by this node.",
            mr.leaders_total,
        ),
        (
            "reddb_cluster_multi_raft_proposals_total",
            "counter",
            "Total per-range Multi-Raft proposals initiated on this node.",
            mr.proposals_total,
        ),
        (
            "reddb_cluster_multi_raft_commits_total",
            "counter",
            "Total per-range Multi-Raft log entries committed on this node.",
            mr.commits_total,
        ),
        (
            "reddb_cluster_multi_raft_elections_total",
            "counter",
            "Total per-range Multi-Raft elections initiated on this node.",
            mr.elections_total,
        ),
        (
            "reddb_cluster_multi_raft_batches_sent_total",
            "counter",
            "Total coalesced Multi-Raft RPC batches sent to peer nodes.",
            mr.batches_sent_total,
        ),
        (
            "reddb_cluster_multi_raft_leader_transfers_total",
            "counter",
            "Total per-range Multi-Raft leadership transfers initiated on this node.",
            mr.leader_transfers_total,
        ),
        (
            "reddb_cluster_multi_raft_splits_committed_total",
            "counter",
            "Total per-range Multi-Raft range splits committed on this node.",
            mr.splits_committed_total,
        ),
        (
            "reddb_cluster_changefeed_active_jobs",
            "gauge",
            "Current number of non-terminal cluster-wide HLC changefeed jobs.",
            cf.active_jobs,
        ),
        (
            "reddb_cluster_changefeed_jobs_created_total",
            "counter",
            "Total cluster-wide HLC changefeed jobs created since process start.",
            cf.jobs_created_total,
        ),
        (
            "reddb_cluster_changefeed_events_emitted_total",
            "counter",
            "Total HLC-ordered data mutation events emitted by cluster changefeeds.",
            cf.events_emitted_total,
        ),
        (
            "reddb_cluster_changefeed_resolved_timestamps_emitted_total",
            "counter",
            "Total global monotonic resolved-timestamp watermarks emitted by cluster changefeeds.",
            cf.resolved_timestamps_emitted_total,
        ),
        (
            "reddb_cluster_changefeed_sink_errors_total",
            "counter",
            "Total sink delivery errors encountered by cluster changefeeds.",
            cf.sink_errors_total,
        ),
        (
            "reddb_cluster_changefeed_scan_errors_total",
            "counter",
            "Total per-range scan errors encountered by cluster changefeeds.",
            cf.scan_errors_total,
        ),
        (
            "reddb_cluster_changefeed_max_resolved_lag_ms",
            "gauge",
            "Maximum lag in milliseconds between cluster HLC and active changefeed resolved timestamps.",
            cf.max_resolved_lag_ms,
        ),
        (
            "reddb_cluster_auto_merges_total",
            "counter",
            "Total online range merges completed by this cluster coordinator since process start.",
            metrics.auto_merges_total,
        ),
        (
            "reddb_cluster_protocol_effective_version",
            "gauge",
            "Negotiated effective cluster protocol version active across all admitted peers.",
            u64::from(metrics.protocol_effective_version),
        ),
    ];
    for &(name, kind, help, value) in scalars {
        let _ = writeln!(body, "# HELP {name} {help}");
        let _ = writeln!(body, "# TYPE {name} {kind}");
        let _ = writeln!(body, "{name} {value}");
    }

    let directional: [(&str, &str, &str, u64, u64); 4] = [
        (
            "reddb_cluster_snapshot_throttle_limit_bytes_per_sec",
            "gauge",
            "Configured snapshot streaming bandwidth ceiling in bytes/sec (0 = unlimited).",
            metrics.snapshot_send.max_bytes_per_sec,
            metrics.snapshot_recv.max_bytes_per_sec,
        ),
        (
            "reddb_cluster_snapshot_bytes_total",
            "counter",
            "Total snapshot payload bytes passed through the snapshot bandwidth limiter.",
            metrics.snapshot_send.bytes_passed_total,
            metrics.snapshot_recv.bytes_passed_total,
        ),
        (
            "reddb_cluster_snapshot_chunks_paced_total",
            "counter",
            "Total snapshot chunks delayed by the snapshot bandwidth token bucket.",
            metrics.snapshot_send.chunks_paced_total,
            metrics.snapshot_recv.chunks_paced_total,
        ),
        (
            "reddb_cluster_snapshot_throttle_wait_ms_total",
            "counter",
            "Cumulative wait time in milliseconds spent pacing snapshot chunks.",
            metrics.snapshot_send.wait_ms_total,
            metrics.snapshot_recv.wait_ms_total,
        ),
    ];
    for (name, kind, help, send_value, recv_value) in directional {
        let _ = writeln!(body, "# HELP {name} {help}");
        let _ = writeln!(body, "# TYPE {name} {kind}");
        let _ = writeln!(body, "{name}{{direction=\"send\"}} {send_value}");
        let _ = writeln!(body, "{name}{{direction=\"recv\"}} {recv_value}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::changefeed::ChangefeedMetricsSnapshot;
    use crate::cluster::distributed_join::DistributedJoinMetricsSnapshot;
    use crate::cluster::live_coordinator::{ClusterPrometheusMetrics, SnapshotThrottleMetrics};
    use crate::cluster::multi_raft_runtime::MultiRaftMetricsSnapshot;
    use crate::cluster::online_schema_change::OnlineSchemaChangeMetricsSnapshot;

    #[test]
    fn render_cluster_prometheus_metrics_emits_all_core_and_snapshot_series() {
        let snapshot = ClusterPrometheusMetrics {
            supervisor_term: 7,
            is_leader: true,
            lease_valid: true,
            admitted: true,
            control_plane_commit_index: 42,
            control_plane_applied_index: 41,
            peers_total: 3,
            ranges_total: 16,
            degraded_ranges: 1,
            healed_ranges_total: 5,
            evicted_range_rows_total: 1_250,
            auto_splits_total: 2,
            snapshot_send: SnapshotThrottleMetrics {
                max_bytes_per_sec: 134_217_728,
                bytes_passed_total: 8_388_608,
                chunks_paced_total: 4,
                wait_ms_total: 62,
            },
            snapshot_recv: SnapshotThrottleMetrics {
                max_bytes_per_sec: 134_217_728,
                bytes_passed_total: 4_194_304,
                chunks_paced_total: 2,
                wait_ms_total: 31,
            },
            snapshot_apply_in_flight: 1,
            snapshot_apply_limit: 4,
            parallel_commits_total: 9,
            mirror_inflight_bytes: 65_536,
            mirror_backpressure_waits_total: 3,
            autonomous_placement_cycles_total: 12,
            autonomous_placement_actions_applied_total: 4,
            autonomous_placement_circuit_open: true,
            follower_reads_local_total: 17,
            follower_reads_fallback_total: 2,
            gossip_rounds_total: 25,
            gossip_frames_sent_total: 48,
            gossip_signals_received_total: 91,
            gossip_catalog_sync_triggers_total: 3,
            backups_total: 6,
            restores_total: 1,
            distributed_join: DistributedJoinMetricsSnapshot {
                total: 30,
                colocated_total: 12,
                broadcast_total: 8,
                broadcast_fallback_to_shuffle_total: 2,
                hash_shuffle_total: 10,
                partial_agg_pushdown_total: 5,
                topn_pushdown_total: 7,
                rows_shuffled_total: 1_500,
                errors_total: 1,
            },
            online_schema_change: OnlineSchemaChangeMetricsSnapshot {
                jobs_started_total: 11,
                jobs_completed_total: 8,
                jobs_cancelled_total: 1,
                jobs_failed_total: 1,
                phase_transitions_total: 36,
                backfill_chunks_total: 24,
                backfill_rows_total: 4_200,
                active_jobs: 1,
                rollback_transitions_total: 5,
            },
            multi_raft: MultiRaftMetricsSnapshot {
                groups_total: 12,
                leaders_total: 4,
                proposals_total: 100,
                commits_total: 98,
                elections_total: 3,
                batches_sent_total: 45,
                messages_sent_total: 120,
                messages_received_total: 118,
                leader_transfers_total: 2,
                splits_committed_total: 1,
                transport_errors_total: 0,
            },
            changefeed: ChangefeedMetricsSnapshot {
                jobs_created_total: 3,
                active_jobs: 2,
                events_emitted_total: 450,
                resolved_timestamps_emitted_total: 19,
                sink_errors_total: 1,
                scan_errors_total: 2,
                max_resolved_lag_ms: 85,
            },
            auto_merges_total: 3,
            protocol_effective_version: 4,
        };
        let mut body = String::new();
        render_cluster_prometheus_metrics(&mut body, &snapshot);

        for needle in [
            "# TYPE reddb_cluster_supervisor_term gauge\nreddb_cluster_supervisor_term 7\n",
            "# TYPE reddb_cluster_is_leader gauge\nreddb_cluster_is_leader 1\n",
            "# TYPE reddb_cluster_lease_valid gauge\nreddb_cluster_lease_valid 1\n",
            "# TYPE reddb_cluster_admitted gauge\nreddb_cluster_admitted 1\n",
            "# TYPE reddb_cluster_control_plane_commit_index gauge\nreddb_cluster_control_plane_commit_index 42\n",
            "# TYPE reddb_cluster_control_plane_applied_index gauge\nreddb_cluster_control_plane_applied_index 41\n",
            "# TYPE reddb_cluster_peers_total gauge\nreddb_cluster_peers_total 3\n",
            "# TYPE reddb_cluster_ranges_total gauge\nreddb_cluster_ranges_total 16\n",
            "# TYPE reddb_cluster_degraded_ranges gauge\nreddb_cluster_degraded_ranges 1\n",
            "# TYPE reddb_cluster_healed_ranges_total counter\nreddb_cluster_healed_ranges_total 5\n",
            "# TYPE reddb_cluster_evicted_range_rows_total counter\nreddb_cluster_evicted_range_rows_total 1250\n",
            "# TYPE reddb_cluster_auto_splits_total counter\nreddb_cluster_auto_splits_total 2\n",
            "# TYPE reddb_cluster_snapshot_apply_in_flight gauge\nreddb_cluster_snapshot_apply_in_flight 1\n",
            "# TYPE reddb_cluster_snapshot_apply_limit gauge\nreddb_cluster_snapshot_apply_limit 4\n",
            "# TYPE reddb_cluster_parallel_commits_total counter\nreddb_cluster_parallel_commits_total 9\n",
            "# TYPE reddb_cluster_mirror_inflight_bytes gauge\nreddb_cluster_mirror_inflight_bytes 65536\n",
            "# TYPE reddb_cluster_mirror_backpressure_waits_total counter\nreddb_cluster_mirror_backpressure_waits_total 3\n",
            "# TYPE reddb_cluster_autonomous_placement_cycles_total counter\nreddb_cluster_autonomous_placement_cycles_total 12\n",
            "# TYPE reddb_cluster_autonomous_placement_actions_applied_total counter\nreddb_cluster_autonomous_placement_actions_applied_total 4\n",
            "# TYPE reddb_cluster_autonomous_placement_circuit_open gauge\nreddb_cluster_autonomous_placement_circuit_open 1\n",
            "# TYPE reddb_cluster_follower_reads_local_total counter\nreddb_cluster_follower_reads_local_total 17\n",
            "# TYPE reddb_cluster_follower_reads_fallback_total counter\nreddb_cluster_follower_reads_fallback_total 2\n",
            "# TYPE reddb_cluster_gossip_rounds_total counter\nreddb_cluster_gossip_rounds_total 25\n",
            "# TYPE reddb_cluster_gossip_frames_sent_total counter\nreddb_cluster_gossip_frames_sent_total 48\n",
            "# TYPE reddb_cluster_gossip_signals_received_total counter\nreddb_cluster_gossip_signals_received_total 91\n",
            "# TYPE reddb_cluster_gossip_catalog_sync_triggers_total counter\nreddb_cluster_gossip_catalog_sync_triggers_total 3\n",
            "# TYPE reddb_cluster_backups_total counter\nreddb_cluster_backups_total 6\n",
            "# TYPE reddb_cluster_restores_total counter\nreddb_cluster_restores_total 1\n",
            "# TYPE reddb_cluster_dist_join_total counter\nreddb_cluster_dist_join_total 30\n",
            "# TYPE reddb_cluster_dist_join_colocated_total counter\nreddb_cluster_dist_join_colocated_total 12\n",
            "# TYPE reddb_cluster_dist_join_broadcast_total counter\nreddb_cluster_dist_join_broadcast_total 8\n",
            "# TYPE reddb_cluster_dist_join_broadcast_fallback_to_shuffle_total counter\nreddb_cluster_dist_join_broadcast_fallback_to_shuffle_total 2\n",
            "# TYPE reddb_cluster_dist_join_hash_shuffle_total counter\nreddb_cluster_dist_join_hash_shuffle_total 10\n",
            "# TYPE reddb_cluster_dist_join_partial_agg_pushdown_total counter\nreddb_cluster_dist_join_partial_agg_pushdown_total 5\n",
            "# TYPE reddb_cluster_dist_join_topn_pushdown_total counter\nreddb_cluster_dist_join_topn_pushdown_total 7\n",
            "# TYPE reddb_cluster_dist_join_rows_shuffled_total counter\nreddb_cluster_dist_join_rows_shuffled_total 1500\n",
            "# TYPE reddb_cluster_dist_join_errors_total counter\nreddb_cluster_dist_join_errors_total 1\n",
            "# TYPE reddb_cluster_online_schema_jobs_started_total counter\nreddb_cluster_online_schema_jobs_started_total 11\n",
            "# TYPE reddb_cluster_online_schema_jobs_completed_total counter\nreddb_cluster_online_schema_jobs_completed_total 8\n",
            "# TYPE reddb_cluster_online_schema_jobs_cancelled_total counter\nreddb_cluster_online_schema_jobs_cancelled_total 1\n",
            "# TYPE reddb_cluster_online_schema_jobs_failed_total counter\nreddb_cluster_online_schema_jobs_failed_total 1\n",
            "# TYPE reddb_cluster_online_schema_phase_transitions_total counter\nreddb_cluster_online_schema_phase_transitions_total 36\n",
            "# TYPE reddb_cluster_online_schema_backfill_chunks_total counter\nreddb_cluster_online_schema_backfill_chunks_total 24\n",
            "# TYPE reddb_cluster_online_schema_backfill_rows_total counter\nreddb_cluster_online_schema_backfill_rows_total 4200\n",
            "# TYPE reddb_cluster_online_schema_active_jobs gauge\nreddb_cluster_online_schema_active_jobs 1\n",
            "# TYPE reddb_cluster_online_schema_rollback_transitions_total counter\nreddb_cluster_online_schema_rollback_transitions_total 5\n",
            "# TYPE reddb_cluster_multi_raft_groups_total gauge\nreddb_cluster_multi_raft_groups_total 12\n",
            "# TYPE reddb_cluster_multi_raft_leaders_total gauge\nreddb_cluster_multi_raft_leaders_total 4\n",
            "# TYPE reddb_cluster_multi_raft_proposals_total counter\nreddb_cluster_multi_raft_proposals_total 100\n",
            "# TYPE reddb_cluster_multi_raft_commits_total counter\nreddb_cluster_multi_raft_commits_total 98\n",
            "# TYPE reddb_cluster_multi_raft_elections_total counter\nreddb_cluster_multi_raft_elections_total 3\n",
            "# TYPE reddb_cluster_multi_raft_batches_sent_total counter\nreddb_cluster_multi_raft_batches_sent_total 45\n",
            "# TYPE reddb_cluster_multi_raft_leader_transfers_total counter\nreddb_cluster_multi_raft_leader_transfers_total 2\n",
            "# TYPE reddb_cluster_multi_raft_splits_committed_total counter\nreddb_cluster_multi_raft_splits_committed_total 1\n",
            "# TYPE reddb_cluster_changefeed_active_jobs gauge\nreddb_cluster_changefeed_active_jobs 2\n",
            "# TYPE reddb_cluster_changefeed_jobs_created_total counter\nreddb_cluster_changefeed_jobs_created_total 3\n",
            "# TYPE reddb_cluster_changefeed_events_emitted_total counter\nreddb_cluster_changefeed_events_emitted_total 450\n",
            "# TYPE reddb_cluster_changefeed_resolved_timestamps_emitted_total counter\nreddb_cluster_changefeed_resolved_timestamps_emitted_total 19\n",
            "# TYPE reddb_cluster_changefeed_sink_errors_total counter\nreddb_cluster_changefeed_sink_errors_total 1\n",
            "# TYPE reddb_cluster_changefeed_scan_errors_total counter\nreddb_cluster_changefeed_scan_errors_total 2\n",
            "# TYPE reddb_cluster_changefeed_max_resolved_lag_ms gauge\nreddb_cluster_changefeed_max_resolved_lag_ms 85\n",
            "# TYPE reddb_cluster_auto_merges_total counter\nreddb_cluster_auto_merges_total 3\n",
            "# TYPE reddb_cluster_protocol_effective_version gauge\nreddb_cluster_protocol_effective_version 4\n",
            "reddb_cluster_snapshot_throttle_limit_bytes_per_sec{direction=\"send\"} 134217728\n",
            "reddb_cluster_snapshot_throttle_limit_bytes_per_sec{direction=\"recv\"} 134217728\n",
            "reddb_cluster_snapshot_bytes_total{direction=\"send\"} 8388608\n",
            "reddb_cluster_snapshot_bytes_total{direction=\"recv\"} 4194304\n",
            "reddb_cluster_snapshot_chunks_paced_total{direction=\"send\"} 4\n",
            "reddb_cluster_snapshot_chunks_paced_total{direction=\"recv\"} 2\n",
            "reddb_cluster_snapshot_throttle_wait_ms_total{direction=\"send\"} 62\n",
            "reddb_cluster_snapshot_throttle_wait_ms_total{direction=\"recv\"} 31\n",
        ] {
            assert!(body.contains(needle), "missing expected metric block: {needle}");
        }
    }

    #[test]
    fn standalone_handle_metrics_omits_cluster_coordinator_metrics() {
        let runtime =
            crate::runtime::RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory())
                .expect("in-memory runtime");
        let server = RedDBServer::new(runtime);
        let response = server.handle_metrics();
        let body = String::from_utf8(response.body.to_vec()).expect("utf8 metrics body");
        assert!(!body.contains("reddb_cluster_supervisor_term"));
        assert!(!body.contains("reddb_cluster_snapshot_apply_limit"));
        assert!(!body.contains("reddb_cluster_parallel_commits_total"));
        assert!(!body.contains("reddb_cluster_mirror_inflight_bytes"));
        assert!(!body.contains("reddb_cluster_mirror_backpressure_waits_total"));
        assert!(!body.contains("reddb_cluster_autonomous_placement_cycles_total"));
        assert!(!body.contains("reddb_cluster_autonomous_placement_actions_applied_total"));
        assert!(!body.contains("reddb_cluster_autonomous_placement_circuit_open"));
        assert!(!body.contains("reddb_cluster_follower_reads_local_total"));
        assert!(!body.contains("reddb_cluster_follower_reads_fallback_total"));
        assert!(!body.contains("reddb_cluster_gossip_rounds_total"));
        assert!(!body.contains("reddb_cluster_gossip_frames_sent_total"));
        assert!(!body.contains("reddb_cluster_gossip_signals_received_total"));
        assert!(!body.contains("reddb_cluster_gossip_catalog_sync_triggers_total"));
        assert!(!body.contains("reddb_cluster_backups_total"));
        assert!(!body.contains("reddb_cluster_restores_total"));
        assert!(!body.contains("reddb_cluster_dist_join_total"));
        assert!(!body.contains("reddb_cluster_dist_join_colocated_total"));
        assert!(!body.contains("reddb_cluster_dist_join_broadcast_total"));
        assert!(!body.contains("reddb_cluster_dist_join_broadcast_fallback_to_shuffle_total"));
        assert!(!body.contains("reddb_cluster_dist_join_hash_shuffle_total"));
        assert!(!body.contains("reddb_cluster_dist_join_partial_agg_pushdown_total"));
        assert!(!body.contains("reddb_cluster_dist_join_topn_pushdown_total"));
        assert!(!body.contains("reddb_cluster_dist_join_rows_shuffled_total"));
        assert!(!body.contains("reddb_cluster_dist_join_errors_total"));
        assert!(!body.contains("reddb_cluster_online_schema_jobs_started_total"));
        assert!(!body.contains("reddb_cluster_online_schema_jobs_completed_total"));
        assert!(!body.contains("reddb_cluster_online_schema_jobs_cancelled_total"));
        assert!(!body.contains("reddb_cluster_online_schema_jobs_failed_total"));
        assert!(!body.contains("reddb_cluster_online_schema_phase_transitions_total"));
        assert!(!body.contains("reddb_cluster_online_schema_backfill_chunks_total"));
        assert!(!body.contains("reddb_cluster_online_schema_backfill_rows_total"));
        assert!(!body.contains("reddb_cluster_online_schema_active_jobs"));
        assert!(!body.contains("reddb_cluster_online_schema_rollback_transitions_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_groups_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_leaders_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_proposals_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_commits_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_elections_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_batches_sent_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_leader_transfers_total"));
        assert!(!body.contains("reddb_cluster_multi_raft_splits_committed_total"));
        assert!(!body.contains("reddb_cluster_changefeed_active_jobs"));
        assert!(!body.contains("reddb_cluster_changefeed_jobs_created_total"));
        assert!(!body.contains("reddb_cluster_changefeed_events_emitted_total"));
        assert!(!body.contains("reddb_cluster_changefeed_resolved_timestamps_emitted_total"));
        assert!(!body.contains("reddb_cluster_changefeed_sink_errors_total"));
        assert!(!body.contains("reddb_cluster_changefeed_scan_errors_total"));
        assert!(!body.contains("reddb_cluster_changefeed_max_resolved_lag_ms"));
        assert!(!body.contains("reddb_cluster_auto_merges_total"));
        assert!(!body.contains("reddb_cluster_protocol_effective_version"));
    }
}
