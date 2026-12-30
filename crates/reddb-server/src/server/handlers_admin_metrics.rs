//! Prometheus / OpenMetrics HTTP endpoint.

use std::time::{Duration, Instant};

use super::*;
use crate::runtime::lifecycle::Phase;
use crate::runtime::probe_answers::Kept;
use crate::server::handlers_admin::sanitize_label;

/// The page and the time at which it was begun.
pub(crate) type KeptMetrics = Kept<(Instant, HttpResponse)>;

impl RedDBServer {
    /// The page for a scraper. Many of its numbers need a lock of the store,
    /// so after `wait` the last page is used. Its age is one of the metrics.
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

    /// `GET /metrics` — Prometheus / OpenMetrics exposition.
    ///
    /// Initial metric set (PLAN.md Phase 5.1) covers the
    /// orchestrator-relevant signals: uptime, health phase, read-
    /// only state, replication role, last-backup outcome, on-disk
    /// size when known. Counters that need request-path
    /// instrumentation (ops_total, query_duration_seconds_bucket)
    /// land in a follow-up commit so this endpoint can ship today
    /// against the existing data sources.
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

        // PLAN.md Phase 5 / W6 — serverless writer lease state.
        // `not_required` for instances that opted out of lease fencing;
        // `held` / `not_held` for instances behind the fence so dashboards
        // can alert on lease loss without scraping logs.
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

        // PLAN.md Phase 5.1 — backup + WAL archive lag.
        // These are the SRE signals an orchestrator alerts on when a
        // serverless instance is healthy on the surface but its DR
        // posture has degraded silently.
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

        // WAL archive lag — distance between the engine's current LSN
        // and the last archived LSN. Operators alert when this grows
        // unbounded; it means archive uploads are failing or paused
        // (e.g. backend unreachable, lease lost).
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
        // Checkpoints that left a large table a scan held unpublished keep
        // the WAL for it instead of copying the table with writers waiting.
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

        // PLAN.md Phase 11.4 — per-replica lag visibility. Emitted
        // when this primary has registered replicas; replicas that
        // haven't ack'd anything yet (`last_acked_lsn == 0`) still
        // show up so dashboards can detect "registered but stuck".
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

        // Issue #826 — write-admission flow control on in-quorum replica
        // lag. Refresh from the live registry so the scrape reflects the
        // current throttle decision, then export the gate state, the soft
        // target, and the observed in-quorum lag. Emitted on every primary
        // scrape (even when disabled) so dashboards can chart engage/release.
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

        // Issue #839 — full-resync / re-bootstrap counter is the primary
        // operator alert signal. A healthy cluster re-bootstraps rarely;
        // any sustained rise means slots are invalidated faster than
        // replicas keep up. The partial-resync counter is emitted beside
        // it so an alert can distinguish a benign reconnect storm (partial
        // climbing, full flat) from genuine slot loss.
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

        // Issue #1243 (PRD #1237 Phase B) — primary↔replica reconnect
        // counter. A reconnect is a link that was healthy, dropped, and
        // recovered; the initial connect is not counted. The series is
        // dimensioned by this node's own stable `replica_id` (a bounded
        // identity, ADR 0060 §4) and never carries the primary's address,
        // URL, or any credential (ADR 0060 §5). Resets to 0 on restart.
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

        // PLAN.md Phase 11.5 — replica apply error counters and
        // current health label. Counters are global across the
        // instance lifetime; the health label reflects whatever the
        // replica loop last persisted (`ok`, `connecting`, `gap`,
        // `divergence`, `apply_error`, `stalled_gap`).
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
        // Issue #1242 — WAL apply throughput counters. Both are monotonic
        // within one process lifetime and reset to 0 on restart; readers
        // that track rate must detect a reset (new < prior) as a restart.
        // Bounded by replica/node identity per the Phase 0 cardinality
        // contract (ADR 0060): single-instance counters, no per-label fan-out.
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

        // PLAN.md Phase 4.4 — per-caller quota rejections. Empty
        // when the quota is unconfigured or no caller has been
        // throttled yet. Opportunistic eviction here keeps the
        // rejection map bounded on long-lived processes.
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

        // Password logins refused by the login token buckets, before any
        // Argon2 verification or ledger append.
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

            // Failed-login guard: refusals, failures, bans started and
            // in force. See `crate::auth::login_guard`.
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

            // Login-protection environment variables set to an invalid
            // value: the key is locked at its default, and an operator
            // should know their lock is not what they wrote.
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

        // A physical collection under a retired spelling (e.g. `red_config`
        // from before the red.config rename) is no longer migrated. Boot logs
        // an error; this gauge lets an operator alert on it.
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

        // PLAN.md Phase 11.4 — commit waiter outcome counters and
        // last-wait gauge. Operators alert when `timed_out` rises
        // (policy too tight or replicas stalled) and watch the
        // last-wait gauge for p95 trends.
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

        // PLAN.md Phase 11.4 — declared commit policy as a labeled
        // gauge so dashboards can confirm what the operator pinned.
        // The default `local` is emitted even when no replication is
        // configured, so the metric is always present.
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

        // BlobCacheStats is process-wide. Use an explicit aggregate label
        // instead of attributing application-cache traffic to the internal
        // SQL result-cache namespace.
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
                "# HELP reddb_cold_start_duration_seconds Seconds from process start to /health/ready 200."
            );
            let _ = writeln!(body, "# TYPE reddb_cold_start_duration_seconds gauge");
            let _ = writeln!(body, "reddb_cold_start_duration_seconds {}", secs);
        }

        // PLAN.md Phase 9.1 — per-phase cold-start breakdown.
        // Operators use this to identify which phase dominates the
        // cold-start budget (restore, WAL replay, index warmup).
        // Phases that haven't fired yet are simply absent — no zero
        // entries to confuse alert rules.
        let phases = lifecycle.cold_start_phases().durations_ms();
        if !phases.is_empty() {
            let _ = writeln!(
                body,
                "# HELP reddb_cold_start_phase_seconds Per-phase cold-start duration."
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

        // Operator-imposed limits (PLAN.md Phase 4.1). Emitted as
        // gauges so external dashboards can graph headroom against
        // current usage. `0` means "no cap pinned at boot"; we
        // still emit it so absence vs presence is unambiguous.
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

        // Queue lifecycle counters — slice 10 of issue #527 / ADR-0017.
        // Process-local counters per (queue, group, mode); the
        // pending gauge is scraped live from `red.queue.meta` so it
        // cannot drift from the source of truth. Cardinality is
        // bounded by the catalog: only queues/groups the operator
        // already created appear here.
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

            // QUEUE READ … WAIT telemetry — slice D of PRD #718 (#729).
            // One started increment per park lifecycle; exactly one
            // terminal outcome (woken/timed_out/cancelled) per started.
            // Labels are (queue, scope) where scope is the registry
            // scope key — today the tenant id, empty in single-tenant.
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

        // Durable streams telemetry & per-consumer-group lag (ADR 0090 / issue #2344).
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

        // Concurrent claim counters — issue #1457. Labels are bounded to
        // collection + model; no predicate values, ids, or query text enter
        // metric cardinality.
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

        // Query latency histogram — issue #1241. Bounded to the `kind`
        // dimension (ADR 0060 §4); no SQL/collection/tenant/user labels.
        // Only kinds with a real sample are emitted (honesty rule §6).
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

        // Per-node load telemetry — issue #1245 (ADR 0060 §2 "node samples").
        // `node_id` = hostname; budget = cluster member count (one per process).
        // Gauge and counters only — no per-client, per-query, or per-collection
        // labels (ADR 0060 §4 cardinality rule).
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

        // Events outbox metrics — issue #299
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

        // AI provider and embedding metrics — issue #280.
        crate::runtime::ai::metrics::render_ai_metrics(&mut body);

        // Result / graph-analytics cache counters — issue #802. Stable
        // names match the METRIC_RESULT_CACHE_* constants in `runtime`.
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

        // HTTP admission and synchronous-execution metrics.
        self.http_metrics().render_with_execution(
            &mut body,
            self.http_limiter(),
            self.execution_admission(),
        );

        // Issue #1239 — HTTP request/error volume by method, matched route
        // template, and status class. Read from the operational telemetry
        // substrate; this surface only shapes it (ADR 0017 boundary).
        self.http_request_metrics().render(&mut body);

        // Live hardware resource-saturation and primary projection efficiency.
        crate::server::resource_metrics::render_resource_metrics(&mut body, &self.runtime);

        // Cluster routing, direct document partial-agg, hypertable block pruning /
        // projection cache, and covering B-Tree subtree summary telemetry (`B-113`).
        {
            let (local_handled, forwarded_requests, doc_direct_partial_agg_legs) = self
                .runtime
                .cluster_coordinator()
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

/// Serverless generation + WAL archive metrics (RPO ≤ archive window).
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
