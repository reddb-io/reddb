//! Prometheus / OpenMetrics HTTP endpoint.

use super::*;
use crate::runtime::lifecycle::Phase;
use crate::server::handlers_admin::sanitize_label;
use std::fmt::{Display, Write as _};

fn prom_header(body: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(body, "# HELP {name} {help}");
    let _ = writeln!(body, "# TYPE {name} {kind}");
}

fn prom_metric(body: &mut String, name: &str, kind: &str, help: &str, value: impl Display) {
    prom_header(body, name, kind, help);
    let _ = writeln!(body, "{name} {value}");
}

fn prom_labeled(
    body: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    labels: &str,
    value: impl Display,
) {
    prom_header(body, name, kind, help);
    let _ = writeln!(body, "{name}{{{labels}}} {value}");
}

fn prom_gauge(body: &mut String, name: &str, help: &str, value: impl Display) {
    prom_metric(body, name, "gauge", help, value);
}

fn prom_counter(body: &mut String, name: &str, help: &str, value: impl Display) {
    prom_metric(body, name, "counter", help, value);
}

fn prom_series_table<V: Display>(
    body: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    label_key: &str,
    rows: &[(&str, V)],
) {
    prom_header(body, name, kind, help);
    for (label_val, value) in rows {
        let _ = writeln!(body, "{name}{{{label_key}=\"{label_val}\"}} {value}");
    }
}

fn prom_replica_series(
    body: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    replicas: &[crate::replication::primary::ReplicaState],
    value_fn: impl Fn(&crate::replication::primary::ReplicaState) -> u64,
) {
    prom_header(body, name, kind, help);
    for r in replicas {
        let _ = writeln!(
            body,
            "{name}{{replica_id=\"{}\"}} {}",
            sanitize_label(&r.id),
            value_fn(r)
        );
    }
}

impl RedDBServer {
    /// `GET /metrics` — Prometheus / OpenMetrics exposition.
    pub(crate) fn handle_metrics(&self) -> HttpResponse {
        let lifecycle = self.runtime.lifecycle();
        let phase = lifecycle.phase();
        let now_ms = crate::auth::now_ms() as u64;
        let uptime_secs = (now_ms.saturating_sub(lifecycle.started_at_ms()) as f64) / 1000.0;
        let cold_start_secs = lifecycle
            .ready_at_ms()
            .map(|ready_ms| (ready_ms.saturating_sub(lifecycle.started_at_ms()) as f64) / 1000.0);
        let health_status: u8 = match phase {
            Phase::Stopped | Phase::Starting | Phase::ShuttingDown => 0,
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
        prom_gauge(&mut body, "reddb_uptime_seconds", "Seconds since the runtime was constructed.", uptime_secs);
        prom_gauge(&mut body, "reddb_health_status", "0=down/starting, 1=degraded/draining, 2=ready.", health_status);
        prom_labeled(
            &mut body,
            "reddb_phase",
            "gauge",
            "Lifecycle phase as a labeled gauge (always 1; phase in label).",
            &format!("phase=\"{}\"", phase.as_str()),
            1,
        );
        prom_gauge(
            &mut body,
            "reddb_read_only",
            "1 when public mutations are gated, 0 otherwise.",
            u8::from(read_only),
        );
        prom_labeled(
            &mut body,
            "reddb_replication_role",
            "gauge",
            "Replication role of this instance.",
            &format!("role=\"{role}\""),
            1,
        );

        let lease_state = self.runtime.write_gate().lease_state();
        prom_labeled(
            &mut body,
            "reddb_writer_lease_state",
            "gauge",
            "Serverless writer-lease gate state (label).",
            &format!("state=\"{}\"", lease_state.label()),
            1,
        );

        // Backup + WAL archive lag.
        let backup_status = self.runtime.backup_status();
        if let Some(last) = backup_status.last_backup.as_ref() {
            prom_gauge(
                &mut body,
                "reddb_backup_last_success_timestamp_seconds",
                "Unix ts (s) of the most recent successful backup.",
                (last.timestamp as f64) / 1000.0,
            );
            prom_gauge(
                &mut body,
                "reddb_backup_age_seconds",
                "Seconds since last successful backup.",
                (now_ms.saturating_sub(last.timestamp) as f64) / 1000.0,
            );
            prom_gauge(
                &mut body,
                "reddb_backup_last_duration_seconds",
                "Wall-clock duration of the most recent backup.",
                (last.duration_ms as f64) / 1000.0,
            );
        }
        prom_counter(
            &mut body,
            "reddb_backup_failures_total",
            "Total backup failures since process start.",
            backup_status.total_failures,
        );
        prom_counter(
            &mut body,
            "reddb_backup_total_total",
            "Total successful backups since process start.",
            backup_status.total_backups,
        );

        let (current_lsn, last_archived_lsn) = self.runtime.wal_archive_progress();
        prom_gauge(
            &mut body,
            "reddb_wal_current_lsn",
            "Current local LSN (most recent record visible to writers).",
            current_lsn,
        );
        prom_gauge(
            &mut body,
            "reddb_wal_last_archived_lsn",
            "LSN of the most recently archived WAL segment.",
            last_archived_lsn,
        );
        prom_gauge(
            &mut body,
            "reddb_wal_archive_lag_records",
            "Records between current LSN and last archived LSN.",
            current_lsn.saturating_sub(last_archived_lsn),
        );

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
            prom_metric(&mut body, name, kind, help, value);
        }

        if let Some(archive) = self.runtime.serverless_wal_archive() {
            write_serverless_archive_metrics(&mut body, archive);
        }

        let retention_res = self.runtime.primary_replica_wal_retention_plan();
        let retention_error = u8::from(retention_res.is_err());
        let retention = retention_res.ok().flatten();
        for (name, help, value) in [
            (
                "reddb_primary_replica_wal_retained_bytes",
                "Bytes currently retained in primary-replica WAL segments before pruning.",
                retention.as_ref().map_or(0, |p| p.retained_bytes_before_prune),
            ),
            (
                "reddb_primary_replica_wal_retained_after_prune_bytes",
                "Bytes expected to remain in primary-replica WAL segments after pruning eligible files.",
                retention.as_ref().map_or(0, |p| p.retained_bytes_after_prune),
            ),
            (
                "reddb_primary_replica_wal_oldest_required_lsn",
                "Oldest LSN still required by replication slots; zero means unavailable.",
                retention.as_ref().and_then(|p| p.oldest_required_lsn).unwrap_or(0),
            ),
            (
                "reddb_primary_replica_wal_removable_segments",
                "Primary-replica WAL segment files eligible for pruning.",
                retention.as_ref().map_or(0, |p| p.removable_segments.len() as u64),
            ),
            (
                "reddb_primary_replica_wal_retention_error",
                "1 when primary-replica WAL retention metrics could not be computed.",
                u64::from(retention_error),
            ),
        ] {
            prom_gauge(&mut body, name, help, value);
        }

        for (name, help, value) in [
            (
                "reddb_metrics_remote_write_samples_accepted_total",
                "Metrics remote-write samples accepted since process start.",
                metrics_ingest.samples_accepted,
            ),
            (
                "reddb_metrics_remote_write_series_accepted_total",
                "Metrics remote-write series accepted since process start.",
                metrics_ingest.series_accepted,
            ),
            (
                "reddb_metrics_remote_write_samples_rejected_total",
                "Metrics remote-write samples rejected since process start.",
                metrics_ingest.samples_rejected,
            ),
            (
                "reddb_metrics_remote_write_series_rejected_total",
                "Metrics remote-write series rejected since process start.",
                metrics_ingest.series_rejected,
            ),
        ] {
            prom_counter(&mut body, name, help, value);
        }
        prom_labeled(
            &mut body,
            "reddb_metrics_remote_write_series_rejected_by_reason_total",
            "counter",
            "Metrics remote-write series rejected since process start by reason.",
            "reason=\"cardinality_budget\"",
            metrics_ingest.series_rejected_cardinality_budget,
        );
        prom_header(
            &mut body,
            "reddb_metrics_tenant_activity_total",
            "counter",
            "Metrics adapter requests by tenant, namespace, and operation since process start.",
        );
        for a in self.runtime.metrics_tenant_activity_snapshot() {
            let _ = writeln!(
                body,
                "reddb_metrics_tenant_activity_total{{tenant=\"{}\",namespace=\"{}\",operation=\"{}\"}} {}",
                sanitize_label(&a.tenant),
                sanitize_label(&a.namespace),
                sanitize_label(&a.operation),
                a.count
            );
        }

        // Per-replica lag visibility.
        let replicas = self.runtime.primary_replica_snapshots();
        prom_gauge(&mut body, "reddb_replica_count", "Currently registered replicas.", replicas.len());
        if !replicas.is_empty() {
            let replica_lag_budget_secs = std::env::var("RED_SLO_REPLICA_LAG_BUDGET_SECONDS")
                .ok()
                .and_then(|v| v.parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(60.0);
            prom_replica_series(
                &mut body,
                "reddb_replica_ack_lsn",
                "gauge",
                "Most recent LSN acked by each replica.",
                &replicas,
                |r| r.last_acked_lsn,
            );
            prom_replica_series(
                &mut body,
                "reddb_replica_applied_lsn",
                "gauge",
                "Most recent LSN applied by each replica.",
                &replicas,
                |r| r.last_acked_lsn,
            );
            prom_replica_series(
                &mut body,
                "reddb_replica_durable_lsn",
                "gauge",
                "Most recent LSN durably persisted by each replica.",
                &replicas,
                |r| r.last_durable_lsn,
            );
            prom_replica_series(
                &mut body,
                "reddb_replica_lag_records",
                "gauge",
                "Real LSN distance from last sent LSN to applied LSN.",
                &replicas,
                |r| r.last_sent_lsn.saturating_sub(r.last_acked_lsn),
            );
            prom_replica_series(
                &mut body,
                "reddb_replica_divergence_total",
                "counter",
                "Replica-reported WAL divergence errors since process start.",
                &replicas,
                |r| r.divergence_count,
            );
            prom_header(
                &mut body,
                "reddb_replica_lag_seconds",
                "gauge",
                "Wall-clock seconds since the replica was last seen.",
            );
            prom_header(
                &mut body,
                "reddb_slo_lag_budget_remaining_seconds",
                "gauge",
                "Remaining per-replica lag budget; negative means SLO breach.",
            );
            for r in &replicas {
                let lag_secs =
                    ((now_ms as u128).saturating_sub(r.last_seen_at_unix_ms) as f64) / 1000.0;
                let id = sanitize_label(&r.id);
                let _ = writeln!(body, "reddb_replica_lag_seconds{{replica_id=\"{id}\"}} {lag_secs}");
                let _ = writeln!(
                    body,
                    "reddb_slo_lag_budget_remaining_seconds{{replica_id=\"{id}\"}} {}",
                    replica_lag_budget_secs - lag_secs
                );
            }
        }

        // Write-admission flow control on in-quorum replica lag (#826).
        self.runtime.refresh_replication_flow_control();
        let flow = self.runtime.write_gate().flow_control();
        prom_gauge(
            &mut body,
            "reddb_replication_flow_control_throttled",
            "1 when write admission is throttled by in-quorum replica lag.",
            u8::from(flow.is_throttled()),
        );
        prom_gauge(
            &mut body,
            "reddb_replication_flow_control_soft_target_lsn",
            "Soft target lag (LSN records) above which writes throttle; 0 disables.",
            flow.soft_target_lsn(),
        );
        prom_gauge(
            &mut body,
            "reddb_replication_flow_control_in_quorum_lag_lsn",
            "Most recent max lag (LSN records) across in-quorum replicas; excludes async read-replicas.",
            flow.observed_lag_lsn(),
        );

        // Full / partial resync counters (#839) and reconnects (#1243).
        prom_counter(
            &mut body,
            "reddb_replication_full_resync_total",
            "Pulls that forced a replica full re-bootstrap since process start.",
            self.runtime.replication_full_resync_count(),
        );
        prom_counter(
            &mut body,
            "reddb_replication_partial_resync_total",
            "Pulls served as an incremental partial resync since process start.",
            self.runtime.replication_partial_resync_count(),
        );
        let replica_id = self.runtime.replication_replica_id();
        prom_header(
            &mut body,
            "reddb_replication_reconnects_total",
            "counter",
            "Primary<->replica link reconnects since process start (initial connect excluded).",
        );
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

        // Replica apply error counters, health, and throughput (#1242).
        prom_header(
            &mut body,
            "reddb_replica_apply_errors_total",
            "counter",
            "Replica WAL apply errors since process start, by replica or local error kind.",
        );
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
                "reddb_replica_apply_errors_total{{kind=\"{}\"}} {count}",
                kind.label()
            );
        }
        if let Some(health) = self.runtime.replica_apply_health() {
            prom_labeled(
                &mut body,
                "reddb_replica_apply_health",
                "gauge",
                "Replica apply state (label, value=1).",
                &format!("state=\"{}\"", sanitize_label(&health)),
                1,
            );
        }
        let (apply_bytes, apply_records) = self.runtime.replica_apply_throughput_counts();
        prom_counter(
            &mut body,
            "reddb_replication_apply_bytes_total",
            "Entity-payload bytes applied from the primary WAL since process start (insert/update payload; refresh payload; deletes contribute 0).",
            apply_bytes,
        );
        prom_counter(
            &mut body,
            "reddb_replication_apply_records_total",
            "Logical WAL records successfully applied from the primary since process start.",
            apply_records,
        );

        // Per-caller quota rejections.
        self.runtime.quota_bucket().evict_idle();
        let rejections = self.runtime.quota_bucket().rejection_snapshot();
        if !rejections.is_empty() {
            prom_header(
                &mut body,
                "reddb_quota_rejected_total",
                "counter",
                "Requests rejected by per-caller QPS quota.",
            );
            for (principal, count) in &rejections {
                let _ = writeln!(
                    body,
                    "reddb_quota_rejected_total{{principal=\"{}\"}} {count}",
                    sanitize_label(principal)
                );
            }
        }

        // Login rate limiter + failed-login guard.
        if let Some(auth_store) = self.auth_store.as_ref() {
            use crate::auth::login_guard::LoginGuardCounter as C;
            use crate::auth::login_rate_limit::LoginRateScope;
            let limiter = auth_store.login_rate_limiter();
            prom_series_table(
                &mut body,
                "reddb_auth_login_rate_limited_total",
                "counter",
                "Password logins refused by the login rate limit, by bucket scope.",
                "scope",
                &[
                    (LoginRateScope::Principal.as_str(), limiter.rejected_total(LoginRateScope::Principal)),
                    (LoginRateScope::Source.as_str(), limiter.rejected_total(LoginRateScope::Source)),
                ],
            );
            let guard = auth_store.login_guard();
            prom_series_table(
                &mut body,
                "reddb_auth_login_guard_refused_total",
                "counter",
                "Logins refused by the failed-login guard before any credential check, by scope.",
                "scope",
                &[
                    ("source_ban", guard.counter(C::RefusedSourceBan)),
                    ("account_delay", guard.counter(C::RefusedAccountDelay)),
                    ("account_lock", guard.counter(C::RefusedAccountLock)),
                ],
            );
            prom_counter(
                &mut body,
                "reddb_auth_login_failures_total",
                "Failed password and SCRAM logins recorded by the failed-login guard.",
                guard.counter(C::Failures),
            );
            let source_bans = guard.counter(C::SourceBans);
            let recidive_bans = guard.counter(C::RecidiveBans);
            prom_series_table(
                &mut body,
                "reddb_auth_login_bans_total",
                "counter",
                "Bans started by repeated failed logins, by kind.",
                "kind",
                &[
                    ("source", source_bans.saturating_sub(recidive_bans)),
                    ("source_recidive", recidive_bans),
                    ("account_lock", guard.counter(C::AccountLocks)),
                ],
            );
            prom_counter(
                &mut body,
                "reddb_auth_login_ban_audits_suppressed_total",
                "Bans not written to the control-event ledger because of the ban audit rate limit.",
                guard.counter(C::BanAuditsSuppressed),
            );
            let (banned_sources, locked_accounts) = guard.active_bans();
            let (tracked_sources, tracked_accounts) = guard.tracked_keys();
            prom_series_table(
                &mut body,
                "reddb_auth_login_bans_active",
                "gauge",
                "Bans in force now, by scope.",
                "scope",
                &[("source", banned_sources as u64), ("account", locked_accounts as u64)],
            );
            prom_series_table(
                &mut body,
                "reddb_auth_login_guard_tracked_keys",
                "gauge",
                "Entries held by the failed-login guard, by scope.",
                "scope",
                &[("source", tracked_sources as u64), ("account", tracked_accounts as u64)],
            );
            prom_header(
                &mut body,
                "reddb_auth_login_settings_invalid_env",
                "gauge",
                "Login-protection environment variables with an invalid value (key locked at its default), by key.",
            );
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

        // Retired collection spellings.
        prom_header(
            &mut body,
            "reddb_storage_retired_collection_present",
            "gauge",
            "Physical collections under a retired name that this release no longer migrates (1 = present; upgrade through the last migrating release).",
        );
        let present = self.runtime.db().store().retired_collections_present();
        for &(retired, _, _) in reddb_engine::storage::system_collection_names::RETIRED_NAMES {
            let _ = writeln!(
                body,
                "reddb_storage_retired_collection_present{{collection=\"{retired}\"}} {}",
                u8::from(present.contains(&retired))
            );
        }

        // Commit waiter + watermark + policy.
        let (reached, timed_out, not_required, last_micros) =
            self.runtime.commit_waiter_metrics_snapshot();
        prom_series_table(
            &mut body,
            "reddb_commit_wait_total",
            "counter",
            "Commit-wait outcomes by kind.",
            "outcome",
            &[("reached", reached), ("timed_out", timed_out), ("not_required", not_required)],
        );
        prom_gauge(
            &mut body,
            "reddb_commit_wait_last_seconds",
            "Wall-clock seconds of the most recent commit wait.",
            (last_micros as f64) / 1_000_000.0,
        );
        prom_gauge(
            &mut body,
            "reddb_commit_watermark_lsn",
            "Highest LSN durable on the active synchronous commit quorum.",
            self.runtime.commit_watermark(),
        );
        prom_labeled(
            &mut body,
            "reddb_primary_commit_policy",
            "gauge",
            "Active commit policy on the primary.",
            &format!("policy=\"{}\"", self.runtime.commit_policy().label()),
            1,
        );

        // BlobCacheStats (process-wide aggregate label `__all__`).
        let blob_ns = "__all__";
        prom_header(&mut body, "reddb_cache_blob_get_total", "counter", "Aggregate Blob Cache get outcomes.");
        for (result, val) in [
            ("hit_l1", result_blob_stats.hits()),
            ("hit_l2", 0),
            ("miss", result_blob_stats.misses()),
        ] {
            let _ = writeln!(
                body,
                "reddb_cache_blob_get_total{{namespace=\"{blob_ns}\",result=\"{result}\"}} {val}"
            );
        }
        prom_header(&mut body, "reddb_cache_blob_put_total", "counter", "Aggregate Blob Cache put outcomes.");
        for (outcome, val) in [
            ("ok", result_blob_stats.insertions()),
            ("version_mismatch", result_blob_stats.version_mismatches()),
            ("too_large", 0),
            ("metadata_too_large", 0),
        ] {
            let _ = writeln!(
                body,
                "reddb_cache_blob_put_total{{namespace=\"{blob_ns}\",outcome=\"{outcome}\"}} {val}"
            );
        }
        prom_header(
            &mut body,
            "reddb_cache_blob_invalidate_total",
            "counter",
            "Aggregate Blob Cache invalidations by kind.",
        );
        for (kind, count) in [
            ("all", result_blob_stats.invalidations()),
            ("namespace", result_blob_stats.namespace_flushes()),
        ] {
            let _ = writeln!(
                body,
                "reddb_cache_blob_invalidate_total{{namespace=\"{blob_ns}\",kind=\"{kind}\"}} {count}"
            );
        }
        prom_header(
            &mut body,
            "reddb_cache_blob_evict_total",
            "counter",
            "Aggregate Blob Cache evictions by reason.",
        );
        for (reason, count) in [
            ("capacity", result_blob_stats.evictions()),
            ("expiry", result_blob_stats.expirations()),
            ("policy", 0),
        ] {
            let _ = writeln!(
                body,
                "reddb_cache_blob_evict_total{{namespace=\"{blob_ns}\",reason=\"{reason}\"}} {count}"
            );
        }
        let ns_label = format!("namespace=\"{blob_ns}\"");
        prom_labeled(
            &mut body,
            "reddb_cache_blob_l1_bytes_in_use",
            "gauge",
            "Estimated resident L1 bytes currently used by Blob Cache.",
            &ns_label,
            result_blob_stats.bytes_in_use(),
        );
        prom_gauge(
            &mut body,
            "reddb_cache_blob_l1_bytes_max",
            "Configured estimated L1 memory limit after the process memory-budget cap.",
            result_blob_stats.l1_bytes_max(),
        );
        prom_gauge(
            &mut body,
            "reddb_cache_blob_namespace_bytes_max",
            "Configured estimated L1 memory limit per namespace.",
            result_blob_stats.namespace_bytes_max(),
        );
        prom_labeled(
            &mut body,
            "reddb_cache_blob_l1_entries",
            "gauge",
            "Aggregate L1 entries currently held by Blob Cache.",
            &ns_label,
            result_blob_stats.entries(),
        );
        prom_gauge(
            &mut body,
            "reddb_cache_blob_namespaces",
            "Current Blob Cache namespaces.",
            result_blob_stats.namespaces(),
        );
        prom_gauge(
            &mut body,
            "reddb_cache_blob_namespaces_max",
            "Configured namespace limit.",
            result_blob_stats.max_namespaces(),
        );
        prom_labeled(
            &mut body,
            "reddb_cache_blob_l2_bytes_in_use",
            "gauge",
            "Aggregate L2 bytes currently used by Blob Cache.",
            &ns_label,
            result_blob_stats.l2_bytes_in_use(),
        );
        prom_labeled(
            &mut body,
            "reddb_cache_blob_l2_full_rejections_total",
            "counter",
            "Blob Cache puts rejected because L2 is full.",
            &ns_label,
            result_blob_stats.l2_full_rejections(),
        );
        prom_labeled(
            &mut body,
            "reddb_cache_blob_version_mismatch_total",
            "counter",
            "Aggregate Blob Cache CAS version mismatches.",
            &ns_label,
            result_blob_stats.version_mismatches(),
        );

        // Normal-KV counters and gauges.
        prom_series_table(
            &mut body,
            "reddb_kv_ops_total",
            "counter",
            "Normal-KV operations since process start.",
            "verb",
            &[
                ("put", kv_stats.puts),
                ("get", kv_stats.gets),
                ("delete", kv_stats.deletes),
                ("incr", kv_stats.incrs),
            ],
        );
        prom_series_table(
            &mut body,
            "reddb_kv_cas_total",
            "counter",
            "Normal-KV CAS outcomes since process start.",
            "outcome",
            &[("success", kv_stats.cas_success), ("conflict", kv_stats.cas_conflict)],
        );
        prom_gauge(&mut body, "reddb_kv_watch_streams_active", "Active normal-KV WATCH streams.", kv_stats.watch_streams_active);
        prom_counter(
            &mut body,
            "reddb_kv_watch_events_emitted_total",
            "Normal-KV WATCH events emitted since process start.",
            kv_stats.watch_events_emitted,
        );
        prom_counter(
            &mut body,
            "reddb_kv_watch_drops_total",
            "Normal-KV WATCH events dropped by bounded subscriber buffers.",
            kv_stats.watch_drops,
        );

        prom_gauge(&mut body, "reddb_db_size_bytes", "On-disk size of the primary database file.", db_size_bytes);
        if let Some(pager) = self.runtime.db().store().pager() {
            prom_series_table(
                &mut body,
                "reddb_storage_pages",
                "gauge",
                "Physical pages by allocation state.",
                "state",
                &[
                    ("total", pager.page_count().unwrap_or(0)),
                    ("free", pager.free_page_count().unwrap_or(0)),
                ],
            );
        }

        // TTL sweeper telemetry.
        let retention = self.runtime.retention_sweeper_snapshot();
        let ttl_rows_swept = retention.iter().fold(0u64, |t, (_, s)| t.saturating_add(s.ttl_rows_swept_total));
        let ttl_pending = retention.iter().fold(0u64, |t, (_, s)| t.saturating_add(s.ttl_pending_estimate));
        let ttl_last_duration_ms = retention.iter().map(|(_, s)| s.ttl_last_sweep_duration_ms).max().unwrap_or(0);
        prom_counter(&mut body, "reddb_ttl_rows_swept_total", "Individual-TTL rows reclaimed since process start.", ttl_rows_swept);
        prom_gauge(&mut body, "reddb_ttl_pending_sweep_estimate", "Conservative due-TTL backlog signal.", ttl_pending);
        prom_gauge(
            &mut body,
            "reddb_ttl_last_sweep_duration_seconds",
            "Longest latest per-collection TTL sweep.",
            ttl_last_duration_ms as f64 / 1_000.0,
        );

        if let Some(secs) = cold_start_secs {
            prom_gauge(
                &mut body,
                "reddb_cold_start_duration_seconds",
                "Seconds from process start to /health/ready 200.",
                secs,
            );
        }
        let phases = lifecycle.cold_start_phases().durations_ms();
        if !phases.is_empty() {
            prom_header(&mut body, "reddb_cold_start_phase_seconds", "gauge", "Per-phase cold-start duration.");
            for (name, dur_ms) in phases {
                let _ = writeln!(
                    body,
                    "reddb_cold_start_phase_seconds{{phase=\"{name}\"}} {}",
                    (dur_ms as f64) / 1000.0
                );
            }
        }

        // Operator-imposed limits.
        let limits = self.runtime.resource_limits();
        if let Some(v) = limits.max_db_size_bytes {
            prom_gauge(
                &mut body,
                "reddb_limit_db_size_bytes",
                "Operator-pinned cap on the primary DB file size.",
                v,
            );
        }
        for (name, val) in [
            ("reddb_limit_connections", limits.max_connections.map(|v| v as u64)),
            ("reddb_limit_qps", limits.max_qps.map(|v| v as u64)),
            ("reddb_limit_batch_size", limits.max_batch_size.map(|v| v as u64)),
            ("reddb_limit_memory_bytes", limits.max_memory_bytes),
        ] {
            if let Some(v) = val {
                let _ = writeln!(body, "# TYPE {name} gauge\n{name} {v}");
            }
        }

        // Queue lifecycle + WAIT telemetry (#527, #729).
        {
            let qt = self.runtime.queue_telemetry_snapshot();
            for (name, help, samples) in [
                (
                    "queue_delivered_total",
                    "Messages handed to a consumer (per queue/group/mode).",
                    &qt.delivered,
                ),
                (
                    "queue_acked_total",
                    "Messages acknowledged (per queue/group/mode).",
                    &qt.acked,
                ),
            ] {
                prom_header(&mut body, name, "counter", help);
                for ((queue, group, mode), n) in samples {
                    let _ = writeln!(
                        body,
                        "{name}{{queue=\"{}\",group=\"{}\",mode=\"{}\"}} {n}",
                        sanitize_label(queue),
                        sanitize_label(group),
                        sanitize_label(mode)
                    );
                }
            }
            prom_header(
                &mut body,
                "queue_nacked_total",
                "counter",
                "Messages negatively-acknowledged (per queue/group/mode/outcome).",
            );
            for ((queue, group, mode, outcome), n) in &qt.nacked {
                let _ = writeln!(
                    body,
                    "queue_nacked_total{{queue=\"{}\",group=\"{}\",mode=\"{}\",outcome=\"{outcome}\"}} {n}",
                    sanitize_label(queue),
                    sanitize_label(group),
                    sanitize_label(mode)
                );
            }
            prom_header(
                &mut body,
                "queue_pending_gauge",
                "gauge",
                "In-flight (delivered, not yet acked) messages per queue/group.",
            );
            for ((queue, group), n) in &self.runtime.queue_pending_counts() {
                let _ = writeln!(
                    body,
                    "queue_pending_gauge{{queue=\"{}\",group=\"{}\"}} {n}",
                    sanitize_label(queue),
                    sanitize_label(group)
                );
            }
            for (name, help, samples) in [
                (
                    "queue_wait_started_total",
                    "QUEUE READ ... WAIT lifecycles that entered the park loop.",
                    &qt.wait_started,
                ),
                (
                    "queue_wait_woken_total",
                    "QUEUE READ ... WAIT lifecycles that resolved by wake + delivery.",
                    &qt.wait_woken,
                ),
                (
                    "queue_wait_timed_out_total",
                    "QUEUE READ ... WAIT lifecycles that resolved by WAIT budget expiry.",
                    &qt.wait_timed_out,
                ),
                (
                    "queue_wait_cancelled_total",
                    "QUEUE READ ... WAIT lifecycles that resolved by registry cancellation.",
                    &qt.wait_cancelled,
                ),
            ] {
                prom_header(&mut body, name, "counter", help);
                for ((scope, queue), n) in samples {
                    let _ = writeln!(
                        body,
                        "{name}{{queue=\"{}\",scope=\"{}\"}} {n}",
                        sanitize_label(queue),
                        sanitize_label(scope)
                    );
                }
            }
            prom_header(
                &mut body,
                "queue_wait_duration_ms",
                "histogram",
                "Wall-clock duration of QUEUE READ ... WAIT park lifecycles, milliseconds.",
            );
            for ((scope, queue), hist) in &qt.wait_duration {
                let (q, s) = (sanitize_label(queue), sanitize_label(scope));
                for (i, upper) in crate::runtime::queue_telemetry::WAIT_DURATION_BUCKETS_MS
                    .iter()
                    .enumerate()
                {
                    let count = hist.bucket_counts.get(i).copied().unwrap_or(0);
                    let _ = writeln!(body, "queue_wait_duration_ms_bucket{{queue=\"{q}\",scope=\"{s}\",le=\"{upper}\"}} {count}");
                }
                let _ = writeln!(body, "queue_wait_duration_ms_bucket{{queue=\"{q}\",scope=\"{s}\",le=\"+Inf\"}} {}", hist.count);
                let _ = writeln!(body, "queue_wait_duration_ms_sum{{queue=\"{q}\",scope=\"{s}\"}} {}", hist.sum_ms);
                let _ = writeln!(body, "queue_wait_duration_ms_count{{queue=\"{q}\",scope=\"{s}\"}} {}", hist.count);
            }
        }

        // Concurrent claim counters (#1457).
        {
            let ct = self.runtime.claim_telemetry_snapshot();
            for (name, help, samples) in [
                (
                    "reddb_claim_attempts_total",
                    "UPDATE ... CLAIM statements attempted since process start.",
                    &ct.attempts,
                ),
                (
                    "reddb_claim_successful_total",
                    "Rows successfully claimed by UPDATE ... CLAIM since process start.",
                    &ct.successful,
                ),
                (
                    "reddb_claim_misses_total",
                    "UPDATE ... CLAIM statements that found no claimable rows since process start.",
                    &ct.misses,
                ),
                (
                    "reddb_claim_skipped_locked_candidates_total",
                    "UPDATE ... CLAIM candidates skipped because another claim held the lock.",
                    &ct.skipped_locked,
                ),
            ] {
                prom_header(&mut body, name, "counter", help);
                for ((collection, model), n) in samples {
                    let _ = writeln!(
                        body,
                        "{name}{{collection=\"{}\",model=\"{}\"}} {n}",
                        sanitize_label(collection),
                        sanitize_label(model)
                    );
                }
            }
        }

        // Query latency histogram (#1241).
        {
            let latency = self.runtime.query_latency_snapshot();
            if !latency.is_empty() {
                prom_header(
                    &mut body,
                    "reddb_query_duration_seconds",
                    "histogram",
                    "Query execution latency by kind, seconds.",
                );
                for hist in &latency {
                    let kind = sanitize_label(hist.kind);
                    for (i, le) in
                        crate::runtime::query_latency_telemetry::QUERY_DURATION_BUCKETS_SECONDS
                            .iter()
                            .enumerate()
                    {
                        let count = hist.bucket_counts.get(i).copied().unwrap_or(0);
                        let _ = writeln!(body, "reddb_query_duration_seconds_bucket{{kind=\"{kind}\",le=\"{le}\"}} {count}");
                    }
                    let _ = writeln!(body, "reddb_query_duration_seconds_bucket{{kind=\"{kind}\",le=\"+Inf\"}} {}", hist.count);
                    let _ = writeln!(body, "reddb_query_duration_seconds_sum{{kind=\"{kind}\"}} {}", hist.sum_seconds);
                    let _ = writeln!(body, "reddb_query_duration_seconds_count{{kind=\"{kind}\"}} {}", hist.count);
                }
            }
        }

        // Per-node load telemetry (#1245).
        {
            let load = self.runtime.node_load_snapshot();
            let node_label = format!("node_id=\"{}\"", sanitize_label(&runtime_stats.system.hostname));
            prom_labeled(
                &mut body,
                "reddb_node_active_queries",
                "gauge",
                "Current number of queries executing on this node.",
                &node_label,
                load.active_queries.max(0),
            );
            prom_labeled(
                &mut body,
                "reddb_node_connects_total",
                "counter",
                "Lifetime pool acquisitions on this node (connection churn numerator).",
                &node_label,
                load.connects_total,
            );
            prom_labeled(
                &mut body,
                "reddb_node_disconnects_total",
                "counter",
                "Lifetime pool releases on this node (connection churn denominator).",
                &node_label,
                load.disconnects_total,
            );
        }

        self.runtime.node_load_telemetry().render_ingress_metrics(&mut body);

        // Events outbox metrics (#299).
        {
            use crate::runtime::impl_queue::{
                EVENTS_DLQ_TOTAL, EVENTS_DRAIN_RETRIES_TOTAL, EVENTS_ENQUEUED_TOTAL,
            };
            use std::sync::atomic::Ordering;
            prom_counter(
                &mut body,
                "reddb_events_enqueued_total",
                "Total events successfully pushed to target queues.",
                EVENTS_ENQUEUED_TOTAL.load(Ordering::Relaxed),
            );
            prom_labeled(
                &mut body,
                "reddb_events_drain_retries_total",
                "counter",
                "Total event push failures that triggered DLQ routing.",
                "reason=\"queue_full\"",
                EVENTS_DRAIN_RETRIES_TOTAL.load(Ordering::Relaxed),
            );
            prom_counter(
                &mut body,
                "reddb_events_dlq_total",
                "Total events routed to dead-letter queues.",
                EVENTS_DLQ_TOTAL.load(Ordering::Relaxed),
            );
        }

        // AI provider and embedding metrics (#280).
        crate::runtime::ai::metrics::render_ai_metrics(&mut body);

        // Result / graph-analytics cache counters (#802).
        {
            let (hits, misses, evicts) = self.runtime.result_cache_metrics();
            prom_counter(&mut body, "reddb_result_cache_hit_total", "Result cache hits (incl. graph-analytics TVFs).", hits);
            prom_counter(&mut body, "reddb_result_cache_miss_total", "Result cache misses (cold computes).", misses);
            prom_counter(&mut body, "reddb_result_cache_evict_total", "Result cache entries evicted by capacity.", evicts);
        }

        // HTTP admission, synchronous-execution, and request/error volume metrics (#1239).
        self.http_metrics().render_with_execution(
            &mut body,
            self.http_limiter(),
            self.execution_admission(),
        );
        self.http_request_metrics().render(&mut body);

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
    use std::sync::atomic::Ordering;
    let status = archive.status();
    let metrics = &archive.metrics;
    for (name, help, value) in [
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
            metrics.generation_wal_lsn.load(Ordering::Acquire).to_string(),
        ),
        (
            "reddb_serverless_restore_duration_seconds",
            "Duration of the generation restore at boot.",
            format!("{:.3}", metrics.restore_duration_ms.load(Ordering::Acquire) as f64 / 1000.0),
        ),
    ] {
        prom_gauge(body, name, help, value);
    }
    for (name, help, value) in [
        ("reddb_serverless_wal_archive_segments_total", "WAL segments uploaded.", &metrics.segments_uploaded_total),
        ("reddb_serverless_wal_archive_bytes_total", "WAL segment bytes uploaded.", &metrics.bytes_uploaded_total),
        ("reddb_serverless_object_put_requests_total", "Object-store PUT requests (R2 Class A) issued by archive and generations.", &metrics.put_requests_total),
        ("reddb_serverless_wal_archive_upload_errors_total", "Failed WAL segment uploads (retried).", &metrics.upload_errors_total),
        ("reddb_serverless_wal_archive_lag_over_bound_total", "Times the archive lag crossed the RPO bound.", &metrics.lag_over_bound_total),
        ("reddb_serverless_generations_published_total", "Physical generations made current.", &metrics.generations_published_total),
        ("reddb_serverless_generation_errors_total", "Failed generation publications.", &metrics.generation_errors_total),
    ] {
        prom_counter(body, name, help, value.load(Ordering::Acquire));
    }
}
