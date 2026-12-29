use super::*;

fn folder_bytes(folder: &std::path::Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| match entry.metadata() {
            Ok(file) if file.is_dir() => folder_bytes(&entry.path()),
            Ok(file) => file.len(),
            Err(_) => 0,
        })
        .sum()
}

impl RedDBRuntime {
    pub(crate) fn disk_used_bytes(&self) -> Vec<(&'static str, u64)> {
        use reddb_file::layout;

        let db = self.db();
        let Some(path) = db.path() else {
            return Vec::new();
        };
        let file_bytes = |path: &std::path::Path| std::fs::metadata(path).map_or(0, |f| f.len());
        let export = layout::physical_export_data_path(path, "x");
        let exports = export
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix("x.rdb"))
            .map_or(0, |prefix| {
                let folder = path
                    .parent()
                    .filter(|folder| !folder.as_os_str().is_empty());
                std::fs::read_dir(folder.unwrap_or(std::path::Path::new(".")))
                    .into_iter()
                    .flatten()
                    .flatten()
                    .filter(|entry| entry.file_name().to_string_lossy().starts_with(prefix))
                    .filter_map(|entry| entry.metadata().ok())
                    .map(|file| file.len())
                    .sum::<u64>()
            });
        vec![
            ("data", file_bytes(path)),
            ("wal", db.store().wal_bytes()),
            (
                "replication_log",
                file_bytes(&layout::logical_wal_path(path))
                    + folder_bytes(&layout::primary_replica_root(path)),
            ),
            ("exports", exports),
        ]
    }

    pub(crate) fn local_volume_bytes(&self) -> Option<(u64, u64)> {
        #[cfg(not(target_family = "wasm"))]
        {
            let db = self.db();
            let path = db
                .path()
                .filter(|_| db.options().remote_backend.is_none())?;
            let stats = fs2::statvfs(path).ok()?;
            Some((stats.total_space(), stats.available_space()))
        }
        #[cfg(target_family = "wasm")]
        None
    }

    pub(crate) fn query_budget_scope(&self) -> crate::RedDBResult<super::query_budget::Scope<'_>> {
        super::query_budget::Scope::enter(self.resource_limits(), &self.inner.query_budget_slots)
    }
    pub(crate) fn mutation_engine(&self) -> crate::runtime::mutation::MutationEngine<'_> {
        crate::runtime::mutation::MutationEngine::new(self)
    }

    pub fn check_write(&self, kind: crate::runtime::write_gate::WriteKind) -> RedDBResult<()> {
        self.check_transaction_write()?;
        self.refresh_replication_flow_control();
        self.inner.write_gate.check(kind)?;
        self.inner
            .db
            .snapshot()
            .store()
            .ensure_pager_writeback_available()
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        self.check_room_on_disk(kind)?;
        self.validated_request_commit_policy(None).map(|_| ())
    }

    pub fn write_gate(&self) -> &crate::runtime::write_gate::WriteGate {
        &self.inner.write_gate
    }

    pub fn lifecycle(&self) -> &crate::runtime::lifecycle::Lifecycle {
        &self.inner.lifecycle
    }

    pub fn resource_limits(&self) -> &crate::runtime::resource_limits::ResourceLimits {
        &self.inner.resource_limits
    }

    pub fn audit_log(&self) -> &crate::runtime::audit_log::AuditLogger {
        &self.inner.audit_log
    }

    pub fn audit_log_arc(&self) -> Arc<crate::runtime::audit_log::AuditLogger> {
        Arc::clone(&self.inner.audit_log)
    }

    pub(crate) fn queue_telemetry(
        &self,
    ) -> &crate::runtime::queue_telemetry::QueueTelemetryCounters {
        &self.inner.queue_telemetry
    }

    pub fn queue_telemetry_snapshot(
        &self,
    ) -> crate::runtime::queue_telemetry::QueueTelemetrySnapshot {
        crate::runtime::queue_telemetry::QueueTelemetrySnapshot {
            delivered: self.inner.queue_telemetry.delivered_snapshot(),
            acked: self.inner.queue_telemetry.acked_snapshot(),
            nacked: self.inner.queue_telemetry.nacked_snapshot(),
            wait_started: self.inner.queue_telemetry.wait_started_snapshot(),
            wait_woken: self.inner.queue_telemetry.wait_woken_snapshot(),
            wait_timed_out: self.inner.queue_telemetry.wait_timed_out_snapshot(),
            wait_cancelled: self.inner.queue_telemetry.wait_cancelled_snapshot(),
            wait_duration: self.inner.queue_telemetry.wait_duration_snapshot(),
        }
    }

    pub fn claim_telemetry_snapshot(&self) -> crate::runtime::ClaimTelemetrySnapshot {
        self.inner.claim_telemetry.snapshot()
    }

    pub fn query_latency_snapshot(
        &self,
    ) -> Vec<crate::runtime::query_latency_telemetry::QueryLatencyHistogram> {
        self.inner.query_latency_telemetry.snapshot()
    }

    pub fn query_latency_rollup(
        &self,
    ) -> crate::runtime::query_latency_telemetry::QueryLatencyHistogram {
        self.inner.query_latency_telemetry.rollup()
    }

    pub fn sample_occupancy(&self) -> crate::runtime::occupancy_sampler::OccupancySample {
        self.inner.occupancy_sampler.sample()
    }

    pub fn node_load_snapshot(&self) -> crate::runtime::node_load_telemetry::NodeLoadSnapshot {
        self.inner.node_load_telemetry.snapshot()
    }

    pub(crate) fn node_load_telemetry(
        &self,
    ) -> &std::sync::Arc<super::node_load_telemetry::NodeLoadTelemetry> {
        &self.inner.node_load_telemetry
    }

    pub(crate) fn queue_presence(
        &self,
    ) -> &std::sync::Arc<crate::storage::queue::presence::ConsumerPresenceRegistry> {
        &self.inner.queue_presence
    }

    pub fn queue_consumer_presence_snapshot(
        &self,
        ttl_ms: u64,
    ) -> Vec<crate::storage::queue::presence::ConsumerPresence> {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        self.inner.queue_presence.snapshot(now_ns, ttl_ms)
    }

    pub fn queue_active_consumer_counts(
        &self,
        ttl_ms: u64,
    ) -> std::collections::HashMap<(String, String), u32> {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        self.inner
            .queue_presence
            .count_active_by_group(now_ns, ttl_ms)
    }

    pub(crate) fn vector_introspection_registry(
        &self,
    ) -> &std::sync::Arc<crate::storage::vector::introspection::VectorIntrospectionRegistry> {
        &self.inner.vector_introspection
    }

    pub fn vector_introspection_snapshot(
        &self,
    ) -> Vec<crate::storage::vector::introspection::VectorIntrospection> {
        self.inner.vector_introspection.snapshot()
    }

    pub fn vector_introspection_get(
        &self,
        collection: &str,
    ) -> Option<crate::storage::vector::introspection::VectorIntrospection> {
        self.inner.vector_introspection.get(collection)
    }

    pub fn slow_query_store(&self) -> &Arc<crate::telemetry::slow_query_store::SlowQueryStore> {
        &self.inner.slow_query_store
    }

    pub fn queue_pending_counts(&self) -> Vec<((String, String), u64)> {
        let store = self.inner.db.snapshot().store();
        crate::runtime::impl_queue::pending_counts_by_group(store.as_ref())
            .into_iter()
            .collect()
    }

    pub fn write_gate_arc(&self) -> Arc<crate::runtime::write_gate::WriteGate> {
        Arc::clone(&self.inner.write_gate)
    }

    pub fn lease_lifecycle(&self) -> Option<&Arc<crate::runtime::lease_lifecycle::LeaseLifecycle>> {
        self.inner.lease_lifecycle.get()
    }

    pub fn set_lease_lifecycle(
        &self,
        lifecycle: Arc<crate::runtime::lease_lifecycle::LeaseLifecycle>,
    ) -> Result<(), Arc<crate::runtime::lease_lifecycle::LeaseLifecycle>> {
        self.inner.lease_lifecycle.set(lifecycle)
    }

    pub fn check_batch_size(&self, requested: usize) -> RedDBResult<()> {
        if self.inner.resource_limits.batch_size_exceeded(requested) {
            let max = self.inner.resource_limits.max_batch_size.unwrap_or(0);
            return Err(RedDBError::QuotaExceeded(format!(
                "payload:max_batch_size:{requested}:{max}"
            )));
        }
        Ok(())
    }

    pub fn check_db_size(&self) -> RedDBResult<()> {
        let Some(limit) = self.inner.resource_limits.max_db_size_bytes else {
            return Ok(());
        };
        if limit == 0 {
            return Ok(());
        }
        let db = self.db();
        let Some(path) = db.path() else {
            return Ok(());
        };
        let current = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        if current > limit {
            return Err(RedDBError::QuotaExceeded(format!(
                "storage:max_db_size_bytes:{current}:{limit}"
            )));
        }
        Ok(())
    }

    pub fn graceful_shutdown(
        &self,
        backup_on_shutdown: bool,
    ) -> RedDBResult<crate::runtime::lifecycle::ShutdownReport> {
        if !self.inner.lifecycle.begin_shutdown() {
            return Ok(self.inner.lifecycle.shutdown_report().unwrap_or_default());
        }

        let started_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut report = crate::runtime::lifecycle::ShutdownReport {
            started_at_ms: started_ms,
            ..Default::default()
        };

        self.inner.queue_wait_registry.cancel_all();

        let stop_started = std::time::Instant::now();
        tracing::info!(target: "reddb::lifecycle", phase = "stop_workers", "shutdown phase started");
        self.stop_replica_loop();
        if let Some(background_tasks) = &self.background_tasks {
            background_tasks.shutdown();
        }

        tracing::info!(
            target: "reddb::lifecycle",
            phase = "stop_workers",
            elapsed_ms = stop_started.elapsed().as_millis() as u64,
            "shutdown phase ended"
        );
        self.inner.write_gate.begin_stop();

        let flush_started = std::time::Instant::now();
        tracing::info!(target: "reddb::lifecycle", phase = "local_flush", "shutdown phase started");
        if let Some(repl) = self.primary_replication() {
            repl.flush_dirty_slots();
        }
        let flush_res = self.flush_local_for_shutdown();
        tracing::info!(
            target: "reddb::lifecycle",
            phase = "local_flush",
            elapsed_ms = flush_started.elapsed().as_millis() as u64,
            success = flush_res.is_ok(),
            "shutdown phase ended"
        );
        let mut published_at = None;
        report.flushed_wal = flush_res.is_ok();
        report.final_checkpoint = flush_res.is_ok();
        if let Err(err) = &flush_res {
            tracing::error!(
                target: "reddb::lifecycle",
                error = %err,
                "graceful_shutdown: local flush failed"
            );
        } else if let Err(lease_err) =
            self.assert_remote_write_allowed("shutdown/checkpoint_upload")
        {
            tracing::warn!(
                target: "reddb::serverless::lease",
                error = %lease_err,
                "graceful_shutdown: remote upload skipped — lease not held"
            );
        } else {
            let mut publish = true;
            let before = self.inner.cdc.current_lsn();
            if let Some(archive) = self.serverless_wal_archive() {
                let flush = archive.flush_for_shutdown(self);
                match (&flush.archived_lsn, &flush.error) {
                    (Some(archived_lsn), _) => tracing::info!(
                        target: "reddb::serverless::archive",
                        archived_lsn,
                        "graceful_shutdown: WAL archive flushed and verified"
                    ),
                    (None, error) => tracing::error!(
                        target: "reddb::serverless::archive",
                        error = error.as_deref().unwrap_or("unknown"),
                        "graceful_shutdown: WAL archive flush failed"
                    ),
                }
                publish = flush.generation_needed;
            }
            if !publish {
                tracing::info!(
                    target: "reddb::serverless::archive",
                    "graceful_shutdown: final generation skipped; archived WAL covers every commit"
                );
            } else if let Err(err) = self.publish_remote_snapshot() {
                tracing::error!(
                    target: "reddb::lifecycle",
                    error = %err,
                    "graceful_shutdown: remote upload failed"
                );
            } else {
                published_at = Some(before);
            }
        }

        if backup_on_shutdown && self.inner.db.snapshot().remote_backend.is_some() {
            match self.trigger_backup() {
                Ok(result) => {
                    report.backup_uploaded = result.uploaded;
                }
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::lifecycle",
                        error = %err,
                        "graceful_shutdown: final backup skipped"
                    );
                }
            }
        }

        if let Some(lease) = self.lease_lifecycle() {
            let still_held = lease.is_held();
            if let Some(archive) = self.serverless_wal_archive().filter(|_| still_held) {
                archive.archive_last_writes(self);
            }
            let _ = lease.release();
            match self.serverless_wal_archive() {
                Some(archive) if still_held => archive.note_clean_stop(self),
                Some(_) => {}
                None if published_at == Some(self.inner.cdc.current_lsn()) => {
                    lease.note_clean_stop();
                }
                None => {}
            }
        }
        let completed_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(started_ms);
        report.completed_at_ms = completed_ms;
        report.duration_ms = completed_ms.saturating_sub(started_ms);

        self.inner.lifecycle.finish_shutdown(report.clone());
        Ok(report)
    }

    pub fn quota_bucket(&self) -> &crate::runtime::quota_bucket::QuotaBucket {
        &self.inner.quota_bucket
    }

    pub fn encryption_at_rest_status(&self) -> (&'static str, Option<String>) {
        match crate::crypto::page_encryption::key_from_env() {
            Ok(Some(_)) => (
                "configured_not_active",
                Some(
                    "an encryption key is configured but the pager does not yet \
                     encrypt pages; data on disk is plaintext"
                        .to_string(),
                ),
            ),
            Ok(None) => ("disabled", None),
            Err(err) => ("error", Some(err)),
        }
    }

    pub fn replica_apply_health(&self) -> Option<String> {
        let state = self.config_string("replication.state", "");
        if state.is_empty() {
            None
        } else {
            Some(state)
        }
    }

    pub(crate) fn record_metrics_ingest(
        &self,
        accepted_samples: u64,
        accepted_series: u64,
        rejected_samples: u64,
        rejected_series: u64,
    ) {
        self.inner.metrics_ingest_stats.record(
            accepted_samples,
            accepted_series,
            rejected_samples,
            rejected_series,
        );
    }

    pub(crate) fn record_metrics_cardinality_budget_rejections(&self, rejected_series: u64) {
        self.inner
            .metrics_ingest_stats
            .record_cardinality_budget_rejections(rejected_series);
    }

    pub(crate) fn record_metrics_tenant_activity(
        &self,
        tenant: &str,
        namespace: &str,
        operation: &str,
    ) {
        self.inner
            .metrics_tenant_activity_stats
            .record(tenant, namespace, operation);
    }

    pub(crate) fn metrics_tenant_activity_snapshot(
        &self,
    ) -> Vec<crate::runtime::MetricsTenantActivityStats> {
        self.inner.metrics_tenant_activity_stats.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use crate::runtime::resource_limits::ResourceLimits;
    use crate::{RedDBOptions, RedDBRuntime};

    #[test]
    fn metrics_show_the_disk_and_what_uses_it() {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("data.rdb");
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        for sql in [
            "CREATE TABLE t (id INTEGER)",
            "INSERT INTO t (id) VALUES (1)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let export = reddb_file::layout::physical_export_data_path(&path, "monday");
        std::fs::write(export, [0; 1000]).expect("export");
        std::fs::write(folder.path().join("other.export.monday.rdb"), [0; 9]).expect("other");
        std::fs::write(reddb_file::layout::logical_wal_path(&path), [0; 300]).expect("log");
        let segments = reddb_file::layout::primary_replica_root(&path).join("wal");
        std::fs::create_dir_all(&segments).expect("segments");
        std::fs::write(segments.join("1"), [0; 40]).expect("segment");

        let metrics = crate::server::RedDBServer::new(runtime).handle_metrics();
        let metrics = String::from_utf8(metrics.body.to_vec()).expect("text");
        let value = |name: &str| {
            metrics
                .lines()
                .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
                .unwrap_or_else(|| panic!("{name} is missing in {metrics}"))
                .parse::<u64>()
                .expect("number")
        };
        assert_eq!(value("reddb_disk_used_bytes{kind=\"exports\"}"), 1000);
        assert_eq!(
            value("reddb_disk_used_bytes{kind=\"replication_log\"}"),
            340
        );
        assert!(value("reddb_disk_used_bytes{kind=\"wal\"}") > 0);
        assert_eq!(
            value("reddb_disk_used_bytes{kind=\"data\"}"),
            value("reddb_db_size_bytes")
        );
        assert!(value("reddb_volume_available_bytes") <= value("reddb_volume_total_bytes"));
    }

    #[test]
    fn a_database_above_its_size_limit_answers_507() {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = RedDBRuntime::with_pool_and_limits(
            RedDBOptions::persistent(folder.path().join("data.rdb")),
            crate::runtime::ConnectionPoolConfig::default(),
            ResourceLimits {
                max_db_size_bytes: Some(1),
                ..Default::default()
            },
        )
        .expect("runtime");
        runtime
            .execute_query("CREATE TABLE t (id INTEGER)")
            .expect("table");
        runtime.checkpoint().expect("checkpoint");
        let answer = crate::server::RedDBServer::new(runtime)
            .handle_query(br#"{"query":"INSERT INTO t (id) VALUES (1)"}"#.to_vec());
        let text = String::from_utf8_lossy(&answer.body);
        assert_eq!(answer.status, 507, "{text}");
        assert!(text.contains("max_db_size_bytes"), "{text}");
    }

    #[test]
    fn an_insert_above_the_batch_limit_answers_413() {
        let runtime = RedDBRuntime::with_pool_and_limits(
            RedDBOptions::in_memory(),
            crate::runtime::ConnectionPoolConfig::default(),
            ResourceLimits {
                max_batch_size: Some(2),
                ..Default::default()
            },
        )
        .expect("runtime");
        runtime
            .execute_query("CREATE TABLE t (id INTEGER)")
            .expect("table");
        let server = crate::server::RedDBServer::new(runtime);
        let insert = |rows: &str| {
            let query = format!(r#"{{"query":"INSERT INTO t (id) VALUES {rows}"}}"#);
            server.handle_query(query.into_bytes())
        };
        assert_eq!(insert("(1), (2)").status, 200);
        let answer = insert("(3), (4), (5)");
        let text = String::from_utf8_lossy(&answer.body);
        assert_eq!(answer.status, 413, "{text}");
        assert!(text.contains("max_batch_size"), "{text}");
    }
}
