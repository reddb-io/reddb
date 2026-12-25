use super::*;

impl HealthProvider for RedDBRuntime {
    fn health(&self) -> HealthReport {
        self.health_for_caller(self.inner.db.snapshot().health())
    }
}

impl RedDBRuntime {
    /// The report with the names of collections, for the server itself.
    pub(super) fn whole_health(&self) -> HealthReport {
        self.health_with_runtime_diagnostics(self.inner.db.snapshot().health())
    }

    pub(crate) fn health_from_catalog(
        &self,
        catalog: &crate::catalog::CatalogModelSnapshot,
    ) -> HealthReport {
        self.health_for_caller(self.inner.db.snapshot().health_from_catalog(catalog))
    }

    /// Health probes answer anonymous callers too. The state, the issues and
    /// the totals are for everyone; the diagnostics that name collections,
    /// indexes, projections and jobs are for a platform administrator.
    fn health_for_caller(&self, mut report: HealthReport) -> HealthReport {
        self.leave_out_names(&mut report);
        self.health_with_runtime_diagnostics(report)
    }

    pub(super) fn leave_out_names(&self, report: &mut HealthReport) {
        if !self.caller_is_platform_admin() {
            report.diagnostics.retain(|key, _| {
                !key.starts_with("catalog.collection.")
                    && !key.starts_with("catalog.top_attention_")
            });
        }
    }

    fn health_with_runtime_diagnostics(&self, mut report: HealthReport) -> HealthReport {
        // Pool counters need a short observation, not a lock held across
        // catalog inspection and checkpoint publication waits.
        let (active_connections, idle_connections) = {
            let pool = self
                .inner
                .pool
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (pool.active, pool.idle.len())
        };
        let (readiness_for_query, readiness_for_write, readiness_for_repair) = self
            .inner
            .db
            .snapshot()
            .readiness_flags_from_health(&report);
        report = report.with_diagnostic(
            "runtime.mode",
            if self.inner.layout.is_persistent() {
                "persistent"
            } else {
                "in-memory"
            },
        );
        report =
            report.with_diagnostic("runtime.active_connections", active_connections.to_string());
        report = report.with_diagnostic("runtime.idle_connections", idle_connections.to_string());
        report = report.with_diagnostic("readiness_for_query", readiness_for_query.to_string());
        report = report.with_diagnostic("readiness_for_write", readiness_for_write.to_string());
        report = report.with_diagnostic("readiness_for_repair", readiness_for_repair.to_string());
        let db = self.db();
        if let Some(path) = db
            .options()
            .metadata
            .get(crate::api::UNUSED_LOCAL_DATA_METADATA_KEY)
        {
            report = report.with_diagnostic("writer_lease.newer_rows_not_shown", path.clone());
        }
        report.with_diagnostic(
            "runtime.max_connections",
            self.inner.pool_config.max_connections.to_string(),
        )
    }
}

impl RuntimeConnection {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn db(&self) -> Arc<RedDB> {
        self.inner.db.read_noncausal()
    }

    pub fn scan_collection(
        &self,
        collection: &str,
        cursor: Option<ScanCursor>,
        limit: usize,
    ) -> RedDBResult<ScanPage> {
        RedDBRuntime {
            background_tasks: self.background_tasks.clone(),
            inner: Arc::clone(&self.inner),
        }
        .scan_collection(collection, cursor, limit)
    }
}

impl Drop for RuntimeConnection {
    fn drop(&mut self) {
        let runtime = RedDBRuntime {
            background_tasks: self.background_tasks.clone(),
            inner: Arc::clone(&self.inner),
        };
        // Cleanup targets this lease, independently of the dropping thread's
        // current connection. Never recycle a lease whose cleanup failed.
        let reusable = match runtime.rollback_connection(self.id) {
            Ok(_) => true,
            Err(error) => {
                tracing::error!(connection_id = self.id, %error, "connection rollback failed");
                false
            }
        };
        runtime.end_connection(self.id);
        let mut pool = self
            .inner
            .pool
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        pool.active = pool.active.saturating_sub(1);
        if self.uses_pool_slot {
            pool.pooled_active = pool.pooled_active.saturating_sub(1);
        }
        if reusable && pool.idle.len() < self.inner.pool_config.max_idle {
            pool.idle.push(self.id);
        }
        drop(pool);
        // Issue #1245 — record the disconnect after releasing the pool lock.
        self.inner.node_load_telemetry.record_disconnect();
    }
}
