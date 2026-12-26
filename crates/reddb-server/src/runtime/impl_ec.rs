use crate::ec::config::{EcFieldConfig, EcMode};
use crate::ec::consolidation;
use crate::ec::transactions::{create_transaction, EcOperation};
use crate::{RedDBError, RedDBResult};

use super::RedDBRuntime;

impl RedDBRuntime {
    pub fn ec_add(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
        value: f64,
        source: Option<&str>,
    ) -> RedDBResult<u64> {
        self.ec_mutate(
            collection,
            field,
            target_id,
            value,
            EcOperation::Add,
            source,
        )
    }

    pub fn ec_sub(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
        value: f64,
        source: Option<&str>,
    ) -> RedDBResult<u64> {
        self.ec_mutate(
            collection,
            field,
            target_id,
            value,
            EcOperation::Sub,
            source,
        )
    }

    pub fn ec_set(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
        value: f64,
        source: Option<&str>,
    ) -> RedDBResult<u64> {
        self.ec_mutate(
            collection,
            field,
            target_id,
            value,
            EcOperation::Set,
            source,
        )
    }

    fn ec_mutate(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
        value: f64,
        operation: EcOperation,
        source: Option<&str>,
    ) -> RedDBResult<u64> {
        let config = self.ec_config_or_default(collection, field);
        let tx_collection = config.tx_collection_name();
        let store = self.inner.db.snapshot().store();
        consolidation::counter_row(store.as_ref(), &config, target_id)
            .map_err(RedDBError::Query)?;

        let id = create_transaction(
            store.as_ref(),
            &tx_collection,
            target_id,
            field,
            value,
            operation,
            source,
        )
        .map_err(RedDBError::Internal)?;

        // Sync mode: consolidate immediately
        if config.mode == EcMode::Sync {
            let result = self.ec_consolidate(collection, field, Some(target_id))?;
            if let Some(error) = result.error {
                return Err(RedDBError::Internal(format!(
                    "the amount is saved as transaction {} but not applied yet: {error}",
                    id.raw()
                )));
            }
        }

        Ok(id.raw())
    }

    pub fn ec_consolidate(
        &self,
        collection: &str,
        field: &str,
        target_id: Option<u64>,
    ) -> RedDBResult<consolidation::ConsolidationResult> {
        let config = self.ec_config_or_default(collection, field);
        let result = consolidation::consolidate(
            self.inner.db.snapshot().store().as_ref(),
            &config,
            target_id,
        )
        .map_err(RedDBError::Internal)?;
        if result.records_consolidated > 0 {
            self.invalidate_result_cache_for_table(collection);
        }
        Ok(result)
    }

    pub fn ec_status(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
    ) -> consolidation::EcStatus {
        let config = self.ec_config_or_default(collection, field);
        consolidation::get_ec_status(
            self.inner.db.snapshot().store().as_ref(),
            &config,
            target_id,
        )
    }

    pub fn ec_register_field(&self, config: EcFieldConfig) {
        let _cutover = self.inner.replication_state.swap_cutover_lock.lock();
        self.inner.ec_registry.register(config);
        self.start_ec_worker_if_needed();
    }

    pub(super) fn start_ec_worker_if_needed(&self) {
        let db = self.db();
        if !db.options().read_only
            && db.options().background_work
            && !self.inner.ec_worker.is_running()
            && !self.inner.ec_registry.async_configs().is_empty()
        {
            self.inner
                .ec_worker
                .start(std::sync::Arc::clone(&self.inner.ec_registry), db.store());
        }
    }

    pub fn ec_global_status(&self) -> Vec<crate::ec::consolidation::EcStatus> {
        let configs = self.inner.ec_registry.all_configs();
        let mut statuses = Vec::new();
        for config in configs {
            let tx_collection = config.tx_collection_name();
            let pending = consolidation::pending_for_status(
                self.inner.db.snapshot().store().as_ref(),
                &tx_collection,
                None,
            );
            let total_pending = pending.len() as u64;
            statuses.push(crate::ec::consolidation::EcStatus {
                consolidated: 0.0,
                pending_value: 0.0,
                pending_transactions: total_pending,
                has_pending_set: false,
                field: config.field.clone(),
                collection: config.collection.clone(),
                reducer: config.reducer.as_str().to_string(),
                mode: if config.mode == EcMode::Sync {
                    "sync"
                } else {
                    "async"
                }
                .to_string(),
            });
        }
        statuses
    }

    /// Graceful EC shutdown: consolidate all pending, stop worker, flush.
    /// Call during serverless reclaim or application shutdown.
    pub fn ec_shutdown(&self) -> RedDBResult<u64> {
        let _cutover = self.inner.replication_state.swap_cutover_lock.lock();
        self.inner.ec_worker.stop();

        // Consolidate all async fields
        let configs = self.inner.ec_registry.all_configs();
        let mut total = 0u64;
        for config in configs {
            if let Ok(result) =
                consolidation::consolidate(self.inner.db.snapshot().store().as_ref(), &config, None)
            {
                total += result.transactions_applied;
            }
        }
        Ok(total)
    }

    fn ec_config_or_default(&self, collection: &str, field: &str) -> EcFieldConfig {
        self.inner
            .ec_registry
            .get(collection, field)
            .unwrap_or_else(|| EcFieldConfig::new(collection, field))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ec::config::EcReducer;
    use crate::RedDBOptions;
    use reddb_types::Value;

    #[test]
    fn empty_replacement_removes_only_stored_fields_and_respects_direct_overrides() {
        let registry = crate::ec::config::EcRegistry::new();
        let mut manual = EcFieldConfig::new("wallets", "balance");
        manual.mode = EcMode::Sync;
        manual.reducer = EcReducer::Last;
        registry.register(manual);
        registry.replace_settings(vec![
            EcFieldConfig::new("wallets", "balance"),
            EcFieldConfig::new("wallets", "retired"),
        ]);
        assert_eq!(registry.all_configs().len(), 2);
        assert_eq!(registry.async_configs().len(), 1);
        let empty = crate::storage::unified::store::UnifiedStore::new();
        registry
            .try_load_from_config_store(&empty)
            .expect("empty store");
        assert!(!registry.is_ec_field("wallets", "retired"));
        assert!(registry.async_configs().is_empty());
        let balance = registry.get("wallets", "balance").expect("direct field");
        assert_eq!(balance.mode, EcMode::Sync);
        assert_eq!(balance.reducer, EcReducer::Last);
    }

    #[test]
    fn a_direct_async_field_does_not_enable_disabled_background_work() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory().with_background_work(false))
            .expect("runtime");
        rt.ec_register_field(EcFieldConfig::new("wallets", "balance"));
        assert_eq!(rt.inner.ec_registry.async_configs().len(), 1);
        assert!(!rt.inner.ec_worker.is_running());
    }

    #[test]
    fn counters_restart_with_their_settings_and_apply_each_amount_once() {
        for saved in [true, false] {
            let dir = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(dir.path().join("counters.rdb"))
                .with_bounded_disk_residency(true)
                .with_auto_checkpoint(0);
            let open = || RedDBRuntime::with_options(options.clone()).expect("open");
            let rt = open();
            for sql in [
                r#"SET CONFIG ec.wallets.fields = '["balance", "peak"]'"#,
                "SET CONFIG ec.wallets.balance.mode = 'sync'",
                "SET CONFIG ec.wallets.peak.reducer = 'max'",
                "SET CONFIG ec.wallets.peak.interval_secs = 3600",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            rt.db()
                .store()
                .try_set_config_tree(
                    "ec.wallets.balance.interval_secs",
                    &crate::serde_json::Value::Integer(120),
                )
                .expect("signed interval");
            if saved {
                rt.checkpoint().expect("save settings");
                assert!(rt
                    .db()
                    .store()
                    .get_collection("red.config")
                    .expect("settings")
                    .has_backing());
            }
            drop(rt);
            if saved {
                let read_only = RedDBRuntime::with_options(options.clone().with_read_only(true))
                    .expect("read-only runtime");
                assert!(read_only.inner.ec_registry.is_ec_field("wallets", "peak"));
                assert!(!read_only.inner.ec_worker.is_running());
                read_only.ec_register_field(EcFieldConfig::new("wallets", "manual"));
                assert!(!read_only.inner.ec_worker.is_running());
            }
            let rt = open();
            let registry = &rt.inner.ec_registry;
            let balance = registry
                .get("wallets", "balance")
                .expect("missing counter field after restart");
            assert_eq!(balance.mode, EcMode::Sync);
            assert_eq!(balance.consolidation_interval_secs, 120);
            let peak = registry.get("wallets", "peak").expect("peak");
            assert_eq!(peak.mode, EcMode::Async);
            assert_eq!(peak.reducer, EcReducer::Max);
            assert_eq!(peak.consolidation_interval_secs, 3600);
            assert!(rt.inner.ec_worker.is_running());
            let id = rt
                .db()
                .row(
                    "wallets",
                    vec![("balance", Value::Float(10.0)), ("peak", Value::Float(1.0))],
                )
                .save()
                .expect("wallet")
                .raw();
            rt.ec_add("wallets", "balance", id, 5.0, None).expect("add");
            let balance = rt.ec_status("wallets", "balance", id);
            assert_eq!(
                (balance.consolidated, balance.pending_transactions),
                (15.0, 0)
            );
            rt.ec_add("wallets", "peak", id, 7.0, None).expect("defer");
            rt.checkpoint().expect("save amounts");
            rt.inner.ec_worker.stop();
            drop(rt);
            for _ in 0..2 {
                let rt = open();
                let balance = rt.ec_status("wallets", "balance", id);
                assert_eq!(balance.mode, "sync");
                assert_eq!(
                    (balance.consolidated, balance.pending_transactions),
                    (15.0, 0)
                );
                let result = rt
                    .ec_consolidate("wallets", "balance", Some(id))
                    .expect("repeat");
                assert_eq!((result.transactions_applied, result.errors), (0, 0));
                let peak = rt.ec_status("wallets", "peak", id);
                assert_eq!(peak.reducer, "max");
                assert_eq!((peak.pending_value, peak.pending_transactions), (7.0, 1));
                assert!(rt.inner.ec_worker.is_running());
                rt.inner.ec_worker.stop();
            }
        }
    }
}
