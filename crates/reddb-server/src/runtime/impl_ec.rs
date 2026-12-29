use crate::ec::config::{EcFieldConfig, EcMode};
use crate::ec::consolidation;
use crate::ec::transactions::{self, transaction_row, EcOperation};
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::storage::unified::store::RowPublication;
use crate::storage::{SegmentManager, StoreError, UnifiedEntity, UnifiedStore};
use crate::{RedDBError, RedDBResult};
use std::collections::HashMap;

use super::transactional_replication::{MAX_PENDING_BYTES, MAX_PENDING_RECORDS};
use super::write_gate::WriteKind;
use super::RedDBRuntime;

#[derive(PartialEq)]
struct LogRevision {
    resident: (u64, Vec<(u64, u64)>),
    backing: u64,
    truncations: u64,
    removed: usize,
    rows: usize,
    format: u32,
}

impl LogRevision {
    fn read(store: &UnifiedStore, manager: &SegmentManager) -> Self {
        Self {
            resident: manager.content_revision(),
            backing: manager.backing_revision(),
            truncations: manager.truncations(),
            removed: manager.backing_removed_count(),
            rows: manager.count(),
            format: store.format_version(),
        }
    }
}

#[derive(Default, Clone, Copy)]
struct MarkerSize {
    count: usize,
    bytes: usize,
}

impl MarkerSize {
    fn add(&mut self, bytes: usize) {
        self.count = self.count.saturating_add(1);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

pub(super) struct PendingSizes {
    revision: LogRevision,
    groups: HashMap<u64, MarkerSize>,
}

#[cfg(test)]
thread_local! {
    static SIZED_UPDATES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn update_bytes(mut record: ChangeRecord) -> usize {
    #[cfg(test)]
    SIZED_UPDATES.with(|records| records.set(records.get() + 1));
    record.term = u64::MAX;
    record.timestamp = u64::MAX;
    record.encode().len()
}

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

    pub(crate) fn ec_mutate(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
        value: f64,
        operation: EcOperation,
        source: Option<&str>,
    ) -> RedDBResult<u64> {
        let _cutover = self.inner.replication_state.swap_cutover_lock.read();
        self.check_write(WriteKind::Dml)?;
        let config = self.ec_config_or_default(collection, field);
        let tx_collection = config.tx_collection_name();
        let store = self.inner.db.snapshot().store();
        self.check_counter_publication()?;
        let publication = store.vault_publication_lock.lock();
        let target =
            consolidation::counter_row(&store, &config, target_id).map_err(RedDBError::Query)?;
        let entity = transaction_row(
            &store,
            &tx_collection,
            target_id,
            field,
            value,
            operation,
            source,
        );
        let admitted = if self.primary_replication().is_some() {
            let manager = store.get_or_create_collection(&tx_collection);
            let size = self.check_counter_capacity(&store, &manager, &config, target, &entity)?;
            Some((manager, size))
        } else {
            None
        };
        let id = entity.id;
        let last_lsn = self.publish_counter_rows(
            &store,
            RowPublication {
                inserts: vec![(tx_collection.clone(), entity, None)],
                ..Default::default()
            },
        )?;
        if let Some((manager, size)) = admitted {
            if let Some(log) = self.inner.ec_pending_sizes.lock().get_mut(&tx_collection) {
                log.groups.insert(target_id, size);
                log.revision = LogRevision::read(&store, &manager);
            }
        }
        drop(publication);
        self.send_logged_records(last_lsn)?;

        // Sync mode: consolidate immediately
        if config.mode == EcMode::Sync {
            let result = self.consolidate_counter(&config, Some(target_id))?;
            if let Some(error) = result.error {
                return Err(RedDBError::Internal(format!(
                    "the amount is saved as transaction {} but not applied yet: {error}",
                    id.raw()
                )));
            }
        }

        Ok(id.raw())
    }

    fn check_counter_capacity(
        &self,
        store: &UnifiedStore,
        manager: &SegmentManager,
        config: &EcFieldConfig,
        target: UnifiedEntity,
        candidate: &UnifiedEntity,
    ) -> RedDBResult<MarkerSize> {
        let collection = config.tx_collection_name();
        let target_id = target.id.raw();
        let mut marker = candidate.clone();
        marker.sequence_id = u64::MAX;
        transactions::set_applied(&mut marker, true, true).map_err(RedDBError::Internal)?;
        let mut preview = RowPublication {
            replacements: vec![(collection.clone(), marker, None)],
            ..Default::default()
        };
        consolidation::set_counter_value(&mut preview, store, config, target, config.initial_value)
            .map_err(RedDBError::Internal)?;
        let [marker, balance]: [ChangeRecord; 2] = self
            .counter_records(&preview)?
            .try_into()
            .map_err(|_| RedDBError::Internal("invalid counter preview".into()))?;
        let revision = LogRevision::read(store, manager);
        let mut cacheable = marker.publication.is_none();
        let cached = self
            .inner
            .ec_pending_sizes
            .lock()
            .get(&collection)
            .filter(|log| cacheable && log.revision == revision)
            .map(|log| log.groups.get(&target_id).copied().unwrap_or_default());
        let mut group = if let Some(group) = cached {
            group
        } else {
            let mut groups = HashMap::<u64, MarkerSize>::new();
            for (id, eid) in transactions::pending_ids(manager)? {
                let size = groups.entry(id).or_default();
                if size.count >= MAX_PENDING_RECORDS || size.bytes > MAX_PENDING_BYTES {
                    continue;
                }
                let rows =
                    match transactions::transaction_updates(store, &collection, &[eid], true, true)
                    {
                        Ok(rows) => rows,
                        Err(error) if id == target_id => return Err(RedDBError::Internal(error)),
                        Err(_) => {
                            cacheable = false;
                            continue;
                        }
                    };
                for record in self.counter_records(&rows)? {
                    size.add(update_bytes(record));
                }
            }
            let group = groups.get(&target_id).copied().unwrap_or_default();
            let mut logs = self.inner.ec_pending_sizes.lock();
            if cacheable {
                logs.insert(collection, PendingSizes { revision, groups });
            } else {
                logs.remove(&collection);
            }
            group
        };
        group.add(update_bytes(marker));
        if group.count >= MAX_PENDING_RECORDS
            || group.bytes.saturating_add(update_bytes(balance))
                > super::queue_records::transaction_byte_limit()
        {
            return Err(RedDBError::InvalidOperation(
                "counter amount not saved: the pending group would exceed the replication transaction limit".into(),
            ));
        }
        Ok(group)
    }

    pub fn ec_consolidate(
        &self,
        collection: &str,
        field: &str,
        target_id: Option<u64>,
    ) -> RedDBResult<consolidation::ConsolidationResult> {
        let _cutover = self.inner.replication_state.swap_cutover_lock.read();
        self.check_write(WriteKind::Dml)?;
        let config = self.ec_config_or_default(collection, field);
        self.consolidate_counter(&config, target_id)
    }

    pub(crate) fn ec_consolidate_all(&self) -> RedDBResult<u64> {
        let _cutover = self.inner.replication_state.swap_cutover_lock.read();
        self.check_write(WriteKind::Dml)?;
        self.drain_counters()
    }

    fn drain_counters(&self) -> RedDBResult<u64> {
        consolidation::consolidate_all_with(self.inner.ec_registry.all_configs(), |config| {
            self.consolidate_counter(config, None)
                .map_err(|error| error.to_string())
        })
        .map_err(RedDBError::Internal)
    }

    fn consolidate_counter(
        &self,
        config: &EcFieldConfig,
        target_id: Option<u64>,
    ) -> RedDBResult<consolidation::ConsolidationResult> {
        self.check_counter_publication()?;
        let store = self.inner.db.snapshot().store();
        let publication = store.vault_publication_lock.lock();
        let collection = config.tx_collection_name();
        let manager = store.get_collection(&collection);
        let before = manager.as_ref().map(|m| LogRevision::read(&store, m));
        let mut last_lsn = 0;
        let result = consolidation::consolidate_with(&store, config, target_id, |rows| {
            last_lsn = self
                .publish_counter_rows(&store, rows)
                .map_err(|e| e.to_string())?;
            Ok(())
        })
        .map_err(RedDBError::Internal)?;
        if result.errors == 0 && result.transactions_applied != 0 {
            if let Some(manager) = manager {
                let mut logs = self.inner.ec_pending_sizes.lock();
                if let Some(log) = logs
                    .get_mut(&collection)
                    .filter(|log| before.as_ref() == Some(&log.revision))
                {
                    if let Some(id) = target_id {
                        log.groups.remove(&id);
                    } else {
                        log.groups = HashMap::new();
                    }
                    log.revision = LogRevision::read(&store, &manager);
                }
            }
        }
        drop(publication);
        self.send_logged_records(last_lsn)?;
        Ok(result)
    }

    fn check_counter_publication(&self) -> RedDBResult<()> {
        if self.current_xid().is_some() || UnifiedStore::deferred_store_wal_capture_active() {
            return Err(RedDBError::InvalidOperation(
                "counter writes require an independent publication".into(),
            ));
        }
        Ok(())
    }

    fn counter_records(&self, rows: &RowPublication) -> RedDBResult<Vec<ChangeRecord>> {
        let mut records = Vec::with_capacity(rows.inserts.len() + rows.replacements.len());
        for (operation, items) in [
            (ChangeOperation::Insert, &rows.inserts),
            (ChangeOperation::Update, &rows.replacements),
        ] {
            for (collection, entity, metadata) in items {
                let mut record = self.prebuilt_record(
                    0,
                    operation,
                    collection,
                    entity,
                    "row",
                    metadata.as_ref(),
                    &[],
                )?;
                self.capture_publication(&mut record);
                records.push(record);
            }
        }
        Ok(records)
    }

    fn publish_counter_rows(&self, store: &UnifiedStore, rows: RowPublication) -> RedDBResult<u64> {
        let count = rows.inserts.len() + rows.replacements.len();
        let statement = self.statement_records(count);
        if statement.is_none() && self.primary_replication().is_some() {
            return Err(RedDBError::InvalidOperation(
                "cannot publish counter rows without replication records".into(),
            ));
        }
        let mut changes = Vec::with_capacity(count);
        for (operation, items) in [
            (ChangeOperation::Insert, &rows.inserts),
            (ChangeOperation::Update, &rows.replacements),
        ] {
            for (collection, entity, _) in items {
                changes.push((operation, collection.clone(), entity.logical_id()));
            }
        }
        let mut last_lsn = 0;
        if statement.is_some() {
            let records = super::queue_records::join(self.counter_records(&rows)?);
            if records.len() != 1 {
                return Err(RedDBError::InvalidOperation(
                    "counter consolidation exceeds the replication transaction limit. Amounts remain pending".into(),
                ));
            }
            store.publish_rows_with_outbox(rows, |actions| {
                last_lsn = UnifiedStore::without_deferred_fsyncs(|| {
                    let logged = self.log_rows_and_records(actions, records, 0)?;
                    self.finish_logged_records(logged)
                })
                .map_err(|e| StoreError::Internal(e.to_string()))?;
                Ok(())
            })?;
        } else {
            store.publish_rows(rows)?;
        }
        let mut previous = None;
        for (operation, collection, id) in &changes {
            self.inner.cdc.emit(*operation, collection, id.raw(), "row");
            if previous != Some(collection) {
                self.invalidate_result_cache_for_table(collection);
                previous = Some(collection);
            }
        }
        Ok(last_lsn)
    }

    pub fn ec_status(
        &self,
        collection: &str,
        field: &str,
        target_id: u64,
    ) -> consolidation::EcStatus {
        let _cutover = self.inner.replication_state.swap_cutover_lock.read();
        let config = self.ec_config_or_default(collection, field);
        consolidation::get_ec_status(
            self.inner.db.snapshot().store().as_ref(),
            &config,
            target_id,
        )
    }

    pub fn ec_register_field(&self, config: EcFieldConfig) {
        let cutover = self.inner.replication_state.swap_cutover_lock.write();
        self.inner.ec_registry.register(config);
        self.start_ec_worker_if_needed(&cutover);
    }

    pub(super) fn start_ec_worker_if_needed(
        &self,
        _cutover: &parking_lot::RwLockWriteGuard<'_, ()>,
    ) {
        let db = self.db();
        if !self.is_replica()
            && !db.options().read_only
            && db.options().background_work
            && !self.inner.ec_worker.is_running()
            && !self.inner.ec_registry.async_configs().is_empty()
        {
            let gate = self.write_gate_arc();
            self.start_counter_worker(move || gate.check(WriteKind::Dml).is_ok());
        }
    }

    fn start_counter_worker(&self, can_write: impl Fn() -> bool + Send + 'static) {
        let runtime = super::WeakRuntime(std::sync::Arc::downgrade(&self.inner));
        self.inner
            .ec_worker
            .start_when(self.inner.ec_registry.clone(), can_write, move |config| {
                let runtime = runtime.upgrade().ok_or("counter runtime stopped")?;
                runtime
                    .consolidate_counter(config, None)
                    .map_err(|e| e.to_string())
            });
    }

    pub fn ec_global_status(&self) -> Vec<crate::ec::consolidation::EcStatus> {
        let _cutover = self.inner.replication_state.swap_cutover_lock.read();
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
        let _cutover = self.inner.replication_state.swap_cutover_lock.write();
        self.inner.ec_worker.stop();
        if self.write_gate().is_read_only() {
            return Ok(0);
        }
        self.check_write(WriteKind::Maintenance)?;

        self.drain_counters()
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
    fn demotion_drains_an_admitted_counter_before_publishing_the_replica_role() {
        use crate::replication::{ReplicationConfig, ReplicationRole};
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(ReplicationConfig::primary())
                .with_replica_loop_enabled(false),
        )
        .expect("primary");
        let id = rt
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet")
            .raw();
        rt.ec_add("wallets", "balance", id, 7.0, None)
            .expect("pending amount");

        let worker = &rt.inner.ec_worker;
        let registry = rt.inner.ec_registry.clone();
        registry.register(EcFieldConfig::new("wallets", "balance"));
        let gate = rt.write_gate_arc();
        let timeout = Duration::from_secs(5);
        let (admit, admitted) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        rt.start_counter_worker(move || {
            gate.check(WriteKind::Dml).expect("admit worker");
            admit.send(()).expect("signal admission");
            paused.recv_timeout(timeout).expect("resume consolidation");
            true
        });
        worker.wake_for_test();
        admitted.recv_timeout(timeout).expect("worker admitted");

        std::thread::scope(|scope| {
            let demotion = scope.spawn(|| rt.demote_to_replica_in_process("127.0.0.1:1".into(), 2));
            let deadline = Instant::now() + timeout;
            while worker.is_running() {
                assert!(
                    Instant::now() < deadline,
                    "demotion did not stop the worker"
                );
                std::thread::yield_now();
            }
            let role = rt.replication_role();
            let replica = rt.is_replica();
            let read_only = rt.write_gate().is_read_only();
            let admission = rt.write_gate().check(WriteKind::Dml);
            resume.send(()).expect("release admitted worker");
            demotion.join().expect("demotion thread").expect("demote");
            assert_eq!(role, ReplicationRole::Primary);
            assert!(!replica);
            assert!(read_only);
            assert!(matches!(admission, Err(RedDBError::ReadOnly(_))));
        });
        assert!(rt.is_replica());
        assert!(!worker.is_running());
        let status = rt.ec_status("wallets", "balance", id);
        assert_eq!(
            (status.consolidated, status.pending_transactions),
            (17.0, 0)
        );
    }

    #[test]
    fn a_demoted_counter_waits_for_promotion_and_uses_the_replayed_reducer() {
        use crate::replication::cdc::ChangeRecord;
        use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
        use crate::replication::ReplicationConfig;
        use crate::storage::EntityId;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(dir.path().join("roles.rdb"))
            .with_bounded_disk_residency(false)
            .with_replica_loop_enabled(false)
            .with_auto_checkpoint(0);
        {
            let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
            for sql in [
                r#"SET CONFIG ec.wallets.fields = '["balance"]'"#,
                "SET CONFIG ec.wallets.balance.interval_secs = 3600",
                "SET CONFIG ec.wallets.balance.reducer = 'max'",
            ] {
                seed.execute_query(sql).expect(sql);
            }
            seed.checkpoint().expect("save");
        }
        let rt = RedDBRuntime::with_options(options.with_replication(ReplicationConfig::primary()))
            .expect("primary");
        let worker = &rt.inner.ec_worker;
        assert!(worker.is_running());
        let id = rt
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet")
            .raw();
        let tx = rt.ec_add("wallets", "balance", id, 7.0, None).expect("add");
        let log = EcFieldConfig::new("wallets", "balance").tx_collection_name();
        let applied = || {
            let entity = rt
                .db()
                .store()
                .get(&log, EntityId::new(tx))
                .expect("amount");
            entity
                .data
                .as_row()
                .expect("row")
                .get_field("applied")
                .cloned()
        };
        assert_eq!(rt.ec_status("wallets", "balance", id).reducer, "max");
        rt.demote_to_replica_in_process("127.0.0.1:1".into(), 2)
            .expect("demote");
        assert!(!worker.is_running());
        rt.ec_register_field(EcFieldConfig::new("wallets", "manual"));
        assert!(!worker.is_running());
        assert!(matches!(
            rt.ec_add("wallets", "balance", id, 5.0, None),
            Err(RedDBError::ReadOnly(_))
        ));
        assert!(matches!(
            rt.ec_consolidate("wallets", "balance", Some(id)),
            Err(RedDBError::ReadOnly(_))
        ));
        let db = rt.db();
        assert!(db
            .ec_add("wallets", "balance", EntityId::new(id), 5.0)
            .is_err());
        assert!(db
            .ec_sub("wallets", "balance", EntityId::new(id), 2.0)
            .is_err());
        assert!(db
            .ec_set("wallets", "balance", EntityId::new(id), 0.0)
            .is_err());
        assert!(db.ec_consolidate("wallets", "balance", Some(id)).is_err());
        assert!(db.ec_consolidate_all().is_err());
        assert_eq!(applied(), Some(Value::Boolean(false)));
        assert_eq!(
            db.ec_status("wallets", "balance", id).pending_transactions,
            1
        );
        drop(db);
        assert_eq!(rt.ec_shutdown().expect("stop on replica"), 0);
        let mut upstream = ReplicationConfig::primary();
        upstream.term = 2;
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("primary.rdb")).with_replication(upstream),
        )
        .expect("new primary");
        let after = primary.primary_logical_head_lsn();
        primary
            .execute_query("SET CONFIG ec.wallets.balance.reducer = 'sum'")
            .expect("change reducer");
        let applier = LogicalChangeApplier::new(after);
        let replication = primary.primary_replication().expect("primary log");
        for (_, bytes) in replication.wal_buffer.read_since(after, usize::MAX) {
            let change = ChangeRecord::decode(&bytes).expect("record");
            applier
                .apply(&rt.db(), &change, ApplyMode::Replica)
                .expect("replay");
        }
        assert!(applier.last_applied_lsn() > after);
        let before = rt.ec_status("wallets", "balance", id);
        assert_eq!(before.reducer, "sum");
        assert!(rt.inner.ec_registry.is_ec_field("wallets", "manual"));
        assert!(!worker.is_running());
        assert_eq!(
            (before.consolidated, before.pending_transactions),
            (10.0, 1)
        );
        assert_eq!(applied(), Some(Value::Boolean(false)));

        rt.promote_to_primary_in_process("replica-a", 3, applier.last_applied_lsn())
            .expect("promote");
        assert_eq!(rt.ec_status("wallets", "balance", id).reducer, "sum");
        assert!(worker.is_running());
        worker.wake_for_test();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let status = rt.ec_status("wallets", "balance", id);
            if (status.consolidated, status.pending_transactions) == (17.0, 0) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "worker did not apply {tx}: {status:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(applied(), Some(Value::Boolean(true)));
        assert_eq!(rt.ec_shutdown().expect("stop on primary"), 0);
        assert_eq!(rt.ec_status("wallets", "balance", id).consolidated, 17.0);
    }

    #[test]
    fn embedded_counter_calls_use_the_owner_registry_and_replication_log() {
        use crate::replication::cdc::ChangeRecord;
        use crate::replication::ReplicationConfig;

        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(ReplicationConfig::primary())
                .with_replica_loop_enabled(false)
                .with_background_work(false),
        )
        .expect("primary");
        let db = rt.db();
        let id = db
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet");
        let mut config = EcFieldConfig::new("wallets", "balance");
        config.reducer = EcReducer::Max;
        db.ec_register(config);
        assert_eq!(rt.ec_status("wallets", "balance", id.raw()).reducer, "max");
        let primary = rt.primary_replication().expect("log");
        primary.sync_durable_projections().expect("sync wallet");
        let before = rt.primary_logical_head_lsn();
        let tx = db.ec_add("wallets", "balance", id, 7.0).expect("amount");
        assert_eq!(db.ec_consolidate_all().expect("apply"), 1);
        assert_eq!(
            db.ec_consolidate("wallets", "balance", Some(id.raw()))
                .expect("repeat")
                .transactions_applied,
            0
        );
        let status = db.ec_status("wallets", "balance", id.raw());
        assert_eq!(
            (status.consolidated, status.pending_transactions),
            (10.0, 0)
        );
        primary.sync_durable_projections().expect("sync");
        let records = primary.wal_buffer.read_since(before, usize::MAX);
        assert_eq!(records.len(), 2);
        let add = ChangeRecord::decode(&records[0].1).expect("insert");
        assert_eq!(
            (add.operation, add.entity_id),
            (ChangeOperation::Insert, tx.raw())
        );
        let update = ChangeRecord::decode(&records[1].1).expect("consolidation");
        assert_eq!(update.operation, ChangeOperation::Transaction);
        assert_eq!(update.refresh_records.expect("members").len(), 2);
        drop(primary);
        drop(rt);
        assert!(db.ec_add("wallets", "balance", id, 1.0).is_err());
        assert!(db
            .ec_consolidate("wallets", "balance", Some(id.raw()))
            .is_err());
    }

    fn replication_options(path: &std::path::Path) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_storage_profile(
                crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("paged replication profile")
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_memory_budget(64 * 1024 * 1024)
            .with_auto_checkpoint(0)
            .with_replica_loop_enabled(false)
    }

    fn open_cold(options: RedDBOptions) -> RedDBRuntime {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("cold database")
    }

    fn counter_source(bytes: usize) -> String {
        let mut state = 0x12345678u32;
        (0..bytes)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                char::from(b' ' + (state % 95) as u8)
            })
            .collect()
    }

    #[test]
    fn oversized_standalone_counter_reports_pending_amounts_on_primary_shutdown() {
        use crate::replication::ReplicationConfig;

        let dir = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(dir.path().join("standalone.rdb"))
            .with_bounded_disk_residency(false)
            .with_background_work(false)
            .with_auto_checkpoint(0)
            .with_replica_loop_enabled(false);
        let seed = RedDBRuntime::with_options(options.clone()).expect("standalone");
        assert!(seed.primary_replication().is_none());
        for sql in [
            r#"SET CONFIG ec.wallets.fields = '["balance"]'"#,
            "SET CONFIG ec.wallets.balance.reducer = 'average'",
        ] {
            seed.execute_query(sql).expect(sql);
        }
        let id = seed
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet")
            .raw();
        let source = counter_source(960 * 1024);
        let amounts = [2.0, 5.0, 11.0].map(|value| {
            seed.ec_add("wallets", "balance", id, value, Some(&source))
                .expect("amount")
        });
        seed.checkpoint().expect("pending snapshot");
        drop(seed);

        let options = options.with_replication(ReplicationConfig::primary());
        let log = EcFieldConfig::new("wallets", "balance").tx_collection_name();
        for _ in 0..2 {
            let rt = RedDBRuntime::with_options(options.clone()).expect("primary");
            assert_eq!(rt.ec_status("wallets", "balance", id).reducer, "average");
            for _ in 0..2 {
                let error = rt
                    .ec_shutdown()
                    .expect_err("oversized group must be reported")
                    .to_string();
                assert!(
                    error.contains(&format!("wallets.balance for row {id} (3 pending)")),
                    "{error}"
                );
                assert!(error.contains("replication transaction limit"), "{error}");
                let status = rt.ec_status("wallets", "balance", id);
                assert_eq!(
                    (status.consolidated, status.pending_transactions),
                    (10.0, 3)
                );
                let pending =
                    transactions::query_pending_transactions(&rt.db().store(), &log, Some(id))
                        .expect("markers");
                assert_eq!(
                    pending.iter().map(|(eid, _)| eid.raw()).collect::<Vec<_>>(),
                    amounts
                );
                assert!(pending
                    .iter()
                    .all(|(_, tx)| tx.source.as_deref() == Some(source.as_str())));
            }
            rt.checkpoint().expect("preserve pending amounts");
        }
    }

    #[test]
    fn failed_counter_publications_recover_capacity_and_retry_after_restart() {
        use crate::replication::ReplicationConfig;
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().expect("directory");
        let options = replication_options(&dir.path().join("failed.rdb"))
            .with_replication(ReplicationConfig::primary())
            .with_background_work(false);
        let open = || {
            let rt = RedDBRuntime::with_options(options.clone()).expect("primary");
            rt.ec_register_field(EcFieldConfig::new("wallets", "balance"));
            rt
        };
        let rt = open();
        let id = rt
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet")
            .raw();
        let source = counter_source(960 * 1024);
        let add = |value| rt.ec_add("wallets", "balance", id, value, Some(&source));
        add(3.0).expect("first");
        let store = rt.db().store();
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        let error = add(4.0).expect_err("failed admission").to_string();
        assert!(
            error.contains("injected row publication failure"),
            "{error}"
        );
        add(4.0).expect("retry");
        assert!(matches!(add(9.0), Err(RedDBError::InvalidOperation(_))));
        store
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
        let error = rt.ec_shutdown().expect_err("failed drain").to_string();
        assert!(
            error.contains("injected row publication failure"),
            "{error}"
        );
        let status = rt.ec_status("wallets", "balance", id);
        assert_eq!(
            (status.consolidated, status.pending_transactions),
            (10.0, 2)
        );
        drop(store);
        rt.checkpoint().expect("save rollback");
        drop(rt);

        for count in [2, 0] {
            let rt = open();
            assert_eq!(rt.ec_shutdown().expect("retry drain"), count);
            let status = rt.ec_status("wallets", "balance", id);
            assert_eq!(
                (status.consolidated, status.pending_transactions),
                (17.0, 0)
            );
            rt.checkpoint().expect("save applied amounts");
        }
    }

    #[test]
    fn counter_admission_sizes_only_new_rows_after_one_history_scan() {
        use crate::ec::transactions::PENDING_ROWS_VISITED;
        use crate::replication::ReplicationConfig;

        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(ReplicationConfig::primary())
                .with_replica_loop_enabled(false)
                .with_background_work(false)
                .with_auto_checkpoint(0),
        )
        .expect("primary");
        let wallets = [10.0, 20.0].map(|balance| {
            rt.db()
                .row("wallets", vec![("balance", Value::Float(balance))])
                .save()
                .expect("wallet")
                .raw()
        });
        let add = |i: usize| {
            rt.ec_add("wallets", "balance", wallets[i % 2], 1.0, None)
                .expect("amount")
        };
        for i in 0..100 {
            add(i);
        }
        assert_eq!(
            rt.ec_consolidate("wallets", "balance", None)
                .expect("history")
                .transactions_applied,
            100
        );
        let log = EcFieldConfig::new("wallets", "balance").tx_collection_name();
        transactions::create_transaction(
            &rt.db().store(),
            &log,
            wallets[0],
            "balance",
            1.0,
            EcOperation::Add,
            None,
        )
        .expect("amount outside the runtime");
        PENDING_ROWS_VISITED.with(|rows| rows.set(0));
        SIZED_UPDATES.with(|records| records.set(0));
        for i in 0..100 {
            add(i);
        }
        PENDING_ROWS_VISITED.with(|rows| assert_eq!(rows.get(), 101));
        SIZED_UPDATES.with(|records| assert_eq!(records.get(), 201));
        assert_eq!(
            rt.ec_consolidate("wallets", "balance", None)
                .expect("apply")
                .transactions_applied,
            101
        );
        for (id, balance) in wallets.into_iter().zip([111.0, 120.0]) {
            let status = rt.ec_status("wallets", "balance", id);
            assert_eq!(
                (status.consolidated, status.pending_transactions),
                (balance, 0)
            );
        }
    }

    #[test]
    fn replicated_counter_bounds_admission_and_drains_acknowledged_amounts_after_restart() {
        use crate::replication::ReplicationConfig;
        use crate::storage::EntityId;

        let dir = tempfile::tempdir().expect("directory");
        let options = replication_options(&dir.path().join("bounded.rdb"))
            .with_replication(ReplicationConfig::primary())
            .with_background_work(false);
        let open = || RedDBRuntime::with_options(options.clone()).expect("primary");
        let rt = open();
        let id = rt
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet")
            .raw();
        let source = counter_source(960 * 1024);
        let mut accepted = Vec::new();
        for value in 1..=6 {
            let add = || rt.ec_add("wallets", "balance", id, value as f64, Some(&source));
            if value == 3 || value == 5 {
                let primary = rt.primary_replication().expect("log");
                primary
                    .sync_durable_projections()
                    .expect("sync accepted amounts");
                let before = rt.primary_logical_head_lsn();
                assert!(
                    matches!(add(), Err(RedDBError::InvalidOperation(error)) if error.contains("not saved"))
                );
                primary
                    .sync_durable_projections()
                    .expect("sync after refusal");
                assert_eq!(rt.primary_logical_head_lsn(), before);
                assert_eq!(
                    rt.ec_status("wallets", "balance", id).pending_transactions,
                    2
                );
                let result = rt
                    .ec_consolidate("wallets", "balance", Some(id))
                    .expect("make room");
                assert_eq!((result.transactions_applied, result.errors), (2, 0));
            }
            accepted.push(add().expect("accepted"));
        }
        assert!(source.len() * accepted.len() > 4 * 1024 * 1024);
        rt.checkpoint().expect("save pending amounts");
        drop(rt);

        let log = EcFieldConfig::new("wallets", "balance").tx_collection_name();
        for first in [true, false] {
            let rt = open();
            let before = rt.ec_status("wallets", "balance", id);
            let expected = if first { (20.0, 2) } else { (31.0, 0) };
            assert_eq!((before.consolidated, before.pending_transactions), expected);
            let result = rt
                .ec_consolidate("wallets", "balance", None)
                .expect("apply");
            assert_eq!(
                (result.transactions_applied, result.errors),
                (if first { 2 } else { 0 }, 0)
            );
            let after = rt.ec_status("wallets", "balance", id);
            assert_eq!((after.consolidated, after.pending_transactions), (31.0, 0));
            for &tx in &accepted {
                let marker = rt
                    .db()
                    .store()
                    .try_get(&log, EntityId::new(tx), usize::MAX)
                    .expect("read marker")
                    .expect("amount");
                let row = marker.data.as_row().expect("row");
                assert_eq!(row.get_field("applied"), Some(&Value::Boolean(true)));
                assert!(
                    matches!(row.get_field("source"), Some(Value::Text(text)) if text.as_ref() == source.as_str())
                );
            }
            rt.checkpoint().expect("save applied amounts");
        }
    }

    #[test]
    fn replication_limit_does_not_split_ordered_reductions() {
        use crate::replication::ReplicationConfig;
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(ReplicationConfig::primary())
                .with_replica_loop_enabled(false)
                .with_background_work(false),
        )
        .expect("primary");
        let source = counter_source(960 * 1024);
        for (reducer, first, second, expected) in [
            (EcReducer::Average, 2.0, 10.0, 6.0),
            (EcReducer::Min, 0.0, 7.0, 0.0),
            (EcReducer::Last, 9.0, 3.0, 3.0),
        ] {
            let id = rt
                .db()
                .row("wallets", vec![("balance", Value::Float(10.0))])
                .save()
                .expect("wallet")
                .raw();
            let mut config = EcFieldConfig::new("wallets", "balance");
            config.reducer = reducer;
            rt.ec_register_field(config);
            for amount in [first, second] {
                rt.ec_add("wallets", "balance", id, amount, Some(&source))
                    .expect("admit");
            }
            assert!(matches!(
                rt.ec_set("wallets", "balance", id, 99.0, Some(&source)),
                Err(RedDBError::InvalidOperation(_))
            ));
            let before = rt.ec_status("wallets", "balance", id);
            assert_eq!(
                (before.consolidated, before.pending_transactions),
                (10.0, 2)
            );
            let result = rt
                .ec_consolidate("wallets", "balance", Some(id))
                .expect("apply");
            assert_eq!((result.transactions_applied, result.errors), (2, 0));
            assert_eq!(
                rt.ec_status("wallets", "balance", id).consolidated,
                expected
            );
        }
        let id = rt
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet")
            .raw();
        assert!(matches!(
            rt.ec_add(
                "wallets",
                "balance",
                id,
                1.0,
                Some(&counter_source(3 * 1024 * 1024))
            ),
            Err(RedDBError::InvalidOperation(_))
        ));
        assert_eq!(
            rt.ec_status("wallets", "balance", id).pending_transactions,
            0
        );
    }

    #[test]
    fn cold_replica_promotes_and_publishes_one_counter_transaction() {
        use crate::replication::cdc::ChangeRecord;
        use crate::replication::logical::{ApplyMode, ApplyOutcome, LogicalChangeApplier};
        use crate::replication::ReplicationConfig;
        use crate::storage::EntityId;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("replica.rdb");
        let original = RedDBRuntime::with_options(
            replication_options(&dir.path().join("primary.rdb"))
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("original primary");
        for sql in [
            r#"SET CONFIG ec.wallets.fields = '["balance"]'"#,
            "SET CONFIG ec.wallets.balance.interval_secs = 3600",
        ] {
            original.execute_query(sql).expect(sql);
        }
        let id = original
            .db()
            .row("wallets", vec![("balance", Value::Float(10.0))])
            .save()
            .expect("wallet");
        let backup = original
            .create_primary_replica_basebackup(64 * 1024)
            .expect("base backup")
            .expect("persistent primary");
        let plan = original.primary_replica_file_plan().expect("replica files");
        original
            .materialize_primary_replica_basebackup_snapshot(&backup, plan.basebackup_dir(), &path)
            .expect("replica snapshot");
        let replica_options =
            replication_options(&path).with_replication(ReplicationConfig::replica("127.0.0.1:1"));
        let replica = RedDBRuntime::with_options(replica_options.clone()).expect("replica");
        let one_change = |rt: &RedDBRuntime, after| {
            let primary = rt.primary_replication().expect("primary log");
            primary.sync_durable_projections().expect("sync log");
            let records = primary.wal_buffer.read_since(after, usize::MAX);
            assert_eq!(records.len(), 1);
            ChangeRecord::decode(&records[0].1).expect("change record")
        };
        let base = original.primary_logical_head_lsn();
        let tx = original
            .ec_add("wallets", "balance", id.raw(), 7.0, None)
            .expect("add");
        let log = EcFieldConfig::new("wallets", "balance").tx_collection_name();
        let add = one_change(&original, base);
        assert_eq!(add.operation, ChangeOperation::Insert);
        assert_eq!((&add.collection, add.entity_id), (&log, tx));
        let replay = LogicalChangeApplier::new(base);
        replay
            .apply(&replica.db(), &add, ApplyMode::Replica)
            .expect("replay amount");
        replica.checkpoint().expect("checkpoint pending amount");
        drop(replica);
        original
            .demote_to_replica_in_process("127.0.0.1:1".into(), 2)
            .expect("demote");

        let replica = open_cold(replica_options);
        assert!(!replica.inner.ec_worker.is_running());
        let wallets = replica
            .db()
            .store()
            .get_collection("wallets")
            .expect("wallets");
        assert!(wallets.has_backing() && wallets.get(id).is_none());
        let check = |rt: &RedDBRuntime, expected, applied| {
            let status = rt.ec_status("wallets", "balance", id.raw());
            assert_eq!((status.consolidated, status.pending_transactions), expected);
            let marker = rt
                .db()
                .store()
                .try_get(&log, EntityId::new(tx), usize::MAX)
                .expect("read marker")
                .expect("marker");
            assert_eq!(
                marker.data.as_row().expect("row").get_field("applied"),
                Some(&Value::Boolean(applied))
            );
        };
        check(&replica, (10.0, 1), false);
        replica
            .promote_to_primary_in_process("replica-a", 2, replay.last_applied_lsn())
            .expect("promote");
        assert!(wallets.has_backing() && wallets.get(id).is_none());
        drop(wallets);
        let before = replica.primary_logical_head_lsn();
        replica.inner.ec_worker.wake_for_test();
        let deadline = Instant::now() + Duration::from_secs(5);
        while replica
            .ec_status("wallets", "balance", id.raw())
            .pending_transactions
            != 0
        {
            assert!(Instant::now() < deadline, "amount was not applied");
            std::thread::sleep(Duration::from_millis(10));
        }
        replica.inner.ec_worker.stop();
        check(&replica, (17.0, 0), true);
        let update = one_change(&replica, before);
        assert_eq!(update.operation, ChangeOperation::Transaction);
        let members = update.refresh_records.as_ref().expect("transaction");
        assert_eq!(members.len(), 2);
        for (collection, entity_id) in [(log.as_str(), tx), ("wallets", id.raw())] {
            assert!(members.iter().any(|bytes| {
                let member = ChangeRecord::decode(bytes).expect("counter transaction member");
                member.operation == ChangeOperation::Update
                    && member.collection == collection
                    && member.entity_id == entity_id
            }));
        }
        let replay = LogicalChangeApplier::new(before);
        for expected in [ApplyOutcome::Applied, ApplyOutcome::Idempotent] {
            let outcome = replay
                .apply(&original.db(), &update, ApplyMode::Replica)
                .expect("replay consolidation");
            assert_eq!(outcome, expected);
            check(&original, (17.0, 0), true);
        }
        drop(replica);
        for _ in 0..2 {
            let owner = open_cold(
                replication_options(&path)
                    .with_replication(ReplicationConfig::primary().with_term(2)),
            );
            check(&owner, (17.0, 0), true);
            assert_eq!(owner.ec_shutdown().expect("drain"), 0);
            check(&owner, (17.0, 0), true);
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn cold_counter_recovers_both_sides_of_the_outbox_commit() {
        use crate::replication::cdc::ChangeRecord;
        use crate::replication::ReplicationConfig;
        use crate::runtime::transactional_replication::TEST_REPLICATION_CRASH_AT;
        use std::path::Path;
        const CHILD: &str = "REDDB_EC_CRASH_CHILD";
        const POINT: &str = "REDDB_EC_CRASH_AT";
        let open = |path: &Path| {
            open_cold(
                replication_options(path)
                    .with_replication(ReplicationConfig::primary())
                    .with_background_work(false),
            )
        };
        if let Some(path) = std::env::var_os(CHILD) {
            use std::io::Write;
            let rt = open(Path::new(&path));
            let wallets = rt.db().store().get_collection("wallets").expect("wallets");
            assert!(wallets.has_backing() && wallets.query_all(|_| true).is_empty());
            let point = std::env::var(POINT).expect("counter crash point");
            println!("starting counter consolidation: {point}");
            std::io::stdout().flush().expect("signal parent");
            TEST_REPLICATION_CRASH_AT.set(Some(point));
            let result = rt.ec_consolidate("wallets", "balance", None);
            TEST_REPLICATION_CRASH_AT.set(None);
            panic!("missed crash point: {result:?}");
        }
        for (point, committed) in [("before_wal", false), ("after_wal", true)] {
            let dir = tempfile::tempdir().expect("directory");
            let path = dir.path().join("crash.rdb");
            let rt = open(&path);
            let id = rt
                .db()
                .row("wallets", vec![("balance", Value::Float(10.0))])
                .save()
                .expect("wallet")
                .raw();
            let tx = rt.ec_add("wallets", "balance", id, 7.0, None).expect("add");
            let markers = EcFieldConfig::new("wallets", "balance").tx_collection_name();
            rt.checkpoint().expect("checkpoint pending");
            rt.primary_replication()
                .expect("primary")
                .sync_durable_projections()
                .expect("sync pending amount");
            let base = rt.primary_logical_head_lsn();
            drop(rt);
            let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "runtime::impl_ec::tests::cold_counter_recovers_both_sides_of_the_outbox_commit",
                    "--nocapture",
                ])
                .env(CHILD, &path)
                .env(POINT, point)
                .env_remove("REDDB_TRANSACTION_REPLICATION_CRASH_AT")
                .output().expect("child");
            assert_eq!(child.status.code(), Some(173), "{point}: {child:?}");
            assert!(
                String::from_utf8_lossy(&child.stdout)
                    .contains(&format!("starting counter consolidation: {point}")),
                "{point}: {child:?}"
            );
            let mut consolidation_lsn = None;
            for first in [true, false] {
                let rt = open(&path);
                let pending = first && !committed;
                let marker = rt
                    .db()
                    .store()
                    .try_get(&markers, crate::storage::EntityId::new(tx), usize::MAX)
                    .expect("read marker")
                    .expect("marker survived crash");
                assert_eq!(
                    marker.data.as_row().expect("row").get_field("applied"),
                    Some(&Value::Boolean(!pending))
                );
                let status = rt.ec_status("wallets", "balance", id);
                assert_eq!(
                    (status.consolidated, status.pending_transactions),
                    if pending { (10.0, 1) } else { (17.0, 0) },
                    "{point}"
                );
                let retry = rt
                    .ec_consolidate("wallets", "balance", Some(id))
                    .expect("retry");
                assert_eq!(
                    (retry.transactions_applied, retry.errors),
                    (u64::from(pending), 0)
                );
                let status = rt.ec_status("wallets", "balance", id);
                assert_eq!(
                    (status.consolidated, status.pending_transactions),
                    (17.0, 0)
                );
                let primary = rt.primary_replication().expect("primary");
                primary.sync_durable_projections().expect("sync");
                let log = primary
                    .logical_wal_spool
                    .as_ref()
                    .expect("spool")
                    .read_since(base, usize::MAX)
                    .expect("records");
                let mut found = None;
                for (lsn, bytes) in log {
                    let record = ChangeRecord::decode(&bytes).expect("record");
                    assert_eq!(
                        record.operation,
                        ChangeOperation::Transaction,
                        "{point} at {lsn}"
                    );
                    let members = record
                        .refresh_records
                        .expect("members")
                        .iter()
                        .map(|member| ChangeRecord::decode(member).expect("transaction member"))
                        .collect::<Vec<_>>();
                    if let [rule] = members.as_slice() {
                        assert_eq!(
                            (rule.operation, rule.collection.as_str()),
                            (ChangeOperation::AccessRules, "red.vault"),
                            "{point} at {lsn}"
                        );
                        continue;
                    }
                    assert_eq!(members.len(), 2, "{point} at {lsn}");
                    for (collection, entity_id) in [(markers.as_str(), tx), ("wallets", id)] {
                        assert!(
                            members.iter().any(|member| {
                                member.operation == ChangeOperation::Update
                                    && member.collection == collection
                                    && member.entity_id == entity_id
                            }),
                            "{point} at {lsn}: missing update for {collection} {entity_id}"
                        );
                    }
                    assert!(
                        found.replace(lsn).is_none(),
                        "{point}: duplicate consolidation"
                    );
                }
                let lsn = found.expect("missing counter consolidation");
                assert_eq!(*consolidation_lsn.get_or_insert(lsn), lsn, "{point}");
            }
        }
    }

    #[test]
    fn equal_timestamp_amounts_keep_admission_order_after_snapshot() {
        use crate::storage::unified::entity::EntityData;
        let rt =
            RedDBRuntime::with_options(RedDBOptions::memory_only().with_background_work(false))
                .expect("runtime");
        let id = rt
            .db()
            .row("wallets", vec![("balance", Value::Float(100.0))])
            .save()
            .expect("wallet");
        let config = EcFieldConfig::new("wallets", "balance");
        let log = config.tx_collection_name();
        let store = rt.db().store();
        let amount = |operation, value| {
            let mut entity =
                transaction_row(&store, &log, id.raw(), "balance", value, operation, None);
            let EntityData::Row(row) = &mut entity.data else {
                panic!("counter row")
            };
            row.named
                .as_mut()
                .expect("fields")
                .insert("timestamp".into(), Value::UnsignedInteger(42));
            entity
        };
        let set = amount(EcOperation::Set, 10.0);
        let add = amount(EcOperation::Add, 7.0);
        store.insert_auto(&log, add).expect("later amount");
        store.insert_auto(&log, set).expect("earlier set");
        let bytes = store.to_binary_dump_bytes().expect("snapshot");
        let restored = UnifiedStore::load_from_bytes(&bytes).expect("restore");
        let result = consolidation::consolidate(&restored, &config, Some(id.raw())).expect("apply");
        assert_eq!((result.transactions_applied, result.errors), (2, 0));
        assert_eq!(
            consolidation::get_ec_status(&restored, &config, id.raw()).consolidated,
            17.0
        );
    }

    #[test]
    fn compact_snapshot_adds_an_initially_missing_counter_field_once() {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::memory_only().with_background_work(false))
                .expect("runtime");
        let id = rt
            .db()
            .row("wallets", vec![("name", Value::text("Alice"))])
            .save()
            .expect("wallet");
        let tx = rt
            .ec_add("wallets", "balance", id.raw(), 7.0, None)
            .expect("amount");
        let config = EcFieldConfig::new("wallets", "balance");
        let bytes = rt.db().store().to_binary_dump_bytes().expect("snapshot");
        let restored = UnifiedStore::load_from_bytes(&bytes).expect("restore");
        let wallet = restored.get("wallets", id).expect("wallet");
        let row = wallet.data.as_row().expect("row");
        assert!(row.named.is_none() && row.schema.is_some());
        assert_eq!(row.get_field("balance"), None);
        let result = consolidation::consolidate(&restored, &config, Some(id.raw())).expect("apply");
        assert_eq!((result.transactions_applied, result.errors), (1, 0));
        let bytes = restored
            .to_binary_dump_bytes()
            .expect("snapshot applied amount");
        let restored = UnifiedStore::load_from_bytes(&bytes).expect("reopen");
        let result = consolidation::consolidate(&restored, &config, None).expect("repeat");
        assert_eq!((result.transactions_applied, result.errors), (0, 0));
        let wallet = restored.get("wallets", id).expect("wallet");
        let row = wallet.data.as_row().expect("row");
        assert_eq!(row.get_field("name"), Some(&Value::text("Alice")));
        assert_eq!(row.get_field("balance"), Some(&Value::Float(7.0)));
        let marker = restored
            .get(
                &config.tx_collection_name(),
                crate::storage::EntityId::new(tx),
            )
            .expect("marker");
        assert_eq!(
            marker.data.as_row().expect("row").get_field("applied"),
            Some(&Value::Boolean(true))
        );
        assert_eq!(
            consolidation::get_ec_status(&restored, &config, id.raw()).pending_transactions,
            0
        );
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
            for first in [true, false] {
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
                if first {
                    assert_eq!((peak.pending_value, peak.pending_transactions), (7.0, 1));
                }
                let result = rt
                    .ec_consolidate("wallets", "peak", Some(id))
                    .expect("apply peak");
                assert_eq!(
                    (result.transactions_applied, result.errors),
                    (u64::from(first), 0)
                );
                let peak = rt.ec_status("wallets", "peak", id);
                assert_eq!((peak.consolidated, peak.pending_transactions), (7.0, 0));
                assert!(rt.inner.ec_worker.is_running());
                rt.inner.ec_worker.stop();
            }
        }
    }
}
