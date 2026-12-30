use super::rls_injection::{entity_passes_rls_action, rls_is_enabled};
use crate::catalog::CollectionModel;
use crate::storage::transaction::snapshot::SnapshotRetentionGuard;
use crate::storage::unified::Metadata;
use crate::storage::{EntityId, UnifiedEntity};
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_rql::ast::PolicyAction;
use reddb_types::Value;
use std::cell::RefCell;

#[inline]
fn current_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

#[inline]
fn entity_metadata_expired(
    entity: &UnifiedEntity,
    metadata: Option<&Metadata>,
    now_ms: u64,
) -> bool {
    metadata
        .and_then(|meta| reddb_engine::storage::manager::metadata_expiry_deadline_ms(entity, meta))
        .is_some_and(|deadline_ms| deadline_ms <= now_ms)
}

enum FastKeyedOutcome<T> {
    NeedsVersionedFallback,
    Live(T),
}

enum KeyLookup {
    Absent,
    Hidden,
    Admitted(UnifiedEntity),
}

thread_local! {
    static TESTING: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

struct TestingPolicies;

impl TestingPolicies {
    fn enter(collection: &str) -> RedDBResult<Self> {
        TESTING.with(|testing| {
            let mut testing = testing.borrow_mut();
            if testing.iter().any(|name| name == collection) {
                return Err(RedDBError::Query(format!(
                    "infinite recursion detected in the row policies of '{collection}'"
                )));
            }
            testing.push(collection.to_string());
            Ok(Self)
        })
    }
}

impl Drop for TestingPolicies {
    fn drop(&mut self) {
        TESTING.with(|testing| testing.borrow_mut().pop());
    }
}

pub(crate) struct KvReadRecord {
    pub(crate) id: EntityId,
    pub(crate) created_at: u64,
    pub(crate) updated_at: u64,
    pub(crate) value: Option<Value>,
}

pub(crate) struct KvReadResolver<'a> {
    runtime: &'a RedDBRuntime,
    versioned: bool,
    collection: &'a str,
}

impl<'a> KvReadResolver<'a> {
    pub(crate) fn for_keyed_model(
        runtime: &'a RedDBRuntime,
        model: CollectionModel,
        collection: &'a str,
    ) -> RedDBResult<Self> {
        if let Some(contract) = runtime.db().collection_contract_arc(collection) {
            if contract.declared_model != model {
                return Err(RedDBError::InvalidOperation(format!(
                    "collection '{}' is declared as '{}' and does not allow '{}' operations",
                    collection,
                    super::impl_kv::keyed_model_name(contract.declared_model),
                    super::impl_kv::keyed_model_name(model)
                )));
            }
        }
        Ok(Self {
            runtime,
            versioned: is_versioned(runtime, model, collection)?,
            collection,
        })
    }

    pub(crate) fn for_rest_kv(runtime: &'a RedDBRuntime, collection: &'a str) -> RedDBResult<Self> {
        crate::application::collection_contract_enforcer::ensure_collection_model_read(
            &runtime.db(),
            collection,
            CollectionModel::KV,
        )?;
        Ok(Self {
            runtime,
            versioned: is_versioned(runtime, CollectionModel::KV, collection)?,
            collection,
        })
    }

    pub(crate) fn record(&self, key: &str) -> RedDBResult<Option<KvReadRecord>> {
        self.visible(key, |entity| KvReadRecord {
            id: entity.id,
            created_at: entity.created_at,
            updated_at: entity.updated_at,
            value: super::impl_kv::kv_value_from_entity(entity),
        })
    }

    pub(super) fn owned_entity(&self, key: &str) -> RedDBResult<Option<UnifiedEntity>> {
        self.visible(key, Clone::clone)
    }

    pub(super) fn identity(&self, key: &str) -> RedDBResult<Option<EntityId>> {
        self.visible(key, |entity| entity.id)
    }

    fn visible<T>(
        &self,
        key: &str,
        projection: impl Fn(&UnifiedEntity) -> T,
    ) -> RedDBResult<Option<T>> {
        if !rls_is_enabled(self.runtime, self.collection) {
            return self.project(key, projection);
        }
        let _row_policies = self
            .runtime
            .prepare_entity_policies(self.collection, &[PolicyAction::Select])?;
        Ok(match self.lookup(key)? {
            KeyLookup::Admitted(entity) => Some(projection(&entity)),
            KeyLookup::Absent | KeyLookup::Hidden => None,
        })
    }

    fn lookup(&self, key: &str) -> RedDBResult<KeyLookup> {
        let newest = self.project(key, Clone::clone)?;
        let mut found = newest.is_some();
        if let Some(entity) = newest {
            if self.admits(PolicyAction::Select, &entity)? {
                return Ok(KeyLookup::Admitted(entity));
            }
        }
        for entity in self.live_rows(key)? {
            found = true;
            if self.admits(PolicyAction::Select, &entity)? {
                return Ok(KeyLookup::Admitted(entity));
            }
        }
        Ok(if found {
            KeyLookup::Hidden
        } else {
            KeyLookup::Absent
        })
    }

    fn admits(&self, action: PolicyAction, entity: &UnifiedEntity) -> RedDBResult<bool> {
        entity_passes_rls_action(self.runtime, self.collection, action, entity)
    }

    fn live_rows(&self, key: &str) -> RedDBResult<Vec<UnifiedEntity>> {
        let store = self.runtime.db().store();
        let Some(manager) = store.get_collection(self.collection) else {
            return Ok(Vec::new());
        };
        store.read_keyed(self.collection, key, manager.has_backing(), || {
            let (mut snapshot, _retention) =
                read_snapshot(self.runtime, super::impl_core::capture_current_snapshot())?;
            if self.runtime.current_xid().is_none()
                && !self.runtime.inner.db.snapshot().is_replica_role()
                && snapshot.branch.is_none()
                && snapshot.serializable_reader.is_none()
                && snapshot.own_xids.is_empty()
            {
                snapshot.snapshot = snapshot.manager.fresh_read_snapshot();
            }
            live_rows(&manager, key, &snapshot)
        })
    }

    pub(super) fn rows_to_remove(
        &self,
        key: &str,
        action: PolicyAction,
    ) -> RedDBResult<Vec<UnifiedEntity>> {
        let mut rows = self.live_rows(key)?;
        if !rows.is_empty() && rls_is_enabled(self.runtime, self.collection) {
            let _row_policies = self
                .runtime
                .prepare_entity_policies(self.collection, &[PolicyAction::Select, action])?;
            let mut admitted = Vec::with_capacity(rows.len());
            for row in rows {
                if self.admits(PolicyAction::Select, &row)? && self.admits(action, &row)? {
                    admitted.push(row);
                }
            }
            rows = admitted;
        }
        Ok(rows)
    }

    pub(super) fn check_write(&self, key: &str, replaces: bool) -> RedDBResult<()> {
        if !rls_is_enabled(self.runtime, self.collection) {
            return Ok(());
        }
        self.runtime
            .check_collection_privilege(PolicyAction::Insert, self.collection)?;
        let actions: &[PolicyAction] = if replaces {
            &[PolicyAction::Select, PolicyAction::Update]
        } else {
            &[PolicyAction::Select]
        };
        let _row_policies = self
            .runtime
            .prepare_entity_policies(self.collection, actions)?;
        let allowed = match self.lookup(key)? {
            KeyLookup::Absent => true,
            KeyLookup::Hidden => false,
            KeyLookup::Admitted(entity) => {
                !replaces || self.admits(PolicyAction::Update, &entity)?
            }
        };
        if allowed {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "insert into collection '{}' denied by row-level security",
            self.collection
        )))
    }

    pub(crate) fn value_with_manager(
        runtime: &RedDBRuntime,
        collection: &str,
        versioned: bool,
        manager: &crate::storage::SegmentManager,
        key: &str,
    ) -> RedDBResult<Option<Value>> {
        project_from_manager(runtime, collection, versioned, manager, key, |entity| {
            super::impl_kv::kv_value_from_entity(entity).unwrap_or(Value::Null)
        })
    }

    fn project<T>(
        &self,
        key: &str,
        mut projection: impl FnMut(&UnifiedEntity) -> T,
    ) -> RedDBResult<Option<T>> {
        let store = self.runtime.db().store();
        if crate::storage::UnifiedStore::canonical_collection(self.collection) == "red.config" {
            return store
                .try_get_config_entity(key)
                .map(|entity| entity.as_ref().map(&mut projection))
                .map_err(RedDBError::from);
        }
        let Some(manager) = store.get_collection(self.collection) else {
            return Ok(None);
        };
        project_from_manager(
            self.runtime,
            self.collection,
            self.versioned,
            &manager,
            key,
            projection,
        )
    }
}

fn read_snapshot(
    runtime: &RedDBRuntime,
    current: Option<super::impl_core::SnapshotContext>,
) -> RedDBResult<(
    super::impl_core::SnapshotContext,
    Option<SnapshotRetentionGuard>,
)> {
    if let Some(snapshot) = current {
        return Ok((snapshot, None));
    }
    let (snapshot, retention) = runtime.native_read_snapshot()?;
    Ok((snapshot, Some(retention)))
}

fn live_rows(
    manager: &crate::storage::SegmentManager,
    key: &str,
    snapshot: &super::impl_core::SnapshotContext,
) -> RedDBResult<Vec<UnifiedEntity>> {
    let now_ms = current_unix_ms();
    Ok(manager
        .try_visible_key_entities(key, snapshot)?
        .into_iter()
        .filter(|(entity, metadata)| !entity_metadata_expired(entity, metadata.as_ref(), now_ms))
        .map(|(entity, _)| entity)
        .collect())
}

pub(super) fn sql_function_value(
    runtime: &RedDBRuntime,
    collection: &str,
    key: &str,
) -> RedDBResult<Option<Value>> {
    let db = runtime.db();
    if db
        .collection_contract_arc(collection)
        .is_some_and(|contract| contract.declared_model == CollectionModel::VAULT)
    {
        return Ok(None);
    }
    let Some(manager) = db.store().get_collection(collection) else {
        return Ok(None);
    };
    let (snapshot, _retention) =
        read_snapshot(runtime, super::impl_core::capture_current_snapshot())?;
    let rows = live_rows(&manager, key, &snapshot)?;
    super::function_budget::charge(rows.len() as u64)?;
    let value = |entity: &UnifiedEntity| {
        super::impl_kv::kv_value_from_entity(entity).unwrap_or(Value::Null)
    };
    if !rls_is_enabled(runtime, collection) {
        return Ok(rows.first().map(value));
    }
    let _testing = TestingPolicies::enter(collection)?;
    let _row_policies = runtime.prepare_entity_policies(collection, &[PolicyAction::Select])?;
    for entity in &rows {
        if entity_passes_rls_action(runtime, collection, PolicyAction::Select, entity)? {
            return Ok(Some(value(entity)));
        }
    }
    Ok(None)
}

fn project_from_manager<T>(
    runtime: &RedDBRuntime,
    collection: &str,
    versioned: bool,
    manager: &crate::storage::SegmentManager,
    key: &str,
    mut projection: impl FnMut(&UnifiedEntity) -> T,
) -> RedDBResult<Option<T>> {
    let store = runtime.db().store();
    store.read_keyed(collection, key, manager.has_backing(), || {
        let now_ms = current_unix_ms();
        let snapshot_manager = runtime.snapshot_manager();
        let current_snapshot = super::impl_core::capture_current_snapshot();
        let fast_probe_eligible = !versioned
            && !runtime.inner.db.snapshot().is_replica_role()
            && runtime.current_xid().is_none()
            && snapshot_manager.is_idle_for_point_read()
            && current_snapshot.as_ref().is_none_or(|ctx| {
                ctx.branch.is_none()
                    && ctx.serializable_reader.is_none()
                    && ctx.own_xids.is_empty()
                    && !ctx.requires_index_fallback
            });
        if fast_probe_eligible {
            match manager.try_project_key_entity_with_metadata(
                key,
                None,
                false,
                usize::MAX,
                |entity, metadata| {
                    if snapshot_manager.try_autocommit_point_visible(entity.xmin, entity.xmax)
                        != Some(true)
                        || entity_metadata_expired(entity, metadata, now_ms)
                    {
                        FastKeyedOutcome::NeedsVersionedFallback
                    } else {
                        FastKeyedOutcome::Live(projection(entity))
                    }
                },
            )? {
                Some(FastKeyedOutcome::Live(value)) => return Ok(Some(value)),
                Some(FastKeyedOutcome::NeedsVersionedFallback) => {}
                None => return Ok(None),
            }
        }
        let (snapshot, _retention) = read_snapshot(runtime, current_snapshot)?;
        manager
            .try_project_key_entity_with_metadata(
                key,
                Some(&snapshot),
                true,
                usize::MAX,
                |entity, metadata| {
                    (!entity_metadata_expired(entity, metadata, now_ms)).then(|| projection(entity))
                },
            )
            .map(Option::flatten)
            .map_err(RedDBError::from)
    })
}

pub(super) fn is_versioned(
    runtime: &RedDBRuntime,
    model: CollectionModel,
    collection: &str,
) -> RedDBResult<bool> {
    if model == CollectionModel::KV {
        runtime.vcs_is_versioned(collection)
    } else {
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_row(key: &str, value: &str) -> UnifiedEntity {
        UnifiedEntity::new(
            EntityId::new(0),
            crate::storage::EntityKind::TableRow {
                table: std::sync::Arc::from("red.config"),
                row_id: 0,
            },
            crate::storage::EntityData::Row(crate::storage::RowData {
                named: Some(Box::new(
                    [
                        ("key".to_string(), Value::text(key)),
                        ("value".to_string(), Value::text(value)),
                    ]
                    .into_iter()
                    .collect(),
                )),
                ..Default::default()
            }),
        )
    }

    #[test]
    fn red_config_reads_choose_the_newest_physical_row() {
        use crate::application::ports::RuntimeEntityPort;

        let runtime = RedDBRuntime::in_memory().expect("");
        let store = runtime.db().store();
        let first = store
            .insert_auto("red.config", config_row("test.latest", "old"))
            .expect("");
        let latest = store
            .insert_auto("red.config", config_row("test.latest", "new"))
            .expect("");
        assert!(latest > first);

        assert_eq!(
            runtime.get_kv("red.config", "test.latest").expect(""),
            Some((Value::text("new"), latest))
        );
    }

    #[test]
    fn config_reads_are_cached_and_do_not_wait_for_the_publication_fence() {
        let directory = tempfile::tempdir().expect("");
        let options = crate::RedDBOptions::persistent(directory.path().join("config.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("");
        let seed = RedDBRuntime::with_options(options.clone()).expect("");
        seed.db().store().set_config_tree(
            "probe",
            &crate::serde_json::json!({ "flag": "on", "unread": "first" }),
        );
        seed.flush().expect("");
        drop(seed);
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("");
        let store = runtime.db().store();
        assert!(store.get_collection("red.config").expect("").has_backing());
        assert_eq!(store.get_config("probe.flag"), Some(Value::text("on")));
        let fence = store.vault_publication_lock.lock();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader_store = std::sync::Arc::clone(&store);
        let reader = std::thread::spawn(move || {
            let _ = sender.send((
                reader_store.get_config("probe.flag"),
                reader_store.get_config("probe.unread"),
                reader_store.get_config("probe.missing"),
            ));
        });
        let read = receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("");
        assert_eq!(read.0, Some(Value::text("on")));
        assert_eq!(read.1, Some(Value::text("first")));
        assert_eq!(read.2, None);
        drop(fence);
        reader.join().expect("");
        assert_eq!(store.get_config("probe.absent"), None);
        store.set_config_tree(
            "probe",
            &crate::serde_json::json!({ "flag": "off", "absent": "now" }),
        );
        assert_eq!(store.get_config("probe.flag"), Some(Value::text("off")));
        assert_eq!(store.get_config("probe.absent"), Some(Value::text("now")));
    }

    #[test]
    fn cold_keyed_reads_match_resident_and_propagate_decode_failures() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::sync::Arc;

        let directory = tempfile::tempdir().expect("");
        let options = crate::RedDBOptions::persistent(directory.path().join("cold-keys.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("");
        let runtime = RedDBRuntime::with_options(options).expect("");
        runtime.exec("KV PUT cold_keys.item = 7");
        let expected = runtime.get_kv("cold_keys", "item").expect("");
        assert!(expected.is_some());
        let store = runtime.db().store();
        store.persist().expect("");
        let manager = store.get_collection("cold_keys").expect("");
        let root = store.collection_root_page("cold_keys").expect("");
        let base = Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().expect("")),
            root,
        ))));
        let count = manager.count() as u64;
        manager.install_backing(
            base.clone(),
            root,
            store.format_version(),
            128 * 1024,
            count,
        );
        assert_eq!(runtime.get_kv("cold_keys", "item").expect(""), expected);
        assert_eq!(runtime.get_kv("cold_keys", "absent").expect(""), None);
        manager.install_backing(base, root, store.format_version(), 1, count);
        assert!(runtime.get_kv("cold_keys", "item").is_err());
        assert!(runtime.execute_query("KV GET cold_keys.item").is_err());
        assert!(runtime.execute_query("KV LIST cold_keys LIMIT 0").is_err());
        assert!(runtime
            .execute_query("KV LIST cold_keys LIMIT 1 OFFSET 1")
            .is_err());
    }

    #[test]
    fn cold_versioned_keys_keep_history_when_settings_are_paged() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::application::vcs_collections;
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::sync::Arc;

        let directory = tempfile::tempdir().expect("");
        let options =
            crate::RedDBOptions::persistent(directory.path().join("cold-versioned-keys.rdb"))
                .with_memory_budget(128 * 1024 * 1024)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect("");
        let runtime = RedDBRuntime::with_options(options).expect("");
        runtime.vcs_set_versioned("versioned_keys", true).expect("");
        runtime.exec("KV PUT versioned_keys.item = 7");
        runtime.exec("KV PUT versioned_keys.item = 9");
        let expected = runtime.get_kv("versioned_keys", "item").expect("");
        assert_eq!(
            expected.as_ref().map(|(value, _)| value),
            Some(&Value::Integer(9))
        );
        let store = runtime.db().store();
        store.persist().expect("");
        for collection in ["versioned_keys", vcs_collections::SETTINGS] {
            let manager = store.get_collection(collection).expect("");
            let root = store.collection_root_page(collection).expect("");
            let base = PagedCollection::new(Arc::new(BTree::with_root(
                Arc::clone(store.pager().expect("")),
                root,
            )));
            manager.install_backing(
                Arc::new(base),
                root,
                store.format_version(),
                128 * 1024,
                manager.count() as u64,
            );
        }
        assert!(runtime.vcs_is_versioned("versioned_keys").expect(""));
        assert_eq!(
            runtime.get_kv("versioned_keys", "item").expect(""),
            expected
        );
        let result = runtime.exec("KV LIST versioned_keys");
        assert_eq!(result.result.records.len(), 1);
        let manager = store.get_collection(vcs_collections::SETTINGS).expect("");
        let (base, _) = manager.current_backing_overlay().expect("");
        let root = store
            .collection_root_page(vcs_collections::SETTINGS)
            .expect("");
        manager.install_backing(
            base,
            root,
            store.format_version(),
            1,
            manager.count() as u64,
        );
        assert!(runtime.vcs_is_versioned("versioned_keys").is_err());
        assert!(runtime.get_kv("versioned_keys", "item").is_err());
        assert!(runtime
            .execute_query("KV PUT versioned_keys.item = 11")
            .is_err());
        assert_eq!(store.get_collection("versioned_keys").expect("").count(), 2);
    }

    #[test]
    fn kv_read_resolver_requires_validation_and_preserves_legacy_policy_difference() {
        let runtime = RedDBRuntime::in_memory().expect("");
        runtime.exec("KV PUT shared.item = 7");
        let mut contract = runtime.db().collection_contract("shared").expect("");
        contract.declared_model = CollectionModel::TABLE;
        runtime
            .db()
            .save_collection_contract(contract.clone())
            .expect("");
        assert!(KvReadResolver::for_keyed_model(&runtime, CollectionModel::KV, "shared").is_err());
        assert!(KvReadResolver::for_rest_kv(&runtime, "shared")
            .expect("")
            .record("item")
            .expect("")
            .is_some());
        contract.origin = crate::physical::ContractOrigin::Explicit;
        runtime.db().save_collection_contract(contract).expect("");
        assert!(KvReadResolver::for_rest_kv(&runtime, "shared").is_err());
    }

    #[test]
    fn b67_kv_get_and_sql_select_hide_expired_keys_resident_backed_and_rewritten_without_sweeper() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::storage::engine::BTree;
        use crate::storage::unified::{Metadata, MetadataValue};
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("");
        let options = crate::RedDBOptions::persistent(dir.path().join("b67_kv_read.rdb"))
            .with_memory_budget(128 * 1024 * 1024);
        let runtime = RedDBRuntime::with_options(options).expect("");
        runtime.exec("CREATE KV ttl_bench");

        let now_ms = current_unix_ms();
        let past_ms = now_ms.saturating_sub(5_000);
        let future_ms = now_ms.saturating_add(600_000);
        runtime.exec("KV PUT ttl_bench.k_exp = 'gone'");
        runtime.exec("KV PUT ttl_bench.k_live = 'stay'");
        let store = runtime.db().store();
        let (_, exp_id) = runtime.get_kv("ttl_bench", "k_exp").expect("").expect("");
        let (_, live_id) = runtime.get_kv("ttl_bench", "k_live").expect("").expect("");
        let mut exp_meta = Metadata::new();
        exp_meta.set("_expires_at", MetadataValue::Timestamp(past_ms));
        exp_meta.set("_ttl_ms", MetadataValue::Int(1_000));
        store.set_metadata("ttl_bench", exp_id, exp_meta).expect("");
        let mut live_meta = Metadata::new();
        live_meta.set("_expires_at", MetadataValue::Timestamp(future_ms));
        live_meta.set("_ttl_ms", MetadataValue::Int(600_000));
        store
            .set_metadata("ttl_bench", live_id, live_meta)
            .expect("");
        assert_eq!(runtime.get_kv("ttl_bench", "k_exp").expect(""), None);
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_live")
                .expect("")
                .map(|(v, _)| v),
            Some(Value::text("stay"))
        );
        let sql_res = runtime.exec("SELECT key, value FROM ttl_bench ORDER BY key");
        assert_eq!(sql_res.result.records.len(), 1);
        assert_eq!(
            sql_res.result.records[0].get("key"),
            Some(&Value::text("k_live"))
        );
        store.persist().expect("");
        let manager = store.get_collection("ttl_bench").expect("");
        let root = store.collection_root_page("ttl_bench").expect("");
        let base = PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().expect("")),
            root,
        )));
        manager.install_backing(
            Arc::new(base),
            root,
            store.format_version(),
            128 * 1024,
            manager.count() as u64,
        );
        assert_eq!(runtime.get_kv("ttl_bench", "k_exp").expect(""), None);
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_live")
                .expect("")
                .map(|(v, _)| v),
            Some(Value::text("stay"))
        );
        let sql_backed = runtime.exec("SELECT key, value FROM ttl_bench ORDER BY key");
        assert_eq!(sql_backed.result.records.len(), 1);
        assert_eq!(
            sql_backed.result.records[0].get("key"),
            Some(&Value::text("k_live"))
        );
        runtime.exec("KV PUT ttl_bench.k_exp = 'reborn'");
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_exp")
                .expect("")
                .map(|(v, _)| v),
            Some(Value::text("reborn"))
        );
    }
}
