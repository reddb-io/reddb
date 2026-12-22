//! Validated keyed reads shared by runtime and application ports.
//!
//! Callers choose their existing validation policy at construction. Only typed
//! owned results leave this module; projection callbacks cannot be supplied by
//! callers or re-enter storage while the segment read guard is held.

use crate::catalog::CollectionModel;
use crate::storage::unified::Metadata;
use crate::storage::{EntityId, UnifiedEntity};
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_types::Value;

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
        self.project(key, |entity| KvReadRecord {
            id: entity.id,
            created_at: entity.created_at,
            updated_at: entity.updated_at,
            value: super::impl_kv::kv_value_from_entity(entity),
        })
    }

    pub(super) fn owned_entity(&self, key: &str) -> RedDBResult<Option<UnifiedEntity>> {
        self.project(key, Clone::clone)
    }

    pub(super) fn identity(&self, key: &str) -> RedDBResult<Option<EntityId>> {
        self.project(key, |entity| entity.id)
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
            // Fast lock-free probe for idle autocommit plain KV (`B-83`).
            // Falls back to full MVCC snapshot-validated selection whenever
            // an entity has a non-visible/aborted `xmin`, nonzero `xmax`,
            // expired TTL metadata, or a concurrent transaction becomes active.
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
        let (snapshot, _retention) = if let Some(snapshot) = current_snapshot {
            (snapshot, None)
        } else {
            let (snapshot, retention) = runtime.native_read_snapshot()?;
            (snapshot, Some(retention))
        };
        project_visible(manager, key, &snapshot, now_ms, &mut projection)
    })
}

fn project_visible<T>(
    manager: &crate::storage::SegmentManager,
    key: &str,
    snapshot: &super::impl_core::SnapshotContext,
    now_ms: u64,
    mut projection: impl FnMut(&UnifiedEntity) -> T,
) -> RedDBResult<Option<T>> {
    manager
        .try_project_key_entity_with_metadata(
            key,
            Some(snapshot),
            true,
            usize::MAX,
            |entity, metadata| {
                (!entity_metadata_expired(entity, metadata, now_ms)).then(|| projection(entity))
            },
        )
        .map(Option::flatten)
        .map_err(RedDBError::from)
}

/// SQL expressions must use the statement's existing view, including its own
/// writes. A physical probe without a snapshot cannot rule out aborted rows.
pub(super) fn statement_value(
    store: &crate::storage::UnifiedStore,
    collection: &str,
    manager: &crate::storage::SegmentManager,
    key: &str,
) -> RedDBResult<Option<Value>> {
    let Some(snapshot) = super::impl_core::capture_current_snapshot() else {
        return Ok(None);
    };
    store.read_keyed(collection, key, manager.has_backing(), || {
        project_visible(manager, key, &snapshot, current_unix_ms(), |entity| {
            super::impl_kv::kv_value_from_entity(entity).unwrap_or(Value::Null)
        })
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
                columns: Vec::new(),
                named: Some(Box::new(
                    [
                        ("key".to_string(), Value::text(key)),
                        ("value".to_string(), Value::text(value)),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        )
    }

    #[test]
    fn red_config_reads_choose_the_newest_physical_row() {
        use crate::application::ports::RuntimeEntityPort;

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        let first = store
            .insert_auto("red.config", config_row("test.latest", "old"))
            .expect("first config row");
        let latest = store
            .insert_auto("red.config", config_row("test.latest", "new"))
            .expect("latest config row");
        assert!(latest > first);

        assert_eq!(
            runtime.get_kv("red.config", "test.latest").expect("read"),
            Some((Value::text("new"), latest))
        );
    }

    #[test]
    fn config_reads_are_cached_and_do_not_wait_for_the_publication_fence() {
        let directory = tempfile::tempdir().expect("config fixture");
        let options = crate::RedDBOptions::persistent(directory.path().join("config.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.db()
            .store()
            .set_config_tree("probe", &crate::serde_json::json!({ "flag": "on" }));
        seed.flush().expect("publish config");
        drop(seed);
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("cold runtime");
        let store = runtime.db().store();
        assert!(store
            .get_collection("red.config")
            .expect("config collection")
            .has_backing());
        assert_eq!(store.get_config("probe.flag"), Some(Value::text("on")));

        // A checkpoint or a long index read holds this fence in production,
        // and every statement reads configuration.
        let fence = store.vault_publication_lock.lock();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader_store = std::sync::Arc::clone(&store);
        let reader = std::thread::spawn(move || {
            let _ = sender.send((
                reader_store.get_config("probe.flag"),
                reader_store.get_config("probe.flag"),
            ));
        });
        let read = receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("a cached config read must not wait for the publication fence");
        assert_eq!(read.0, Some(Value::text("on")));
        assert_eq!(read.1, read.0);
        drop(fence);
        reader.join().expect("reader");

        // A write, an added key and an absent key are all seen on the next read.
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

        let directory = tempfile::tempdir().expect("keyed fixture");
        let options = crate::RedDBOptions::persistent(directory.path().join("cold-keys.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime
            .execute_query("KV PUT cold_keys.item = 7")
            .expect("seed");
        let expected = runtime
            .get_kv("cold_keys", "item")
            .expect("resident REST read");
        assert!(expected.is_some());
        let store = runtime.db().store();
        store.persist().expect("publish");
        let manager = store.get_collection("cold_keys").expect("keys");
        let root = store.collection_root_page("cold_keys").expect("root");
        let base = Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().expect("pager")),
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
        assert_eq!(
            runtime.get_kv("cold_keys", "item").expect("cold REST read"),
            expected
        );
        assert_eq!(runtime.get_kv("cold_keys", "absent").expect("absent"), None);
        // This must fail explicitly rather than report a missing key.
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

        let directory = tempfile::tempdir().expect("versioned keyed fixture");
        let options =
            crate::RedDBOptions::persistent(directory.path().join("cold-versioned-keys.rdb"))
                .with_memory_budget(128 * 1024 * 1024)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect("profile");
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime
            .vcs_set_versioned("versioned_keys", true)
            .expect("retain history");
        runtime
            .execute_query("KV PUT versioned_keys.item = 7")
            .expect("first version");
        runtime
            .execute_query("KV PUT versioned_keys.item = 9")
            .expect("second version");
        let expected = runtime
            .get_kv("versioned_keys", "item")
            .expect("resident value");
        assert_eq!(
            expected.as_ref().map(|(value, _)| value),
            Some(&Value::Integer(9))
        );
        let store = runtime.db().store();
        store.persist().expect("publish history and settings");
        for collection in ["versioned_keys", vcs_collections::SETTINGS] {
            let manager = store.get_collection(collection).expect("collection");
            let root = store.collection_root_page(collection).expect("root");
            let base = PagedCollection::new(Arc::new(BTree::with_root(
                Arc::clone(store.pager().expect("pager")),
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
        assert!(runtime
            .vcs_is_versioned("versioned_keys")
            .expect("cold VCS settings"));
        assert_eq!(
            runtime
                .get_kv("versioned_keys", "item")
                .expect("cold latest version"),
            expected
        );
        let result = runtime
            .execute_query("KV LIST versioned_keys")
            .expect("cold keyed list");
        assert_eq!(result.result.records.len(), 1);
        let manager = store
            .get_collection(vcs_collections::SETTINGS)
            .expect("settings");
        let (base, _) = manager
            .current_backing_overlay()
            .expect("settings generation");
        let root = store
            .collection_root_page(vcs_collections::SETTINGS)
            .expect("root");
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
        assert_eq!(
            store
                .get_collection("versioned_keys")
                .expect("keys")
                .count(),
            2,
            "failed settings reads must not silently turn versioned updates into replacements"
        );
    }

    #[test]
    fn kv_read_resolver_requires_validation_and_preserves_legacy_policy_difference() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("KV PUT shared.item = 7")
            .expect("seed");
        let mut contract = runtime
            .db()
            .collection_contract("shared")
            .expect("contract");
        contract.declared_model = CollectionModel::TABLE;
        runtime
            .db()
            .save_collection_contract(contract.clone())
            .expect("implicit table");
        assert!(KvReadResolver::for_keyed_model(&runtime, CollectionModel::KV, "shared").is_err());
        assert!(KvReadResolver::for_rest_kv(&runtime, "shared")
            .expect("legacy REST read")
            .record("item")
            .expect("validated read")
            .is_some());
        contract.origin = crate::physical::ContractOrigin::Explicit;
        runtime
            .db()
            .save_collection_contract(contract)
            .expect("explicit table");
        assert!(KvReadResolver::for_rest_kv(&runtime, "shared").is_err());
    }

    #[test]
    fn b67_kv_get_and_sql_select_hide_expired_keys_resident_backed_and_rewritten_without_sweeper() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::storage::engine::BTree;
        use crate::storage::unified::{Metadata, MetadataValue};
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("b67_kv_read.rdb"))
            .with_memory_budget(128 * 1024 * 1024);
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime
            .execute_query("CREATE KV ttl_bench")
            .expect("create kv");

        let now_ms = current_unix_ms();
        let past_ms = now_ms.saturating_sub(5_000);
        let future_ms = now_ms.saturating_add(600_000);

        // Seed via KV PUT and stamp explicit authoritative ms deadlines directly
        // so this test is 100% deterministic and never depends on background sweep.
        runtime
            .execute_query("KV PUT ttl_bench.k_exp = 'gone'")
            .expect("put expired");
        runtime
            .execute_query("KV PUT ttl_bench.k_live = 'stay'")
            .expect("put live");
        let store = runtime.db().store();
        let (_, exp_id) = runtime
            .get_kv("ttl_bench", "k_exp")
            .expect("get exp")
            .expect("exp seeded");
        let (_, live_id) = runtime
            .get_kv("ttl_bench", "k_live")
            .expect("get live")
            .expect("live seeded");
        let mut exp_meta = Metadata::new();
        exp_meta.set("_expires_at", MetadataValue::Timestamp(past_ms));
        exp_meta.set("_ttl_ms", MetadataValue::Int(1_000));
        store
            .set_metadata("ttl_bench", exp_id, exp_meta)
            .expect("set exp meta");
        let mut live_meta = Metadata::new();
        live_meta.set("_expires_at", MetadataValue::Timestamp(future_ms));
        live_meta.set("_ttl_ms", MetadataValue::Int(600_000));
        store
            .set_metadata("ttl_bench", live_id, live_meta)
            .expect("set live meta");

        // 1. Resident path (no sweeper): KV GET AND SQL SELECT both hide `k_exp` and return `k_live`.
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_exp")
                .expect("resident get exp"),
            None,
            "expired resident KV key must be hidden by KV GET without sweeper"
        );
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_live")
                .expect("resident get live")
                .map(|(v, _)| v),
            Some(Value::text("stay"))
        );
        let sql_res = runtime
            .execute_query("SELECT key, value FROM ttl_bench ORDER BY key")
            .expect("resident sql select");
        assert_eq!(sql_res.result.records.len(), 1);
        assert_eq!(
            sql_res.result.records[0].get("key"),
            Some(&Value::text("k_live"))
        );

        // 2. Backed cold-page path (`backing.rs:1231`): persist + install paged backing so
        // records decode straight from B-tree pages and verify TTL metadata is preserved.
        store.persist().expect("persist");
        let manager = store.get_collection("ttl_bench").expect("manager");
        let root = store.collection_root_page("ttl_bench").expect("root");
        let base = PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().expect("pager")),
            root,
        )));
        manager.install_backing(
            Arc::new(base),
            root,
            store.format_version(),
            128 * 1024,
            manager.count() as u64,
        );
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_exp")
                .expect("backed get exp"),
            None,
            "expired backed KV key must remain hidden after paged decode"
        );
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_live")
                .expect("backed get live")
                .map(|(v, _)| v),
            Some(Value::text("stay"))
        );
        let sql_backed = runtime
            .execute_query("SELECT key, value FROM ttl_bench ORDER BY key")
            .expect("backed sql select");
        assert_eq!(sql_backed.result.records.len(), 1);
        assert_eq!(
            sql_backed.result.records[0].get("key"),
            Some(&Value::text("k_live"))
        );

        // 3. Rewriting an expired key before background sweep removes the old physical row
        // must immediately expose the new live value instead of shadowing it behind the
        // older expired physical row.
        runtime
            .execute_query("KV PUT ttl_bench.k_exp = 'reborn'")
            .expect("rewrite expired key");
        assert_eq!(
            runtime
                .get_kv("ttl_bench", "k_exp")
                .expect("get rewritten key")
                .map(|(v, _)| v),
            Some(Value::text("reborn"))
        );
    }
}
