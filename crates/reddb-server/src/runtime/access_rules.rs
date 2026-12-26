//! Sends everything that is not a row to the replicas: users, rights and
//! secrets, the definition of each collection, settings, and which collections
//! were dropped or emptied.
//!
//! A record holds everything there is: the sealed vault (users, rights and
//! secrets), or the whole definition of one collection. The replica replaces
//! what it has, so a record can arrive twice and the newest one always wins.
use super::continuous_materialized_view::{self as materialized_view, MaterializedViewDescriptor};
use super::*;
use crate::auth::vault::SealedVault;
use crate::physical::CollectionContract;
use crate::replication::cdc::{
    server_json_to_wire_json, wire_json_to_server_json, ChangeOperation, ChangeRecord,
};
use reddb_wire::replication::ChangeRecordJsonValue;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

// What a record says about its collection.
const RULES: &str = "access_rules";
const DROPPED: &str = "collection_dropped";
const EMPTIED: &str = "collection_emptied";
// Settings, also encrypted when they can hold a key or a password.
const SETTING: &str = "setting";
const SEALED_SETTING: &str = "sealed_setting";
const KINDS: [&str; 5] = [RULES, DROPPED, EMPTIED, SETTING, SEALED_SETTING];

/// Settings that belong to one server: its files, addresses, memory and
/// position in the replication.
const SERVER_SETTINGS: [&str; 14] = [
    "backup",
    "cache",
    "cluster",
    "grpc",
    "http",
    "logging",
    "redwire",
    "replication",
    "routing",
    "runtime",
    "storage",
    "system",
    "timeline",
    "wal",
];

thread_local! {
    /// The collections that the running statement has changed.
    static CHANGED: RefCell<Option<BTreeSet<String>>> = const { RefCell::new(None) };
}

/// What the contract of a collection does not hold.
#[derive(serde::Deserialize, serde::Serialize)]
struct Definition {
    /// A collection can exist without a contract.
    exists: bool,
    default_ttl_ms: Option<u64>,
    rules: TableRules,
    settings: BTreeMap<String, ChangeRecordJsonValue>,
    versioned: bool,
    /// The time column of a time series, its chunk size and its lifetime.
    time_axis: Option<(String, u64, Option<u64>)>,
    view: Option<MaterializedViewDescriptor>,
    /// A regular view of this name has changed, and nothing else has. Older
    /// replicas skip this field and follow the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    regular_view: Option<ViewChange>,
}

#[derive(serde::Deserialize, serde::Serialize)]
pub(super) enum ViewChange {
    Defined(saved_views::SavedView),
    Dropped,
}

/// The rules of a table that its contract does not hold.
#[derive(Default, serde::Deserialize, serde::Serialize)]
struct TableRules {
    rls_enabled: bool,
    rls_required: bool,
    tenant_column: Option<String>,
    policies: BTreeMap<String, String>,
}

impl TableRules {
    fn stored(store: &crate::storage::UnifiedStore, table: &str) -> RedDBResult<Self> {
        let config = |key: String| store.try_get_config(&key);
        Ok(Self {
            rls_enabled: config(enabled_key(table))? == Some(Value::Boolean(true)),
            rls_required: config(required_key(table))? == Some(Value::Boolean(true)),
            tenant_column: match config(tenant_key(table))? {
                Some(Value::Text(column)) => Some(column.to_string()),
                _ => None,
            },
            policies: rls_catalog::stored_definitions(store, table)?,
        })
    }

    /// Store these rules and return the ones they replace.
    fn save(&self, store: &crate::storage::UnifiedStore, table: &str) -> RedDBResult<Self> {
        let old = Self::stored(store, table)?;
        let set = |key: String, value| store.try_set_config_tree(&key, &value).map(|_| ());
        if self.rls_required != old.rls_required {
            set(required_key(table), flag(self.rls_required))?;
        }
        if self.policies != old.policies {
            rls_catalog::save_definitions(store, table, &self.policies)?;
        }
        if self.rls_enabled != old.rls_enabled {
            set(enabled_key(table), flag(self.rls_enabled))?;
        }
        if self.tenant_column != old.tenant_column {
            let column = self.tenant_column.as_deref();
            set(
                tenant_key(table),
                column.map_or(crate::json!(null), |column| crate::json!(column)),
            )?;
        }
        Ok(old)
    }

    fn is_empty(&self) -> bool {
        !self.rls_enabled
            && !self.rls_required
            && self.tenant_column.is_none()
            && self.policies.is_empty()
    }
}

fn enabled_key(table: &str) -> String {
    format!("rls.enabled.{table}")
}

fn required_key(table: &str) -> String {
    format!("rls.required.{table}")
}

fn tenant_key(table: &str) -> String {
    format!("tenant_tables.{table}.column")
}

fn flag(on: bool) -> crate::serde_json::Value {
    if on {
        crate::json!(true)
    } else {
        crate::json!(null)
    }
}

impl RedDBRuntime {
    /// How large the sealed vault may get. Only a server that has to send it
    /// to replicas has a limit.
    pub(crate) fn vault_limit(&self) -> Option<usize> {
        self.primary_replication()
            .map(|_| crate::transport::max_replicated_entity_bytes().saturating_sub(1024))
    }

    /// Send the saved users, rights and secrets to the replicas. They are
    /// already saved here, so a failure does not undo the change.
    pub(crate) fn publish_vault(&self, sealed: &SealedVault) {
        if self.primary_replication().is_none() {
            return;
        }
        let record = self.access_record(RULES, "", Some(sealed.to_bytes()), None);
        if let Err(error) = self.publish_access_records(vec![record]) {
            tracing::error!(
                target: "reddb::security",
                %error,
                "users and rights were saved here but not sent to the replicas"
            );
        }
    }

    /// Run a statement, then tell the replicas which collections it changed.
    pub(super) fn with_definitions<T>(
        &self,
        statement: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                CHANGED.take();
            }
        }
        if self.primary_replication().is_none() || CHANGED.with_borrow(Option::is_some) {
            return statement();
        }
        CHANGED.set(Some(BTreeSet::new()));
        let reset = Reset;
        let result = statement();
        let changed = CHANGED.take().unwrap_or_default();
        drop(reset);
        // Also after an error: the statement may have changed something first.
        let store = self.db().store();
        let mut published = Ok(());
        for name in changed {
            if store.get_collection(&name).is_some() {
                published = self.publish_definition(&name).and(published);
            }
        }
        result.and_then(|value| published.map(|()| value))
    }

    /// The definition of `name` has changed. The replicas hear about it when
    /// the running statement ends, or now if there is none.
    pub(super) fn definition_changed(&self, name: &str) {
        let in_statement = CHANGED.with_borrow_mut(|changed| match changed {
            Some(changed) => {
                changed.insert(name.into());
                true
            }
            None => false,
        });
        if in_statement {
            return;
        }
        if let Err(error) = self.publish_definition(name) {
            tracing::error!(
                collection = name,
                %error,
                "a changed definition was saved here but not sent to the replicas"
            );
        }
    }

    /// Send the current definition of `name` to the replicas.
    pub(crate) fn publish_definition(&self, name: &str) -> RedDBResult<()> {
        if self.primary_replication().is_none() || !has_definition(name) {
            return Ok(());
        }
        let db = self.db();
        let store = db.store();
        // An older definition must not follow a newer one.
        let _publication = store.vault_publication_lock.lock();
        CHANGED.with_borrow_mut(|changed| {
            if let Some(changed) = changed {
                changed.remove(name);
            }
        });
        let definition = self.definition(&stored_settings(&store)?, name)?;
        let record = self.definition_record(name, db.collection_contract(name), &definition)?;
        self.publish_access_records(vec![record])
    }

    fn definition(
        &self,
        settings: &BTreeMap<String, Value>,
        name: &str,
    ) -> RedDBResult<Definition> {
        let db = self.db();
        let store = db.store();
        // A view can have the name of a table. A replica must keep the rows of
        // that table.
        let view = match self.holds_rows_of_a_view(name)? {
            true => materialized_view::load(&store, name)?,
            false => None,
        };
        Ok(Definition {
            exists: store.get_collection(name).is_some(),
            default_ttl_ms: db.collection_default_ttl_ms(name),
            rules: TableRules::stored(&store, name)?,
            settings: settings_of(settings, name),
            versioned: self.vcs_is_versioned(name)?,
            time_axis: db.hypertables().get(name).map(|spec| {
                (
                    spec.time_column,
                    spec.chunk_interval_ns,
                    spec.default_ttl_ns,
                )
            }),
            view,
            regular_view: None,
        })
    }

    /// Send rows that were stored without a record of their own.
    pub(super) fn publish_rows(
        &self,
        operation: ChangeOperation,
        collection: &str,
        ids: &[EntityId],
    ) -> RedDBResult<()> {
        if self.primary_replication().is_none() {
            return Ok(());
        }
        let store = self.db().store();
        for ids in ids.chunks(256) {
            let records = ids.iter().filter_map(|id| {
                let row = store.get(collection, *id)?;
                let metadata = store.get_metadata(collection, *id).unwrap_or_default();
                Some(self.row_record(operation, "table_row", collection, &row, &metadata))
            });
            self.stage_or_publish_logical_records(records.collect())?;
        }
        Ok(())
    }

    /// Change a setting, here and on the replicas. One that belongs to a single
    /// server stays here. So does one that can hold a key or a password when
    /// there is no vault to encrypt it.
    pub(crate) fn change_setting(
        &self,
        key: &str,
        value: &crate::serde_json::Value,
    ) -> RedDBResult<usize> {
        let store = self.db().store();
        let save = || {
            store
                .try_set_config_tree(key, value)
                .map_err(RedDBError::from)
        };
        if self.primary_replication().is_none() {
            return save();
        }
        let mut settings = crate::serde_json::Map::new();
        let mut secrets = crate::serde_json::Map::new();
        each_setting(key, value, &mut |key, value| {
            if is_server_setting(key) {
                return;
            }
            let group = if impl_login_protection::is_sensitive_config_key(key) {
                &mut secrets
            } else {
                &mut settings
            };
            group.insert(key.to_string(), value.clone());
        });
        let bytes = |settings| {
            let settings = crate::serde_json::Value::Object(settings);
            settings.to_string_compact().into_bytes()
        };
        let mut records = Vec::new();
        if !settings.is_empty() {
            records.push((SETTING, bytes(settings)));
        }
        if !secrets.is_empty() {
            let auth = self.inner.auth_store.read().clone();
            if let Some(auth) = auth.filter(|auth| auth.is_vault_backed()) {
                auth.ensure_vault_secret_key_result()
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
                let key = auth.vault_secret_key().ok_or_else(|| {
                    RedDBError::Internal("the vault has no key for this setting".into())
                })?;
                let sealed = impl_dml_crypto::encrypt_secret_payload(&key, &bytes(secrets));
                records.push((SEALED_SETTING, sealed));
            } else {
                tracing::warn!(
                    setting = key,
                    "this setting was not sent to the replicas: \
                     it can hold a secret, and there is no vault to encrypt it"
                );
            }
        }
        if records.is_empty() {
            return save();
        }
        let records = records
            .into_iter()
            .map(|(kind, bytes)| {
                Self::catalog_envelope(&self.access_record(kind, "red.config", Some(bytes), None))
            })
            .collect::<RedDBResult<_>>()?;
        let _publication = store.vault_publication_lock.lock();
        self.change_and_publish(save, records)
    }

    /// Repeat the rules of every protected table and vault. A primary that stopped
    /// between a change and its record would otherwise leave replicas behind.
    pub(super) fn publish_all_table_rules(&self) -> RedDBResult<()> {
        if self.primary_replication().is_none() {
            return Ok(());
        }
        let db = self.db();
        let store = db.store();
        let _publication = store.vault_publication_lock.lock();
        let settings = stored_settings(&store)?;
        let mut records = Vec::new();
        for contract in db.collection_contracts() {
            let table = contract.name.clone();
            let rules = TableRules::stored(&store, &table)?;
            let masked = contract
                .declared_columns
                .iter()
                .any(|column| column.masking.is_some());
            let vault = contract.declared_model == crate::catalog::CollectionModel::VAULT;
            if has_definition(&table) && (masked || vault || !rules.is_empty()) {
                let definition = self.definition(&settings, &table)?;
                records.push(self.definition_record(&table, Some(contract), &definition)?);
            }
        }
        self.send_at_start(|| {
            for batch in records.chunks(256) {
                self.publish_access_records(batch.to_vec())?;
            }
            Ok(())
        })
    }

    /// Send what a primary repeats at its start, and remember which log
    /// positions that took. See `demote_to_replica_in_process`.
    fn send_at_start<T>(&self, send: impl FnOnce() -> T) -> T {
        let Some(primary) = self.primary_replication() else {
            return send();
        };
        let before = primary.current_logical_lsn();
        let sent = send();
        let after = primary.current_logical_lsn();
        let mut records = self.inner.replication_state.start_records.lock();
        *records = match *records {
            Some((first, last)) if last == before => Some((first, after)),
            // Something else was written in between.
            Some(earlier) => Some(earlier),
            None => Some((before, after)),
        };
        sent
    }

    /// Tell the replicas that `name` is about to be dropped. The caller holds
    /// the publication lock until the collection is gone. If the server stops
    /// in between, its next start finishes the drop.
    pub(super) fn publish_collection_drop(&self, name: &str) -> RedDBResult<()> {
        if self.primary_replication().is_none() {
            return Ok(());
        }
        let created = created_at(&self.db(), name);
        self.publish_access_records(vec![self.access_record(DROPPED, name, None, created)])
    }

    /// Delete `ids`, which are all the rows of `name`. The caller holds the
    /// publication lock.
    pub(super) fn delete_all_rows(
        &self,
        name: &str,
        ids: &[EntityId],
    ) -> RedDBResult<Vec<EntityId>> {
        let emptied = self.access_record(EMPTIED, name, None, None);
        let records = vec![Self::catalog_envelope(&emptied)?];
        self.delete_and_publish(records, |store| store.delete_all_rows(name, ids))
    }

    /// Delete old versions of a vault value. The caller holds the publication
    /// lock.
    pub(super) fn delete_vault_versions(
        &self,
        vault: &str,
        ids: &[EntityId],
    ) -> RedDBResult<Vec<EntityId>> {
        let deleted = ids.iter().map(|id| {
            let mut record = self.access_record("vault", vault, None, None);
            record.operation = ChangeOperation::Delete;
            record.entity_id = id.raw();
            record
        });
        self.delete_and_publish(deleted.collect(), |store| store.delete_batch(vault, ids))
    }

    fn delete_and_publish(
        &self,
        records: Vec<ChangeRecord>,
        delete: impl FnOnce(
            &crate::storage::UnifiedStore,
        ) -> Result<Vec<EntityId>, crate::storage::StoreError>,
    ) -> RedDBResult<Vec<EntityId>> {
        let store = self.db().store();
        let delete = || delete(&store).map_err(|error| RedDBError::Internal(error.to_string()));
        if self.primary_replication().is_none() {
            return delete();
        }
        self.change_and_publish(delete, records)
    }

    /// Change the saved definition of a regular view, here and on the replicas.
    /// The caller holds the publication lock.
    pub(super) fn change_saved_view(&self, name: &str, change: ViewChange) -> RedDBResult<()> {
        let store = self.db().store();
        if self.primary_replication().is_none() || !has_definition(name) {
            return saved_views::save(&store, name, &change);
        }
        // An older version can have given the name to a table. An older replica
        // must keep the rules of that table.
        let mut definition = self.definition(&stored_settings(&store)?, name)?;
        definition.regular_view = Some(change);
        let contract = self.db().collection_contract(name);
        let record = self.definition_record(name, contract, &definition)?;
        let save = || match &definition.regular_view {
            Some(change) => saved_views::save(&store, name, change),
            None => Ok(()),
        };
        self.change_and_publish(save, vec![Self::catalog_envelope(&record)?])
    }

    /// Change stored rows and tell the replicas in the same commit.
    fn change_and_publish<T>(
        &self,
        change: impl FnOnce() -> RedDBResult<T>,
        records: Vec<ChangeRecord>,
    ) -> RedDBResult<T> {
        let store = self.db().store();
        let (changed, flush) = store.with_deferred_paged_registry_flush(|| {
            let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
            let changed = change()?;
            self.persist_logical_outbox(records, 0, capture.finish())?;
            Ok::<_, RedDBError>(changed)
        });
        if flush {
            store.flush_paged_registry()?;
        }
        let changed = changed?;
        self.recover_transactional_replication()?;
        Ok(changed)
    }

    /// The record that takes a new vault value to the replicas. The value is
    /// sent as it is stored: encrypted.
    pub(super) fn vault_value_record(
        &self,
        vault: &str,
        entity: &crate::storage::UnifiedEntity,
        metadata: &crate::storage::Metadata,
    ) -> Option<ChangeRecord> {
        self.primary_replication()?;
        Some(self.row_record(ChangeOperation::Insert, "vault", vault, entity, metadata))
    }

    fn row_record(
        &self,
        operation: ChangeOperation,
        kind: &str,
        collection: &str,
        row: &crate::storage::UnifiedEntity,
        metadata: &crate::storage::Metadata,
    ) -> ChangeRecord {
        let version = self.db().store().format_version();
        let bytes = crate::storage::UnifiedStore::serialize_entity(row, version);
        let metadata = (!metadata.fields.is_empty()).then(|| {
            server_json_to_wire_json(crate::application::entity::metadata_to_json(metadata))
        });
        let mut record = self.access_record(kind, collection, Some(bytes), metadata);
        record.operation = operation;
        record.entity_id = row.id.raw();
        record
    }

    /// Remove everything a replica knows about a collection that the primary
    /// dropped.
    fn remove_dropped_collection(&self, name: &str) -> RedDBResult<()> {
        let indexes = &self.inner.index_store;
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let db = self.db();
        let store = db.store();
        for index in indexes.list_indices(name) {
            indexes.drop_index(&index.name, name);
        }
        self.clear_dropped_rls_definitions(name)?;
        self.remove_table_masking(name);
        if store.collection_async_window_ms(name).is_some() {
            store.set_collection_async_window_ms(name, None);
            store.try_set_config_tree(
                &format!("durability.collection.{name}"),
                &crate::json!(null),
            )?;
        }
        if store
            .get_collection(name)
            .is_some_and(|rows| rows.has_observed_extra_row_fields() || rows.has_backing())
        {
            let key = format!("table_custom_fields.{name}");
            store.try_set_storage_metadata_value(&key, Value::Null)?;
        }
        self.clear_sealed_timeseries(name)?;
        let hypertable = db.hypertables().unregister(name).is_some();
        remove_stored_collection(&db, name)?;
        self.forget_dropped_table_rls(name)?;
        impl_timeseries::remove_timeseries_records(&store, name);
        impl_queue::remove_queue_metadata(&store, name);
        let mut views = self.inner.views.write();
        if views.get(name).is_some_and(|view| view.materialized) {
            views.remove(name);
            self.inner.materialized_views.write().remove(name);
        }
        drop(views);
        self.queue_hot_index().invalidate_queue(name);
        db.invalidate_vector_index(name);
        self.clear_table_planner_stats(name);
        if let Some(auth) = self.inner.auth_store.read().clone() {
            auth.invalidate_visible_collections_cache();
        }
        if hypertable {
            db.persist_metadata()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        self.schema_vocabulary_apply(
            crate::runtime::schema_vocabulary::DdlEvent::DropCollection {
                collection: name.into(),
            },
        );
        Ok(())
    }

    /// Join users and rights with replication when the server gets its store.
    pub(super) fn start_access_rules(&self, auth: &crate::auth::store::AuthStore) {
        let store = self.db().store();
        let _publication = store.vault_publication_lock.lock();
        let synced = if self.primary_replication().is_some() {
            self.send_at_start(|| auth.publish_saved_vault())
        } else if self.is_replica() {
            auth.reload_vault()
        } else {
            Ok(())
        };
        if let Err(error) = synced {
            tracing::error!(
                target: "reddb::security",
                %error,
                "could not load the users and rights"
            );
        }
    }

    fn definition_record(
        &self,
        name: &str,
        contract: Option<CollectionContract>,
        definition: &Definition,
    ) -> RedDBResult<ChangeRecord> {
        let contract =
            contract.map(|contract| crate::physical::serialize_collection_contracts(&[contract]));
        let definition = ::serde_json::to_value(definition)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        Ok(self.access_record(RULES, name, contract, Some(definition)))
    }

    fn access_record(
        &self,
        kind: &str,
        collection: &str,
        entity_bytes: Option<Vec<u8>>,
        metadata: Option<ChangeRecordJsonValue>,
    ) -> ChangeRecord {
        ChangeRecord {
            term: self.current_replication_term(),
            lsn: 0,
            timestamp: crate::utils::now_unix_millis(),
            operation: ChangeOperation::AccessRules,
            collection: collection.into(),
            entity_kind: kind.into(),
            entity_id: 0,
            entity_bytes,
            metadata,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        }
    }

    /// Follow the stored rules of `table`. The strict steps come first: rows
    /// must never be open while the rules change.
    fn load_table_rules(&self, table: &str, rules: &TableRules) -> RedDBResult<()> {
        let enabled = rules.rls_enabled || rules.tenant_column.is_some();
        if rules.rls_enabled || rules.rls_required {
            self.inner.rls_requires_policy.write().insert(table.into());
        }
        if enabled {
            self.set_rls_enabled(table, true);
        }
        if let Some(column) = &rules.tenant_column {
            self.install_tenant_policy(table, column);
        }
        self.restore_rls_definitions(table)?;
        self.inner
            .rls_policies
            .write()
            .retain(|(owner, name), _| match name.as_str() {
                _ if owner != table => true,
                "__tenant_iso" => rules.tenant_column.is_some(),
                name => rules.policies.contains_key(name),
            });
        if rules.tenant_column.is_none() {
            self.inner.tenant_tables.write().remove(table);
        }
        if !enabled {
            self.set_rls_enabled(table, false);
        }
        Ok(())
    }

    fn set_rls_enabled(&self, table: &str, enabled: bool) {
        let mut tables = self.inner.rls_enabled_tables.write();
        if enabled {
            tables.insert(table.into());
        } else {
            tables.remove(table);
        }
        self.inner
            .rls_enabled_count
            .store(tables.len(), std::sync::atomic::Ordering::Release);
    }
}

/// A contract was saved. One that came from a record does not get here.
pub(crate) fn contract_saved(db: &RedDB, name: &str) {
    let runtime = db.runtime.get().and_then(WeakRuntime::upgrade);
    if let Some(runtime) = runtime.filter(|runtime| runtime.primary_replication().is_some()) {
        runtime.definition_changed(name);
    }
}

/// Follow a record on a replica, or in a database that is being restored.
pub(crate) fn apply(db: &RedDB, record: &ChangeRecord) -> RedDBResult<()> {
    let runtime = db.runtime.get().and_then(WeakRuntime::upgrade);
    let name = record.collection.as_str();
    if let Some(runtime) = &runtime {
        if let Some(primary) = runtime.primary_replication() {
            // A primary makes the change itself. Only a drop that a crash cut
            // short is left to finish, unless the name is in use again.
            if record.entity_kind == DROPPED
                && primary.needs_boot_projection_reconcile()
                && record.metadata.is_some()
                && record.metadata == created_at(db, name)
            {
                runtime.remove_dropped_collection(name)?;
            }
            return Ok(());
        }
    }
    if db.options().read_only {
        return Err(invalid_record());
    }
    // A record that fails can have changed something already.
    let _answers = runtime.as_ref().map(|r| r.forget_answers_after());
    match record.entity_kind.as_str() {
        kind if !KINDS.contains(&kind) => return Err(invalid_record()),
        RULES if name.is_empty() => apply_vault(db, runtime.as_ref(), record)?,
        SETTING | SEALED_SETTING => apply_setting(db, runtime.as_ref(), record)?,
        _ if !has_definition(name) => return Err(invalid_record()),
        RULES => apply_definition(db, runtime.as_ref(), record)?,
        DROPPED => match &runtime {
            Some(runtime) => runtime.remove_dropped_collection(name)?,
            None => {
                let store = db.store();
                let _publication = store.vault_publication_lock.lock();
                TableRules::default().save(&store, name)?;
                remove_stored_collection(db, name)?;
            }
        },
        EMPTIED => match &runtime {
            Some(runtime) => {
                runtime.truncate_collection_entities(name)?;
                db.invalidate_vector_index(name);
                runtime.clear_table_planner_stats(name);
            }
            None => {
                let store = db.store();
                if let Some(rows) = store.get_collection(name) {
                    // `query_all` misses the rows that are only on disk.
                    let _publication = store.vault_publication_lock.lock();
                    let mut ids = Vec::new();
                    rows.try_for_each_physical_with_metadata(|row, _| {
                        ids.push(row.id);
                        true
                    })?;
                    store.delete_batch(name, &ids)?;
                }
            }
        },
        _ => return Err(invalid_record()),
    }
    Ok(())
}

/// The other `red.*` collections are the same on every server.
fn has_definition(name: &str) -> bool {
    name == "red.vault" || !(name.is_empty() || is_system_schema_name(name))
}

fn is_server_setting(key: &str) -> bool {
    let group = key.split('.').next().unwrap_or(key).trim();
    SERVER_SETTINGS
        .iter()
        .any(|setting| group.eq_ignore_ascii_case(setting))
        || engine_config_keys::is_server_state(key)
}

/// Visit the single settings in `value`, as they are stored.
fn each_setting(
    key: &str,
    value: &crate::serde_json::Value,
    visit: &mut dyn FnMut(&str, &crate::serde_json::Value),
) {
    match value.as_object() {
        Some(parts) => parts
            .iter()
            .for_each(|(part, value)| each_setting(&format!("{key}.{part}"), value, visit)),
        None => visit(key, value),
    }
}

/// Every stored setting with its newest value.
fn stored_settings(store: &crate::storage::UnifiedStore) -> RedDBResult<BTreeMap<String, Value>> {
    let mut settings = BTreeMap::<String, (u64, Value)>::new();
    if let Some(rows) = store.get_collection("red.config") {
        rows.try_scan_for_each(None, usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            if let Some(Value::Text(key)) = row.get_field("key") {
                let id = entity.id.raw();
                if settings.get::<str>(key).is_none_or(|(old, _)| *old < id) {
                    let value = row.get_field("value").cloned().unwrap_or(Value::Null);
                    settings.insert(key.to_string(), (id, value));
                }
            }
            true
        })?;
    }
    let settings = settings.into_iter();
    Ok(settings.map(|(key, (_, value))| (key, value)).collect())
}

/// The settings that belong to the collection `name`. One that was removed is
/// stored, and sent, as null.
fn settings_of(
    settings: &BTreeMap<String, Value>,
    name: &str,
) -> BTreeMap<String, ChangeRecordJsonValue> {
    let mut found = BTreeMap::new();
    let mut add = |key: &String, value: &Value| {
        found.insert(key.clone(), server_json_to_wire_json(value.to_json()));
    };
    for key in [
        format!("collection.{name}.kind"),
        format!("collection_tenants.{name}"),
        red_schema::creator_key(name),
        format!("durability.collection.{name}"),
    ] {
        if let Some(value) = settings.get(&key) {
            add(&key, value);
        }
    }
    for prefix in [
        format!("collection.{name}.signed_writes."),
        format!("metrics.{name}."),
        format!("partition.{name}."),
        format!("queue.{name}."),
        format!("vault.{name}."),
    ] {
        settings
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.starts_with(&prefix))
            .for_each(|(key, value)| add(key, value));
    }
    found
}

/// Tells a collection from a later one with the same name.
fn created_at(db: &RedDB, name: &str) -> Option<ChangeRecordJsonValue> {
    let created = db.collection_contract(name)?.created_at_unix_ms;
    Some(u64::try_from(created).unwrap_or(u64::MAX).into())
}

pub(super) fn remove_stored_collection(db: &RedDB, name: &str) -> RedDBResult<()> {
    let store = db.store();
    let internal = |error: String| RedDBError::Internal(error);
    materialized_view::remove_by_name(&store, name)?;
    if store.get_collection(name).is_some() {
        store
            .drop_collection(name)
            .map_err(|error| internal(error.to_string()))?;
    }
    db.clear_collection_default_ttl_ms(name);
    // Also for a collection whose contract never arrived.
    red_schema::set_collection_tenant(&store, name, None, 0)?;
    if db.collection_contract(name).is_some() {
        db.remove_collection_contract(name)
            .map_err(|error| internal(error.to_string()))?;
    }
    Ok(())
}

fn invalid_record() -> RedDBError {
    RedDBError::InvalidOperation("invalid replicated access rules".into())
}

fn apply_vault(
    db: &RedDB,
    runtime: Option<&RedDBRuntime>,
    record: &ChangeRecord,
) -> RedDBResult<()> {
    let bytes = record.entity_bytes.as_deref().ok_or_else(invalid_record)?;
    let sealed = SealedVault::from_bytes(bytes).map_err(|_| invalid_record())?;
    let store = db.store();
    let Some(pager) = store.pager() else {
        return Ok(());
    };
    let _publication = store.vault_publication_lock.lock();
    let auth = runtime.and_then(|runtime| runtime.inner.auth_store.read().clone());
    match auth {
        Some(auth) => auth.install_sealed_vault(&sealed, pager),
        None => sealed.write(pager).map_err(Into::into),
    }
    .map_err(|error| {
        RedDBError::Internal(format!(
            "could not load the primary's users and rights: {error}. \
             Start this replica with the primary's vault certificate or passphrase"
        ))
    })
}

fn apply_setting(
    db: &RedDB,
    runtime: Option<&RedDBRuntime>,
    record: &ChangeRecord,
) -> RedDBResult<()> {
    let bytes = record.entity_bytes.as_deref().ok_or_else(invalid_record)?;
    let opened = match (record.entity_kind.as_str(), runtime) {
        (SETTING, _) => bytes.to_vec(),
        (_, None) => {
            tracing::warn!("a changed setting is encrypted and was not restored");
            return Ok(());
        }
        (_, Some(runtime)) => runtime
            .secret_aes_key()
            .and_then(|key| impl_dml_crypto::decrypt_secret_payload(&key, bytes))
            .ok_or_else(|| {
                RedDBError::Internal(
                    "could not read a setting of the primary. \
                     Start this replica with the primary's vault certificate or passphrase"
                        .into(),
                )
            })?,
    };
    let change: crate::serde_json::Value =
        crate::json::from_slice(&opened).map_err(|_| invalid_record())?;
    let store = db.store();
    for (key, value) in change.as_object().ok_or_else(invalid_record)? {
        if is_server_setting(key) {
            continue;
        }
        store.try_set_config_tree(key, value)?;
        if key == durability_setting::SETTING {
            durability_setting::note_change(&store)?;
        }
        // The other settings are read when they are used, or at the next start.
        if crate::auth::login_config::touches_settings(key) {
            if let Some(runtime) = runtime {
                runtime.reload_login_settings();
            }
        }
    }
    Ok(())
}

fn apply_definition(
    db: &RedDB,
    runtime: Option<&RedDBRuntime>,
    record: &ChangeRecord,
) -> RedDBResult<()> {
    use reddb_engine::catalog::codec::collection_contract_to_json;
    let table = &record.collection;
    let definition: Definition = record
        .metadata
        .clone()
        .and_then(|definition| ::serde_json::from_value(definition).ok())
        .ok_or_else(invalid_record)?;
    if let Some(change) = &definition.regular_view {
        return saved_views::follow(&db.store(), runtime, table, change);
    }
    let rules = &definition.rules;
    let contract = match &record.entity_bytes {
        Some(bytes) => {
            let mut contracts = crate::physical::deserialize_collection_contracts(bytes)
                .map_err(|_| invalid_record())?;
            let contract = contracts.pop().filter(|contract| contract.name == *table);
            Some(contract.ok_or_else(invalid_record)?)
        }
        None => None,
    };

    let store = db.store();
    let old = {
        let _publication = store.vault_publication_lock.lock();
        let old = rules.save(&store, table)?;
        if let Some(contract) = &contract {
            let same = db.collection_contract(table).is_some_and(|saved| {
                collection_contract_to_json(&saved) == collection_contract_to_json(contract)
            });
            if !same {
                db.save_received_contract(contract.clone())
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
        }
        if let Some(ttl_ms) = definition.default_ttl_ms {
            db.set_collection_default_ttl_ms(table.clone(), ttl_ms);
        }
        if store.get_collection(table).is_none() && (definition.exists || contract.is_some()) {
            store.create_collection(table)?;
            if contract.as_ref().is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::Queue
            }) {
                queue_storage_index::prepare_queue_store(&store, table)?;
            }
        }
        for (key, value) in &definition.settings {
            let value = wire_json_to_server_json(value);
            let saved = store.try_get_config(key)?.unwrap_or(Value::Null);
            if saved.to_json() != value {
                store.try_set_config_tree(key, &value)?;
            }
        }
        if let Some((column, chunk_ns, ttl_ns)) = &definition.time_axis {
            if db.hypertables().get(table).is_none() {
                let mut spec = crate::storage::timeseries::HypertableSpec::new(
                    table.clone(),
                    column.clone(),
                    *chunk_ns,
                );
                spec.default_ttl_ns = *ttl_ns;
                spec.chunks_complete = store
                    .get_collection(table)
                    .is_none_or(|manager| manager.count() == 0);
                db.hypertables().register(spec);
                db.persist_metadata()
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
        }
        if let Some(view) = &definition.view {
            if !materialized_view::rows_can_stay(&store, view)? {
                store.refresh_collection(table, Vec::new())?;
            }
            materialized_view::follow_descriptor(&store, view)?;
            if let Some(runtime) = runtime {
                runtime.load_materialized_view(view)?;
            }
        }
        if let Some(runtime) = runtime {
            if let Some(contract) = &contract {
                runtime.sync_table_masking_from_contract(contract);
            }
            runtime.load_table_rules(table, rules)?;
        }
        old
    };
    if let Some(runtime) = runtime {
        // Index changes take the table's topology lock, which comes before
        // the publication lock.
        if old.tenant_column != rules.tenant_column {
            runtime.drop_tenant_index(table);
        }
        if let Some(column) = &rules.tenant_column {
            runtime.ensure_tenant_index(table, column);
        }
        if runtime.vcs_is_versioned(table)? != definition.versioned {
            runtime.vcs_set_versioned(table, definition.versioned)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/support/handoff.rs"]
mod handoff;

#[cfg(all(test, not(target_family = "wasm")))]
#[path = "../../tests/support/checkpoint_demotion.rs"]
mod checkpoint_demotion;

#[cfg(all(test, not(target_family = "wasm")))]
#[path = "../../tests/support/primary_loss.rs"]
mod primary_loss;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, AuthError, Role, UserId};
    use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
    use crate::replication::ReplicationConfig;
    use crate::runtime::execution_context::{
        clear_current_auth_identity, clear_current_connection_id, set_current_auth_principal,
        set_current_connection_id,
    };
    use std::path::Path;

    const CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    fn open(path: &Path, replication: ReplicationConfig) -> (RedDBRuntime, Arc<AuthStore>) {
        open_with(small(path, replication))
    }

    fn small(path: &Path, replication: ReplicationConfig) -> RedDBOptions {
        let profile = crate::StorageDeployPreset::PrimaryReplicaSmall.selection();
        RedDBOptions::persistent(path)
            .with_storage_profile(profile)
            .expect("profile")
            .with_replication(replication)
    }

    /// A standalone database, where a checkpoint moves the rows out of memory.
    fn open_on_disk(path: &Path) -> (RedDBRuntime, Arc<AuthStore>) {
        let options = RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        open_with(options)
    }

    fn open_with(options: RedDBOptions) -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let config = AuthConfig {
            enabled: true,
            vault_enabled: true,
            ..AuthConfig::default()
        };
        let pager = Arc::clone(runtime.db().store().pager().expect("pager"));
        let auth = AuthStore::with_vault_certificate(config, pager, CERTIFICATE).expect("vault");
        let auth = Arc::new(auth);
        runtime.set_auth_store(Arc::clone(&auth));
        (runtime, auth)
    }

    fn published(primary: &RedDBRuntime, after: u64) -> Vec<Vec<u8>> {
        let log = primary.primary_replication().expect("primary");
        let records = log.wal_buffer.read_since(after, usize::MAX);
        records.into_iter().map(|(_, bytes)| bytes).collect()
    }

    /// Apply what the primary published since the applier's position.
    fn follow(primary: &RedDBRuntime, replica: &RedDBRuntime, applier: &LogicalChangeApplier) {
        for bytes in published(primary, applier.last_applied_lsn()) {
            let record = ChangeRecord::decode(&bytes).expect("record");
            applier
                .apply(&replica.db(), &record, ApplyMode::Replica)
                .expect("apply");
            impl_replica_loop::sync_replicated_change_aux_state(replica, &record);
        }
    }

    fn answer(runtime: &RedDBRuntime, sql: &str) -> Vec<Vec<Option<Value>>> {
        let result = runtime.execute_query(sql).expect(sql).result;
        let cells = |row: &crate::storage::query::unified::UnifiedRecord| -> Vec<_> {
            let columns = result.columns.iter();
            columns.map(|column| row.get(column).cloned()).collect()
        };
        result.records.iter().map(cells).collect()
    }

    fn logs_in(auth: &AuthStore, user: &str) -> bool {
        auth.authenticate(user, "secret").is_ok()
    }

    #[test]
    fn users_rights_and_secrets_follow_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);

        users.create_user("alice", "secret", Role::Write).unwrap();
        users.create_user("bob", "secret", Role::Read).unwrap();
        let key = users.create_api_key("alice", "app", Role::Write).unwrap();
        users
            .vault_kv_try_set("app.token".into(), "plain-secret-value".into())
            .unwrap();
        let user = UserId::platform("alice");
        users.add_user_to_group(&user, "staff").unwrap();
        follow(&primary, &replica, &applier);
        assert_eq!(copied.user_attributes(&user).groups, ["staff"]);
        assert!(logs_in(&copied, "alice") && logs_in(&copied, "bob"));
        assert!(copied.validate_token(&key.key).is_some());
        assert_eq!(
            copied.vault_kv_get("app.token").as_deref(),
            Some("plain-secret-value")
        );

        let session = copied.authenticate("alice", "secret").unwrap().token;
        let lease = |user: &str| {
            copied
                .acquire_connection_lease(&UserId::platform(user))
                .expect("lease")
        };
        let (alice, bob) = (lease("alice"), lease("bob"));
        users.delete_user("alice").unwrap();
        users.create_user("carol", "secret", Role::Read).unwrap();
        assert!(!alice.account().ended(), "the replica has not followed yet");
        follow(&primary, &replica, &applier);
        assert!(!logs_in(&copied, "alice") && logs_in(&copied, "carol"));
        assert!(copied.user_attributes(&user).groups.is_empty());
        assert!(copied.validate_token(&session).is_none());
        assert!(copied.validate_token(&key.key).is_none());
        assert!(alice.account().ended());
        assert!(!bob.account().ended());

        for bytes in published(&primary, 0) {
            for text in ["plain-secret-value", "carol", key.key.as_str()] {
                let hidden = !bytes
                    .windows(text.len())
                    .any(|part| part == text.as_bytes());
                assert!(hidden, "the replication log shows {text}");
            }
        }

        // A replica makes no changes of its own.
        let role = crate::replication::ReplicationRole::Replica {
            primary_addr: "http://127.0.0.1:1".into(),
        };
        replica.inner.write_gate.set_role(role);
        let session = copied.authenticate("bob", "secret").unwrap().token;
        for refused in [
            copied.change_password("bob", "secret", "other"),
            copied.delete_user("bob"),
            copied.create_user("dave", "secret", Role::Read).map(|_| ()),
            copied.vault_kv_try_set("app.token".into(), "other".into()),
        ] {
            assert!(matches!(refused, Err(AuthError::OnReplica)), "{refused:?}");
        }
        assert!(logs_in(&copied, "bob") && !logs_in(&copied, "dave"));
        assert!(copied.validate_token(&session).is_some());

        // The replica takes over as primary.
        users.change_password("bob", "secret", "new").unwrap();
        follow(&primary, &replica, &applier);
        drop((alice, bob, copied, replica));
        let (_promoted, copied) = open(&replica_path, ReplicationConfig::primary());
        assert!(!logs_in(&copied, "alice") && logs_in(&copied, "carol"));
        assert!(!logs_in(&copied, "bob") && copied.authenticate("bob", "new").is_ok());
        assert_eq!(
            copied.vault_kv_get("app.token").as_deref(),
            Some("plain-secret-value")
        );
        copied.delete_user("carol").unwrap();
    }

    /// A replica refuses a kind that is not in `KINDS`, and this test fails
    /// for one that it does not send.
    #[test]
    fn every_kind_of_record_reaches_a_replica() {
        let directory = tempfile::tempdir().expect("directory");
        let (primary, users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        users.create_user("alice", "secret", Role::Read).unwrap();
        for sql in [
            "CREATE TABLE kept (id INT)",
            "INSERT INTO kept (id) VALUES (1)",
            "TRUNCATE COLLECTION kept",
            "CREATE TABLE gone (id INT)",
            "DROP TABLE gone",
            "SET CONFIG app.color = 'blue'",
            "SET CONFIG ai.note = 'hidden'",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        let mut kinds = BTreeSet::new();
        for bytes in published(&primary, 0) {
            let record = ChangeRecord::decode(&bytes).expect("record");
            for member in record.refresh_records.iter().flatten() {
                let member = ChangeRecord::decode(member).expect("member");
                if member.operation == ChangeOperation::AccessRules {
                    kinds.insert(member.entity_kind);
                }
            }
        }
        assert_eq!(kinds, BTreeSet::from(KINDS.map(String::from)));

        follow(&primary, &replica, &LogicalChangeApplier::new(0));
        assert!(logs_in(&copied, "alice"));
        assert_eq!(stored_rows(&replica, "kept"), Some(0));
        assert_eq!(stored_rows(&replica, "gone"), None);
        for key in ["app.color", "ai.note"] {
            let setting = |runtime: &RedDBRuntime| runtime.db().store().try_get_config(key);
            assert!(setting(&primary).expect(key).is_some(), "{key}");
            assert_eq!(setting(&replica).expect(key), setting(&primary).unwrap());
        }
    }

    #[test]
    fn a_primary_repeats_its_users_after_a_restart() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("primary.rdb");
        {
            let (_primary, users) = open(&path, ReplicationConfig::primary());
            users.create_user("alice", "secret", Role::Read).unwrap();
        }
        let (primary, _users) = open(&path, ReplicationConfig::primary());
        let last = published(&primary, 0).pop().expect("a record");
        let (replica, copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let last = ChangeRecord::decode(&last).unwrap();
        LogicalChangeApplier::apply_record(&replica.db(), &last, ApplyMode::Replica).unwrap();
        assert!(logs_in(&copied, "alice"));
    }

    /// A primary repeats the rules of `red.vault` at every start, also without
    /// a login. A replica that refused this record never followed again.
    #[test]
    fn a_replica_follows_after_restarts_of_both_sides() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};

        for login in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let start = |name: &str, replication: ReplicationConfig| {
                let path = directory.path().join(name);
                if login {
                    let (runtime, users) = open(&path, replication);
                    (Some(users), runtime)
                } else {
                    let options = small(&path, replication);
                    let runtime = RedDBRuntime::with_options(options).expect("runtime");
                    (None, runtime)
                }
            };
            let reads = |runtime: &RedDBRuntime, user: &str| {
                set_current_auth_principal(UserId::platform(user), Role::Read);
                let answer = runtime.execute_query("SELECT id FROM kept");
                clear_current_auth_identity();
                answer.is_ok()
            };
            let mut primary = start("primary.rdb", ReplicationConfig::primary());
            let mut replica = start("replica.rdb", ReplicationConfig::standalone());
            let create = "CREATE TABLE kept (id INT)";
            primary.1.execute_query(create).expect(create);
            let mut position = 0;
            let restarts = [
                (false, false),
                (true, true),
                (true, true),
                (true, false),
                (false, true),
            ];
            for (round, (restart_primary, restart_replica)) in restarts.into_iter().enumerate() {
                if restart_primary {
                    drop(primary);
                    primary = start("primary.rdb", ReplicationConfig::primary());
                    let repeated = published(&primary.1, position);
                    assert!(!repeated.is_empty(), "the start sends a record");
                }
                if restart_replica {
                    drop(replica);
                    replica = start("replica.rdb", ReplicationConfig::standalone());
                }
                let run = |sql: String| {
                    primary.1.execute_query(&sql).expect(&sql);
                };
                run(format!("INSERT INTO kept (id) VALUES ({round})"));
                run(format!("CREATE TABLE table_{round} (id INT)"));
                if round > 0 {
                    run(format!("DROP TABLE table_{}", round - 1));
                }
                if let Some(users) = &primary.0 {
                    let root = UserId::platform("root");
                    let name = |round: usize| format!("user_{round}");
                    let user = |round| GrantPrincipal::User(UserId::platform(name(round)));
                    let kept = Resource::table_from_name("kept");
                    let read = vec![Action::Select];
                    users
                        .create_user(&name(round), "secret", Role::Read)
                        .expect("user");
                    users
                        .grant(
                            &root,
                            Role::Admin,
                            user(round),
                            kept.clone(),
                            read.clone(),
                            false,
                            None,
                        )
                        .expect("grant");
                    if round > 0 {
                        users
                            .revoke(&root, Role::Admin, &user(round - 1), &kept, &read)
                            .expect("revoke");
                    }
                }

                let applier = LogicalChangeApplier::new(position);
                follow(&primary.1, &replica.1, &applier);
                position = applier.last_applied_lsn();
                let context = format!("login {login}, round {round}");
                assert_eq!(
                    stored_rows(&replica.1, "kept"),
                    Some(round + 1),
                    "{context}"
                );
                let table = |round: usize| stored_rows(&replica.1, &format!("table_{round}"));
                assert_eq!(table(round), Some(0), "{context}");
                if round > 0 {
                    assert_eq!(table(round - 1), None, "{context}");
                }
                if let Some(copied) = &replica.0 {
                    let new = format!("user_{round}");
                    assert!(logs_in(copied, &new), "{context}");
                    assert!(reads(&replica.1, &new), "{context}");
                    if round > 0 {
                        let old = format!("user_{}", round - 1);
                        assert!(logs_in(copied, &old), "{context}");
                        assert!(!reads(&replica.1, &old), "{context}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_change_that_replicas_cannot_receive_is_refused() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("primary.rdb");
        let (primary, users) = open(&path, ReplicationConfig::primary());
        users.create_user("alice", "secret", Role::Read).unwrap();
        // Fill the vault completely. It stores a value as two digits a byte.
        let fill = |size| users.vault_kv_try_set("large".into(), "x".repeat(size));
        let size = primary.vault_limit().unwrap() / 2;
        let refused = fill(size).unwrap_err();
        let AuthError::VaultFull { needed, limit } = refused else {
            panic!("{refused}");
        };
        fill(size - (needed - limit).div_ceil(2)).unwrap();
        let sent = primary.primary_replication().unwrap().current_logical_lsn();
        let largest = published(&primary, 0).pop().expect("a record");
        let bob = users.create_user("bob", "secret", Role::Read);
        assert!(matches!(bob, Err(AuthError::VaultFull { .. })));
        let key = users.create_api_key("alice", "app", Role::Read);
        assert!(matches!(key, Err(AuthError::VaultFull { .. })));
        assert!(logs_in(&users, "alice") && !logs_in(&users, "bob"));
        assert!(published(&primary, sent).is_empty());
        let (replica, copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let largest = ChangeRecord::decode(&largest).unwrap();
        LogicalChangeApplier::apply_record(&replica.db(), &largest, ApplyMode::Replica).unwrap();
        assert!(logs_in(&copied, "alice"));
        // Removing something makes room again.
        users.vault_kv_try_delete("large").unwrap();
        users.create_user("bob", "secret", Role::Read).unwrap();

        drop((users, primary));
        let (_standalone, users) = open(&path, ReplicationConfig::standalone());
        assert!(logs_in(&users, "alice") && logs_in(&users, "bob"));
        let large = "x".repeat(1 << 23);
        users.vault_kv_try_set("large".into(), large).unwrap();
    }

    /// `GRANT` and `REVOKE` change a grant and its policy. Both are saved at
    /// once, so a removed right never stays behind a success.
    #[test]
    fn a_grant_and_its_policy_are_saved_together() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("rights.rdb");
        let admin = |runtime: &RedDBRuntime, sql: &str| {
            set_current_auth_principal(UserId::platform("root"), Role::Admin);
            let answer = runtime.execute_query(sql);
            clear_current_auth_identity();
            answer
        };
        let reads = |runtime: &RedDBRuntime, user: &str| {
            set_current_auth_principal(UserId::platform(user), Role::Read);
            let answer = runtime.execute_query("SELECT id FROM kept");
            clear_current_auth_identity();
            answer.is_ok()
        };
        let revoke = "REVOKE SELECT ON TABLE kept FROM alice, bob";
        {
            let (runtime, users) = open(&path, ReplicationConfig::standalone());
            for user in ["alice", "bob"] {
                users.create_user(user, "secret", Role::Read).unwrap();
            }
            admin(&runtime, "CREATE TABLE kept (id INT)").expect("table");
            let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = Arc::clone(&saves);
            users.set_vault_persist_hook(Arc::new(move || {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }));
            let grant = "GRANT SELECT ON TABLE kept TO alice, bob";
            for (sql, allowed) in [(grant, true), (revoke, false), (grant, true)] {
                saves.store(0, std::sync::atomic::Ordering::SeqCst);
                admin(&runtime, sql).expect(sql);
                assert_eq!(saves.load(std::sync::atomic::Ordering::SeqCst), 1, "{sql}");
                for user in ["alice", "bob"] {
                    assert_eq!(reads(&runtime, user), allowed, "{sql}: {user}");
                }
            }
            // The policy of an older GRANT that failed halfway goes too.
            let policies = || users.list_policies().len();
            let granted = policies();
            let left = users.list_policies()[0].to_json_string();
            let mut left = crate::auth::policies::Policy::from_json_str(&left).expect("policy");
            left.id = "_grant_left_behind".into();
            users.put_policy_internal(left).unwrap();
            admin(&runtime, revoke).expect(revoke);
            let revoked = policies();
            assert!(users.get_policy("_grant_left_behind").is_none());
            assert_eq!(granted - revoked, 2, "one for each user");
            // If one target is refused, the others get nothing either.
            let mixed = "GRANT SELECT ON TABLE kept TO alice, GROUP staff";
            assert!(admin(&runtime, mixed).is_err());
            assert!(!reads(&runtime, "alice"));
            assert_eq!(policies(), revoked);
            admin(&runtime, grant).expect(grant);
            // Too large for a primary, which then cannot save any change.
            let large = "x".repeat(crate::transport::max_replicated_entity_bytes() / 2);
            users.vault_kv_try_set("large".into(), large).unwrap();
        }
        {
            let (runtime, users) = open(&path, ReplicationConfig::primary());
            let policies = || users.list_policies().len();
            let before = policies();
            let two = "GRANT SELECT ON TABLE kept, other TO alice, bob";
            for refused in [revoke, two] {
                assert!(admin(&runtime, refused).is_err(), "{refused}");
                assert_eq!(policies(), before, "{refused}");
            }
            for user in ["alice", "bob"] {
                assert!(reads(&runtime, user), "the refused change is undone");
            }
            let deletion = users.delete_user("bob").unwrap_err();
            assert!(deletion.is_unsaved_change(), "{deletion}");
            let unknown = users.delete_user("nobody").unwrap_err();
            assert!(!unknown.is_unsaved_change(), "{unknown}");
            users.vault_kv_try_delete("large").unwrap();
            admin(&runtime, revoke).expect(revoke);
            assert!(!reads(&runtime, "alice") && !reads(&runtime, "bob"));
        }
        let (runtime, _users) = open(&path, ReplicationConfig::standalone());
        assert!(!reads(&runtime, "alice") && !reads(&runtime, "bob"));
    }

    #[test]
    fn a_refused_change_does_not_undo_one_that_waits() {
        use crate::auth::enforcement_mode::PolicyEnforcementMode;

        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("primary.rdb");
        let (primary, users) = open(&path, ReplicationConfig::primary());
        users.create_user("alice", "secret", Role::Read).unwrap();
        users.create_user("bob", "secret", Role::Read).unwrap();
        let too_large = "x".repeat(primary.vault_limit().unwrap() / 2);

        // Bob is deleted while another change is refused.
        let store = primary.db().store();
        let publication = store.vault_publication_lock.lock();
        let deletion = {
            let users = Arc::clone(&users);
            std::thread::spawn(move || users.delete_user("bob"))
        };
        let started = std::time::Instant::now();
        while users.get_user(None, "bob").is_some() && started.elapsed().as_millis() < 300 {
            std::thread::yield_now();
        }
        let refused = users.vault_kv_try_set("large".into(), too_large);
        assert!(matches!(refused, Err(AuthError::VaultFull { .. })));
        assert_eq!(users.vault_kv_get("large"), None);
        drop(publication);
        deletion.join().unwrap().unwrap();
        assert!(logs_in(&users, "alice") && !logs_in(&users, "bob"));

        // The policy mode was never saved here, and goes back to the default.
        let mode = PolicyEnforcementMode::PolicyOnly;
        let role = crate::replication::ReplicationRole::Replica {
            primary_addr: "http://127.0.0.1:1".into(),
        };
        let before = primary.inner.write_gate.role();
        primary.inner.write_gate.set_role(role);
        assert!(users.try_set_enforcement_mode(mode).is_err());
        assert_eq!(users.enforcement_mode(), PolicyEnforcementMode::LegacyRbac);
        primary.inner.write_gate.set_role(before);
        users.try_set_enforcement_mode(mode).unwrap();

        drop((store, users, primary));
        let (_primary, users) = open(&path, ReplicationConfig::primary());
        assert!(logs_in(&users, "alice") && !logs_in(&users, "bob"));
        assert_eq!(users.enforcement_mode(), mode);
    }

    fn rows_of(runtime: &RedDBRuntime, user: &str) -> Vec<(String, String)> {
        set_current_auth_principal(UserId::platform(user), Role::Read);
        let rows = runtime.execute_query("SELECT owner, email FROM notes ORDER BY id");
        clear_current_auth_identity();
        let text = |value: Option<&Value>| match value {
            Some(Value::Text(text)) => text.to_string(),
            other => format!("{other:?}"),
        };
        rows.expect("rows")
            .result
            .records
            .iter()
            .map(|row| (text(row.get("owner")), text(row.get("email"))))
            .collect()
    }

    #[test]
    fn masks_and_row_policies_follow_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        users.create_user("alice", "secret", Role::Read).unwrap();
        run("CREATE TABLE notes (id INT, owner TEXT, email TEXT)");
        run("INSERT INTO notes (id, owner, email) VALUES \
             (1, 'alice', 'alice@example.com'), (2, 'bob', 'bob@example.com')");
        let row = |owner: &str, email: &str| (owner.to_string(), email.to_string());
        let open_rows = vec![
            row("alice", "alice@example.com"),
            row("bob", "bob@example.com"),
        ];
        assert_eq!(rows_of(&replica, "alice"), open_rows);

        run("ALTER TABLE notes ALTER COLUMN email SET MASKED WITH EMAIL");
        let masked = vec![
            row("alice", "a***@example.com"),
            row("bob", "b***@example.com"),
        ];
        assert_eq!(rows_of(&primary, "alice"), masked);
        assert_eq!(rows_of(&replica, "alice"), masked);

        run("CREATE TABLE cards (id INT, email TEXT MASKED WITH EMAIL)");
        run("INSERT INTO cards (id, email) VALUES (1, 'alice@example.com')");
        set_current_auth_principal(UserId::platform("alice"), Role::Read);
        let cards = replica.execute_query("SELECT email FROM cards");
        clear_current_auth_identity();
        let cards = cards.expect("cards").result.records;
        assert_eq!(cards.len(), 1);
        assert_eq!(
            cards[0].get("email"),
            Some(&Value::text("a***@example.com"))
        );

        run("ALTER TABLE notes ENABLE ROW LEVEL SECURITY");
        assert!(rows_of(&replica, "alice").is_empty());
        run("CREATE POLICY own ON notes FOR SELECT USING (owner = CURRENT_USER())");
        assert_eq!(rows_of(&primary, "alice"), masked[..1]);
        assert_eq!(rows_of(&replica, "alice"), masked[..1]);

        // The same records can arrive again after a restart.
        drop((copied, replica));
        let (replica, _copied) = open(&replica_path, ReplicationConfig::standalone());
        assert_eq!(rows_of(&replica, "alice"), masked[..1]);
        let applier = LogicalChangeApplier::new(0);
        follow(&primary, &replica, &applier);
        assert_eq!(rows_of(&replica, "alice"), masked[..1]);

        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        run("DROP POLICY own ON notes");
        assert!(rows_of(&replica, "alice").is_empty());
        run("ALTER TABLE notes DISABLE ROW LEVEL SECURITY");
        run("ALTER TABLE notes ALTER COLUMN email DROP MASKED");
        assert_eq!(rows_of(&primary, "alice"), open_rows);
        assert_eq!(rows_of(&replica, "alice"), open_rows);
    }

    #[test]
    fn a_first_unmask_grant_changes_nobody_elses_rights_on_a_replica() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};

        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        for name in ["alice", "bob"] {
            users.create_user(name, "secret", Role::Read).unwrap();
        }
        for sql in [
            "CREATE TABLE notes (id INT, owner TEXT, email TEXT MASKED WITH EMAIL)",
            "INSERT INTO notes (id, owner, email) VALUES (1, 'alice', 'alice@example.com')",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        follow(&primary, &replica, &applier);
        let row = |email: &str| vec![("alice".to_string(), email.to_string())];
        let (masked, open_row) = (row("a***@example.com"), row("alice@example.com"));
        for name in ["alice", "bob"] {
            assert_eq!(rows_of(&replica, name), masked, "{name}");
        }

        users
            .grant(
                &UserId::platform("root"),
                Role::Admin,
                GrantPrincipal::User(UserId::platform("alice")),
                Resource::table_from_name("notes"),
                vec![Action::Unmask],
                false,
                None,
            )
            .expect("grant");
        // The GRANT statement does this too.
        primary.invalidate_result_cache();
        follow(&primary, &replica, &applier);
        for runtime in [&primary, &replica] {
            assert_eq!(rows_of(runtime, "alice"), open_row);
            assert_eq!(rows_of(runtime, "bob"), masked);
        }

        drop((copied, replica));
        let (replica, _copied) = open(&replica_path, ReplicationConfig::standalone());
        assert_eq!(rows_of(&replica, "alice"), open_row);
        assert_eq!(rows_of(&replica, "bob"), masked);
    }

    #[test]
    fn tenancy_follows_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, _copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        run("CREATE TABLE notes (id INT, org TEXT, team TEXT)");
        run("ALTER TABLE notes ENABLE TENANCY ON (org)");
        assert_eq!(replica.tenant_column("notes").as_deref(), Some("org"));
        assert!(replica.is_rls_enabled("notes"));
        run("ALTER TABLE notes DISABLE TENANCY");
        assert_eq!(replica.tenant_column("notes"), None);
        assert!(!replica.is_rls_enabled("notes"));
        run("ALTER TABLE notes ENABLE TENANCY ON (team)");
        assert_eq!(replica.tenant_column("notes").as_deref(), Some("team"));
        let index = replica.index_store_ref().list_indices("notes");
        assert!(index.iter().any(|index| index.columns == ["team"]));
        assert!(!index.iter().any(|index| index.columns == ["org"]));
    }

    fn stored_rows(runtime: &RedDBRuntime, collection: &str) -> Option<usize> {
        let store = runtime.db().store();
        let rows = store.get_collection(collection)?;
        let mut count = 0;
        rows.try_for_each_physical_with_metadata(|_, _| {
            count += 1;
            true
        })
        .expect("rows");
        Some(count)
    }

    /// A database that is restored from the log can have its rows only on disk.
    #[test]
    fn emptied_collections_follow_the_primary_when_the_rows_are_on_disk() {
        let directory = tempfile::tempdir().expect("directory");
        let primary_path = directory.path().join("primary.rdb");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, users) = open(&primary_path, ReplicationConfig::primary());
        let (replica, copied) = open_on_disk(&replica_path);
        let applier = LogicalChangeApplier::new(0);
        for sql in [
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "CREATE INDEX by_body ON notes (body) USING HASH",
            "INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            "CREATE DOCUMENT docs",
            r#"INSERT INTO docs DOCUMENT VALUES ({"name":"a"})"#,
        ] {
            primary.execute_query(sql).expect(sql);
        }
        follow(&primary, &replica, &applier);
        let sent = applier.last_applied_lsn();
        let count = |runtime: &RedDBRuntime, name: &str| {
            let rows = answer(runtime, &format!("SELECT COUNT(*) AS total FROM {name}"));
            rows[0][0].as_ref().and_then(Value::as_integer)
        };

        for runtime in [&primary, &replica] {
            runtime.checkpoint().expect("checkpoint");
        }
        drop((users, primary, copied, replica));
        let (primary, _users) = open(&primary_path, ReplicationConfig::primary());
        let (replica, copied) = open_on_disk(&replica_path);
        for (name, rows) in [("notes", 3), ("docs", 1)] {
            let stored = replica.db().store().get_collection(name).expect(name);
            assert!(stored.query_all(|_| true).is_empty(), "{name}: on disk");
            assert_eq!(count(&replica, name), Some(rows), "{name}");
        }

        for name in ["notes", "docs"] {
            let sql = format!("TRUNCATE COLLECTION {name}");
            primary.execute_query(&sql).expect(&sql);
            assert_eq!(count(&primary, name), Some(0), "{name}");
        }
        let applier = LogicalChangeApplier::new(sent);
        follow(&primary, &replica, &applier);
        let empty = |replica: &RedDBRuntime| {
            for name in ["notes", "docs"] {
                assert_eq!(count(replica, name), Some(0), "{name}");
                assert_eq!(stored_rows(replica, name), Some(0), "{name}");
            }
            let found = answer(replica, "SELECT id FROM notes WHERE body = 'a'");
            assert!(found.is_empty(), "{found:?}");
        };
        empty(&replica);
        drop((copied, replica));
        let (replica, _copied) = open_on_disk(&replica_path);
        empty(&replica);

        // The table still takes new rows.
        let sql = "INSERT INTO notes (id, body) VALUES (1, 'a')";
        primary.execute_query(sql).expect(sql);
        follow(&primary, &replica, &applier);
        assert_eq!(count(&replica, "notes"), Some(1));
    }

    /// A change of another server comes in while a local transaction has
    /// changed the same row. The transaction came second.
    #[test]
    fn a_change_of_another_server_is_before_an_open_transaction() {
        const LOCAL: u64 = 71;
        for (create, into) in [
            (
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
                "INSERT INTO t (id, n) VALUES",
            ),
            ("CREATE DOCUMENT t", "INSERT INTO t DOCUMENT VALUES"),
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let (primary, _users) = open(
                &directory.path().join("primary.rdb"),
                ReplicationConfig::primary(),
            );
            let (replica, _copied) = open_on_disk(&directory.path().join("replica.rdb"));
            let applier = LogicalChangeApplier::new(0);
            let rows: Vec<_> = (0..200)
                .map(|id| match create.contains("DOCUMENT") {
                    false => format!("({id}, 0)"),
                    true => format!(r#"({{"id": {id}, "n": 0}})"#),
                })
                .collect();
            clear_current_connection_id();
            for sql in [create.to_string(), format!("{into} {}", rows.join(", "))] {
                primary.execute_query(&sql).expect(&sql);
            }
            follow(&primary, &replica, &applier);
            // Both servers count their rows on from here. Without these rows a
            // local version of a row would get the number of an incoming one.
            let own: Vec<_> = (0..5_000).map(|id| format!("({id})")).collect();
            for sql in [
                "CREATE TABLE own (id INTEGER)".to_string(),
                format!("INSERT INTO own (id) VALUES {}", own.join(", ")),
            ] {
                replica.execute_query(&sql).expect("rows of the replica");
            }
            let mut row = 0;
            for change in ["UPDATE t SET n = 10", "DELETE FROM t"] {
                for local in [
                    "UPDATE t SET n = 20",
                    "UPDATE t SET n = n + 1",
                    "DELETE FROM t",
                ] {
                    for save in [false, true] {
                        for end in ["COMMIT", "ROLLBACK"] {
                            row += 1;
                            let case = format!("{create}: {change}, {local}, {save}, {end}");
                            set_current_connection_id(LOCAL);
                            let read = format!("SELECT n FROM t WHERE id = {row}");
                            for sql in ["BEGIN", &read, &format!("{local} WHERE id = {row}")] {
                                replica.execute_query(sql).expect(sql);
                            }
                            clear_current_connection_id();
                            let change = format!("{change} WHERE id = {row}");
                            primary.execute_query(&change).expect(&change);
                            follow(&primary, &replica, &applier);
                            if save {
                                replica.checkpoint().expect("checkpoint");
                            }
                            set_current_connection_id(LOCAL);
                            let ended = replica.execute_query(end);
                            clear_current_connection_id();
                            assert_eq!(ended.is_ok(), end == "ROLLBACK", "{case}");
                            let values = |runtime: &RedDBRuntime| -> Vec<_> {
                                let rows = answer(runtime, &read).into_iter();
                                rows.map(|row| row[0].as_ref().and_then(Value::as_integer))
                                    .collect()
                            };
                            let expected = if change.starts_with("DELETE") {
                                vec![]
                            } else {
                                vec![Some(10)]
                            };
                            assert_eq!(values(&primary), expected, "{case}, primary");
                            assert_eq!(values(&replica), expected, "{case}");
                        }
                    }
                }
            }
        }
    }

    /// A transaction has changed a table when another client empties it or makes
    /// a new one with its name. The replica gets none of its changes.
    #[test]
    fn a_table_changed_beside_an_open_transaction_is_the_same_on_a_replica() {
        use crate::runtime::mvcc::set_current_connection_id;

        let drop_and_create = ["DROP TABLE t", "CREATE TABLE t (id INT PRIMARY KEY, n INT)"];
        let mut wrong = Vec::new();
        for write in [
            "INSERT INTO t (id, n) VALUES (99, 99)",
            "UPDATE t SET n = 77 WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
        ] {
            for change in [&["TRUNCATE TABLE t"][..], &drop_and_create[..]] {
                let directory = tempfile::tempdir().expect("directory");
                let (primary, _users) = open(
                    &directory.path().join("primary.rdb"),
                    ReplicationConfig::primary(),
                );
                let (replica, _copied) = open(
                    &directory.path().join("replica.rdb"),
                    ReplicationConfig::standalone(),
                );
                let applier = LogicalChangeApplier::new(0);
                let on = |client: u64, sql: &str| {
                    set_current_connection_id(client);
                    primary.execute_query(sql).expect(sql);
                };
                on(2, "CREATE TABLE t (id INT PRIMARY KEY, n INT)");
                on(2, "CREATE TABLE other (id INT PRIMARY KEY)");
                on(2, "INSERT INTO t (id, n) VALUES (1, 1), (2, 2)");
                on(1, "BEGIN");
                on(1, write);
                on(1, "INSERT INTO other (id) VALUES (1)");
                for sql in change {
                    on(2, sql);
                }
                on(1, "INSERT INTO t (id, n) VALUES (3, 3)");
                // The COMMIT of an UPDATE or DELETE can be refused: another
                // client removed its row.
                let committed = primary.execute_query("COMMIT").is_ok();
                follow(&primary, &replica, &applier);
                set_current_connection_id(3);
                let rows =
                    |server: &RedDBRuntime| answer(server, "SELECT id, n FROM t ORDER BY id");
                let (there, here) = (rows(&primary), rows(&replica));
                println!(
                    "RESULT REPLICA {write}, {}: committed {committed}, primary {there:?}, replica {here:?}",
                    change[0]
                );
                if there != here || there.len() != usize::from(committed) {
                    wrong.push(format!("{write}, {}: {there:?}, {here:?}", change[0]));
                }
                assert_eq!(stored_rows(&replica, "other"), Some(usize::from(committed)));
            }
        }
        crate::runtime::mvcc::clear_current_connection_id();
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn dropped_and_emptied_collections_follow_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        let kinds = [
            (
                "notes",
                "CREATE TABLE notes (id INT, owner TEXT, email TEXT MASKED WITH EMAIL)",
                "INSERT INTO notes (id, owner, email) VALUES (1, 'bob', 'bob@example.com')",
                "DROP TABLE notes",
            ),
            (
                "settings",
                "CREATE KV settings",
                "KV PUT settings.color = 'red'",
                "DROP KV settings",
            ),
            (
                "docs",
                "CREATE DOCUMENT docs",
                r#"INSERT INTO docs DOCUMENT VALUES ({"name":"a"})"#,
                "DROP COLLECTION docs",
            ),
            (
                "people",
                "CREATE GRAPH people",
                "INSERT INTO people NODE (label, name) VALUES ('alice', 'Alice')",
                "DROP GRAPH people",
            ),
            (
                "points",
                "CREATE VECTOR points DIM 2 METRIC cosine",
                "INSERT INTO points VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')",
                "DROP VECTOR points",
            ),
            (
                "ticks",
                "CREATE TIMESERIES ticks",
                "INSERT INTO ticks (metric, value, timestamp) VALUES ('cpu', 1.0, 1)",
                "DROP TIMESERIES ticks",
            ),
        ];
        for (name, create, insert, drop) in kinds {
            run(create);
            run(insert);
            assert_eq!(stored_rows(&replica, name), Some(1), "{name}");
            run(&format!("TRUNCATE COLLECTION {name}"));
            assert_eq!(stored_rows(&primary, name), Some(0), "{name}");
            assert_eq!(stored_rows(&replica, name), Some(0), "{name}");
            run(insert);
            assert_eq!(stored_rows(&replica, name), Some(1), "{name}");
            if name == "notes" {
                run("CREATE POLICY own ON notes FOR SELECT USING (owner = CURRENT_USER())");
                run("ALTER TABLE notes ENABLE ROW LEVEL SECURITY");
                run("CREATE INDEX by_owner ON notes (owner)");
                assert!(replica.is_rls_enabled("notes"));
            }
            run(drop);
            assert_eq!(stored_rows(&primary, name), None, "{name}");
            assert_eq!(stored_rows(&replica, name), None, "{name}");
            assert!(replica.db().collection_contract(name).is_none(), "{name}");
        }
        assert!(replica.index_store_ref().list_indices("notes").is_empty());

        let waiting = || {
            let peek = replica.execute_query("QUEUE PEEK jobs 10").expect("peek");
            peek.result.records.len()
        };
        run("CREATE QUEUE jobs");
        run("QUEUE PUSH jobs 'a'");
        assert_eq!(waiting(), 1);
        run("TRUNCATE COLLECTION jobs");
        assert_eq!(waiting(), 0);
        run("QUEUE PUSH jobs 'b'");
        assert_eq!(waiting(), 1);
        run("DROP QUEUE jobs");
        assert_eq!(stored_rows(&replica, "jobs"), None);

        // A new table with the same name starts without the old rules.
        run("CREATE TABLE notes (id INT, owner TEXT, email TEXT)");
        run("INSERT INTO notes (id, owner, email) VALUES (2, 'eve', 'eve@example.com')");
        let expected = vec![("eve".to_string(), "eve@example.com".to_string())];
        assert_eq!(rows_of(&primary, "alice"), expected);
        assert_eq!(rows_of(&replica, "alice"), expected);

        // Still true after a restart, also when every record arrives again.
        drop((copied, replica));
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        for again in [false, true] {
            if again {
                follow(&primary, &replica, &LogicalChangeApplier::new(0));
            }
            assert_eq!(rows_of(&replica, "alice"), expected, "{again}");
            for name in ["settings", "docs", "people", "points", "ticks", "jobs"] {
                assert_eq!(stored_rows(&replica, name), None, "{name} {again}");
            }
        }

        // The table is dropped and created again while the replica is stopped.
        drop((copied, replica));
        for sql in [
            "DROP TABLE notes",
            "CREATE TABLE notes (id INT, owner TEXT, email TEXT)",
            "INSERT INTO notes (id, owner, email) VALUES (3, 'zoe', 'zoe@example.com')",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        let (replica, _copied) = open(&replica_path, ReplicationConfig::standalone());
        assert_eq!(rows_of(&replica, "alice"), expected);
        follow(
            &primary,
            &replica,
            &LogicalChangeApplier::new(applier.last_applied_lsn()),
        );
        let expected = vec![("zoe".to_string(), "zoe@example.com".to_string())];
        assert_eq!(rows_of(&replica, "alice"), expected);
        assert_eq!(stored_rows(&replica, "notes"), Some(1));
    }

    /// A replica can become the primary, and then it decides who may change a
    /// collection.
    #[test]
    fn the_tenant_that_made_a_collection_follows_the_primary() {
        use crate::runtime::mvcc::{clear_current_tenant, set_current_tenant};
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let ways = [
            ("a_table", "CREATE TABLE a_table (id INT)"),
            (
                "shared_table",
                "CREATE TABLE shared_table (id INT, org TEXT) TENANT BY (org)",
            ),
            ("a_kv", "CREATE KV a_kv"),
            ("a_document", "CREATE DOCUMENT a_document"),
            ("a_graph", "CREATE GRAPH a_graph"),
            ("a_vector", "CREATE VECTOR a_vector DIM 2"),
            ("a_series", "CREATE TIMESERIES a_series"),
            ("a_queue", "CREATE QUEUE a_queue WITH DLQ dead_letters"),
            ("dead_letters", "QUEUE PUSH a_queue 'a'"),
            ("heard", "CREATE TABLE source (id INT) WITH EVENTS TO heard"),
            ("by_row", "INSERT INTO by_row (id) VALUES (1)"),
            ("by_key", "KV PUT by_key.a = 1"),
        ];
        for (name, sql) in ways {
            set_current_tenant("acme".into());
            let made = primary.execute_query(sql);
            clear_current_tenant();
            made.expect(sql);
            follow(&primary, &replica, &applier);
            for runtime in [&primary, &replica] {
                let creator = red_schema::collection_creator(&runtime.db(), name);
                assert_eq!(creator, Some(Some("acme".to_string())), "{sql}");
            }
        }

        // Still true after a restart, also when every record arrives again.
        drop((copied, replica));
        let (replica, _copied) = open(&replica_path, ReplicationConfig::standalone());
        for again in [false, true] {
            if again {
                follow(&primary, &replica, &LogicalChangeApplier::new(0));
            }
            for (name, _) in ways {
                let creator = red_schema::collection_creator(&replica.db(), name);
                assert_eq!(creator, Some(Some("acme".to_string())), "{name} {again}");
            }
        }
    }

    #[test]
    fn vault_values_follow_the_primary_encrypted() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        let unsealed = |runtime: &RedDBRuntime, key: &str| {
            let (vault, key) = key.split_once('.').expect("vault.key");
            match runtime.peek_vault_unsealed(vault, key).expect("vault") {
                Some(Value::Text(text)) => Some(text.to_string()),
                _ => None,
            }
        };
        let same = |key: &str, value: Option<&str>| {
            assert_eq!(unsealed(&primary, key).as_deref(), value, "primary {key}");
            assert_eq!(unsealed(&replica, key).as_deref(), value, "replica {key}");
        };
        run("CREATE VAULT cards");
        run("CREATE VAULT keys WITH OWN MASTER KEY");
        run("VAULT PUT cards.visa = 'plain-visa'");
        run("VAULT PUT keys.main = 'plain-main'");
        same("cards.visa", Some("plain-visa"));
        same("keys.main", Some("plain-main"));
        run("VAULT PUT cards.visa = 'plain-visa-2'");
        same("cards.visa", Some("plain-visa-2"));

        // Several values in one transaction, and one that is taken back.
        set_current_connection_id(1);
        for sql in [
            "BEGIN",
            "VAULT PUT cards.amex = 'plain-amex'",
            "VAULT PUT keys.spare = 'plain-spare'",
            "COMMIT",
            "BEGIN",
            "VAULT PUT cards.diners = 'plain-diners'",
            "ROLLBACK",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        clear_current_connection_id();
        follow(&primary, &replica, &applier);
        same("cards.amex", Some("plain-amex"));
        same("keys.spare", Some("plain-spare"));
        same("cards.diners", None);

        run("DELETE VAULT cards.amex");
        same("cards.amex", None);
        run("PURGE VAULT cards.visa");
        same("cards.visa", None);
        // A replica keeps a deleted row, marked as deleted, until it is cleaned up.
        let kept = |runtime: &RedDBRuntime| {
            let rows = runtime.db().store().get_collection("cards").expect("cards");
            let mut keys = Vec::new();
            rows.try_for_each_physical_with_metadata(|row, _| {
                if row.xmax == 0 {
                    let key = row.data.as_row().and_then(|row| row.get_field("key"));
                    keys.push(format!("{key:?}"));
                }
                true
            })
            .expect("rows");
            keys.sort();
            keys
        };
        assert_eq!(kept(&replica), kept(&primary));
        assert!(!kept(&replica).concat().contains("visa"));
        run("SET SECRET app_token = 'plain-token'");
        assert_eq!(
            stored_rows(&replica, "red.vault"),
            stored_rows(&primary, "red.vault")
        );

        for bytes in published(&primary, 0) {
            assert!(
                !bytes.windows(6).any(|part| part == b"plain-"),
                "the replication log shows a vault value"
            );
        }
        run("DROP VAULT cards");
        assert_eq!(stored_rows(&replica, "cards"), None);

        drop((copied, replica));
        let (promoted, _copied) = open(&replica_path, ReplicationConfig::primary());
        assert_eq!(
            unsealed(&promoted, "keys.main").as_deref(),
            Some("plain-main")
        );
        promoted
            .execute_query("VAULT PUT keys.main = 'plain-new'")
            .expect("write after the promotion");
        assert_eq!(
            unsealed(&promoted, "keys.main").as_deref(),
            Some("plain-new")
        );
    }

    #[test]
    fn definitions_follow_the_primary() {
        use reddb_engine::catalog::codec::collection_contract_to_json;
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        let contract = |runtime: &RedDBRuntime, name: &str| {
            let contract = runtime.db().collection_contract(name).expect(name);
            collection_contract_to_json(&contract).to_string_compact()
        };
        for (name, create) in [
            ("docs", "CREATE DOCUMENT docs"),
            ("people", "CREATE GRAPH people"),
            ("points", "CREATE VECTOR points DIM 2 METRIC cosine"),
            ("ticks", "CREATE TIMESERIES ticks RETENTION 90 d"),
            (
                "readings",
                "CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1d'",
            ),
            ("jobs", "CREATE QUEUE jobs"),
            ("book", "CREATE COLLECTION book KIND ledger"),
            ("feed", "CREATE COLLECTION feed KIND stream"),
        ] {
            run(create);
            assert_eq!(contract(&primary, name), contract(&replica, name), "{name}");
            assert_eq!(
                stored_rows(&primary, name),
                stored_rows(&replica, name),
                "{name}"
            );
        }
        for name in ["ticks", "readings"] {
            let spec = replica.db().hypertables().get(name).expect(name);
            let original = primary.db().hypertables().get(name).expect(name);
            assert_eq!(spec.time_column, original.time_column);
            assert_eq!(spec.chunk_interval_ns, original.chunk_interval_ns);
            assert_eq!(spec.default_ttl_ns, original.default_ttl_ns);
            assert!(spec.chunks_complete);
        }
        let now = crate::utils::now_unix_nanos();
        let yesterday = now - 86_400_000_000_000;
        run(&format!(
            "INSERT INTO ticks (metric, value, timestamp) VALUES ('m', 1, {yesterday}), ('m', 2, {now})"
        ));
        run(&format!(
            "INSERT INTO readings (ts, v) VALUES ({yesterday}, 1), ({now}, 2)"
        ));
        for name in ["ticks", "readings"] {
            let chunks = |runtime: &RedDBRuntime| {
                let chunks = runtime.db().hypertables().show_chunks(name);
                let starts = chunks.iter().map(|chunk| chunk.id.start_ns);
                starts.collect::<Vec<_>>()
            };
            assert_eq!(chunks(&primary).len(), 2, "{name}");
            assert_eq!(chunks(&replica), chunks(&primary), "{name}");
        }
        run("INSERT INTO book (id, v) VALUES (1, 'a')");
        run("DROP TABLE readings");
        run("CREATE TABLE readings (id INT)");

        run("CREATE TABLE notes (id INT, at TIMESTAMP NOT NULL)");
        run("INSERT INTO notes (id, at) VALUES (1, 1704067200000)");
        run("ALTER TABLE notes ADD COLUMN state TEXT DEFAULT 'new'");
        run("INSERT INTO notes (id, at) VALUES (2, 1704067200000)");
        run("ALTER TABLE notes ENABLE EVENTS TO changes");
        run("INSERT INTO notes (id, at) VALUES (3, 1704067200000)");
        run("ALTER TABLE notes SET VERSIONED = true");
        run("INSERT INTO notes (id, at) VALUES (4, 1704067200000)");
        run("ALTER TABLE notes SET RETENTION 30000 DAYS ON at");
        run("ALTER TABLE notes SET APPEND_ONLY = true");
        run("ALTER QUEUE jobs SET MODE FANOUT");

        let check = |replica: &RedDBRuntime| {
            for name in ["notes", "changes", "jobs"] {
                assert_eq!(contract(&primary, name), contract(replica, name), "{name}");
            }
            assert!(replica.vcs_is_versioned("notes").expect("versioned"));
            for runtime in [&primary, replica] {
                assert!(runtime.db().hypertables().get("readings").is_none());
            }
            for sql in [
                "SELECT id, state FROM notes ORDER BY id",
                "SELECT name, mode FROM red.queues ORDER BY name",
                "SELECT id, v FROM book ORDER BY id",
                "QUEUE LEN changes",
            ] {
                assert_eq!(answer(&primary, sql), answer(replica, sql), "{sql}");
            }
            let states = answer(replica, "SELECT state FROM notes");
            assert_eq!(states, vec![vec![Some(Value::text("new"))]; 4]);
        };
        check(&replica);
        drop((copied, replica));
        let (replica, _copied) = open(&replica_path, ReplicationConfig::standalone());
        check(&replica);
        follow(&primary, &replica, &LogicalChangeApplier::new(0));
        check(&replica);
    }

    /// The database that follows has answered "no graph has rules" once.
    #[test]
    fn the_first_rules_of_a_graph_reach_the_next_commit_of_a_replica() {
        use reddb_engine::catalog::GraphContract;
        let directory = tempfile::tempdir().expect("directory");
        let path = |name: &str| directory.path().join(name);
        let (primary, _users) = open(&path("primary.rdb"), ReplicationConfig::primary());
        let (replica, _copied) = open(&path("replica.rdb"), ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        primary.execute_query("CREATE GRAPH people").expect("graph");
        follow(&primary, &replica, &applier);
        let on = |connection: u64, sql: &str| {
            set_current_connection_id(connection);
            let answer = replica.execute_query(sql).map(|_| ());
            clear_current_connection_id();
            answer
        };
        let nodes = "INSERT INTO people NODE (label, node_type)                      VALUES ('alice', 'Person'), ('acme', 'Company')";
        for sql in ["BEGIN", nodes, "COMMIT"] {
            on(1, sql).expect(sql);
        }
        assert!(!replica.db().has_graph_rules());

        let rules = r#"{"vertex_types": {"Person": {"properties": {}}, "Company": {"properties": {}}},
            "edge_types": {"WORKS_AT": {"from_type": "Person", "to_type": "Company", "properties": {}}}}"#;
        let rules = GraphContract::from_json(rules).expect("rules");
        primary
            .set_graph_contract("people", Some(rules.clone()))
            .expect("rules");
        follow(&primary, &replica, &applier);
        let received = replica.db().collection_contract("people").expect("graph");
        assert_eq!(received.graph_contract, Some(rules));
        assert!(replica.db().has_graph_rules());

        // Each transaction is right alone; together they leave an edge to nothing.
        let edge = "INSERT INTO people EDGE (label, \"from\", \"to\")                     VALUES ('WORKS_AT', 'alice', 'acme')";
        for (connection, sql) in [
            (1, "BEGIN"),
            (2, "BEGIN"),
            (2, "DELETE FROM people WHERE label = 'acme'"),
            (1, edge),
            (1, "COMMIT"),
        ] {
            on(connection, sql).expect(sql);
        }
        let error = on(2, "COMMIT").expect_err("an edge without its company");
        assert!(error.to_string().contains("missing endpoint"), "{error}");
    }

    #[test]
    fn settings_follow_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        let setting = |runtime: &RedDBRuntime, key: &str| {
            let value = runtime.db().store().try_get_config(key).expect(key);
            value.filter(|value| *value != Value::Null)
        };
        run("SET CONFIG app.color = 'red'");
        run("SET CONFIG app.color = 'blue'");
        run("SET CONFIG ai.default.provider = 'groq'");
        run("SET CONFIG ai.note = 'hidden-note'");
        run("SET CONFIG auth.login.principal.burst = 7");
        run("SET CONFIG http.note = 'this server'");
        run("CREATE SCHEMA sales");
        run("CREATE SCHEMA old");
        run("DROP SCHEMA old");
        run("CREATE SEQUENCE ids");
        let burst = |runtime: &RedDBRuntime| {
            let settings = runtime.login_settings();
            let burst = settings
                .iter()
                .find(|one| one.key == "auth.login.principal.burst");
            burst.expect("setting").value.clone()
        };
        assert_eq!(burst(&replica), burst(&primary));
        let check = |replica: &RedDBRuntime| {
            assert_eq!(setting(replica, "app.color"), Some(Value::text("blue")));
            for key in ["ai.default.provider", "ai.note", "schema.sales"] {
                assert!(setting(replica, key).is_some(), "{key}");
                assert_eq!(setting(replica, key), setting(&primary, key), "{key}");
            }
            assert_eq!(setting(replica, "schema.old"), None);
            for key in ["http.note", "sequence.ids.start"] {
                assert!(setting(&primary, key).is_some(), "{key}");
                assert_eq!(setting(replica, key), None, "{key}");
            }
        };
        check(&replica);
        for bytes in published(&primary, 0) {
            assert!(
                !bytes.windows(7).any(|part| part == b"hidden-"),
                "the replication log shows a setting that can hold a secret"
            );
        }
        // A replica never takes the state of another server from a setting.
        let sent = crate::json!({ "rls.enabled.sales": false, "app.size": 3 });
        let sent = sent.to_string_compact().into_bytes();
        let record = primary.access_record(SETTING, "red.config", Some(sent), None);
        apply_setting(&replica.db(), Some(&replica), &record).expect("settings");
        assert_eq!(setting(&replica, "rls.enabled.sales"), None);
        assert!(setting(&replica, "app.size").is_some());
        drop((copied, replica));
        let (replica, _copied) = open(&replica_path, ReplicationConfig::standalone());
        check(&replica);
    }

    #[test]
    fn settings_follow_a_primary_without_a_vault() {
        let directory = tempfile::tempdir().expect("directory");
        let open = |name: &str, replication: ReplicationConfig| {
            let options = RedDBOptions::persistent(directory.path().join(name));
            RedDBRuntime::with_options(options.with_replication(replication)).expect("runtime")
        };
        let primary = open("primary.rdb", ReplicationConfig::primary());
        let replica = open("replica.rdb", ReplicationConfig::standalone());
        for sql in [
            "SET CONFIG app.color = 'blue'",
            "SET CONFIG ai.note = 'hidden'",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        follow(&primary, &replica, &LogicalChangeApplier::new(0));
        let setting = |runtime: &RedDBRuntime, key: &str| {
            runtime.db().store().try_get_config(key).expect(key)
        };
        assert_eq!(setting(&replica, "app.color"), Some(Value::text("blue")));
        assert!(setting(&primary, "ai.note").is_some());
        assert_eq!(setting(&replica, "ai.note"), None);
    }

    /// Each statement changed the replica alone, so the two differed.
    #[test]
    fn a_server_that_takes_no_writes_refuses_changes_of_definitions() {
        let changes = [
            "CREATE MATERIALIZED VIEW other AS SELECT id FROM sales",
            "CREATE OR REPLACE MATERIALIZED VIEW stored AS SELECT id FROM sales WHERE id = 2",
            "REFRESH MATERIALIZED VIEW stored",
            "DROP MATERIALIZED VIEW stored",
            "DROP VIEW stored",
            "CREATE OR REPLACE VIEW stored AS SELECT id FROM sales WHERE id = 2",
            "CREATE VIEW other AS SELECT id FROM sales",
            "CREATE SCHEMA other",
            "DROP SCHEMA stock",
            "CREATE SEQUENCE other",
            "DROP SEQUENCE numbers",
            "CREATE MIGRATION other AS CREATE TABLE late (id INT)",
            "CREATE TABLE other (id INT)",
        ];
        for replica in [true, false] {
            let directory = tempfile::tempdir().expect("directory");
            let path = directory.path().join("data.rdb");
            let (runtime, users) = open(&path, ReplicationConfig::primary());
            for sql in [
                "CREATE TABLE sales (id INT)",
                "INSERT INTO sales (id) VALUES (1)",
                "CREATE MATERIALIZED VIEW stored AS SELECT id FROM sales",
                "REFRESH MATERIALIZED VIEW stored",
                "INSERT INTO sales (id) VALUES (2)",
                "CREATE SCHEMA stock",
                "CREATE SEQUENCE numbers",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            let (runtime, _users) = if replica {
                drop((users, runtime));
                open(&path, ReplicationConfig::replica("http://127.0.0.1:1"))
            } else {
                runtime.write_gate().set_read_only(true);
                (runtime, users)
            };
            for sql in changes {
                match runtime.execute_query(sql) {
                    Err(RedDBError::ReadOnly(_)) => {}
                    other => panic!("replica {replica}: {sql}: {:?}", other.map(|_| ())),
                }
            }
            runtime.refresh_due_materialized_views();
            let stored = answer(&runtime, "SELECT id FROM stored");
            assert_eq!(stored, [[Some(Value::Integer(1))]], "replica {replica}");
        }
    }

    #[test]
    fn a_replica_follows_the_refresh_of_its_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let path = |name: &str| directory.path().join(name);
        let (primary, _users) = open(&path("primary.rdb"), ReplicationConfig::primary());
        let applier = LogicalChangeApplier::new(0);
        primary
            .execute_query("CREATE TABLE sales (id INT)")
            .expect("table");
        // An empty replica asks its primary for a copy when it starts.
        let (replica, copied) = open(&path("replica.rdb"), ReplicationConfig::standalone());
        follow(&primary, &replica, &applier);
        drop((copied, replica));
        let (replica, _copied) = open(
            &path("replica.rdb"),
            ReplicationConfig::replica("http://127.0.0.1:1"),
        );
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        run("CREATE MATERIALIZED VIEW stored AS SELECT id FROM sales");
        for rows in 1..=3 {
            run(&format!("INSERT INTO sales (id) VALUES ({rows})"));
            assert!(replica
                .execute_query("REFRESH MATERIALIZED VIEW stored")
                .is_err());
            assert_eq!(answer(&replica, "SELECT id FROM stored").len(), rows - 1);
            run("REFRESH MATERIALIZED VIEW stored");
            assert_eq!(answer(&replica, "SELECT id FROM stored").len(), rows);
        }
        run("DROP MATERIALIZED VIEW stored");
        assert!(replica.execute_query("SELECT id FROM stored").is_err());
    }

    /// A replica of an earlier version can have such a view of its own.
    #[test]
    fn a_view_of_the_primary_replaces_one_of_the_replica() {
        let directory = tempfile::tempdir().expect("directory");
        let path = |name: &str| directory.path().join(name);
        let (primary, _users) = open(&path("primary.rdb"), ReplicationConfig::primary());
        let applier = LogicalChangeApplier::new(0);
        let (replica, copied) = open(&path("replica.rdb"), ReplicationConfig::standalone());
        primary
            .execute_query("CREATE TABLE sales (id INT)")
            .expect("table");
        primary
            .execute_query("INSERT INTO sales (id) VALUES (1), (2)")
            .expect("rows");
        follow(&primary, &replica, &applier);
        for sql in [
            "CREATE MATERIALIZED VIEW stored AS SELECT id FROM sales WHERE id = 1",
            "REFRESH MATERIALIZED VIEW stored",
        ] {
            replica.execute_query(sql).expect(sql);
        }
        drop((copied, replica));
        let (replica, _copied) = open(
            &path("replica.rdb"),
            ReplicationConfig::replica("http://127.0.0.1:1"),
        );
        for sql in [
            "CREATE MATERIALIZED VIEW stored AS SELECT id FROM sales WHERE id = 2",
            "REFRESH MATERIALIZED VIEW stored",
        ] {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        }
        assert_eq!(
            answer(&replica, "SELECT id FROM stored"),
            [[Some(Value::Integer(2))]]
        );
        primary
            .execute_query("DROP MATERIALIZED VIEW stored")
            .expect("drop");
        follow(&primary, &replica, &applier);
        assert!(replica.execute_query("SELECT id FROM stored").is_err());
    }

    #[test]
    fn materialized_views_follow_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        let rows = |runtime: &RedDBRuntime, view: &str| {
            let sql = format!("SELECT id FROM {view} ORDER BY id");
            let result = runtime.execute_query(&sql).expect(&sql);
            result.result.records.len()
        };
        run("CREATE TABLE sales (id INT, region TEXT)");
        run("INSERT INTO sales (id, region) VALUES (1, 'north'), (2, 'south')");
        run("CREATE MATERIALIZED VIEW north AS SELECT id FROM sales WHERE region = 'north'");
        run("CREATE MATERIALIZED VIEW gone AS SELECT id FROM sales");
        assert_eq!(rows(&replica, "north"), rows(&primary, "north"));
        run("REFRESH MATERIALIZED VIEW north");
        run("REFRESH MATERIALIZED VIEW gone");
        assert_eq!((rows(&replica, "north"), rows(&replica, "gone")), (1, 2));
        run("DROP MATERIALIZED VIEW gone");
        assert_eq!(stored_rows(&replica, "gone"), None);
        assert!(!replica.inner.views.read().contains_key("gone"));
        follow(&primary, &replica, &LogicalChangeApplier::new(0));
        assert_eq!(rows(&replica, "north"), 1);
        assert_eq!(stored_rows(&replica, "gone"), None);

        // The new primary can go on refreshing the view.
        drop((copied, replica));
        let (promoted, _copied) = open(&replica_path, ReplicationConfig::primary());
        assert_eq!(rows(&promoted, "north"), 1);
        for sql in [
            "INSERT INTO sales (id, region) VALUES (3, 'north')",
            "REFRESH MATERIALIZED VIEW north",
        ] {
            promoted.execute_query(sql).expect(sql);
        }
        assert_eq!(rows(&promoted, "north"), 2);
    }

    #[test]
    fn view_rows_and_definitions_stay_together() {
        let directory = tempfile::tempdir().expect("directory");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, _copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let applier = LogicalChangeApplier::new(0);
        let on = |connection: u64, sql: &str| {
            set_current_connection_id(connection);
            let result = primary.execute_query(sql);
            clear_current_connection_id();
            result
        };
        // What the statement sent, without applying it.
        let sent = |sql: &str| -> Vec<ChangeRecord> {
            let log = primary.primary_replication().expect("primary");
            let before = log.current_logical_lsn();
            on(1, sql).expect(sql);
            let records = published(&primary, before);
            let records = records.iter().map(|bytes| ChangeRecord::decode(bytes));
            records.map(|record| record.expect("record")).collect()
        };
        let apply = |record: &ChangeRecord| {
            LogicalChangeApplier::apply_record(&replica.db(), record, ApplyMode::Replica)
        };
        let view = |id: i64| {
            format!(
                "CREATE OR REPLACE MATERIALIZED VIEW one AS SELECT id FROM sales WHERE id = {id}"
            )
        };
        let refresh = "REFRESH MATERIALIZED VIEW one";
        let ids = |runtime: &RedDBRuntime| {
            let rows = answer(runtime, "SELECT id FROM one");
            let ids = rows.into_iter().map(|mut row| row.remove(0));
            ids.map(|id| match id {
                Some(Value::Integer(id)) => id,
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
        };
        let saved = |runtime: &RedDBRuntime| {
            let store = runtime.db().store();
            let view = materialized_view::load(&store, "one").expect("definition");
            view.map(|view| view.source_sql)
        };
        on(1, "CREATE TABLE sales (id INT)").unwrap();
        on(1, "INSERT INTO sales (id) VALUES (1), (2), (3)").unwrap();
        on(1, &view(1)).unwrap();
        on(1, refresh).unwrap();
        follow(&primary, &replica, &applier);
        assert_eq!(ids(&replica), [1]);

        // The rows of the new definition arrive before the definition.
        let definition = sent(&view(2));
        let rows = sent(refresh);
        for record in rows.iter().chain(&definition).chain(&rows) {
            apply(record).expect("apply");
            assert_eq!(ids(&replica), [2]);
            assert_eq!(saved(&replica), Some(view(2)));
        }

        // Rows of an older version, first of this owner and then of another.
        let store = replica.db().store();
        let record = definition.last().expect("definition");
        materialized_view::remove_by_name(&store, "one").unwrap();
        apply(record).expect("apply");
        assert_eq!(ids(&replica), [2]);
        materialized_view::remove_by_name(&store, "one").unwrap();
        materialized_view::record_owner_tenant(&store, "one", "acme").unwrap();
        apply(record).expect("apply");
        assert!(ids(&replica).is_empty());

        // A refresh in an open transaction is sent after a new definition.
        on(2, "BEGIN").unwrap();
        on(2, refresh).unwrap();
        on(1, &view(3)).unwrap();
        let _ = on(2, "COMMIT");
        follow(&primary, &replica, &applier);
        assert_eq!(saved(&replica), Some(view(3)));
        assert_eq!(ids(&replica), ids(&primary));
        assert!(ids(&replica).is_empty());

        // The same, after the view is gone.
        on(1, refresh).unwrap();
        on(2, "BEGIN").unwrap();
        on(2, refresh).unwrap();
        on(1, "DROP MATERIALIZED VIEW one").unwrap();
        let _ = on(2, "COMMIT");
        follow(&primary, &replica, &applier);
        assert_eq!(stored_rows(&primary, "one"), None);
        assert_eq!(stored_rows(&replica, "one"), None);
        assert_eq!(saved(&replica), None);

        // A definition that the replica cannot read stops it, every time.
        let mut definition = sent(&view(1));
        let record = definition.last_mut().expect("definition");
        let member = &mut record.refresh_records.as_mut().expect("members")[0];
        let mut changed = ChangeRecord::decode(member).expect("member");
        let source = changed
            .metadata
            .as_mut()
            .and_then(|definition| definition.pointer_mut("/view/source_sql"));
        *source.expect("source") = "CREATE NOTHING".into();
        *member = changed.encode();
        for _ in 0..2 {
            let error = apply(record).expect_err("unreadable");
            assert!(error.to_string().contains("one"), "{error}");
        }
    }

    #[test]
    fn regular_views_follow_the_primary() {
        let directory = tempfile::tempdir().expect("directory");
        let replica_path = directory.path().join("replica.rdb");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, copied) = open(&replica_path, ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
            follow(&primary, &replica, &applier);
        };
        let ids = |runtime: &RedDBRuntime, view: &str| {
            answer(runtime, &format!("SELECT id FROM {view} ORDER BY id"))
        };
        let id = |id: i64| vec![Some(Value::Integer(id))];
        run("CREATE TABLE sales (id INT, region TEXT)");
        run("INSERT INTO sales (id, region) VALUES (1, 'north'), (2, 'south')");
        run("CREATE VIEW some AS SELECT id FROM sales WHERE region = 'north'");
        assert_eq!(ids(&replica, "some"), [id(1)]);
        run("CREATE OR REPLACE VIEW some AS SELECT id FROM sales WHERE region = 'south'");
        assert_eq!(ids(&replica, "some"), [id(2)]);

        // One name, one definition, whichever kind it has.
        run("CREATE OR REPLACE MATERIALIZED VIEW some AS SELECT id FROM sales");
        run("REFRESH MATERIALIZED VIEW some");
        assert_eq!(ids(&replica, "some"), [id(1), id(2)]);
        run("CREATE OR REPLACE VIEW some AS SELECT id FROM sales WHERE id = 1");
        assert_eq!(ids(&replica, "some"), [id(1)]);

        run("CREATE VIEW gone AS SELECT id FROM sales");
        run("DROP VIEW gone");
        // Every record can arrive twice.
        follow(&primary, &replica, &LogicalChangeApplier::new(0));
        assert_eq!(ids(&replica, "some"), [id(1)]);
        assert!(replica.execute_query("SELECT id FROM gone").is_err());

        drop((copied, replica));
        let (promoted, _copied) = open(&replica_path, ReplicationConfig::primary());
        assert_eq!(ids(&promoted, "some"), [id(1)]);
        assert!(promoted.execute_query("SELECT id FROM gone").is_err());
        promoted
            .execute_query("CREATE OR REPLACE VIEW some AS SELECT id FROM sales WHERE id = 2")
            .expect("replace");
        assert_eq!(ids(&promoted, "some"), [id(2)]);
    }

    /// The replica has one of its own from the time before.
    #[test]
    fn a_regular_view_of_the_primary_replaces_one_of_the_replica() {
        let directory = tempfile::tempdir().expect("directory");
        let path = |name: &str| directory.path().join(name);
        let (primary, _users) = open(&path("primary.rdb"), ReplicationConfig::primary());
        let (replica, copied) = open(&path("replica.rdb"), ReplicationConfig::standalone());
        let applier = LogicalChangeApplier::new(0);
        for sql in [
            "CREATE TABLE sales (id INT)",
            "INSERT INTO sales (id) VALUES (1), (2)",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        follow(&primary, &replica, &applier);
        let own = "CREATE VIEW some AS SELECT id FROM sales WHERE id = 1";
        replica.execute_query(own).expect(own);
        drop((copied, replica));
        let (replica, _copied) = open(
            &path("replica.rdb"),
            ReplicationConfig::replica("http://127.0.0.1:1"),
        );
        let ids = || answer(&replica, "SELECT id FROM some");
        assert_eq!(ids(), [[Some(Value::Integer(1))]]);
        let sql = "CREATE VIEW some AS SELECT id FROM sales WHERE id = 2";
        primary.execute_query(sql).expect(sql);
        follow(&primary, &replica, &applier);
        assert_eq!(ids(), [[Some(Value::Integer(2))]]);
        primary.execute_query("DROP VIEW some").expect("drop");
        follow(&primary, &replica, &applier);
        assert!(replica.execute_query("SELECT id FROM some").is_err());
    }

    #[test]
    fn a_server_that_takes_no_writes_refuses_changes_of_regular_views() {
        for replica in [true, false] {
            let directory = tempfile::tempdir().expect("directory");
            let path = directory.path().join("data.rdb");
            let (runtime, users) = open(&path, ReplicationConfig::primary());
            for sql in [
                "CREATE TABLE sales (id INT)",
                "INSERT INTO sales (id) VALUES (1), (2)",
                "CREATE VIEW some AS SELECT id FROM sales WHERE id = 1",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            let (runtime, _users) = if replica {
                drop((users, runtime));
                open(&path, ReplicationConfig::replica("http://127.0.0.1:1"))
            } else {
                runtime.write_gate().set_read_only(true);
                (runtime, users)
            };
            for sql in [
                "CREATE VIEW other AS SELECT id FROM sales",
                "CREATE OR REPLACE VIEW some AS SELECT id FROM sales WHERE id = 2",
                "DROP VIEW some",
            ] {
                match runtime.execute_query(sql) {
                    Err(RedDBError::ReadOnly(_)) => {}
                    other => panic!("replica {replica}: {sql}: {:?}", other.map(|_| ())),
                }
            }
            let some = answer(&runtime, "SELECT id FROM some");
            assert_eq!(some, [[Some(Value::Integer(1))]], "replica {replica}");
            assert!(runtime.execute_query("SELECT id FROM other").is_err());
        }
    }

    /// Change the definitions in a published record.
    fn with_definitions_changed(
        bytes: &[u8],
        change: impl Fn(&mut ChangeRecordJsonValue),
    ) -> ChangeRecord {
        let mut record = ChangeRecord::decode(bytes).expect("record");
        for member in record.refresh_records.iter_mut().flatten() {
            let mut changed = ChangeRecord::decode(member).expect("member");
            if let Some(definition) = &mut changed.metadata {
                change(definition);
                *member = changed.encode();
            }
        }
        record
    }

    #[test]
    fn a_replica_does_not_keep_a_view_that_was_replaced() {
        let directory = tempfile::tempdir().expect("directory");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, _copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let applier = LogicalChangeApplier::new(0);
        for sql in [
            "CREATE TABLE sales (id INT)",
            "INSERT INTO sales (id) VALUES (1)",
            "CREATE VIEW some AS SELECT id FROM sales",
        ] {
            primary.execute_query(sql).expect(sql);
        }
        follow(&primary, &replica, &applier);
        assert_eq!(answer(&replica, "SELECT id FROM some").len(), 1);

        // A newer primary can use words that this version does not know.
        let sql = "CREATE OR REPLACE VIEW some AS SELECT id FROM sales WHERE id = 2";
        primary.execute_query(sql).expect(sql);
        for bytes in published(&primary, applier.last_applied_lsn()) {
            let record = with_definitions_changed(&bytes, |definition| {
                if let Some(sql) = definition.pointer_mut("/regular_view/Defined/sql") {
                    *sql = "CREATE NOTHING".into();
                }
            });
            applier
                .apply(&replica.db(), &record, ApplyMode::Replica)
                .expect("apply");
        }
        assert!(replica.execute_query("SELECT id FROM some").is_err());
    }

    #[test]
    fn an_older_replica_keeps_the_rules_of_a_table_with_the_name_of_a_view() {
        let directory = tempfile::tempdir().expect("directory");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, _copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let applier = LogicalChangeApplier::new(0);
        let run = |sql: &str| {
            primary.execute_query(sql).expect(sql);
        };
        run("CREATE TABLE sales (id INT)");
        run("CREATE VIEW taken AS SELECT id FROM sales");
        // An older version has no views after its start.
        primary.inner.views.write().clear();
        run("CREATE TABLE taken (id INT)");
        run("ALTER TABLE taken ENABLE ROW LEVEL SECURITY");
        run("CREATE POLICY one ON taken USING (id = 1)");
        follow(&primary, &replica, &applier);
        let rules = |runtime: &RedDBRuntime| {
            let rules = TableRules::stored(&runtime.db().store(), "taken").expect("rules");
            (rules.rls_enabled, rules.policies)
        };
        let before = rules(&replica);
        assert!(before.0 && before.1.len() == 1, "{before:?}");

        run("DROP VIEW taken");
        let mut seen = 0;
        for bytes in published(&primary, applier.last_applied_lsn()) {
            // An older version does not know the field.
            let record = with_definitions_changed(&bytes, |definition| {
                let fields = definition.as_object_mut().expect("definition");
                fields.remove("regular_view").expect("the changed view");
            });
            applier
                .apply(&replica.db(), &record, ApplyMode::Replica)
                .expect("apply");
            seen += 1;
        }
        assert_eq!(seen, 1);
        assert_eq!(rules(&replica), before);
        assert_eq!(rules(&primary), before);
    }

    #[test]
    fn a_waiting_row_does_not_bring_a_dropped_table_back() {
        let directory = tempfile::tempdir().expect("directory");
        let (primary, _users) = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let (replica, _copied) = open(
            &directory.path().join("replica.rdb"),
            ReplicationConfig::standalone(),
        );
        let applier = LogicalChangeApplier::new(0);
        let on = |connection: u64, sql: &str| {
            set_current_connection_id(connection);
            let result = primary.execute_query(sql);
            clear_current_connection_id();
            result
        };
        on(1, "CREATE TABLE old (id INT)").unwrap();
        on(1, "CREATE TABLE kept (id INT)").unwrap();
        on(1, "BEGIN").unwrap();
        on(1, "INSERT INTO old (id) VALUES (1)").unwrap();
        on(1, "INSERT INTO kept (id) VALUES (1)").unwrap();
        on(2, "DROP TABLE old").unwrap();
        let committed = on(1, "COMMIT").is_ok();
        follow(&primary, &replica, &applier);
        assert_eq!(stored_rows(&primary, "old"), None);
        assert_eq!(stored_rows(&replica, "old"), None);
        assert_eq!(stored_rows(&replica, "kept"), Some(usize::from(committed)));
    }

    const FORMER_CLIENT: u64 = 71;

    fn run_as(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<usize, String> {
        crate::runtime::mvcc::set_current_connection_id(client);
        let result = runtime.execute_query(sql);
        crate::runtime::mvcc::clear_current_connection_id();
        match result {
            Ok(answer) => Ok(answer.result.records.len()),
            Err(error) => Err(error.to_string()),
        }
    }

    fn some_rows(from: usize, to: usize, n: usize) -> String {
        let rows: Vec<_> = (from..to).map(|id| format!("({id}, {n})")).collect();
        format!("INSERT INTO t (id, n) VALUES {}", rows.join(", "))
    }

    /// A primary and its replica, with the same 400 rows.
    fn two_servers(directory: &Path) -> (RedDBRuntime, RedDBRuntime) {
        let (first, second) = seed_servers(directory);
        follow(&first, &second, &LogicalChangeApplier::new(0));
        (first, second)
    }

    fn seed_servers(directory: &Path) -> (RedDBRuntime, RedDBRuntime) {
        let open_one = |name: &str, replication: ReplicationConfig| {
            let options =
                small(&directory.join(name), replication).with_replica_loop_enabled(false);
            open_with(options).0
        };
        let first = open_one("first.rdb", ReplicationConfig::primary());
        // An empty replica asks its primary for a copy when it starts.
        drop(open_one("second.rdb", ReplicationConfig::standalone()));
        let second = open_one("second.rdb", ReplicationConfig::replica("127.0.0.1:1"));
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)".to_string(),
            some_rows(0, 400, 0),
        ] {
            run_as(&first, 1, &sql).expect("first rows");
        }
        (first, second)
    }

    /// The replica `second` becomes the primary. Returns the position in the log
    /// from which `first` has to follow it.
    fn change_roles(first: &RedDBRuntime, second: &RedDBRuntime, term: u64) -> u64 {
        let applied = first.primary_logical_head_lsn();
        first
            .demote_to_replica_in_process("127.0.0.1:1".into(), term)
            .expect("becomes a replica");
        second
            .promote_to_primary_in_process("second", term, applied)
            .expect("becomes the primary");
        second.primary_logical_head_lsn()
    }

    const PROBED_IDS: [i64; 11] = [0, 49, 199, 200, 299, 399, 1_000, 1_099, 2_000, 5_000, 5_299];

    /// The rows by a walk, and some of them by the key.
    fn table_of(runtime: &RedDBRuntime) -> Vec<(Option<i64>, Option<i64>)> {
        table_with_cells(runtime, Value::as_integer, None)
    }

    fn table_with_cells(
        runtime: &RedDBRuntime,
        integer: fn(&Value) -> Option<i64>,
        max_rows: Option<usize>,
    ) -> Vec<(Option<i64>, Option<i64>)> {
        let read = |sql: &str, limit: Option<usize>| -> Vec<_> {
            let rows = match limit {
                Some(max) => answer(runtime, &format!("{sql} LIMIT {}", max + 1)),
                None => answer(runtime, sql),
            }
            .into_iter();
            rows.map(|row| {
                let cell = |at: usize| row[at].as_ref().and_then(integer);
                (cell(0), cell(1))
            })
            .collect()
        };
        let mut rows = read("SELECT id, n FROM t", max_rows);
        rows.sort();
        for id in PROBED_IDS {
            rows.extend(read(
                &format!("SELECT id, n FROM t WHERE id = {id}"),
                max_rows.map(|_| 1),
            ));
            rows.push((Some(-1), Some(id)));
        }
        rows
    }

    fn difference(primary: &RedDBRuntime, replica: &RedDBRuntime) -> Option<(usize, usize, usize)> {
        let (expected, found) = (table_of(primary), table_of(replica));
        let missing = expected.iter().filter(|row| !found.contains(row)).count();
        let extra = found.iter().filter(|row| !expected.contains(row)).count();
        (expected != found).then_some((expected.len(), missing, extra))
    }

    /// A primary becomes a replica without a restart while a client has an open
    /// transaction. Afterwards it has to hold what the new primary holds, and
    /// also after it is the primary again.
    #[test]
    fn a_former_primary_with_an_open_transaction_follows() {
        let mut wrong = Vec::new();
        let mut cases = 0;
        for open_change in ["nothing", "INSERT", "UPDATE"] {
            for change in ["INSERT", "UPDATE", "both in one transaction"] {
                // When the client ends its transaction.
                for end in ["COMMIT after", "ROLLBACK after", "ROLLBACK before", "never"] {
                    cases += 1;
                    let case = format!("open {open_change}|new primary {change}|{end}");
                    let mut faults = Vec::new();
                    let directory = tempfile::tempdir().expect("directory");
                    let (first, second) = two_servers(directory.path());
                    let client = |sql: &str| run_as(&first, FORMER_CLIENT, sql);
                    let open = open_change != "nothing";
                    if open {
                        client("BEGIN").expect("BEGIN");
                        client(&match open_change {
                            "INSERT" => some_rows(5_000, 5_300, 1),
                            _ => "UPDATE t SET n = 1 WHERE id < 300".to_string(),
                        })
                        .expect("change of the client");
                        if end == "ROLLBACK before" {
                            client("ROLLBACK").expect("ROLLBACK before the change of role");
                        }
                    }
                    let position = change_roles(&first, &second, 5);
                    let update = "UPDATE t SET n = 2 WHERE id >= 200".to_string();
                    let changes = match change {
                        "INSERT" => vec![some_rows(1_000, 1_100, 2)],
                        "UPDATE" => vec![update],
                        _ => vec![
                            "BEGIN".into(),
                            update,
                            some_rows(1_000, 1_100, 2),
                            "COMMIT".into(),
                        ],
                    };
                    for sql in &changes {
                        run_as(&second, 2, sql).expect("change of the new primary");
                    }
                    follow(&second, &first, &LogicalChangeApplier::new(position));

                    // The client learns it, and its connection stays usable.
                    if open && end != "ROLLBACK before" {
                        let mut says_why = |sql: &str| match client(sql) {
                            Err(error) if error.contains("became a replica") => {}
                            other => faults.push(format!("{sql}: {other:?}")),
                        };
                        says_why("SELECT id FROM t WHERE id = 1");
                        says_why("SAVEPOINT s");
                        says_why("ROLLBACK TO SAVEPOINT s");
                        if end == "COMMIT after" {
                            says_why("COMMIT");
                        }
                        if end == "ROLLBACK after" {
                            client("ROLLBACK").expect("ROLLBACK after the change of role");
                        }
                        if end != "never" && client("SELECT id FROM t WHERE id = 1") != Ok(1) {
                            faults.push("the connection is not usable".into());
                        }
                    }
                    if let Some(rows) = difference(&second, &first) {
                        faults.push(format!("as a replica (rows, missing, extra): {rows:?}"));
                    }

                    // The first server is the primary again.
                    let position = change_roles(&second, &first, 6);
                    if open && end == "never" {
                        client("ROLLBACK").expect("ROLLBACK as a primary again");
                    }
                    for sql in [
                        "BEGIN".to_string(),
                        some_rows(2_000, 2_100, 3),
                        "UPDATE t SET n = 3 WHERE id < 50".to_string(),
                        "COMMIT".to_string(),
                        "UPDATE t SET n = 4 WHERE id >= 350".to_string(),
                    ] {
                        if let Err(error) = client(&sql) {
                            faults.push(format!("as a primary again: {error}"));
                        }
                    }
                    follow(&first, &second, &LogicalChangeApplier::new(position));
                    if let Some(rows) = difference(&first, &second) {
                        faults.push(format!(
                            "after the way back (rows, missing, extra): {rows:?}"
                        ));
                    }
                    let state = if faults.is_empty() { "right" } else { "WRONG" };
                    println!("RESULT {case}|{state}|{faults:?}");
                    if !faults.is_empty() {
                        wrong.push(case);
                    }
                }
            }
        }
        assert_eq!(cases, 36);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The change of role meets statements that run, and one that waits for the
    /// row of another transaction. Nothing of them may be stored or stay.
    #[test]
    fn a_change_of_role_waits_for_the_statements_that_run() {
        let directory = tempfile::tempdir().expect("directory");
        let (first, second) = two_servers(directory.path());
        for (client, sql) in [
            (81, "UPDATE t SET n = 1 WHERE id = 7"),
            (82, "DELETE FROM t WHERE id = 8"),
        ] {
            run_as(&first, client, "BEGIN").expect("BEGIN");
            run_as(&first, client, sql).expect(sql);
        }
        let stop = std::sync::atomic::AtomicBool::new(false);
        let stored = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..4_u64)
                .map(|writer| {
                    let (first, stop) = (&first, &stop);
                    scope.spawn(move || {
                        let client = 90 + writer;
                        let mut stored = Vec::new();
                        for n in 0.. {
                            let id = 10_000 + n * 4 + writer;
                            let done = run_as(first, client, "BEGIN")
                                .and_then(|_| {
                                    run_as(
                                        first,
                                        client,
                                        &some_rows(id as usize, id as usize + 1, 1),
                                    )
                                })
                                .and_then(|_| {
                                    run_as(first, client, "UPDATE t SET n = n + 1 WHERE id = 9")
                                })
                                .and_then(|_| run_as(first, client, "COMMIT"));
                            match done {
                                Ok(_) => stored.push(id as i64),
                                Err(_) => {
                                    let _ = run_as(first, client, "ROLLBACK");
                                }
                            }
                            if stop.load(std::sync::atomic::Ordering::SeqCst) {
                                return stored;
                            }
                        }
                        unreachable!()
                    })
                })
                .collect();
            std::thread::sleep(std::time::Duration::from_millis(300));
            first
                .demote_to_replica_in_process("127.0.0.1:1".into(), 5)
                .expect("becomes a replica");
            // Nothing changes any more, whatever the clients still send.
            let at_the_change = table_of(&first);
            std::thread::sleep(std::time::Duration::from_millis(300));
            assert_eq!(table_of(&first), at_the_change);
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let stored = writers
                .into_iter()
                .flat_map(|writer| writer.join().expect("writer"));
            stored.collect::<Vec<i64>>()
        });
        let rows = table_of(&first);
        println!(
            "RESULT {} transactions stored before the change of role",
            stored.len()
        );
        assert!(!stored.is_empty());
        let new_rows = rows.iter().filter(|row| row.0 >= Some(10_000)).count();
        assert_eq!(
            new_rows,
            stored.len(),
            "every COMMIT that said ok, and no other"
        );
        assert!(stored.iter().all(|id| rows.contains(&(Some(*id), Some(1)))));
        assert!(rows.contains(&(Some(7), Some(0))) && rows.contains(&(Some(8), Some(0))));
        assert!(rows.contains(&(Some(9), Some(stored.len() as i64))));
        drop(second);
    }

    #[test]
    fn a_change_of_role_beside_single_statements_bounded() {
        use crate::runtime::index_store::MutationTestPhase;
        use std::sync::{mpsc, Mutex};
        use std::time::{Duration, Instant};

        const CLIENTS: u64 = 8;
        const BULK: usize = 300;
        let statement = |writer: u64, id: usize| match writer {
            0..=3 => some_rows(id, id + 1, 1),
            4 => some_rows(1_000_000 + id * BULK, 1_000_000 + (id + 1) * BULK, 1),
            5 => format!("INSERT INTO pairs KV (key, value) VALUES ('k{id}', {id})"),
            6 => format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"n": {id}}})"#),
            _ => format!("INSERT INTO net NODE (label, node_type) VALUES ('n{id}', 'x')"),
        };
        let mut wrong = Vec::new();
        let mut confirmed_deletes = 0;
        for round in 0..20_u64 {
            let directory = tempfile::tempdir().expect("directory");
            let (first, second) = seed_servers(directory.path());
            let setup = |after, limit| {
                let records = first
                    .primary_replication()
                    .expect("primary")
                    .wal_buffer
                    .read_since(after, limit + 1);
                assert!(
                    records.len() <= limit,
                    "inconclusive: setup replay budget exhausted"
                );
                let applier = LogicalChangeApplier::new(after);
                for (_, bytes) in records {
                    let record = ChangeRecord::decode(&bytes).expect("setup record");
                    applier
                        .apply(&second.db(), &record, ApplyMode::Replica)
                        .expect("setup replay");
                    impl_replica_loop::sync_replicated_change_aux_state(&second, &record);
                }
            };
            setup(0, 512);
            let position = first.primary_logical_head_lsn();
            for sql in [
                "CREATE KV pairs",
                "CREATE DOCUMENT docs",
                "CREATE GRAPH net",
            ] {
                run_as(&first, 1, sql).expect(sql);
            }
            setup(position, 64);
            let log = first.primary_replication().expect("primary");
            let start = first.primary_logical_head_lsn();
            // Three pairs per client: warm up, race the fence, then challenge
            // the closed gate while demotion is still in progress. No retries.
            let (ready, racing) = mpsc::channel();
            let (completed, fenced) = mpsc::channel();
            let fence_complete = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (sent, records, demotion, window, race_ready) = std::thread::scope(|scope| {
                let mut race = Vec::new();
                let mut challenge = Vec::new();
                let writers: Vec<_> = (0..CLIENTS)
                    .map(|writer| {
                        let (go, start_race) = mpsc::channel();
                        race.push(go);
                        let (go, after_fence) = mpsc::channel();
                        challenge.push(go);
                        let (first, ready, completed) = (&first, ready.clone(), completed.clone());
                        scope.spawn(move || {
                            set_current_connection_id(100 + writer);
                            let (mut rows, mut updates, mut deleted) = (Vec::new(), 0_i64, false);
                            let mut replies = handoff::Replies::default();
                            let mut attempts = Vec::new();
                            let mut late_update = false;
                            for n in 0..3 {
                                if (n == 1 && start_race.recv().is_err())
                                    || (n == 2 && after_fence.recv().is_err())
                                {
                                    replies.exhausted = true;
                                    break;
                                }
                                let id = (10_000 + n * CLIENTS + writer) as usize;
                                let sql = statement(writer, id);
                                if n == 1 && writer == 4 {
                                    let _ = ready.send(());
                                }
                                let insert = handoff::Insert::submit(
                                    &mut replies,
                                    first,
                                    &sql,
                                    if writer == 4 { BULK } else { 1 },
                                );
                                if n == 2 {
                                    let _ = completed.send(());
                                }
                                if insert.acknowledged {
                                    rows.push(id);
                                }
                                attempts.push(insert);
                                if replies.incomplete() {
                                    break;
                                }
                                if writer == 0 && n == 0 {
                                    deleted =
                                        replies.send(first, "DELETE FROM t WHERE id = 399", 1);
                                } else {
                                    let update =
                                        format!("UPDATE t SET n = n + 1 WHERE id = {writer}");
                                    if replies.send(first, &update, 1) {
                                        updates += 1;
                                        late_update = n == 2;
                                    }
                                }
                                if replies.incomplete() {
                                    break;
                                }
                            }
                            clear_current_connection_id();
                            (
                                writer,
                                rows,
                                updates,
                                deleted,
                                replies,
                                attempts,
                                late_update,
                            )
                        })
                    })
                    .collect();
                drop((ready, completed));
                let fenced = Mutex::new(fenced);
                let hooks = first.index_store_ref();
                let complete = Arc::clone(&fence_complete);
                hooks.set_mutation_test_hook(Some(Arc::new(move |_, phase| {
                    if phase == MutationTestPhase::DemotionFenced {
                        let deadline = Instant::now() + Duration::from_secs(2);
                        for go in &challenge {
                            let _ = go.send(());
                        }
                        let receiver = fenced.lock().expect("fence replies");
                        for _ in 0..CLIENTS {
                            if receiver
                                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                                .is_err()
                            {
                                return;
                            }
                        }
                        complete.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                })));
                std::thread::sleep(Duration::from_millis(60 + round * 7));
                for go in race {
                    let _ = go.send(());
                }
                let race_ready = racing.recv_timeout(Duration::from_secs(2)).is_ok();
                let before = Instant::now();
                let demotion = first.demote_to_replica_in_process("127.0.0.1:1".into(), 5);
                let window = (before, Instant::now());
                // Drop the senders even on a failure before the fence.
                hooks.set_mutation_test_hook(None);
                let records = log.wal_buffer.read_since(start, 1_025);
                std::thread::sleep(Duration::from_millis(30));
                let sent: Vec<_> = writers
                    .into_iter()
                    .map(|writer| writer.join().expect("writer"))
                    .collect();
                (sent, records, demotion, window, race_ready)
            });
            let applier = LogicalChangeApplier::new(start);
            let mut faults = Vec::new();
            if !race_ready || !fence_complete.load(std::sync::atomic::Ordering::SeqCst) {
                faults.push("inconclusive: incomplete race or fence rendezvous".into());
            }
            if records.len() > 1_024 {
                faults.push("inconclusive: replay record budget exhausted".into());
            }
            for (_, bytes) in records.iter().take(1_024) {
                let Ok(record) = ChangeRecord::decode(bytes) else {
                    faults.push("record decode failed".into());
                    break;
                };
                if let Err(error) = applier.apply(&second.db(), &record, ApplyMode::Replica) {
                    faults.push(format!("replay failed: {error:?}"));
                    break;
                }
                impl_replica_loop::sync_replicated_change_aux_state(&second, &record);
            }
            let (mut stored, mut updated, mut refused) = (0, 0, 0);
            if let Err(error) = demotion {
                faults.push(format!("demotion failed: {error}"));
            }
            let required = first.current_durable_logical_lsn();
            let received = records.last().map_or(start, |(lsn, _)| *lsn);
            let applied = applier.last_applied_lsn();
            println!("RESULT unplanned round {round} required={required} received={received} applied={applied}");
            if received != required || applied != required {
                faults.push(format!(
                    "expected replica at {required}, received {received}, applied {applied}"
                ));
            }
            let mut t: Vec<_> = (0_i64..400).map(|id| (Some(id), Some(0_i64))).collect();
            let mut pairs = Vec::new();
            let mut documents = Vec::new();
            let mut nodes = Vec::new();
            let mut overlapping = 0;
            let mut racing = 0;
            let mut attempted = 0;
            for (writer, rows, updates, deleted, replies, attempts, late_update) in &sent {
                attempted += replies.attempted_rows;
                let width = if *writer == 4 { BULK } else { 1 };
                if attempts
                    .get(1)
                    .is_some_and(|insert| insert.overlaps(window.0, window.1))
                {
                    racing += 1;
                }
                if *late_update || attempts.get(2).is_some_and(|insert| insert.acknowledged) {
                    faults.push(format!("client {writer} acknowledged after the fence"));
                }
                if attempts.get(2).is_some_and(|insert| {
                    insert.rows == width && insert.overlaps(window.0, window.1)
                }) {
                    overlapping += 1;
                }
                println!("RESULT unplanned round {round}, client {writer}: {replies:?}, delete={deleted}");
                if replies.incomplete() || rows.is_empty() {
                    faults.push(format!(
                        "inconclusive: incomplete replies or no stored rows from client {writer}"
                    ));
                }
                stored += rows.len();
                updated += updates;
                refused += replies.refused;
                t[*writer as usize].1 = Some(*updates);
                if *deleted {
                    confirmed_deletes += 1;
                    t.retain(|row| row.0 != Some(399));
                }
                for &id in rows {
                    match *writer {
                        0..=3 => t.push((Some(id as i64), Some(1))),
                        4 => t.extend(
                            (id * BULK..(id + 1) * BULK)
                                .map(|n| (Some(1_000_000 + n as i64), Some(1))),
                        ),
                        5 => pairs.push((Some(format!("k{id}")), Some(id as i64))),
                        6 => documents.push(Some(id as i64)),
                        _ => nodes.push((Some(format!("n{id}")), Some(String::from("x")))),
                    }
                }
            }
            println!("RESULT direct overlap {round}: {overlapping}/8 client4_width={BULK} attempted_rows={attempted} racing={racing}");
            if racing == 0 || overlapping != CLIENTS || attempted != 3 * (BULK + 15) {
                faults.push("inconclusive: missing direct workload or fence overlap".into());
            }
            t.sort_unstable();
            let scanned = t.len();
            for id in PROBED_IDS {
                if let Some(row) = t[..scanned].iter().find(|row| row.0 == Some(id)).copied() {
                    t.push(row);
                }
                t.push((Some(-1), Some(id)));
            }
            pairs.sort_unstable();
            documents.sort_unstable();
            nodes.sort_unstable();
            let check = |name: &str, runtime: &RedDBRuntime, faults: &mut Vec<String>| {
                let actual =
                    table_with_cells(runtime, handoff::integer, Some(400 + 3 * (BULK + 4)));
                handoff::compare(&format!("{name} table"), &t, &actual, faults);
                let text = |cell: &Option<Value>| {
                    cell.as_ref().and_then(Value::as_text).map(str::to_owned)
                };
                let number = |cell: &Option<Value>| match cell {
                    Some(Value::Integer(n) | Value::BigInt(n)) => Some(*n),
                    Some(Value::UnsignedInteger(n)) => i64::try_from(*n).ok(),
                    _ => None,
                };
                let mut kv: Vec<_> = answer(runtime, "SELECT key, value FROM pairs LIMIT 4")
                    .iter()
                    .map(|row| (text(&row[0]), number(&row[1])))
                    .collect();
                let mut docs: Vec<_> = answer(runtime, "SELECT n FROM docs LIMIT 4")
                    .iter()
                    .map(|row| number(&row[0]))
                    .collect();
                let mut graph: Vec<_> = answer(runtime, "SELECT label, node_type FROM net LIMIT 4")
                    .iter()
                    .map(|row| (text(&row[0]), text(&row[1])))
                    .collect();
                kv.sort_unstable();
                docs.sort_unstable();
                graph.sort_unstable();
                handoff::compare(&format!("{name} pairs"), &pairs, &kv, faults);
                handoff::compare(&format!("{name} docs"), &documents, &docs, faults);
                handoff::compare(&format!("{name} net"), &nodes, &graph, faults);
            };
            for (name, node) in [("former primary", &first), ("receiving replica", &second)] {
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    check(name, node, &mut faults)
                }))
                .is_err()
                {
                    faults.push(format!("inconclusive: {name} read failed"));
                }
            }
            let disks = [
                (
                    "former primary reopened",
                    handoff::Original::capture(&first),
                ),
                (
                    "receiving replica reopened",
                    handoff::Original::capture(&second),
                ),
            ];
            // The writers have joined and the fence hook is gone. Neither
            // node runs a pull loop. Keep the direct test's ordinary close
            // without adding a checkpoint that could hide a replay failure.
            drop(log);
            for (name, disk) in &disks {
                disk.report_owners(name);
            }
            drop((first, second));
            for (name, disk) in disks {
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    match disk.reopen(name) {
                        Ok(node) => check(name, &node, &mut faults),
                        Err(error) => faults.push(error),
                    }
                }))
                .is_err()
                {
                    faults.push(format!("inconclusive: {name} read failed"));
                }
            }
            if stored == 0 || updated == 0 || refused == 0 {
                faults.push("inconclusive: missing acknowledged or refused writes".into());
            }
            println!(
                "RESULT unplanned round {round}: {stored} inserts and {updated} updates answered with OK, \
                 {refused} refused, faults: {faults:?}"
            );
            if !faults.is_empty() {
                wrong.push(round);
            }
        }
        assert!(wrong.is_empty(), "wrong in the rounds {wrong:?}");
        assert!(
            confirmed_deletes > 0,
            "no acknowledged delete in the unplanned rounds"
        );
    }

    /// Rows of other models that a former primary receives after an undone
    /// transaction of its own.
    #[test]
    fn a_former_primary_shows_the_rows_of_every_model() {
        let directory = tempfile::tempdir().expect("directory");
        let (first, second) = two_servers(directory.path());
        let position = first.primary_logical_head_lsn();
        for sql in [
            "CREATE KV pairs",
            "CREATE DOCUMENT docs",
            "CREATE GRAPH net",
            "CREATE VECTOR emb DIM 2 METRIC cosine",
        ] {
            run_as(&first, 1, sql).expect(sql);
        }
        follow(&first, &second, &LogicalChangeApplier::new(position));
        run_as(&first, FORMER_CLIENT, "BEGIN").expect("BEGIN");
        run_as(&first, FORMER_CLIENT, &some_rows(5_000, 5_300, 1)).expect("rows");
        let position = change_roles(&first, &second, 5);
        for n in 0..20 {
            for sql in [
                format!("INSERT INTO pairs KV (key, value) VALUES ('k{n}', {n})"),
                format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"n": {n}}})"#),
                format!("INSERT INTO net NODE (label, node_type) VALUES ('n{n}', 'x')"),
                format!("INSERT INTO emb VECTOR (embedding, content) VALUES ([1, {n}], 'c{n}')"),
            ] {
                run_as(&second, 2, &sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            }
        }
        follow(&second, &first, &LogicalChangeApplier::new(position));
        let mut wrong = Vec::new();
        for name in ["pairs", "docs", "net", "emb"] {
            let count = |runtime| answer(runtime, &format!("SELECT * FROM {name}")).len();
            let (expected, found) = (count(&second), count(&first));
            println!("RESULT {name}: {expected} rows, the former primary shows {found}");
            if expected != 20 || found != 20 {
                wrong.push(name);
            }
        }
        assert!(wrong.is_empty(), "{wrong:?}");
    }
}
