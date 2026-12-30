//! KV DSL command execution and KvAtomicOps module.
//!
//! Handles `KV PUT key = value [EXPIRE n] [TAGS [...]] [IF NOT EXISTS]`,
//! `KV GET key`, and `KV DELETE key`.

use crate::application::ports::RuntimeEntityPort;
use crate::catalog::CollectionModel;
use crate::storage::unified::{Metadata, MetadataValue};
use reddb_rql::ast::PolicyAction;
use reddb_types::encoding::hex;

use super::authz::policy_columns::runtime_iam_context;
use super::execution_context::caller_account;
use super::impl_config_secret::show_secrets_allows_key;
use super::impl_core::{current_auth_identity, current_connection_id, current_tenant};
use super::*;

mod transactions;

#[derive(Clone)]
pub(super) struct PendingVaultWrite {
    collection: String,
    entity: crate::storage::UnifiedEntity,
    metadata: Metadata,
    tenant: Option<String>,
    key: String,
    base_id: Option<crate::storage::EntityId>,
    previous_id: Option<crate::storage::EntityId>,
    writer_xid: u64,
    applied: bool,
}

/// Default collection name for bare-key KV operations.
pub const KV_DEFAULT_COLLECTION: &str = "kv_default";

fn vault_master_key_ref(collection: &str) -> String {
    format!("red.vault.{collection}.master_key")
}

pub(super) fn keyed_model_name(model: crate::catalog::CollectionModel) -> &'static str {
    match model {
        crate::catalog::CollectionModel::KV => "kv",
        crate::catalog::CollectionModel::VAULT => "vault",
        crate::catalog::CollectionModel::CONFIG => "config",
        _ => "collection",
    }
}

#[derive(Debug, Clone)]
struct VaultEntry {
    id: crate::storage::EntityId,
    key: String,
    value: reddb_types::Value,
    metadata: Metadata,
    created_at: u64,
    updated_at: u64,
    sequence_id: u64,
    version: i64,
    tombstone: bool,
    op: String,
    tenant: Option<String>,
}

impl super::keyed_spine::KeyedVersion for VaultEntry {
    fn key(&self) -> &str {
        &self.key
    }

    fn version(&self) -> i64 {
        self.version
    }
}

impl VaultEntry {
    fn from_keyed_row(
        version: super::keyed_spine::KeyedRowVersion,
        metadata: Metadata,
        created_at: u64,
        updated_at: u64,
        sequence_id: u64,
        tenant: Option<String>,
    ) -> Self {
        Self {
            id: version.id,
            key: version.key,
            value: version.value,
            metadata,
            created_at,
            updated_at,
            sequence_id,
            version: version.version,
            tombstone: version.tombstone,
            op: version.op,
            tenant,
        }
    }
}

/// Atomic KV operations interface — the seam that transports and drivers depend on.
///
/// All three verbs delegate to the runtime's existing `create_kv` / `get_kv` /
/// `delete_kv` plumbing; this struct adds the auto-create and upsert logic.
/// The retired `red_config` spelling of `red.config`. Nothing maps it any
/// more (not even WAL/entity decoding or the boot catalog); every API refuses
/// it as reserved, and boot reports a physical collection still carrying it.
pub(crate) fn is_retired_config_alias(collection: &str) -> bool {
    collection
        .trim()
        .trim_matches('.')
        .eq_ignore_ascii_case("red_config")
}

/// Whether `collection` names `red.config` (any case, stray dots), the
/// retired `red_config`, or the reserved name `red`, which
/// `KV PUT red.config.x` and `/v1/kv/red.config/x` parse into.
pub(crate) fn is_red_config_name(collection: &str) -> bool {
    let normalized = collection.trim().trim_matches('.').to_ascii_lowercase();
    normalized == "red" || normalized == "red.config" || is_retired_config_alias(&normalized)
}

/// The refusal every API gives for the retired `red_config` name.
pub(crate) fn retired_config_alias_error() -> RedDBError {
    RedDBError::Query(
        "collection name `red_config` is reserved (retired); configuration lives in red.config, read and written through SHOW CONFIG / SET CONFIG or the /config API"
            .to_string(),
    )
}

/// `red.config` holds engine configuration (backup and WAL destinations,
/// AI egress, secret handling, IAM, login protection). It is read and
/// written only through `SET CONFIG` / `SHOW CONFIG`, the config API
/// (`/config`) and the keyed CONFIG commands, which check config
/// permissions key by key; the generic KV surfaces (REST `kvs`, `/v1/kv`,
/// `KV PUT/GET/DELETE`) would bypass them, under any spelling of the name.
pub(crate) fn reject_red_config_kv(collection: &str) -> RedDBResult<()> {
    if is_red_config_name(collection) {
        return Err(RedDBError::Query(
            "permission denied: red.config is not a KV collection; use SET CONFIG, SHOW CONFIG or the /config API"
                .to_string(),
        ));
    }
    Ok(())
}

pub struct KvAtomicOps<'a> {
    runtime: &'a RedDBRuntime,
    tenant: Option<String>,
}

impl<'a> KvAtomicOps<'a> {
    pub fn new(runtime: &'a RedDBRuntime) -> Self {
        Self {
            runtime,
            tenant: current_tenant(),
        }
    }

    fn for_tenant(runtime: &'a RedDBRuntime, tenant: Option<String>) -> Self {
        Self { runtime, tenant }
    }

    fn vault_row_in_scope(&self, row: &crate::storage::RowData) -> bool {
        let tenant = row
            .get_field("_vault_tenant")
            .and_then(|value| match value {
                Value::Text(tenant) => Some(tenant.as_ref()),
                _ => None,
            });
        tenant == self.tenant.as_deref()
    }

    /// Insert or update a KV entry. Auto-creates the collection when needed.
    ///
    /// Insert or update a KV entry. Returns `(created: bool, id: EntityId)`.
    pub fn set(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        if_not_exists: bool,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        self.set_with_tags_for_model(model, collection, key, value, ttl_ms, &[], if_not_exists)
    }

    pub fn set_with_tags(
        &self,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        if_not_exists: bool,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        self.set_with_tags_for_model(
            crate::catalog::CollectionModel::KV,
            collection,
            key,
            value,
            ttl_ms,
            tags,
            if_not_exists,
        )
    }

    fn set_with_tags_for_model(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        if_not_exists: bool,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        self.set_with_tags_and_metadata_for_model(
            model,
            collection,
            key,
            value,
            ttl_ms,
            tags,
            if_not_exists,
            Vec::new(),
        )
    }

    pub fn set_with_tags_and_metadata(
        &self,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        if_not_exists: bool,
        metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        self.set_with_tags_and_metadata_for_model(
            crate::catalog::CollectionModel::KV,
            collection,
            key,
            value,
            ttl_ms,
            tags,
            if_not_exists,
            metadata,
        )
    }

    /// Capture store WAL actions inside an explicit transaction when the
    /// caller has not already opened a deferred WAL capture scope (e.g.
    /// `execute_kv_command`, `try_fast_kv_command`, or direct REST/gRPC/MCP
    /// `KvAtomicOps` calls). Autocommit writes run untouched (`B-83`).
    fn with_kv_txn_wal_capture<T>(&self, f: impl FnOnce() -> RedDBResult<T>) -> RedDBResult<T> {
        if self.runtime.current_xid().is_some()
            && !crate::storage::UnifiedStore::deferred_store_wal_capture_active()
        {
            self.runtime.with_deferred_store_wal_if_transaction(f)
        } else {
            f()
        }
    }

    fn set_with_tags_and_metadata_for_model(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        if_not_exists: bool,
        metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        reject_red_config_kv(collection)?;
        // Direct REST/gRPC/MCP/fast-path KV writes must participate in both
        // memory-pressure and volume checkpoints before acquiring key locks (`B-46`).
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(collection),
        )?;
        // PUT, INCR and CAS serialize replacement of the same physical key.
        let vault_model = model == crate::catalog::CollectionModel::VAULT;
        // A vault seals the whole value.
        let value = if vault_model {
            value
        } else {
            self.runtime.resolve_crypto_sentinel(value)?
        };
        if vault_model {
            self.runtime
                .check_vault_capability("vault:write", collection, key)
                .map_err(RedDBError::Query)?;
        }
        let lock_key = if vault_model {
            format!("vault/{}/{}", self.tenant.as_deref().unwrap_or(""), key)
        } else {
            key.to_string()
        };
        let locks = self.runtime.locks_before_keys(collection);
        let _held = locks.lock();
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, &lock_key);
        let _rmw_guard = rmw_lock.lock();
        self.set_holding_key(
            model,
            collection,
            key,
            value,
            ttl_ms,
            tags,
            if_not_exists,
            metadata,
        )
    }

    /// The caller holds the lock of the key.
    pub(super) fn set_holding_key(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        if_not_exists: bool,
        metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        let vault_model = model == crate::catalog::CollectionModel::VAULT;
        let _latest = (!vault_model)
            .then(|| self.read_latest())
            .transpose()?
            .flatten();
        let vault_store = self.runtime.inner.db.snapshot().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _vault_guard =
            (vault_model || versioned || in_txn).then(|| vault_store.vault_publication_lock.lock());
        let _snapshot_guard = if vault_model {
            Some(super::execution_context::CurrentSnapshotGuard::install(
                self.runtime.vault_write_snapshot()?,
            ))
        } else {
            None
        };

        let run = || {
            self.set_with_tags_and_metadata_unlocked(
                model,
                collection,
                key,
                value,
                ttl_ms,
                tags,
                if_not_exists,
                metadata,
            )
        };
        if vault_model {
            run()
        } else {
            self.with_kv_txn_wal_capture(run)
        }
    }

    /// Caller holds the key's RMW lock and, for versioned writes, the publication fence.
    fn set_with_tags_and_metadata_unlocked(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        if_not_exists: bool,
        mut metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, crate::storage::EntityId)> {
        if model == crate::catalog::CollectionModel::KV {
            super::kv_write::check_may_write_keys(self.runtime, collection, !if_not_exists)?;
        }
        let versioned = self.is_versioned_collection(model, collection)?;
        self.ensure_keyed_collection(model, collection)?;

        if model == crate::catalog::CollectionModel::VAULT {
            let latest = self.get_vault_entry(collection, key)?;
            let was_present = latest.as_ref().is_some_and(|entry| !entry.tombstone);
            if if_not_exists && was_present {
                return Ok((false, latest.expect("checked present").id));
            }
            let entry =
                self.append_vault_version_unlocked(collection, key, value, "put", false, tags)?;
            self.runtime.record_kv_watch_event(
                if latest.is_some() {
                    crate::replication::cdc::ChangeOperation::Update
                } else {
                    crate::replication::cdc::ChangeOperation::Insert
                },
                collection,
                key,
                entry.id.raw(),
                latest.as_ref().map(vault_entry_metadata_json),
                Some(vault_entry_metadata_json(&entry)),
            );
            return Ok((!was_present, entry.id));
        }

        self.check_key_write(model, collection, key, !if_not_exists)?;
        // `IF NOT EXISTS` only asks for a row that the caller sees.
        let action = if if_not_exists {
            PolicyAction::Select
        } else {
            PolicyAction::Update
        };
        let mut rows = self.rows_to_remove(model, collection, key, action)?;
        let existing = rows
            .first()
            .and_then(|row| kv_value_from_entity(row).map(|value| (value, row.id)));
        let was_present = existing.is_some();

        if if_not_exists && was_present {
            let (_, id) = existing.unwrap();
            self.runtime.inner.kv_stats.incr_puts();
            return Ok((false, id));
        }

        let before = existing
            .as_ref()
            .map(|(value, _)| reddb_types::Value::to_json(value));
        let op = if was_present {
            crate::replication::cdc::ChangeOperation::Update
        } else {
            crate::replication::cdc::ChangeOperation::Insert
        };
        let after = Some(reddb_types::Value::to_json(&value));

        // Versioned KV — and ANY explicit transaction (`B-83`) — retains MVCC
        // history for the active write: the prior visible version is tombstoned
        // (`set_xmax`) *after* the new version is created so both coexist
        // physically until COMMIT/VACUUM, and ROLLBACK / ROLLBACK TO SAVEPOINT
        // restores the prior committed version (and its exact TTL metadata)
        // without ever destroying it prematurely. Autocommit non-versioned KV
        // continues to use the single-WAL-batch atomic replacement fast path.
        let in_txn = self.runtime.current_xid().is_some();
        let mvcc_versioned = versioned || in_txn;
        if in_txn {
            self.runtime
                .record_pending_kv_keys(collection, std::iter::once(key));
        }
        let atomic = super::kv_write::atomic_available(self.runtime, collection)?;
        if !mvcc_versioned && !atomic && !rows.is_empty() {
            self.delete_unlocked(model, collection, key, PolicyAction::Update)?;
            rows.clear();
        }
        // The new row replaces the newest one. Others are left from a server
        // that stored a key twice.
        let older_rows = rows.split_off(rows.len().min(1));
        let prior = rows.pop();
        let previous = prior.as_ref().filter(|_| atomic).map(|row| row.id);
        let prior_versioned_entity = prior.filter(|_| mvcc_versioned);

        if let Some(ttl_metadata) = ttl_metadata(ttl_ms) {
            metadata.extend(ttl_metadata.fields);
        }
        if let Some(tags_metadata) = kv_tags_metadata(tags) {
            metadata.push(tags_metadata);
        }

        let create_input = crate::application::entity::CreateKvInput {
            collection: collection.to_string(),
            key: key.to_string(),
            value,
            metadata,
        };
        let (output_id, output_entity) = if mvcc_versioned {
            let output = super::kv_write::create(self.runtime, create_input, previous)?;
            (output.id, output.entity)
        } else {
            let id = super::kv_write::create_returning_id(self.runtime, create_input, previous)?;
            (id, None)
        };

        // Stamp the new version's `xmin` from ONE monotonic xid (the active tx
        // or savepoint sub-xid, or a committed monotonic xid for versioned
        // autocommit) and tombstone the prior visible version with that SAME
        // xid so `old.xmax == new.xmin` and exactly one version is visible to
        // any snapshot.
        if mvcc_versioned {
            let version_xid = match self.runtime.write_xid(collection) {
                Some(xid) => xid,
                None => {
                    let mgr = self.runtime.snapshot_manager();
                    let xid = mgr.begin();
                    mgr.commit(xid);
                    xid
                }
            };
            if let Some(mut new_entity) = output_entity {
                if let Some(prior) = &prior_versioned_entity {
                    new_entity.set_logical_id(prior.logical_id());
                }
                self.restamp_xmin(collection, new_entity, version_xid)?;
            }
            if let Some(prior) = prior_versioned_entity {
                let epoch = self.runtime.vcs_writer_epoch(collection)?;
                let previous_xmax = epoch.map_or(prior.xmax, |epoch| prior.branch_xmax(epoch));
                let old_id = prior.id;
                let replaced = crate::runtime::mvcc_lifecycle::ReplacedVersion::of(&prior, epoch);
                self.tombstone_version(collection, prior, version_xid)?;
                if in_txn {
                    self.runtime.record_pending_versioned_update(
                        crate::runtime::impl_core::current_connection_id(),
                        collection,
                        old_id,
                        output_id,
                        version_xid,
                        previous_xmax,
                        replaced,
                    );
                    if !versioned {
                        self.runtime.stage_kv_predecessor_delete_before_insert(
                            collection,
                            old_id,
                            output_id,
                            version_xid,
                        )?;
                    }
                }
            }
        }
        if !older_rows.is_empty() {
            self.remove_rows(collection, older_rows, mvcc_versioned)?;
        }
        if model == crate::catalog::CollectionModel::KV
            && !kv_tag_index_shed_for_backed(&self.runtime.db().store(), collection)
        {
            self.runtime
                .inner
                .kv_tag_index
                .replace(collection, key, output_id, tags);
        }

        if model == crate::catalog::CollectionModel::KV {
            if let Some(previous) = previous {
                self.runtime.record_kv_watch_event(
                    crate::replication::cdc::ChangeOperation::Delete,
                    collection,
                    key,
                    previous.raw(),
                    before.clone(),
                    None,
                );
                self.runtime.inner.kv_stats.incr_deletes();
            }
            self.runtime
                .record_kv_watch_event(op, collection, key, output_id.raw(), before, after);
        }

        if model == crate::catalog::CollectionModel::KV {
            self.runtime.inner.kv_stats.incr_puts();
        }
        Ok((!was_present, output_id))
    }

    /// Retrieve a KV value by key. Returns `None` when not found.
    pub fn get(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<reddb_types::Value>> {
        reject_red_config_kv(collection)?;
        if model == CollectionModel::VAULT {
            self.runtime
                .check_vault_capability("vault:read_metadata", collection, key)
                .map_err(RedDBError::Query)?;
            return Ok(self
                .get_vault_entry(collection, key)?
                .filter(|entry| !entry.tombstone)
                .map(|entry| entry.value));
        }
        let result = self.get_entry(model, collection, key)?;
        if model == crate::catalog::CollectionModel::KV {
            self.runtime.inner.kv_stats.incr_gets();
        }
        Ok(result.map(|(v, _)| v))
    }

    /// Delete a KV entry. Returns `true` if the key existed.
    pub fn delete(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<bool> {
        reject_red_config_kv(collection)?;
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(collection),
        )?;
        let _row_policies = self
            .runtime
            .prepare_entity_policies(collection, &[reddb_rql::ast::PolicyAction::Delete])?;
        let locks = self.runtime.locks_before_keys(collection);
        let _held = locks.lock();
        let lock = (model != CollectionModel::VAULT)
            .then(|| self.runtime.inner.rmw_locks.lock_for(collection, key));
        let _guard = lock.as_ref().map(|lock| lock.lock());
        let _latest = lock
            .is_some()
            .then(|| self.read_latest())
            .transpose()?
            .flatten();
        let history_store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _publication =
            (versioned || in_txn).then(|| history_store.vault_publication_lock.lock());
        if model == CollectionModel::KV {
            self.runtime
                .check_collection_privilege(reddb_rql::ast::PolicyAction::Delete, collection)?;
            let Some(entity) = self.get_entity(model, collection, key)? else {
                return Ok(false);
            };
            if !crate::runtime::rls_injection::entity_passes_rls_action(
                self.runtime,
                collection,
                reddb_rql::ast::PolicyAction::Delete,
                &entity,
            )? {
                return Ok(false);
            }
        }
        if model == CollectionModel::VAULT {
            self.delete_unlocked(model, collection, key, PolicyAction::Delete)
        } else {
            self.with_kv_txn_wal_capture(|| {
                self.delete_unlocked(model, collection, key, PolicyAction::Delete)
            })
        }
    }

    fn delete_unlocked(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        action: PolicyAction,
    ) -> RedDBResult<bool> {
        self.ensure_declared_model(model, collection)?;
        if model == CollectionModel::VAULT {
            self.runtime
                .check_vault_capability("vault:write", collection, key)
                .map_err(RedDBError::Query)?;
            let existed = self
                .get_vault_entry(collection, key)?
                .is_some_and(|entry| !entry.tombstone);
            self.append_vault_version(collection, key, Value::Null, "delete", true, &[])?;
            return Ok(existed);
        }

        let rows = self.rows_to_remove(model, collection, key, action)?;
        let Some(newest) = rows.first() else {
            return Ok(false);
        };
        let (id, value) = (newest.id, kv_value_from_entity(newest));
        let versioned = self.is_versioned_collection(model, collection)?
            || self.runtime.current_xid().is_some();
        self.runtime
            .record_pending_kv_keys(collection, std::iter::once(key));
        if !self.remove_rows(collection, rows, versioned)? {
            return Ok(false);
        }
        if model == crate::catalog::CollectionModel::KV {
            self.runtime.inner.kv_tag_index.remove(collection, key);
            self.runtime.record_kv_watch_event(
                crate::replication::cdc::ChangeOperation::Delete,
                collection,
                key,
                id.raw(),
                value.as_ref().map(reddb_types::Value::to_json),
                None,
            );
            self.runtime.inner.kv_stats.incr_deletes();
        }
        Ok(true)
    }

    /// Remove the rows of one key. Versioned KV — and ANY explicit transaction
    /// (`B-83`) — tombstones the prior visible version (`set_xmax`) instead of
    /// physically deleting it, so concurrent snapshots stay isolated and
    /// ROLLBACK / ROLLBACK TO SAVEPOINT restores the original row and TTL intact.
    fn remove_rows(
        &self,
        collection: &str,
        rows: Vec<crate::storage::UnifiedEntity>,
        versioned: bool,
    ) -> RedDBResult<bool> {
        if !versioned {
            let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
            let deleted = self
                .runtime
                .delete_kv_entities_autocommit_atomic(collection, &ids)?;
            let store = self.runtime.inner.db.snapshot().store();
            for id in &deleted {
                store.context_index().remove_entity(*id);
            }
            return Ok(!deleted.is_empty());
        }
        let in_txn = self.runtime.current_xid().is_some();
        let xid = self.runtime.write_xid(collection).unwrap_or_else(|| {
            let mgr = self.runtime.snapshot_manager();
            let xid = mgr.begin();
            mgr.commit(xid);
            xid
        });
        let epoch = self.runtime.vcs_writer_epoch(collection)?;
        for entity in rows {
            let id = entity.id;
            let previous_xmax = epoch.map_or(entity.xmax, |epoch| entity.branch_xmax(epoch));
            if !in_txn
                && self.runtime.primary_replication().is_some()
                && !crate::storage::UnifiedStore::deferred_store_wal_capture_active()
            {
                self.runtime.tombstone_kv_entity_autocommit_atomic(
                    collection,
                    id,
                    xid,
                    previous_xmax,
                    epoch,
                )?;
            } else {
                let replaced = crate::runtime::mvcc_lifecycle::ReplacedVersion::of(&entity, epoch);
                self.tombstone_version(collection, entity, xid)?;
                if in_txn {
                    self.runtime.record_pending_tombstone(
                        crate::runtime::impl_core::current_connection_id(),
                        collection,
                        id,
                        xid,
                        previous_xmax,
                        epoch,
                        replaced,
                    );
                }
            }
        }
        Ok(true)
    }

    fn delete_existing_for_replace_unlocked(
        &self,
        collection: &str,
        id: crate::storage::EntityId,
    ) -> RedDBResult<()> {
        let store = self.runtime.inner.db.snapshot().store();
        let deleted = !self
            .runtime
            .delete_kv_entities_autocommit_atomic(collection, &[id])?
            .is_empty();
        if deleted {
            store.context_index().remove_entity(id);
        }
        Ok(())
    }

    /// Tombstone a KV version by stamping `xmax = xid` and persisting it.
    ///
    /// The physical row stays alive (history); VACUUM reclaims it once no
    /// snapshot can see it. Used by versioned PUT (old version) and
    /// versioned DELETE.
    fn tombstone_version(
        &self,
        collection: &str,
        entity: crate::storage::UnifiedEntity,
        xid: crate::storage::transaction::snapshot::Xid,
    ) -> RedDBResult<()> {
        let store = self.runtime.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(());
        };
        let id = entity.id;
        let mut entity = manager
            .try_get(id, usize::MAX)?
            .ok_or_else(|| RedDBError::NotFound(id.to_string()))?;
        if let Some(epoch) = self.runtime.vcs_writer_epoch(collection)? {
            entity.set_branch_xmax(epoch, xid);
        } else {
            entity.set_xmax(xid);
        }
        manager
            .update(entity.clone())
            .map_err(|err| RedDBError::Internal(format!("{err:?}")))?;
        store
            .persist_entities_to_pager(collection, std::slice::from_ref(&entity))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // The tombstoned version drops out of the live context index but
        // stays physically resident for AS OF reads until VACUUM.
        store.context_index().remove_entity(id);
        Ok(())
    }

    /// Restamp a freshly-created KV version's `xmin` to a monotonic version
    /// xid and persist it. `create_kv` stamps a (non-monotonic) autocommit
    /// pool xid; the versioned write path overrides it so the new version's
    /// xmin equals the old version's xmax, preserving AS OF ordering against
    /// commit root_xids.
    fn restamp_xmin(
        &self,
        collection: &str,
        mut entity: crate::storage::UnifiedEntity,
        xid: crate::storage::transaction::snapshot::Xid,
    ) -> RedDBResult<()> {
        let store = self.runtime.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(());
        };
        entity.set_xmin(xid);
        manager
            .update(entity.clone())
            .map_err(|err| RedDBError::Internal(format!("{err:?}")))?;
        store
            .persist_entities_to_pager(collection, std::slice::from_ref(&entity))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(())
    }

    /// The `_ttl_ms` currently recorded for `key`, if it has one.
    ///
    /// Used to carry an existing expiry across the delete-then-create that
    /// non-versioned KV updates go through, so an operation that does not
    /// mention TTL does not silently clear it.
    fn existing_ttl_ms(&self, collection: &str, key: &str) -> RedDBResult<Option<u64>> {
        let Some(entity) = self.get_entity(crate::catalog::CollectionModel::KV, collection, key)?
        else {
            return Ok(None);
        };
        let Some(metadata) = self.runtime.inner.db.snapshot().store().try_get_metadata(
            collection,
            entity.id,
            usize::MAX,
        )?
        else {
            return Ok(None);
        };
        Ok(kv_stored_ttl_ms(&metadata))
    }

    // The resident tag index is authoritative for ordinary in-memory KV without
    // row policies. Under the key lock its selected RID also identifies the TTL
    // for this mutation.
    fn resident_counter_metadata(
        &self,
        collection: &str,
        key: &str,
        id: crate::storage::EntityId,
        requested_ttl_ms: Option<u64>,
    ) -> RedDBResult<(Vec<String>, Option<u64>)> {
        let tags = self
            .runtime
            .inner
            .kv_tag_index
            .tags_for_key(collection, key);
        let ttl_ms = match requested_ttl_ms {
            Some(ttl_ms) => Some(ttl_ms),
            None => self
                .runtime
                .inner
                .db
                .snapshot()
                .store()
                .try_get_metadata(collection, id, usize::MAX)?
                .as_ref()
                .and_then(kv_stored_ttl_ms),
        };
        Ok((tags, ttl_ms))
    }

    /// Atomically increment (or decrement) a counter key. Returns the new value.
    ///
    /// - Missing key initialises at `by` (Redis-compat).
    /// - Non-integer value returns an error before any mutation.
    pub fn incr(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        by: i64,
        ttl_ms: Option<u64>,
    ) -> RedDBResult<i64> {
        reject_red_config_kv(collection)?;
        if model == crate::catalog::CollectionModel::VAULT {
            return Err(RedDBError::InvalidOperation(
                "VAULT INCR is not supported for sealed secrets".to_string(),
            ));
        }
        super::kv_write::check_may_write_keys(self.runtime, collection, true)?;
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(collection),
        )?;
        let locks = self.runtime.locks_before_keys(collection);
        let _held = locks.lock();
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, key);
        if model == crate::catalog::CollectionModel::KV
            && self.runtime.primary_replication().is_some()
            && !self
                .runtime
                .db()
                .store()
                .vault_publication_lock
                .is_owned_by_current_thread()
            && super::kv_write::atomic_available(self.runtime, collection)?
        {
            return super::kv_counter_queue::replicated_increment(self.runtime, &rmw_lock, || {
                self.incr_locked(model, collection, key, by, ttl_ms)
            });
        }
        if let Some(_guard) = rmw_lock.try_lock() {
            return self.incr_locked(model, collection, key, by, ttl_ms);
        }
        #[cfg(test)]
        self.runtime.index_store_ref().mutation_test_hook(
            collection,
            crate::runtime::MutationTestPhase::CounterKeyContended,
        );
        if model == crate::catalog::CollectionModel::KV {
            if let Some(result) = super::kv_counter_queue::increment(
                self.runtime,
                &rmw_lock,
                collection,
                key,
                by,
                ttl_ms,
            )? {
                return Ok(result);
            }
        }
        let _guard = rmw_lock.lock();
        self.incr_locked(model, collection, key, by, ttl_ms)
    }

    pub(super) fn incr_locked(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        by: i64,
        ttl_ms: Option<u64>,
    ) -> RedDBResult<i64> {
        let _latest = self.read_latest()?;
        let history_store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _publication =
            (versioned || in_txn).then(|| history_store.vault_publication_lock.lock());
        self.ensure_kv_collection(collection)?;
        self.check_key_write(model, collection, key, true)?;
        let existing = self.runtime.get_kv(collection, key)?;
        // These texts go to the server log, so they never name the value.
        let overflow = || RedDBError::Internal(format!("INCR overflow in '{collection}'"));
        let current: i64 = match existing.as_ref() {
            None => 0,
            Some((reddb_types::Value::Integer(n), _)) => *n,
            Some((reddb_types::Value::Float(f), _)) => {
                reddb_types::types::f64_to_i64(*f).ok_or_else(overflow)?
            }
            Some((other, _)) => {
                return Err(RedDBError::Internal(format!(
                    "INCR on non-integer value of type {}",
                    other.data_type()
                )));
            }
        };

        let next = current.checked_add(by).ok_or_else(overflow)?;

        // `KV INCR key [BY n] [EXPIRE dur]` has no TAGS clause, and EXPIRE is
        // optional, so the command cannot restate either. Non-versioned KV
        // updates by delete-then-create (that is how a TTL gets refreshed),
        // which drops whatever the previous version carried — so a plain
        // INCR silently made an expiring key permanent and cleared its tags.
        // Carry both forward unless the caller asked to change them.
        let resident_id = existing.as_ref().map(|(_, id)| *id).filter(|_| {
            !self
                .runtime
                .inner
                .db
                .snapshot()
                .options()
                .mode
                .is_persistent()
                && !versioned
                && !in_txn
                && !super::rls_injection::rls_is_enabled(self.runtime, collection)
                && !history_store
                    .get_collection(collection)
                    .is_some_and(|manager| manager.has_backing())
        });
        let (carried_tags, ttl_ms) = match resident_id {
            Some(id) => self.resident_counter_metadata(collection, key, id, ttl_ms)?,
            None => {
                let tags = self.try_tags_for_key(collection, key)?;
                let ttl = match ttl_ms {
                    Some(ms) => Some(ms),
                    None => self.existing_ttl_ms(collection, key)?,
                };
                (tags, ttl)
            }
        };

        if versioned || in_txn {
            self.with_kv_txn_wal_capture(|| {
                self.set_with_tags_and_metadata_unlocked(
                    model,
                    collection,
                    key,
                    Value::Integer(next),
                    ttl_ms,
                    &carried_tags,
                    false,
                    Vec::new(),
                )
            })?;
            self.runtime.inner.kv_stats.incr_incrs();
            return Ok(next);
        }

        let atomic = super::kv_write::atomic_available(self.runtime, collection)?;
        let previous = atomic
            .then(|| existing.as_ref().map(|(_, id)| *id))
            .flatten();
        if !atomic {
            if let Some((_, id)) = existing.as_ref() {
                self.delete_existing_for_replace_unlocked(collection, *id)?;
            }
        }

        let mut meta_vec: Vec<(String, crate::storage::unified::MetadataValue)> =
            ttl_metadata(ttl_ms)
                .map(|m| m.fields.into_iter().collect())
                .unwrap_or_default();
        if let Some(tags_metadata) = kv_tags_metadata(&carried_tags) {
            meta_vec.push(tags_metadata);
        }

        let input = crate::application::entity::CreateKvInput {
            collection: collection.to_string(),
            key: key.to_string(),
            value: reddb_types::Value::Integer(next),
            metadata: meta_vec,
        };
        let id = super::kv_write::create_returning_id(self.runtime, input, previous)?;
        if !kv_tag_index_shed_for_backed(&history_store, collection) {
            self.runtime
                .inner
                .kv_tag_index
                .replace(collection, key, id, &carried_tags);
        }

        self.runtime.record_kv_watch_event(
            if existing.is_some() {
                crate::replication::cdc::ChangeOperation::Update
            } else {
                crate::replication::cdc::ChangeOperation::Insert
            },
            collection,
            key,
            id.raw(),
            existing
                .as_ref()
                .map(|(value, _)| reddb_types::Value::to_json(value)),
            Some(reddb_types::Value::to_json(&reddb_types::Value::Integer(
                next,
            ))),
        );

        self.runtime.inner.kv_stats.incr_incrs();
        Ok(next)
    }

    /// Publish a chain of contended counter deltas (`KV INCR`, `KV INCR BY n`,
    /// `KV DECR`) in a single WAL batch while the caller holds the key lock
    /// (`B-47`). A decline is always before the first durable mutation.
    pub(super) fn try_increment_group(
        &self,
        collection: &str,
        key: &str,
        ttl_ms: Option<u64>,
        deltas: &[i64],
    ) -> RedDBResult<Option<Vec<i64>>> {
        if deltas.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let _latest = self.read_latest()?;
        let db = self.runtime.db();
        let store = db.store();
        let topology = self
            .runtime
            .index_store_ref()
            .collection_topology_lock(collection);
        let _topology = topology.read();
        // Replication, cluster range shipping, and subscription payloads can
        // inspect each replaced RID after publication. They need the scalar
        // path to preserve per-operation replacement lineage.
        if !super::kv_write::atomic_available(self.runtime, collection)?
            || self.runtime.primary_replication().is_some()
            || self.runtime.has_cluster_coordinator()
            || self.runtime.is_rls_enabled(collection)
            || self.runtime.tenant_column(collection).is_some()
            || !self
                .runtime
                .index_store_ref()
                .list_indices(collection)
                .is_empty()
            || !db
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    contract.subscriptions.is_empty() && contract.ai_policy.is_none()
                })
        {
            return Ok(None);
        }
        let existing = self.runtime.get_kv(collection, key)?;
        let start = match &existing {
            None => 0,
            Some((Value::Integer(n), _)) => *n,
            _ => return Ok(None),
        };
        self.runtime
            .check_write(super::write_gate::WriteKind::Dml)?;
        self.runtime
            .check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
        let mut values = Vec::with_capacity(deltas.len());
        let mut running = start;
        for &delta in deltas {
            let Some(next) = running.checked_add(delta) else {
                // The valid prefix must still succeed on each caller's scalar path.
                return Ok(None);
            };
            running = next;
            values.push(next);
        }
        let last = running;
        let tags = self.try_tags_for_key(collection, key)?;
        let effective_ttl_ms = match ttl_ms {
            Some(ms) => Some(ms),
            None => self.existing_ttl_ms(collection, key)?,
        };
        if effective_ttl_ms.is_some_and(|ms| ms < 1000) {
            return Ok(None);
        }
        let mut metadata = ttl_metadata(effective_ttl_ms).unwrap_or_default();
        if let Some((name, value)) = kv_tags_metadata(&tags) {
            metadata.fields.insert(name, value);
        }
        let metadata_opt = (!metadata.fields.is_empty()).then_some(&metadata);
        let fields = |value| {
            vec![
                ("key".to_owned(), Value::text(key)),
                ("value".to_owned(), Value::Integer(value)),
            ]
        };
        let bytes = super::memory_admission::estimate_row_growth(&fields(last))
            .saturating_mul(deltas.len() as u64);
        self.runtime.check_memory_line(collection, bytes)?;
        let Ok(_reservation) = self.runtime.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            collection,
            bytes,
        ) else {
            return Ok(None);
        };
        let mut entities = Vec::with_capacity(deltas.len());
        let mut ids = Vec::with_capacity(deltas.len());
        for &value in &values {
            let mut entity =
                super::mutation::build_table_entity(&store, collection, fields(value), &[], &[]);
            entity.set_xmin(self.runtime.snapshot_manager().allocate_committed_xid());
            self.runtime.stamp_vcs_creation(collection, &mut entity)?;
            ids.push(entity.id);
            entities.push(entity);
        }
        let previous = existing.as_ref().map(|(_, id)| *id);
        let publication = self
            .runtime
            .index_store_ref()
            .begin_indexed_mutation(collection);
        if !store
            .publish_keyed_chain(collection, key, entities, metadata_opt, previous)
            .map_err(|e| RedDBError::Internal(format!("{e:?}")))?
        {
            return Ok(None);
        }
        drop(publication);
        drop(_topology);
        if !kv_tag_index_shed_for_backed(&store, collection) {
            self.runtime.inner.kv_tag_index.replace(
                collection,
                key,
                *ids.last().expect("nonempty group"),
                &tags,
            );
        }
        let mut before = existing.map(|(value, _)| value.to_json());
        for (&value, id) in values.iter().zip(ids) {
            use crate::replication::cdc::ChangeOperation;
            self.runtime
                .cdc_emit(ChangeOperation::Insert, collection, id.raw(), "kv")?;
            let op = if before.is_some() {
                ChangeOperation::Update
            } else {
                ChangeOperation::Insert
            };
            let after = Value::Integer(value).to_json();
            self.runtime.record_kv_watch_event(
                op,
                collection,
                key,
                id.raw(),
                before,
                Some(after.clone()),
            );
            self.runtime.inner.kv_stats.incr_incrs();
            before = Some(after);
        }
        Ok(Some(values))
    }

    /// Compare-and-set: atomically swap `key` from `expected` to `new_value`.
    ///
    /// Returns `(ok, current)`:
    /// - `ok = true`  → swap applied; `current` is the value *before* the swap.
    /// - `ok = false` → swap skipped; `current` holds the actual current value.
    ///
    /// `expected = None` means the caller expects the key to be *absent* (create-if-absent).
    pub fn cas(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        expected: Option<&reddb_types::Value>,
        new_value: reddb_types::Value,
        ttl_ms: Option<u64>,
    ) -> RedDBResult<(bool, Option<reddb_types::Value>)> {
        reject_red_config_kv(collection)?;
        if model == crate::catalog::CollectionModel::VAULT {
            return Err(RedDBError::InvalidOperation(
                "VAULT CAS is not supported for sealed secrets".to_string(),
            ));
        }
        super::kv_write::check_may_write_keys(self.runtime, collection, true)?;
        let new_value = self.runtime.resolve_crypto_sentinel(new_value)?;
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(collection),
        )?;
        let locks = self.runtime.locks_before_keys(collection);
        let _held = locks.lock();
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, key);
        let _rmw_guard = rmw_lock.lock();
        let _latest = self.read_latest()?;
        let history_store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _publication =
            (versioned || in_txn).then(|| history_store.vault_publication_lock.lock());
        self.ensure_kv_collection(collection)?;
        let existing = self.runtime.get_kv(collection, key)?;
        let current = existing.as_ref().map(|(v, _)| v.clone());

        let matches = match (&current, expected) {
            (None, None) => true,
            (Some(cur), Some(exp)) => cur == exp,
            _ => false,
        };

        if !matches {
            self.runtime.inner.kv_stats.incr_cas_conflict();
            return Ok((false, current));
        }
        self.check_key_write(model, collection, key, true)?;

        // `KV CAS key EXPECT <v> SET <v> [EXPIRE dur]` has no TAGS clause and
        // an optional EXPIRE, so — exactly as with INCR — the delete-then-
        // create below would drop a TTL and tags the caller never asked to
        // change. Carry both across the swap.
        let carried_tags = self.try_tags_for_key(collection, key)?;
        let carried_ttl_ms = if ttl_ms.is_none() {
            self.existing_ttl_ms(collection, key)?
        } else {
            None
        };

        if versioned || in_txn {
            self.with_kv_txn_wal_capture(|| {
                self.set_with_tags_and_metadata_unlocked(
                    model,
                    collection,
                    key,
                    new_value,
                    ttl_ms.or(carried_ttl_ms),
                    &carried_tags,
                    false,
                    Vec::new(),
                )
            })?;
            self.runtime.inner.kv_stats.incr_cas_success();
            return Ok((true, current));
        }

        let atomic = super::kv_write::atomic_available(self.runtime, collection)?;
        let previous = atomic
            .then(|| existing.as_ref().map(|(_, id)| *id))
            .flatten();
        if !atomic {
            if let Some((_, id)) = existing.as_ref() {
                self.delete_existing_for_replace_unlocked(collection, *id)?;
            }
        }

        let mut meta_vec: Vec<(String, crate::storage::unified::MetadataValue)> =
            ttl_metadata(ttl_ms.or(carried_ttl_ms))
                .map(|m| m.fields.into_iter().collect())
                .unwrap_or_default();
        if let Some(tags_metadata) = kv_tags_metadata(&carried_tags) {
            meta_vec.push(tags_metadata);
        }

        let output_id = super::kv_write::create_returning_id(
            self.runtime,
            crate::application::entity::CreateKvInput {
                collection: collection.to_string(),
                key: key.to_string(),
                value: new_value.clone(),
                metadata: meta_vec,
            },
            previous,
        )?;
        if !kv_tag_index_shed_for_backed(&history_store, collection) {
            self.runtime
                .inner
                .kv_tag_index
                .replace(collection, key, output_id, &carried_tags);
        }

        self.runtime.record_kv_watch_event(
            if current.is_some() {
                crate::replication::cdc::ChangeOperation::Update
            } else {
                crate::replication::cdc::ChangeOperation::Insert
            },
            collection,
            key,
            output_id.raw(),
            current.as_ref().map(reddb_types::Value::to_json),
            Some(reddb_types::Value::to_json(&new_value)),
        );

        self.runtime.inner.kv_stats.incr_cas_success();
        Ok((true, current))
    }

    /// Replace the value of `key` by what `change` makes of it, while no other
    /// writer of the key runs. All else that the key has stays: its tags and
    /// the end of its lifetime. `None` if there is no such key. An error of
    /// `change` leaves the key as it is.
    pub(crate) fn change<E>(
        &self,
        collection: &str,
        key: &str,
        change: impl FnOnce(&Value) -> Result<Value, E>,
    ) -> RedDBResult<Option<Result<crate::storage::EntityId, E>>> {
        let model = CollectionModel::KV;
        reject_red_config_kv(collection)?;
        super::kv_write::check_may_write_keys(self.runtime, collection, true)?;
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(collection),
        )?;
        let locks = self.runtime.locks_before_keys(collection);
        let _held = locks.lock();
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, key);
        let _rmw_guard = rmw_lock.lock();
        let _latest = self.read_latest()?;
        let store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _publication = (versioned || in_txn).then(|| store.vault_publication_lock.lock());

        let Some((value, id)) = self.runtime.get_kv(collection, key)? else {
            return Ok(None);
        };
        let value = match change(&value) {
            Ok(value) => value,
            Err(error) => return Ok(Some(Err(error))),
        };
        let tags = self.try_tags_for_key(collection, key)?;
        let mut metadata = store
            .try_get_metadata(collection, id, usize::MAX)?
            .unwrap_or_default();
        // A lifetime without its end counts from the start of the row, and the
        // new row starts now.
        let end = store.get(collection, id).and_then(|row| {
            reddb_engine::storage::manager::metadata_expiry_deadline_ms(&row, &metadata)
        });
        if let Some(end) = end {
            metadata.set("_expires_at", MetadataValue::Timestamp(end));
        }
        metadata.remove("_kv_tags");
        let (_, id) = self.with_kv_txn_wal_capture(|| {
            self.set_with_tags_and_metadata_unlocked(
                model,
                collection,
                key,
                value,
                None,
                &tags,
                false,
                metadata.fields.into_iter().collect(),
            )
        })?;
        Ok(Some(Ok(id)))
    }

    pub fn invalidate_tags(&self, collection: &str, tags: &[String]) -> RedDBResult<usize> {
        reject_red_config_kv(collection)?;
        self.runtime
            .check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.runtime.check_kv_invalidate_policy(collection)?;
        // HTTP, gRPC and MCP come here without a statement.
        self.runtime
            .authorize_statement(&reddb_rql::ast::QueryExpr::KvCommand(
                reddb_rql::ast::KvCommand::InvalidateTags {
                    collection: collection.to_string(),
                    tags: tags.to_vec(),
                },
            ))?;
        self.ensure_kv_collection(collection)?;
        if tags.is_empty() {
            return Ok(0);
        }
        let store = self.runtime.inner.db.snapshot().store();
        let versioned = self.is_versioned_collection(CollectionModel::KV, collection)?;
        let entries = if let Some(manager) = store
            .get_collection(collection)
            .filter(|manager| versioned || manager.has_backing())
        {
            // The hot tag cache contains resident rows only after a bounded
            // cold boot. Explicit invalidation must also consult durable rows;
            // do this on demand, never by materializing the collection at boot.
            let mut keys = std::collections::BTreeSet::new();
            super::function_budget::try_scan(
                |visit| manager.try_for_each_entity(usize::MAX, visit),
                |entity| {
                    if let Some(Value::Text(key)) =
                        entity.data.as_row().and_then(|row| row.get_field("key"))
                    {
                        keys.insert(key.to_string());
                    }
                    true
                },
            )?;
            let resolver = super::kv_read::KvReadResolver::for_keyed_model(
                self.runtime,
                CollectionModel::KV,
                collection,
            )?;
            let mut entries = Vec::new();
            for key in keys {
                if self
                    .try_tags_for_key(collection, &key)?
                    .iter()
                    .any(|tag| tags.contains(tag))
                {
                    if let Some(id) = resolver.identity(&key)? {
                        entries.push((key, id));
                    }
                }
            }
            entries
        } else {
            self.runtime
                .inner
                .kv_tag_index
                .entries_for_tags(collection, tags)
        };
        if entries.is_empty() {
            return Ok(0);
        }

        let mut removed = 0usize;
        let in_txn = self.runtime.current_xid().is_some();
        if versioned || in_txn {
            let mut seen_keys = std::collections::HashSet::with_capacity(entries.len());
            for (key, _) in entries {
                if !seen_keys.insert(key.clone()) {
                    continue;
                }
                if self.delete(CollectionModel::KV, collection, &key)? {
                    removed += 1;
                }
            }
            if removed > 0 {
                self.runtime.inner.kv_stats.incr_deletes();
            }
            return Ok(removed);
        }

        let mut seen_ids = std::collections::HashSet::with_capacity(entries.len());
        let mut eligible: Vec<(String, crate::storage::EntityId, Option<reddb_types::Value>)> =
            Vec::with_capacity(entries.len());
        for (key, id) in entries {
            if !seen_ids.insert(id) {
                continue;
            }
            let Some(entity) = store
                .try_get(collection, id, usize::MAX)
                .map_err(|err| RedDBError::Internal(err.to_string()))?
            else {
                continue;
            };
            let admits = |action| {
                crate::runtime::rls_injection::entity_passes_rls_action(
                    self.runtime,
                    collection,
                    action,
                    &entity,
                )
            };
            if !(admits(reddb_rql::ast::PolicyAction::Select)?
                && admits(reddb_rql::ast::PolicyAction::Delete)?)
            {
                continue;
            }
            let before = kv_value_from_entity(&entity);
            eligible.push((key, id, before));
        }
        if eligible.is_empty() {
            return Ok(0);
        }
        let ids_to_delete: Vec<_> = eligible.iter().map(|(_, id, _)| *id).collect();
        let deleted_ids: std::collections::HashSet<_> = self
            .runtime
            .delete_kv_entities_autocommit_atomic(collection, &ids_to_delete)?
            .into_iter()
            .collect();
        for (key, id, before) in eligible {
            if deleted_ids.contains(&id) {
                store.context_index().remove_entity(id);
                self.runtime.inner.kv_tag_index.remove(collection, &key);
                self.runtime.record_kv_watch_event(
                    crate::replication::cdc::ChangeOperation::Delete,
                    collection,
                    &key,
                    id.raw(),
                    before.as_ref().map(reddb_types::Value::to_json),
                    None,
                );
                removed += 1;
            }
        }
        if removed > 0 {
            self.runtime.inner.kv_stats.incr_deletes();
        }
        Ok(removed)
    }

    pub fn tags_for_key(&self, collection: &str, key: &str) -> Vec<String> {
        self.try_tags_for_key(collection, key).unwrap_or_default()
    }

    /// Read authoritative tags, propagating cold storage errors to the caller.
    pub fn try_tags_for_key(&self, collection: &str, key: &str) -> RedDBResult<Vec<String>> {
        reject_red_config_kv(collection)?;
        let store = self.runtime.inner.db.snapshot().store();
        // The tag index holds one row per key, which another tenant may own.
        if !super::rls_injection::rls_is_enabled(self.runtime, collection)
            && !self.is_versioned_collection(CollectionModel::KV, collection)?
            && self.runtime.current_xid().is_none()
            && !self
                .runtime
                .inner
                .transaction_state
                .has_active_transactions()
            && !store
                .get_collection(collection)
                .is_some_and(|manager| manager.has_backing())
        {
            return Ok(self
                .runtime
                .inner
                .kv_tag_index
                .tags_for_key(collection, key));
        }
        let _publication = store.vault_publication_lock.lock();
        let resolver = super::kv_read::KvReadResolver::for_keyed_model(
            self.runtime,
            CollectionModel::KV,
            collection,
        )?;
        let Some(id) = resolver.identity(key)? else {
            return Ok(Vec::new());
        };
        let metadata = store.try_get_metadata(collection, id, usize::MAX)?;
        Ok(
            match metadata
                .as_ref()
                .and_then(|metadata| metadata.get("_kv_tags"))
            {
                Some(MetadataValue::Array(tags)) => tags
                    .iter()
                    .filter_map(|tag| match tag {
                        MetadataValue::String(tag) => Some(tag.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            },
        )
    }

    /// Auto-create a KV collection if it does not exist yet.
    fn ensure_kv_collection(&self, collection: &str) -> RedDBResult<()> {
        self.ensure_keyed_collection(crate::catalog::CollectionModel::KV, collection)
    }

    fn ensure_keyed_collection(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
    ) -> RedDBResult<()> {
        let store = self.runtime.inner.db.snapshot().store();
        if store.get_collection(collection).is_some() {
            return self.ensure_declared_model(model, collection);
        }
        if model != crate::catalog::CollectionModel::KV {
            return Err(RedDBError::NotFound(format!(
                "{} collection '{collection}' does not exist",
                keyed_model_name(model)
            )));
        }
        // Check red.config content key `kv.default_collection` (default = true).
        let auto_create = self.runtime.config_bool("kv.default_collection", true);
        if !auto_create {
            return Err(RedDBError::NotFound(format!(
                "kv collection '{collection}' does not exist and auto-create is disabled \
                 (kv.default_collection = false)"
            )));
        }
        // A refused write leaves no collection behind.
        self.runtime
            .check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
        // Until the kind of the new collection is saved, others would take it
        // for a table. A lock only for this would have to come before the store
        // lock, which a transaction holds here.
        let _creating = store.vault_publication_lock.lock();
        let db = self.runtime.inner.db.snapshot();
        if !super::ddl::polymorphic_resolver::create_if_missing(&db, collection, model)? {
            return self.ensure_declared_model(model, collection);
        }
        self.runtime
            .inner
            .db
            .snapshot()
            .save_collection_contract(kv_collection_contract(collection))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(())
    }

    fn get_entry(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<(reddb_types::Value, crate::storage::EntityId)>> {
        let resolver =
            super::kv_read::KvReadResolver::for_keyed_model(self.runtime, model, collection)?;
        Ok(resolver
            .record(key)?
            .and_then(|record| record.value.map(|value| (value, record.id))))
    }

    /// The caller holds the lock of its key. A command outside of a transaction
    /// took its view before it waited for that lock. Until the guard is dropped
    /// it reads what the writer before it stored.
    pub(super) fn read_latest(
        &self,
    ) -> RedDBResult<Option<super::execution_context::CurrentSnapshotGuard>> {
        // Without a statement view, each read takes a new one.
        let Some(mut view) = super::impl_core::capture_current_snapshot() else {
            return Ok(None);
        };
        if self.runtime.current_xid().is_some()
            || view.serializable_reader.is_some()
            || !view.own_xids.is_empty()
        {
            return Ok(None);
        }
        view.snapshot = view.manager.fresh_read_snapshot();
        if view.branch.is_some() {
            view.branch = self.runtime.vcs_branch_read_view(&view.snapshot, None)?;
        }
        Ok(Some(
            super::execution_context::CurrentSnapshotGuard::install(view),
        ))
    }

    /// Whether `collection` retains MVCC history (opted into versioning).
    ///
    /// Versioned KV reads must do MVCC version-selection; non-versioned
    /// collections (config `red.config`, the secrets vault) keep the
    /// last-writer-wins fast path. Internal `red_*` collections are
    /// never versioned, so this stays cheap for them.
    fn is_versioned_collection(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
    ) -> RedDBResult<bool> {
        // Only plain KV ever opts into versioning; the vault and config
        // tiers are non-versioned by construction.
        super::kv_read::is_versioned(self.runtime, model, collection)
    }

    /// See [`super::kv_read::KvReadResolver::check_write`].
    fn check_key_write(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        replaces: bool,
    ) -> RedDBResult<()> {
        super::kv_read::KvReadResolver::for_keyed_model(self.runtime, model, collection)?
            .check_write(key, replaces)
    }

    /// See [`super::kv_read::KvReadResolver::rows_to_remove`].
    fn rows_to_remove(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
        action: PolicyAction,
    ) -> RedDBResult<Vec<crate::storage::UnifiedEntity>> {
        super::kv_read::KvReadResolver::for_keyed_model(self.runtime, model, collection)?
            .rows_to_remove(key, action)
    }

    fn get_entity(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
        super::kv_read::KvReadResolver::for_keyed_model(self.runtime, model, collection)?
            .owned_entity(key)
    }

    fn latest_kv_entries(
        &self,
        collection: &str,
        prefix: Option<&str>,
        entries_max: usize,
    ) -> RedDBResult<Vec<(String, crate::storage::UnifiedEntity)>> {
        self.ensure_declared_model(crate::catalog::CollectionModel::KV, collection)?;
        let _row_policies = self
            .runtime
            .prepare_entity_policies(collection, &[reddb_rql::ast::PolicyAction::Select])?;
        let visible = |entity: &crate::storage::UnifiedEntity| {
            super::rls_injection::admitted(super::rls_injection::entity_passes_rls_action(
                self.runtime,
                collection,
                reddb_rql::ast::PolicyAction::Select,
                entity,
            ))
        };
        let store = self.runtime.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(Vec::new());
        };
        let _publication = manager
            .has_backing()
            .then(|| store.vault_publication_lock.lock());
        // Versioned KV: per logical key, keep the snapshot-visible
        // version with the greatest `(xmin, id)`; keys whose every version is
        // tombstoned drop out. Expiry filtering runs AFTER winner selection and
        // BEFORE visible `LIMIT`/`OFFSET` pagination via bounded lexicographic
        // refill (`B-67`), so expired keys never hide subsequent live keys and
        // never resurrect older unexpired versions.
        let _versioned =
            self.is_versioned_collection(crate::catalog::CollectionModel::KV, collection)?;
        let (snapshot, _retention) =
            if let Some(snapshot) = crate::runtime::impl_core::capture_current_snapshot() {
                (snapshot, None)
            } else {
                let (snapshot, retention) = self.runtime.native_read_snapshot()?;
                (snapshot, Some(retention))
            };
        let has_scheduled_expiry = !manager.metadata_expiry_projection_ready()
            || manager.has_any_metadata_expiry_versions();
        let now_ms = current_unix_ms_u64();
        let budget_active = super::function_budget::active();
        if budget_active {
            super::function_budget::charge(0)?;
        }

        if !has_scheduled_expiry {
            let mut entries: std::collections::BTreeMap<String, crate::storage::UnifiedEntity> =
                std::collections::BTreeMap::new();
            super::function_budget::try_scan(
                |visit| manager.try_scan_for_each(Some(&snapshot), usize::MAX, visit),
                |entity| {
                    let Some(reddb_types::Value::Text(key)) =
                        entity.data.as_row().and_then(|row| row.get_field("key"))
                    else {
                        return true;
                    };
                    if prefix.is_some_and(|prefix| !key.starts_with(prefix)) {
                        return true;
                    }
                    // Keep only the requested lexicographic prefix of keys. Continue
                    // scanning so version selection and late read errors stay intact.
                    if entries_max == 0
                        || (entries.len() >= entries_max
                            && entries
                                .last_key_value()
                                .is_some_and(|(last, _)| key.as_ref() > last.as_str()))
                    {
                        return true;
                    }
                    let should_replace = match entries.get(key.as_ref()) {
                        Some(existing) => {
                            (entity.xmin, entity.id.raw()) >= (existing.xmin, existing.id.raw())
                        }
                        None => true,
                    };
                    if should_replace && visible(entity) {
                        entries.insert(key.to_string(), entity.clone());
                        if entries.len() > entries_max {
                            entries.pop_last();
                        }
                    }
                    true
                },
            )?;
            return Ok(entries.into_iter().collect());
        }

        let mut live_results: Vec<(String, crate::storage::UnifiedEntity)> = Vec::new();
        let mut lower_bound: Option<String> = None;
        let mut pass = 0usize;

        loop {
            let remaining = entries_max.saturating_sub(live_results.len());
            // Keep scanning at `entries_max == 0` so storage/decode failures
            // still propagate identically to non-zero limits. On the initial
            // pass cap strictly at `remaining` to avoid copying payloads beyond
            // the requested window; widen only when refilling past expired keys.
            let window_cap = if entries_max == 0 {
                0
            } else if entries_max == usize::MAX {
                usize::MAX
            } else if pass == 0 {
                remaining
            } else {
                remaining.max(32)
            };
            pass = pass.saturating_add(1);
            let mut candidates: std::collections::BTreeMap<
                String,
                (crate::storage::UnifiedEntity, bool),
            > = std::collections::BTreeMap::new();
            let mut saw_more_keys = false;
            let mut budget_error: Option<RedDBError> = None;

            manager
                .try_scan_for_each_with_metadata(Some(&snapshot), |entity, metadata| {
                    if budget_active {
                        if let Err(err) = super::function_budget::charge(1) {
                            budget_error = Some(err);
                            return false;
                        }
                    }
                    let Some(reddb_types::Value::Text(key)) =
                        entity.data.as_row().and_then(|row| row.get_field("key"))
                    else {
                        return true;
                    };
                    if prefix.is_some_and(|prefix| !key.starts_with(prefix)) {
                        return true;
                    }
                    if lower_bound
                        .as_deref()
                        .is_some_and(|bound| key.as_ref() <= bound)
                    {
                        return true;
                    }
                    if window_cap == 0
                        || (window_cap < usize::MAX
                            && candidates.len() >= window_cap
                            && candidates
                                .last_key_value()
                                .is_some_and(|(last, _)| key.as_ref() > last.as_str()))
                    {
                        if window_cap > 0 {
                            saw_more_keys = true;
                        }
                        return true;
                    }
                    let should_replace = match candidates.get(key.as_ref()) {
                        Some((existing, _)) => {
                            (entity.xmin, entity.id.raw()) >= (existing.xmin, existing.id.raw())
                        }
                        None => true,
                    };
                    if should_replace && visible(entity) {
                        let expired = metadata
                            .as_ref()
                            .and_then(|meta| {
                                reddb_engine::storage::manager::metadata_expiry_deadline_ms(
                                    entity, meta,
                                )
                            })
                            .is_some_and(|deadline_ms| deadline_ms <= now_ms);
                        candidates.insert(key.to_string(), (entity.clone(), expired));
                        if window_cap < usize::MAX && candidates.len() > window_cap {
                            candidates.pop_last();
                            saw_more_keys = true;
                        }
                    }
                    true
                })
                .map_err(RedDBError::from)?;

            if let Some(err) = budget_error {
                return Err(err);
            }

            let mut last_key = None;
            for (key, (entity, expired)) in candidates {
                last_key = Some(key.clone());
                if !expired && live_results.len() < entries_max {
                    live_results.push((key, entity));
                }
            }
            if live_results.len() >= entries_max || !saw_more_keys || last_key.is_none() {
                break;
            }
            lower_bound = last_key;
        }

        if budget_active {
            super::function_budget::charge(0)?;
        }
        Ok(live_results)
    }

    fn get_vault_entry(&self, collection: &str, key: &str) -> RedDBResult<Option<VaultEntry>> {
        self.record_vault_read(collection, Some(key))?;
        let mut pending = None;
        self.visit_pending_vault_entries(collection, Some(key), |entry| pending = Some(entry));
        if let Some(entry) = pending {
            return Ok(Some(entry));
        }
        let mut latest: Option<VaultEntry> = None;
        self.visit_vault_versions(collection, key, false, |entry| {
            super::keyed_spine::select_latest_version(&mut latest, entry);
        })?;
        Ok(latest)
    }

    fn get_vault_entry_version(
        &self,
        collection: &str,
        key: &str,
        version: i64,
    ) -> RedDBResult<Option<VaultEntry>> {
        let mut selected = None;
        self.visit_vault_versions(collection, key, true, |entry| {
            if entry.version == version {
                selected = Some(entry);
            }
        })?;
        Ok(selected)
    }

    fn vault_versions(&self, collection: &str, key: &str) -> RedDBResult<Vec<VaultEntry>> {
        let mut versions = Vec::new();
        self.visit_vault_versions(collection, key, true, |entry| versions.push(entry))?;
        Ok(versions)
    }

    /// Point selectors retain only their chosen entry. Explicit history callers
    /// can collect the same fallible stream; every version remains in storage.
    fn visit_vault_versions(
        &self,
        collection: &str,
        key: &str,
        include_superseded: bool,
        mut visit: impl FnMut(VaultEntry),
    ) -> RedDBResult<()> {
        self.record_vault_read(collection, Some(key))?;
        self.ensure_declared_model(crate::catalog::CollectionModel::VAULT, collection)?;
        let store = self.runtime.inner.db.snapshot().store();
        let manager = store.get_collection(collection);
        let snapshot = self.runtime.vault_read_snapshot()?;
        let creation_only = include_superseded && self.runtime.vcs_is_versioned(collection)?;
        let _publication = manager
            .as_ref()
            .filter(|manager| manager.has_backing())
            .map(|_| store.vault_publication_lock.lock());
        let records = manager.as_ref().map(|manager| {
            super::keyed_spine::records_with_metadata(manager, (!creation_only).then(|| snapshot.clone()), Some(key), |entity| {
                if creation_only {
                    let mut creation = entity.clone();
                    creation.set_xmax(0);
                    let epoch = creation.branch_version().map_or(0, |version| version.origin);
                    creation.set_branch_origin(epoch);
                    if !super::execution_context::entity_visible_with_context(Some(&snapshot), &creation) {
                        return false;
                    }
                }
                entity.data.as_row().is_some_and(|row| self.vault_row_in_scope(row)
                    && matches!(row.get_field("key"), Some(Value::Text(stored)) if stored.as_ref() == key))
            })
        }).transpose()?.into_iter().flatten();
        let mut found = false;
        for record in records {
            let (entity, metadata) = record?;
            let crate::storage::EntityData::Row(row) = entity.data else {
                continue;
            };
            if !self.vault_row_in_scope(&row) {
                continue;
            }
            let Some(version) =
                super::keyed_spine::row_version_owned(entity.id, row, entity.sequence_id as i64)
            else {
                continue;
            };
            if version.key != key {
                continue;
            }
            let metadata = metadata.unwrap_or_default();
            found = true;
            visit(VaultEntry::from_keyed_row(
                version,
                metadata,
                entity.created_at,
                entity.updated_at,
                entity.sequence_id,
                self.tenant.clone(),
            ));
        }
        if !found {
            if let Some(entry) = self.legacy_vault_entry(collection, key)? {
                visit(entry);
            }
        }
        self.visit_pending_vault_entries(collection, Some(key), visit);
        Ok(())
    }

    fn latest_vault_entries(
        &self,
        collection: &str,
        prefix: Option<&str>,
    ) -> RedDBResult<Vec<VaultEntry>> {
        // Listing protects the tenant's collection, including absent keys.
        self.record_vault_read(collection, None)?;
        self.ensure_declared_model(crate::catalog::CollectionModel::VAULT, collection)?;
        let store = self.runtime.inner.db.snapshot().store();
        let manager = store.get_collection(collection);
        let snapshot = self.runtime.vault_read_snapshot()?;
        let _publication = manager
            .as_ref()
            .filter(|manager| manager.has_backing())
            .map(|_| store.vault_publication_lock.lock());
        let records = manager
            .as_ref()
            .map(|manager| {
                super::keyed_spine::records_with_metadata(manager, Some(snapshot), None, |entity| {
                    entity
                        .data
                        .as_row()
                        .is_some_and(|row| self.vault_row_in_scope(row)
                            && prefix.is_none_or(|prefix| matches!(row.get_field("key"), Some(Value::Text(key)) if key.starts_with(prefix))))
                })
            })
            .transpose()?
            .into_iter()
            .flatten();
        let mut latest = std::collections::BTreeMap::new();
        for record in records {
            let (entity, metadata) = record?;
            let crate::storage::EntityData::Row(row) = entity.data else {
                continue;
            };
            if !self.vault_row_in_scope(&row) {
                continue;
            }
            let Some(version) =
                super::keyed_spine::row_version_owned(entity.id, row, entity.sequence_id as i64)
            else {
                continue;
            };
            let metadata = metadata.unwrap_or_default();
            let entry = VaultEntry::from_keyed_row(
                version,
                metadata,
                entity.created_at,
                entity.updated_at,
                entity.sequence_id,
                self.tenant.clone(),
            );
            super::keyed_spine::retain_latest_version(&mut latest, entry);
        }
        if collection == "red.vault" && self.tenant.is_none() {
            if let Some(auth) = self.runtime.inner.auth_store.read().clone() {
                for key in auth.vault_kv_keys() {
                    if prefix.is_some_and(|prefix| !key.starts_with(prefix)) {
                        continue;
                    }
                    if !latest.contains_key(&key) {
                        if let Some(entry) = self.legacy_vault_entry(collection, &key)? {
                            super::keyed_spine::retain_latest_version(&mut latest, entry);
                        }
                    }
                }
            }
        }
        let mut pending_keys = std::collections::HashSet::new();
        self.visit_pending_vault_entries(collection, None, |entry| {
            if prefix.is_some_and(|prefix| !entry.key.starts_with(prefix)) {
                return;
            }
            // Any pending version shadows the base for this tenant/key, even
            // when an imported base carried a higher version number.
            if pending_keys.insert(entry.key.clone()) {
                latest.remove(&entry.key);
            }
            super::keyed_spine::retain_latest_version(&mut latest, entry);
        });
        Ok(latest
            .into_values()
            .filter(|entry| prefix.is_none_or(|prefix| entry.key.starts_with(prefix)))
            .collect())
    }

    fn legacy_vault_entry(&self, collection: &str, key: &str) -> RedDBResult<Option<VaultEntry>> {
        if collection != "red.vault" || self.tenant.is_some() || !show_secrets_allows_key(key) {
            return Ok(None);
        }
        let Some(value) = self.runtime.vault_kv_get(key) else {
            return Ok(None);
        };
        self.runtime.provision_default_vault_key()?;
        Ok(Some(VaultEntry {
            id: crate::storage::EntityId::new(0),
            key: key.into(),
            value: self.runtime.seal_vault_value_for_tenant(
                collection,
                Value::text(value),
                None,
            )?,
            metadata: Metadata::default(),
            created_at: 0,
            updated_at: 0,
            sequence_id: 0,
            version: 0,
            tombstone: false,
            op: "legacy".into(),
            tenant: None,
        }))
    }

    fn append_vault_version(
        &self,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        op: &str,
        tombstone: bool,
        tags: &[String],
    ) -> RedDBResult<VaultEntry> {
        let lock_key = format!("vault/{}/{}", self.tenant.as_deref().unwrap_or(""), key);
        let lock = self.runtime.inner.rmw_locks.lock_for(collection, &lock_key);
        let _guard = lock.lock();
        let vault_store = self.runtime.inner.db.snapshot().store();
        let _vault_guard = vault_store.vault_publication_lock.lock();
        let _snapshot_guard = super::execution_context::CurrentSnapshotGuard::install(
            self.runtime.vault_write_snapshot()?,
        );
        self.append_vault_version_unlocked(collection, key, value, op, tombstone, tags)
    }

    fn append_vault_version_unlocked(
        &self,
        collection: &str,
        key: &str,
        value: reddb_types::Value,
        op: &str,
        tombstone: bool,
        tags: &[String],
    ) -> RedDBResult<VaultEntry> {
        self.ensure_declared_model(crate::catalog::CollectionModel::VAULT, collection)?;
        let previous = self.get_vault_entry(collection, key)?;
        let version = previous
            .as_ref()
            .map(|entry| entry.version)
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| RedDBError::Query("vault version overflow".into()))?;
        let stored_value = if tombstone {
            reddb_types::Value::Null
        } else {
            self.runtime
                .seal_vault_value_for_tenant(collection, value, self.tenant.as_deref())?
        };
        let now = current_unix_ms() as i64;
        let mut fields = vec![
            ("key".to_string(), reddb_types::Value::text(key.to_string())),
            ("value".to_string(), stored_value),
            ("version".to_string(), reddb_types::Value::Integer(version)),
            (
                "tombstone".to_string(),
                reddb_types::Value::Boolean(tombstone),
            ),
            ("op".to_string(), reddb_types::Value::text(op.to_string())),
            (
                "created_at_ms".to_string(),
                reddb_types::Value::Integer(now),
            ),
        ];
        if let Some(tenant) = &self.tenant {
            fields.push(("_vault_tenant".into(), Value::text(tenant.clone())));
        }
        let mut row = crate::storage::RowData::new(Vec::new());
        row.named = Some(Box::new(fields.into_iter().collect()));
        let entity = crate::storage::UnifiedEntity::new(
            self.runtime.inner.db.snapshot().store().next_entity_id(),
            crate::storage::EntityKind::TableRow {
                table: std::sync::Arc::from(collection),
                row_id: 0,
            },
            crate::storage::EntityData::Row(row),
        );
        let stored = self.stage_or_store_vault_version(
            collection,
            key,
            entity,
            Metadata::with_fields(vault_tags_metadata(tags)),
            previous.as_ref().map(|entry| entry.id),
        );
        super::execution_context::forget_current_secrets();
        stored
    }

    fn purge_vault_versions(&self, collection: &str, key: &str) -> RedDBResult<usize> {
        if self.runtime.vcs_is_versioned(collection)? {
            return Err(RedDBError::InvalidOperation(
                "cannot purge vault versions retained by VCS".into(),
            ));
        }
        self.runtime.reject_vault_transaction()?;
        let lock_key = format!("vault/{}/{}", self.tenant.as_deref().unwrap_or(""), key);
        let lock = self.runtime.inner.rmw_locks.lock_for(collection, &lock_key);
        let _guard = lock.lock();
        let vault_store = self.runtime.inner.db.snapshot().store();
        let _vault_guard = vault_store.vault_publication_lock.lock();
        let _snapshot_guard = super::execution_context::CurrentSnapshotGuard::install(
            self.runtime.vault_write_snapshot()?,
        );
        self.ensure_declared_model(crate::catalog::CollectionModel::VAULT, collection)?;
        let versions = self.vault_versions(collection, key)?;
        let ids: Vec<_> = versions.iter().map(|entry| entry.id).collect();
        let deleted = self.runtime.delete_vault_versions(collection, &ids)?;
        super::execution_context::forget_current_secrets();
        for id in &deleted {
            vault_store.context_index().remove_entity(*id);
        }
        let mut purged = deleted.len();
        if collection == "red.vault" && self.tenant.is_none() && show_secrets_allows_key(key) {
            if let Some(auth) = self.runtime.inner.auth_store.read().clone() {
                if auth
                    .vault_kv_try_delete(key)
                    .map_err(|err| RedDBError::Query(err.to_string()))?
                {
                    purged += 1;
                }
            }
        }
        Ok(purged)
    }

    fn ensure_declared_model(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
    ) -> RedDBResult<()> {
        super::kv_read::KvReadResolver::for_keyed_model(self.runtime, model, collection).map(|_| ())
    }
}

impl RedDBRuntime {
    /// Offline dump records retain the native encrypted values, tenant markers,
    /// versions and metadata. They are never formatted as query results.
    pub fn export_vault_collection_records(&self, collection: &str) -> RedDBResult<Vec<String>> {
        let vault_store = self.inner.db.snapshot().store();
        let _vault_guard = vault_store.vault_publication_lock.lock();
        let store = self.inner.db.snapshot().store();
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.into()))?;
        if contract.declared_model != CollectionModel::VAULT {
            return Err(RedDBError::Query(
                "native vault export requires a vault collection".into(),
            ));
        }
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.into()))?;
        let mut records = Vec::new();
        for record in super::keyed_spine::records_with_metadata(&manager, None, None, |_| true)? {
            let (entity, metadata) = record?;
            records.push((
                entity.id,
                hex::encode(crate::storage::UnifiedStore::serialize_entity_record(
                    &entity,
                    metadata.as_ref(),
                    store.format_version(),
                )),
            ));
        }
        records.sort_unstable_by_key(|(id, _)| id.raw());
        Ok(records.into_iter().map(|(_, encoded)| encoded).collect())
    }

    /// Restore an offline native Vault dump into an empty collection. Validate
    /// every encrypted row against the imported keys before writing any rows.
    pub fn import_vault_collection_records(
        &self,
        collection: &str,
        records: &[String],
        format_version: u32,
    ) -> RedDBResult<usize> {
        self.reject_vault_transaction()?;
        let vault_store = self.inner.db.snapshot().store();
        let _vault_guard = vault_store.vault_publication_lock.lock();
        let store = self.inner.db.snapshot().store();
        if collection.is_empty() || (collection.starts_with("red.") && collection != "red.vault") {
            return Err(RedDBError::Query("invalid vault import collection".into()));
        }
        if let Some(contract) = self.inner.db.snapshot().collection_contract(collection) {
            if contract.declared_model != CollectionModel::VAULT {
                return Err(RedDBError::Query(
                    "cannot restore vault records into another collection model".into(),
                ));
            }
        }
        if store
            .get_collection(collection)
            .is_some_and(|manager| manager.count() != 0)
        {
            return Err(RedDBError::Query(
                "vault restore requires an empty collection".into(),
            ));
        }
        let auth = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("vault restore requires imported vault keys".into())
        })?;
        if !auth.is_vault_backed() || auth.vault_secret_key().is_none() {
            return Err(RedDBError::Query(
                "vault restore requires imported vault keys".into(),
            ));
        }
        if format_version > store.format_version() {
            return Err(RedDBError::Query(
                "vault dump uses a newer storage format".into(),
            ));
        }
        let mut decoded = Vec::with_capacity(records.len());
        for record in records {
            let bytes = hex::decode(record)
                .map_err(|_| RedDBError::Query("invalid native vault dump record".into()))?;
            let (mut entity, metadata) =
                crate::storage::UnifiedStore::deserialize_vault_entity_record(
                    &bytes,
                    format_version,
                )
                .map_err(|error| RedDBError::Query(error.to_string()))?;
            let crate::storage::EntityData::Row(row) = &entity.data else {
                return Err(RedDBError::Query("vault dump requires rows".into()));
            };
            let Some(version) =
                super::keyed_spine::row_version(entity.id, row, entity.sequence_id as i64)
            else {
                return Err(RedDBError::Query("invalid vault version record".into()));
            };
            if !version.tombstone {
                let tenant = row
                    .get_field("_vault_tenant")
                    .and_then(|value| match value {
                        Value::Text(tenant) => Some(tenant.as_ref()),
                        _ => None,
                    });
                self.unseal_vault_value_for_tenant(collection, &version.value, tenant)?;
            }
            entity.id = crate::storage::EntityId::new(0);
            // Transaction ids belong to the source runtime. Restored Vault
            // versions are committed maintenance data in the destination.
            entity.set_xmin(0);
            entity.set_xmax(0);
            entity.kind = crate::storage::EntityKind::TableRow {
                table: std::sync::Arc::from(collection),
                row_id: 0,
            };
            decoded.push((entity, metadata));
        }
        if store.get_collection(collection).is_none() {
            store
                .create_collection(collection)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        let mut contract = kv_collection_contract(collection);
        contract.declared_model = CollectionModel::VAULT;
        self.inner
            .db
            .snapshot()
            .save_collection_contract(contract)
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        let count = decoded.len();
        for (entity, metadata) in decoded {
            let id = store
                .insert(collection, entity)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            if let Some(metadata) = metadata {
                store
                    .set_metadata(collection, id, metadata)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
        }
        self.invalidate_result_cache();
        Ok(count)
    }

    pub(crate) fn reject_vault_transaction(&self) -> RedDBResult<()> {
        if self
            .inner
            .transaction_state
            .in_transaction(current_connection_id())
        {
            return Err(RedDBError::Query(
                "vault administration cannot run inside a transaction; execute after COMMIT or ROLLBACK"
                    .into(),
            ));
        }
        Ok(())
    }

    fn ensure_default_vault(&self) -> RedDBResult<()> {
        self.provision_default_vault_key()?;
        let lock = self.inner.rmw_locks.lock_for("red.vault", "initialize");
        let _guard = lock.lock();
        let store = self.inner.db.snapshot().store();
        if store.get_collection("red.vault").is_none() {
            store
                .create_collection("red.vault")
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            let mut contract = kv_collection_contract("red.vault");
            contract.declared_model = CollectionModel::VAULT;
            self.inner
                .db
                .snapshot()
                .save_collection_contract(contract)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(())
    }

    fn provision_default_vault_key(&self) -> RedDBResult<()> {
        let auth = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("secret storage requires an enabled, unsealed vault".into())
        })?;
        if !auth.is_vault_backed() {
            return Err(RedDBError::Query(
                "secret storage requires an enabled, unsealed vault".into(),
            ));
        }
        auth.ensure_vault_secret_key_result()
            .map_err(|err| RedDBError::Query(err.to_string()))?;
        Ok(())
    }

    pub(crate) fn set_user_secret(&self, key: &str, value: Option<String>) -> RedDBResult<()> {
        self.check_vault_capability("vault:write", "red.vault", key)
            .map_err(RedDBError::Query)?;
        self.ensure_default_vault()?;
        let command = match value {
            Some(value) => reddb_rql::ast::KvCommand::Put {
                model: CollectionModel::VAULT,
                collection: "red.vault".into(),
                key: key.into(),
                value: Value::text(value),
                ttl_ms: None,
                tags: Vec::new(),
                if_not_exists: false,
            },
            None => reddb_rql::ast::KvCommand::Delete {
                model: CollectionModel::VAULT,
                collection: "red.vault".into(),
                key: key.into(),
            },
        };
        self.execute_kv_command("", &command)?;
        self.invalidate_result_cache();
        Ok(())
    }

    /// SQL references and Vault commands resolve the same entries. Legacy root
    /// KV entries are a platform-only read fallback until rewritten or deleted.
    pub(crate) fn query_secret_value(&self, path: &str) -> RedDBResult<Option<Value>> {
        let (collection, key) = path.split_once('/').unwrap_or(("red.vault", path));
        let (collection, key, owner_tenant) = if collection == "platform" {
            let (collection, key) = key.split_once('.').ok_or_else(|| {
                RedDBError::Query("platform secret expects platform.<vault>.<path>".into())
            })?;
            (
                if collection == "default" {
                    "red.vault"
                } else {
                    collection
                },
                key,
                None,
            )
        } else {
            (collection, key, current_tenant())
        };
        if collection == "red.vault" && !show_secrets_allows_key(key) {
            return Ok(None);
        }
        let ops = KvAtomicOps::for_tenant(self, owner_tenant.clone());
        if let Err(reason) = self.check_vault_capability_in_tenant(
            "vault:use",
            collection,
            key,
            owner_tenant.as_deref(),
        ) {
            self.audit_vault_lifecycle(
                "use",
                collection,
                key,
                crate::runtime::audit_log::Outcome::Denied,
                &reason,
                None,
            );
            self.emit_vault_control_event(
                crate::runtime::control_events::EventKind::VaultUse,
                crate::runtime::control_events::Outcome::Denied,
                "vault:use",
                collection,
                key,
                &reason,
                None,
                Vec::new(),
            )?;
            // SQL references hide denied values as NULL. Audit persistence and
            // physical read failures still propagate through their fallible paths.
            return Ok(None);
        }
        let entry = ops.get_vault_entry(collection, key)?;
        let value = match entry.as_ref() {
            Some(entry) if entry.tombstone => None,
            // SQL references retain the nullable policy while Vault is sealed.
            // Physical reads above and unsealed decode failures below still
            // propagate; VAULT REVEAL keeps its explicit sealed error.
            Some(_)
                if !self
                    .inner
                    .auth_store
                    .read()
                    .as_ref()
                    .is_some_and(|auth| auth.is_vault_backed()) =>
            {
                None
            }
            Some(entry) => Some(self.unseal_vault_value_for_tenant(
                collection,
                &entry.value,
                owner_tenant.as_deref(),
            )?),
            None if collection == "red.vault" && owner_tenant.is_none() => {
                self.vault_kv_get(key).map(Value::text)
            }
            None => None,
        };
        self.audit_vault_lifecycle(
            "use",
            collection,
            key,
            crate::runtime::audit_log::Outcome::Success,
            "ok",
            entry.as_ref(),
        );
        self.emit_vault_control_event(
            crate::runtime::control_events::EventKind::VaultUse,
            crate::runtime::control_events::Outcome::Allowed,
            "vault:use",
            collection,
            key,
            "ok",
            entry.as_ref(),
            Vec::new(),
        )?;
        Ok(value)
    }

    pub(crate) fn show_user_secrets(&self, prefix: Option<&str>) -> RedDBResult<UnifiedResult> {
        self.provision_default_vault_key()?;
        let ops = KvAtomicOps::new(self);
        let mut result = UnifiedResult::with_columns(vec![
            "collection".into(),
            "key".into(),
            "value".into(),
            "status".into(),
        ]);
        let mut default_keys = std::collections::HashSet::new();
        for collection in self.inner.db.snapshot().store().list_collections() {
            let model = self
                .inner
                .db
                .snapshot()
                .collection_contract(&collection)
                .map(|contract| contract.declared_model);
            if model != Some(CollectionModel::VAULT) {
                continue;
            }
            for entry in ops.latest_vault_entries(&collection, None)? {
                if collection == "red.vault" {
                    default_keys.insert(entry.key.clone());
                }
                let display_key = if collection == "red.vault" {
                    entry.key.clone()
                } else {
                    format!("{collection}.{}", entry.key)
                };
                if entry.tombstone
                    || !show_secrets_allows_key(&entry.key)
                    || prefix.is_some_and(|prefix| !display_key.starts_with(prefix))
                    || self
                        .check_vault_capability("vault:read_metadata", &collection, &entry.key)
                        .is_err()
                {
                    continue;
                }
                let mut record = UnifiedRecord::new();
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(display_key));
                record.set("value", Value::text("***"));
                record.set("status", Value::text("active"));
                result.push(record);
            }
        }
        if current_tenant().is_none() {
            if let Some(auth) = self.inner.auth_store.read().clone() {
                for key in auth.vault_kv_keys() {
                    if default_keys.contains(&key)
                        || !show_secrets_allows_key(&key)
                        || prefix.is_some_and(|prefix| !key.starts_with(prefix))
                        || self
                            .check_vault_capability("vault:read_metadata", "red.vault", &key)
                            .is_err()
                    {
                        continue;
                    }
                    let mut record = UnifiedRecord::new();
                    record.set("collection", Value::text("red.vault"));
                    record.set("key", Value::text(key));
                    record.set("value", Value::text("***"));
                    record.set("status", Value::text("active"));
                    result.push(record);
                }
            }
        }
        result
            .records
            .sort_by_key(|record| record.get("key").map(Value::display_string));
        Ok(result)
    }
    pub(crate) fn seal_vault_value(
        &self,
        collection: &str,
        value: reddb_types::Value,
    ) -> RedDBResult<reddb_types::Value> {
        self.seal_vault_value_for_tenant(collection, value, current_tenant().as_deref())
    }

    fn seal_vault_value_for_tenant(
        &self,
        collection: &str,
        value: Value,
        tenant: Option<&str>,
    ) -> RedDBResult<Value> {
        let key = self.vault_encryption_key(collection)?;
        let plaintext = zeroize::Zeroizing::new(value.to_bytes());
        let nonce_bytes = crate::auth::store::random_bytes(12);
        let mut nonce = [0u8; 12];
        nonce.copy_from_slice(&nonce_bytes[..12]);
        let aad = vault_value_aad(collection, tenant);
        let ciphertext =
            crate::crypto::aes_gcm::aes256_gcm_encrypt(&key, &nonce, aad.as_bytes(), &plaintext);
        let mut payload = Vec::with_capacity(12 + ciphertext.len());
        payload.extend_from_slice(&nonce);
        payload.extend_from_slice(&ciphertext);
        Ok(reddb_types::Value::Secret(payload))
    }

    fn vault_key_available(&self, collection: &str) -> bool {
        self.vault_encryption_key(collection).is_ok()
    }

    fn vault_encryption_key(&self, collection: &str) -> RedDBResult<[u8; 32]> {
        let auth_store = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("vault sealed_unavailable: no key provider is configured".to_string())
        })?;
        if !auth_store.is_vault_backed() {
            return Err(RedDBError::Query(
                "vault sealed_unavailable: key provider is sealed".to_string(),
            ));
        }

        if let Some(hex_key) = auth_store.vault_kv_get(&vault_master_key_ref(collection)) {
            return decode_vault_key(&hex_key);
        }
        auth_store.vault_secret_key().ok_or_else(|| {
            RedDBError::Query("vault sealed_unavailable: cluster vault key is missing".to_string())
        })
    }

    fn unseal_vault_value(
        &self,
        collection: &str,
        sealed: &reddb_types::Value,
    ) -> RedDBResult<reddb_types::Value> {
        self.unseal_vault_value_for_tenant(collection, sealed, current_tenant().as_deref())
    }

    fn unseal_vault_value_for_tenant(
        &self,
        collection: &str,
        sealed: &Value,
        tenant: Option<&str>,
    ) -> RedDBResult<Value> {
        let reddb_types::Value::Secret(payload) = sealed else {
            return Err(RedDBError::Query(
                "vault unseal failed: stored value is not sealed".to_string(),
            ));
        };
        if payload.len() < 12 {
            return Err(RedDBError::Query(
                "vault unseal failed: sealed payload is truncated".to_string(),
            ));
        }
        let engine_limit =
            usize::try_from(self.memory_accounting().budget().resolved_bytes).unwrap_or(usize::MAX);
        let limit_bytes = self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection(collection)
            .and_then(|manager| manager.backing_read_bytes_max())
            .map_or(engine_limit, |limit| limit.min(engine_limit));
        let limit_error = |required_bytes| {
            RedDBError::from(crate::storage::unified::StoreError::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            })
        };
        // A reveal can retain both the latest entry and its selected version.
        // Admit those cipher copies plus the plaintext buffer before decrypting.
        // This is a per-value allowance, not global/transport admission.
        let cipher_bytes = payload.len().saturating_mul(2);
        let crypto_bytes = cipher_bytes.saturating_add(payload.len());
        if crypto_bytes > limit_bytes {
            return Err(limit_error(crypto_bytes));
        }
        let key = self.vault_encryption_key(collection)?;
        let mut nonce = [0u8; 12];
        nonce.copy_from_slice(&payload[..12]);
        let aad = vault_value_aad(collection, tenant);
        let plaintext = zeroize::Zeroizing::new(
            crate::crypto::aes_gcm::aes256_gcm_decrypt(
                &key,
                &nonce,
                aad.as_bytes(),
                &payload[12..],
            )
            .map_err(|_| RedDBError::Query("vault unseal failed: decryption failed".to_string()))?,
        );
        let (value, consumed) =
            reddb_types::Value::from_bytes_with_limit(&plaintext, limit_bytes - cipher_bytes)
                .map_err(|error| match error {
                    reddb_types::ValueError::ReadLimitExceeded { required_bytes, .. } => {
                        limit_error(required_bytes.saturating_add(cipher_bytes))
                    }
                    other => RedDBError::Query(format!(
                        "vault unseal failed: bad plaintext value: {other}"
                    )),
                })?;
        if consumed != plaintext.len() {
            return Err(RedDBError::Query(
                "vault unseal failed: trailing plaintext bytes".to_string(),
            ));
        }
        Ok(value)
    }

    /// Internal peek of a vault entry's unsealed value, bypassing audit and
    /// policy checks. Used by `SecretRefGuard` to detect chained `secret_ref`
    /// indirection at config write time without emitting vault read events.
    /// Returns `Ok(None)` if the entry is absent, tombstoned, or its sealed
    /// payload cannot be decrypted with the available key material.
    pub(crate) fn peek_vault_unsealed(
        &self,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<reddb_types::Value>> {
        let ops = KvAtomicOps::new(self);
        let Some(entry) = ops.get_vault_entry(collection, key)? else {
            return Ok(None);
        };
        if entry.tombstone {
            return Ok(None);
        }
        Ok(self.unseal_vault_value(collection, &entry.value).ok())
    }

    fn vault_target_resource(collection: &str, key: &str) -> String {
        if collection == "red.vault" {
            return format!("red.vault/{}", key.to_ascii_lowercase());
        }
        format!("{collection}.{key}")
    }

    fn current_vault_actor() -> String {
        current_auth_identity()
            .map(|(principal, _)| principal)
            .unwrap_or_else(|| "anonymous".to_string())
    }

    fn vault_request_id() -> String {
        let conn_id = current_connection_id();
        if conn_id == 0 {
            "embedded".to_string()
        } else {
            format!("conn-{conn_id}")
        }
    }

    pub(crate) fn check_vault_capability(
        &self,
        action: &str,
        collection: &str,
        key: &str,
    ) -> Result<(), String> {
        self.check_vault_capability_in_tenant(action, collection, key, current_tenant().as_deref())
    }

    pub(crate) fn check_vault_capability_in_tenant(
        &self,
        action: &str,
        collection: &str,
        key: &str,
        owner_tenant: Option<&str>,
    ) -> Result<(), String> {
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let Some((principal, role)) = current_auth_identity() else {
            if super::execution_context::anonymous_request_active() {
                return Err("a request without a login cannot use the vault; log in first".into());
            }
            if !auth_store.iam_authorization_enabled() {
                return Ok(());
            }
            return Err(
                "IAM authorization is enabled; vault capability check requires an authenticated principal"
                    .to_string(),
            );
        };
        let tenant = current_tenant();
        let principal_id = caller_account(&principal);
        let resource_of = |key: &str| {
            let mut resource = crate::auth::policies::ResourceRef::new(
                "vault",
                Self::vault_target_resource(collection, key),
            );
            if let Some(owner_tenant) = owner_tenant {
                resource = resource.with_tenant(owner_tenant.to_string());
            } else if tenant.is_some() {
                resource.name = format!("tenant/platform/{}", resource.name);
            }
            resource
        };
        let resource = resource_of(key);
        // A denial holds for every name of the entry, a permission for one.
        let others = super::rule_columns::other_key_names(key);
        let ctx = runtime_iam_context(role, &principal_id, tenant.as_deref());
        let denied = !others.is_empty() && {
            use crate::auth::policies::{evaluate, Decision, Policy};
            let policies = auth_store.effective_policies(&principal_id);
            let policies: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
            others.iter().any(|other| {
                let decision = evaluate(&policies, action, &resource_of(other), &ctx);
                matches!(decision, Decision::Deny { .. })
            })
        };
        let allowed = if denied {
            false
        } else if owner_tenant != tenant.as_deref() {
            // The legacy admin role is authority inside the tenant that the
            // statement works for, never an implicit platform or cross-tenant
            // secret grant.
            auth_store.check_policy_authz(&principal_id, action, &resource, &ctx)
        } else {
            auth_store.check_policy_authz_with_role(&principal_id, action, &resource, &ctx, role)
        };
        if allowed {
            Ok(())
        } else {
            Err(format!(
                "principal=`{}` action=`{}` resource=`vault:{}` denied by IAM policy",
                principal,
                action,
                Self::vault_target_resource(collection, key)
            ))
        }
    }

    fn check_system_vault_capability(
        &self,
        action: &str,
        collection: &str,
        key: &str,
    ) -> Result<(), String> {
        self.check_vault_capability(action, collection, key)
    }

    fn audit_vault_unseal(
        &self,
        collection: &str,
        key: &str,
        outcome: crate::runtime::audit_log::Outcome,
        reason: &str,
        entry: Option<&VaultEntry>,
    ) {
        let actor = Self::current_vault_actor();
        let request_id = Self::vault_request_id();
        let mut builder = crate::runtime::audit_log::AuditEvent::builder("vault/reveal")
            .principal(actor.clone())
            .source(crate::runtime::audit_log::AuditAuthSource::Password)
            .resource(format!(
                "vault:{}",
                Self::vault_target_resource(collection, key)
            ))
            .outcome(outcome)
            .correlation_id(request_id.clone())
            .fields([
                crate::runtime::audit_log::AuditFieldEscaper::field("actor", actor),
                crate::runtime::audit_log::AuditFieldEscaper::field("collection", collection),
                crate::runtime::audit_log::AuditFieldEscaper::field("key", key),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "target",
                    Self::vault_target_resource(collection, key),
                ),
                crate::runtime::audit_log::AuditFieldEscaper::field("reason", reason),
                crate::runtime::audit_log::AuditFieldEscaper::field("request_id", request_id),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "connection_id",
                    current_connection_id(),
                ),
            ]);
        if let Some(tenant) = current_tenant() {
            builder = builder.tenant(tenant);
        }
        if let Some(entry) = entry {
            builder = builder.fields([
                crate::runtime::audit_log::AuditFieldEscaper::field("entity_id", entry.id.raw()),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "sequence_id",
                    entry.sequence_id,
                ),
            ]);
        }
        self.audit_log().record_event(builder.build());
    }

    fn audit_vault_lifecycle(
        &self,
        operation: &str,
        collection: &str,
        key: &str,
        outcome: crate::runtime::audit_log::Outcome,
        reason: &str,
        entry: Option<&VaultEntry>,
    ) {
        let actor = Self::current_vault_actor();
        let request_id = Self::vault_request_id();
        let mut builder =
            crate::runtime::audit_log::AuditEvent::builder(format!("vault/{operation}"))
                .principal(actor.clone())
                .source(crate::runtime::audit_log::AuditAuthSource::Password)
                .resource(format!(
                    "vault:{}",
                    Self::vault_target_resource(collection, key)
                ))
                .outcome(outcome)
                .correlation_id(request_id.clone())
                .fields([
                    crate::runtime::audit_log::AuditFieldEscaper::field("actor", actor),
                    crate::runtime::audit_log::AuditFieldEscaper::field("collection", collection),
                    crate::runtime::audit_log::AuditFieldEscaper::field("key", key),
                    crate::runtime::audit_log::AuditFieldEscaper::field(
                        "target",
                        Self::vault_target_resource(collection, key),
                    ),
                    crate::runtime::audit_log::AuditFieldEscaper::field("reason", reason),
                    crate::runtime::audit_log::AuditFieldEscaper::field("request_id", request_id),
                    crate::runtime::audit_log::AuditFieldEscaper::field(
                        "connection_id",
                        current_connection_id(),
                    ),
                ]);
        if let Some(tenant) = current_tenant() {
            builder = builder.tenant(tenant);
        }
        if let Some(entry) = entry {
            builder = builder.fields([
                crate::runtime::audit_log::AuditFieldEscaper::field("entity_id", entry.id.raw()),
                crate::runtime::audit_log::AuditFieldEscaper::field("version", entry.version),
                crate::runtime::audit_log::AuditFieldEscaper::field(
                    "sequence_id",
                    entry.sequence_id,
                ),
            ]);
        }
        self.audit_log().record_event(builder.build());
    }

    fn emit_vault_control_event(
        &self,
        kind: crate::runtime::control_events::EventKind,
        outcome: crate::runtime::control_events::Outcome,
        action: &'static str,
        collection: &str,
        key: &str,
        reason: &str,
        entry: Option<&VaultEntry>,
        extra_fields: Vec<(String, crate::runtime::control_events::Sensitivity)>,
    ) -> RedDBResult<()> {
        use crate::runtime::control_events::{
            ActorRef, ControlEvent, ControlEventCtx, ControlEventLedger, Sensitivity,
        };
        use std::borrow::Cow;

        let tenant = current_tenant();
        let principal = current_auth_identity().map(|(principal, _)| principal);
        let actor_user = principal
            .as_ref()
            .map(|principal| caller_account(principal));
        let request_id = Self::vault_request_id();
        let actor = actor_user
            .as_ref()
            .map(ActorRef::User)
            .unwrap_or(ActorRef::Anonymous);
        let ctx = ControlEventCtx {
            actor,
            scope: tenant.as_ref().map(|scope| Cow::Borrowed(scope.as_str())),
            request_id: Some(Cow::Borrowed(request_id.as_str())),
            trace_id: None,
        };

        let target = Self::vault_target_resource(collection, key);
        let mut fields = std::collections::HashMap::new();
        fields.insert("path".to_string(), Sensitivity::raw(target.clone()));
        fields.insert("collection".to_string(), Sensitivity::raw(collection));
        fields.insert("key".to_string(), Sensitivity::raw(key));
        fields.insert(
            "connection_id".to_string(),
            Sensitivity::raw(current_connection_id().to_string()),
        );
        if let Some(entry) = entry {
            fields.insert(
                "entity_id".to_string(),
                Sensitivity::raw(entry.id.raw().to_string()),
            );
            fields.insert(
                "sequence_id".to_string(),
                Sensitivity::raw(entry.sequence_id.to_string()),
            );
            fields.insert(
                "version".to_string(),
                Sensitivity::raw(entry.version.to_string()),
            );
            fields.insert("op".to_string(), Sensitivity::raw(entry.op.clone()));
            fields.insert(
                "tombstone".to_string(),
                Sensitivity::raw(entry.tombstone.to_string()),
            );
            if !entry.tombstone {
                fields.insert(
                    "fingerprint".to_string(),
                    Sensitivity::raw(vault_fingerprint(&entry.value)),
                );
            }
            fields.insert(
                "tags".to_string(),
                Sensitivity::raw(format!("{:?}", vault_tags_value(&entry.metadata))),
            );
        }
        for (key, value) in extra_fields {
            fields.insert(key, value);
        }

        let event = ControlEvent {
            kind,
            outcome,
            action: Cow::Borrowed(action),
            resource: Some(format!("vault:{target}")),
            reason: Some(reason.to_string()),
            matched_policy_id: None,
            fields,
        };
        let ledger = self.inner.control_event_ledger.read();
        match ledger.emit(&ctx, event) {
            Ok(_) => Ok(()),
            Err(err) if self.inner.control_event_config.require_persistence() => {
                Err(RedDBError::Internal(err.to_string()))
            }
            Err(_) => Ok(()),
        }
    }

    pub(crate) fn resolve_vault_secret_value(
        &self,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Value> {
        let ops = KvAtomicOps::new(self);
        let entry = ops.get_vault_entry(collection, key)?;
        if let Err(reason) = self.check_vault_capability("vault:reveal", collection, key) {
            self.audit_vault_unseal(
                collection,
                key,
                crate::runtime::audit_log::Outcome::Denied,
                &reason,
                entry.as_ref(),
            );
            self.emit_vault_control_event(
                crate::runtime::control_events::EventKind::VaultReveal,
                crate::runtime::control_events::Outcome::Denied,
                "vault:reveal",
                collection,
                key,
                &reason,
                entry.as_ref(),
                Vec::new(),
            )?;
            return Err(RedDBError::Query(reason));
        }
        let Some(entry) = entry else {
            let reason = "not_found";
            self.audit_vault_unseal(
                collection,
                key,
                crate::runtime::audit_log::Outcome::Denied,
                reason,
                None,
            );
            self.emit_vault_control_event(
                crate::runtime::control_events::EventKind::VaultReveal,
                crate::runtime::control_events::Outcome::Denied,
                "vault:reveal",
                collection,
                key,
                reason,
                None,
                Vec::new(),
            )?;
            return Err(RedDBError::NotFound(format!(
                "vault secret '{}.{}' not found",
                collection, key
            )));
        };
        if entry.tombstone {
            let reason = "deleted";
            self.audit_vault_unseal(
                collection,
                key,
                crate::runtime::audit_log::Outcome::Denied,
                reason,
                Some(&entry),
            );
            self.emit_vault_control_event(
                crate::runtime::control_events::EventKind::VaultReveal,
                crate::runtime::control_events::Outcome::Denied,
                "vault:reveal",
                collection,
                key,
                reason,
                Some(&entry),
                Vec::new(),
            )?;
            return Err(RedDBError::NotFound(format!(
                "vault secret '{}.{}' is deleted",
                collection, key
            )));
        }
        match self.unseal_vault_value(collection, &entry.value) {
            Ok(value) => {
                self.audit_vault_unseal(
                    collection,
                    key,
                    crate::runtime::audit_log::Outcome::Success,
                    "ok",
                    Some(&entry),
                );
                self.emit_vault_control_event(
                    crate::runtime::control_events::EventKind::VaultReveal,
                    crate::runtime::control_events::Outcome::Allowed,
                    "vault:reveal",
                    collection,
                    key,
                    "ok",
                    Some(&entry),
                    Vec::new(),
                )?;
                Ok(value)
            }
            Err(err) => {
                let reason = err.to_string();
                self.audit_vault_unseal(
                    collection,
                    key,
                    crate::runtime::audit_log::Outcome::Error,
                    &reason,
                    Some(&entry),
                );
                self.emit_vault_control_event(
                    crate::runtime::control_events::EventKind::VaultReveal,
                    crate::runtime::control_events::Outcome::Error,
                    "vault:reveal",
                    collection,
                    key,
                    &reason,
                    Some(&entry),
                    Vec::new(),
                )?;
                Err(err)
            }
        }
    }
}

struct TypedKvCollectionHandle {
    runtime_id: u64,
    ddl_epoch: u64,
    collection: String,
    manager: Option<std::sync::Arc<crate::storage::SegmentManager>>,
}

impl RedDBRuntime {
    fn validate_typed_kv_collection(&self, collection: &str) -> RedDBResult<()> {
        let trimmed = collection.trim();
        if trimmed.is_empty() || trimmed != collection {
            return Err(RedDBError::InvalidOperation(
                "KV collection name must be non-empty without surrounding whitespace".to_string(),
            ));
        }
        reject_red_config_kv(collection)?;
        let lower = collection.to_ascii_lowercase();
        if lower == "red"
            || lower.starts_with("red.")
            || lower.starts_with("red_vault")
            || lower.starts_with("information_schema.")
            || lower.starts_with("pg_")
        {
            return Err(RedDBError::InvalidOperation(format!(
                "collection '{collection}' is reserved or system-scoped and excluded from typed KV operations"
            )));
        }
        if self.inner.views.read().contains_key(collection)
            || self.inner.foreign_tables.is_foreign_table(collection)
        {
            return Err(RedDBError::InvalidOperation(format!(
                "collection '{collection}' is not a KV collection"
            )));
        }
        if let Some(contract) = self.inner.db.snapshot().collection_contract_arc(collection) {
            if contract.declared_model == CollectionModel::VAULT {
                return Err(RedDBError::InvalidOperation(format!(
                    "vault collection '{collection}' is excluded from typed KV operations; use VAULT commands"
                )));
            }
            if contract.declared_model != CollectionModel::KV {
                return Err(RedDBError::InvalidOperation(format!(
                    "collection '{collection}' is declared as '{}' and does not allow 'kv' operations",
                    keyed_model_name(contract.declared_model)
                )));
            }
        }
        Ok(())
    }

    #[inline]
    fn typed_kv_direct_context_eligible(&self, collection: &str) -> bool {
        let conn_id = current_connection_id();
        if super::impl_core::has_scope_override_active()
            || self.inner.query_audit.has_rules()
            || self.resource_limits().read_execution_limits_enabled()
            || crate::runtime::function_budget::stored_function_active()
            || current_tenant().is_some()
            || current_auth_identity().is_some()
            || super::execution_context::anonymous_request_active()
            || self.graph_insert_xid().is_some()
            || self.inner.transaction_state.local_tenant(conn_id).is_some()
            || self.is_rls_enabled(collection)
            || self.has_active_masking_for(collection)
        {
            return false;
        }
        if self
            .inner
            .auth_store_present
            .load(std::sync::atomic::Ordering::Acquire)
            && self
                .inner
                .auth_store
                .read()
                .as_ref()
                .is_some_and(|auth| auth.iam_authorization_enabled())
        {
            return false;
        }
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some()
            && !crate::cluster::live_coordinator::in_cluster_local_exec()
        {
            return false;
        }
        true
    }

    /// Validate `collection` as an eligible non-vault KV collection and return a
    /// DDL-epoch-pinned opaque token `(ddl_epoch, has_manager, token)` for
    /// repeated typed `GET` / `PUT` / `DELETE` calls (`B-80b`).
    pub fn resolve_typed_kv_collection(
        &self,
        collection: &str,
    ) -> RedDBResult<(u64, bool, std::sync::Arc<dyn std::any::Any + Send + Sync>)> {
        self.validate_typed_kv_collection(collection)?;
        let ddl_epoch = self.ddl_epoch();
        let runtime_id = self.inner.runtime_cache_id;
        let manager = self.inner.db.snapshot().store().get_collection(collection);
        let has_manager = manager.is_some();
        let handle = std::sync::Arc::new(TypedKvCollectionHandle {
            runtime_id,
            ddl_epoch,
            collection: collection.to_string(),
            manager,
        });
        let token: std::sync::Arc<dyn std::any::Any + Send + Sync> = handle;
        Ok((ddl_epoch, has_manager, token))
    }

    /// Authoritative typed KV `GET` bypassing SQL string formatting, AST
    /// construction, and `RuntimeQueryResult` boxing while enforcing `VAULT`
    /// exclusion, collection contract validation, `B-83` MVCC visibility,
    /// `B-67` exact-ms TTL expiry, cancellation, and full security/scope/audit
    /// delegation (`B-80b`).
    ///
    /// Returns `Ok(Some(value))` on hit, `Ok(None)` on miss/expired, or `Err` on
    /// validation/permission/storage errors.
    pub fn execute_typed_kv_get(
        &self,
        collection: &str,
        token: Option<&(dyn std::any::Any + Send + Sync)>,
        key: &str,
    ) -> RedDBResult<Option<Value>> {
        if key.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "KV key must not be empty".to_string(),
            ));
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            ));
        }
        let cached = token
            .and_then(|t| t.downcast_ref::<TypedKvCollectionHandle>())
            .filter(|h| {
                h.runtime_id == self.inner.runtime_cache_id
                    && h.ddl_epoch == self.ddl_epoch()
                    && h.collection == collection
            });
        if cached.is_none() {
            self.validate_typed_kv_collection(collection)?;
        }
        if !self.typed_kv_direct_context_eligible(collection) {
            let cmd = reddb_rql::ast::KvCommand::Get {
                model: CollectionModel::KV,
                collection: collection.to_string(),
                key: key.to_string(),
            };
            let res = self.execute_prepared_query("", reddb_rql::ast::QueryExpr::KvCommand(cmd))?;
            let Some(rec) = res.result.records.first() else {
                return Ok(None);
            };
            let exists = rec.get("rid").is_some_and(|v| !v.is_null());
            if !exists {
                return Ok(None);
            }
            return Ok(Some(rec.get("value").cloned().unwrap_or(Value::Null)));
        }
        if let Some(handle) = cached {
            let versioned = self.vcs_is_versioned(collection)?;
            let val = if let Some(manager) = handle.manager.as_ref() {
                super::kv_read::KvReadResolver::value_with_manager(
                    self, collection, versioned, manager, key,
                )?
            } else if let Some(manager) =
                self.inner.db.snapshot().store().get_collection(collection)
            {
                super::kv_read::KvReadResolver::value_with_manager(
                    self, collection, versioned, &manager, key,
                )?
            } else {
                None
            };
            self.inner.kv_stats.incr_gets();
            return Ok(val);
        }
        let entry =
            super::kv_read::KvReadResolver::for_keyed_model(self, CollectionModel::KV, collection)?
                .record(key)?;
        self.inner.kv_stats.incr_gets();
        Ok(entry.map(|e| e.value.unwrap_or(Value::Null)))
    }

    /// Authoritative typed KV `PUT` dispatching through [`KvAtomicOps`] with full
    /// `B-83` MVCC transaction/savepoint/rollback preservation, `B-67` exact-ms
    /// TTL metadata, strict WAL durability, `VAULT` exclusion, and write-gate /
    /// read-only transaction checks (`B-80b`).
    ///
    /// Returns `Ok(true)` if the key was newly created, `Ok(false)` if updated.
    pub fn execute_typed_kv_put(
        &self,
        collection: &str,
        token: Option<&(dyn std::any::Any + Send + Sync)>,
        key: &str,
        value: Value,
        ttl_ms: Option<u64>,
        if_not_exists: bool,
    ) -> RedDBResult<bool> {
        if key.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "KV key must not be empty".to_string(),
            ));
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            ));
        }
        let cached_ok = token
            .and_then(|t| t.downcast_ref::<TypedKvCollectionHandle>())
            .is_some_and(|h| {
                h.runtime_id == self.inner.runtime_cache_id
                    && h.ddl_epoch == self.ddl_epoch()
                    && h.collection == collection
            });
        if !cached_ok {
            self.validate_typed_kv_collection(collection)?;
        }
        if !self.typed_kv_direct_context_eligible(collection) {
            let cmd = reddb_rql::ast::KvCommand::Put {
                model: CollectionModel::KV,
                collection: collection.to_string(),
                key: key.to_string(),
                value,
                ttl_ms,
                tags: Vec::new(),
                if_not_exists,
            };
            let res = self.execute_prepared_query("", reddb_rql::ast::QueryExpr::KvCommand(cmd))?;
            let created = res
                .result
                .records
                .first()
                .and_then(|r| r.get("created"))
                .is_some_and(|v| matches!(v, Value::Boolean(true)));
            return Ok(created);
        }
        self.check_transaction_write()?;
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let ops = KvAtomicOps::new(self);
        let (created, _id) = ops.set_with_tags_for_model(
            CollectionModel::KV,
            collection,
            key,
            value,
            ttl_ms,
            &[],
            if_not_exists,
        )?;
        self.invalidate_result_cache();
        Ok(created)
    }

    /// Authoritative typed KV `DELETE` dispatching through [`KvAtomicOps::delete`]
    /// with full `B-83` MVCC rollback/savepoint preservation and `VAULT` exclusion.
    ///
    /// Returns `Ok(true)` if an existing key was deleted, `Ok(false)` on miss.
    pub fn execute_typed_kv_delete(
        &self,
        collection: &str,
        token: Option<&(dyn std::any::Any + Send + Sync)>,
        key: &str,
    ) -> RedDBResult<bool> {
        if key.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "KV key must not be empty".to_string(),
            ));
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            ));
        }
        let cached_ok = token
            .and_then(|t| t.downcast_ref::<TypedKvCollectionHandle>())
            .is_some_and(|h| {
                h.runtime_id == self.inner.runtime_cache_id
                    && h.ddl_epoch == self.ddl_epoch()
                    && h.collection == collection
            });
        if !cached_ok {
            self.validate_typed_kv_collection(collection)?;
        }
        if !self.typed_kv_direct_context_eligible(collection) {
            let cmd = reddb_rql::ast::KvCommand::Delete {
                model: CollectionModel::KV,
                collection: collection.to_string(),
                key: key.to_string(),
            };
            let res = self.execute_prepared_query("", reddb_rql::ast::QueryExpr::KvCommand(cmd))?;
            let deleted = res
                .result
                .records
                .first()
                .and_then(|r| r.get("deleted"))
                .is_some_and(|v| matches!(v, Value::Boolean(true)));
            return Ok(deleted);
        }
        self.check_transaction_write()?;
        self.check_write(crate::runtime::write_gate::WriteKind::Delete)?;
        let ops = KvAtomicOps::new(self);
        let deleted = ops.delete(CollectionModel::KV, collection, key)?;
        self.invalidate_result_cache();
        Ok(deleted)
    }
}

impl RedDBRuntime {
    /// Dispatch a `KV PUT / GET / DELETE` command.
    pub fn execute_kv_command(
        &self,
        raw_query: &str,
        cmd: &reddb_rql::ast::KvCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::ast::KvCommand;

        // Every KV verb names a collection; none may reach red.config,
        // whatever branch (row or JSON listing, history, watch) it takes.
        let collection = match cmd {
            KvCommand::Put { collection, .. }
            | KvCommand::InvalidateTags { collection, .. }
            | KvCommand::Get { collection, .. }
            | KvCommand::Reveal { collection, .. }
            | KvCommand::Rotate { collection, .. }
            | KvCommand::History { collection, .. }
            | KvCommand::List { collection, .. }
            | KvCommand::Purge { collection, .. }
            | KvCommand::Watch { collection, .. }
            | KvCommand::Delete { collection, .. }
            | KvCommand::Incr { collection, .. }
            | KvCommand::Cas { collection, .. } => collection,
        };
        reject_red_config_kv(collection)?;

        let ops = KvAtomicOps::new(self);

        match cmd {
            KvCommand::Put {
                model,
                collection,
                key,
                value,
                ttl_ms,
                tags,
                if_not_exists,
            } => {
                if *model == crate::catalog::CollectionModel::VAULT {
                    self.check_system_vault_capability("vault:write", collection, key)
                        .map_err(RedDBError::Query)?;
                }
                self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                let (created, id) = ops.set_with_tags_for_model(
                    *model,
                    collection,
                    key,
                    value.clone(),
                    *ttl_ms,
                    tags,
                    *if_not_exists,
                )?;

                let mut result = UnifiedResult::with_columns(vec![
                    "ok".into(),
                    "collection".into(),
                    "key".into(),
                    "id".into(),
                    "created".into(),
                    "tags".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("ok", Value::Boolean(true));
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(key.clone()));
                record.set("id", Value::Integer(id.raw() as i64));
                record.set("created", Value::Boolean(created));
                record.set("tags", kv_tags_value(tags));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: if *model == crate::catalog::CollectionModel::VAULT {
                        "vault_put"
                    } else {
                        "kv_put"
                    },
                    engine: if *model == crate::catalog::CollectionModel::VAULT {
                        "vault"
                    } else {
                        "kv"
                    },
                    result,
                    affected_rows: 1,
                    statement_type: if created { "insert" } else { "update" },
                    bookmark: None,
                    notice: None,
                })
            }
            KvCommand::InvalidateTags { collection, tags } => {
                let invalidated = ops.invalidate_tags(collection, tags)?;

                let mut result = UnifiedResult::with_columns(vec![
                    "ok".into(),
                    "collection".into(),
                    "invalidated".into(),
                    "tags".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("ok", Value::Boolean(true));
                record.set("collection", Value::text(collection.clone()));
                record.set("invalidated", Value::Integer(invalidated as i64));
                record.set("tags", kv_tags_value(tags));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "kv_invalidate_tags",
                    engine: "kv",
                    result,
                    affected_rows: invalidated as u64,
                    statement_type: "delete",
                    bookmark: None,
                    notice: None,
                })
            }

            KvCommand::Rotate {
                collection,
                key,
                value,
                tags,
            } => {
                self.check_system_vault_capability("vault:write", collection, key)
                    .map_err(RedDBError::Query)?;
                self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                let entry = ops.append_vault_version(
                    collection,
                    key,
                    value.clone(),
                    "rotate",
                    false,
                    tags,
                )?;
                self.record_kv_watch_event(
                    crate::replication::cdc::ChangeOperation::Update,
                    collection,
                    key,
                    entry.id.raw(),
                    None,
                    Some(vault_entry_metadata_json(&entry)),
                );
                self.audit_vault_lifecycle(
                    "rotate",
                    collection,
                    key,
                    crate::runtime::audit_log::Outcome::Success,
                    "ok",
                    Some(&entry),
                );
                self.emit_vault_control_event(
                    crate::runtime::control_events::EventKind::VaultRotate,
                    crate::runtime::control_events::Outcome::Allowed,
                    "vault:rotate",
                    collection,
                    key,
                    "ok",
                    Some(&entry),
                    Vec::new(),
                )?;
                Ok(vault_write_result(
                    raw_query,
                    "vault_rotate",
                    "update",
                    collection,
                    key,
                    &entry,
                    1,
                ))
            }

            KvCommand::List {
                model,
                collection,
                prefix,
                limit,
                offset,
                as_json,
            } => {
                if *model == crate::catalog::CollectionModel::VAULT {
                    if *as_json {
                        return Err(RedDBError::Query(
                            "LIST VAULT AS JSON is not supported; vault list only exposes metadata"
                                .to_string(),
                        ));
                    }
                    let mut entries = ops.latest_vault_entries(collection, prefix.as_deref())?;
                    entries.sort_by(|left, right| left.key.cmp(&right.key));
                    let mut result = UnifiedResult::with_columns(vec![
                        "collection".into(),
                        "key".into(),
                        "version".into(),
                        "fingerprint".into(),
                        "tags".into(),
                        "created_at".into(),
                        "updated_at".into(),
                        "status".into(),
                        "tombstone".into(),
                        "op".into(),
                    ]);
                    let mut visible = Vec::new();
                    for entry in entries {
                        match self.check_vault_capability(
                            "vault:read_metadata",
                            collection,
                            &entry.key,
                        ) {
                            Ok(()) => {
                                self.emit_vault_control_event(
                                    crate::runtime::control_events::EventKind::VaultMetadataRead,
                                    crate::runtime::control_events::Outcome::Allowed,
                                    "vault:read_metadata",
                                    collection,
                                    &entry.key,
                                    "ok",
                                    Some(&entry),
                                    Vec::new(),
                                )?;
                                visible.push(entry);
                            }
                            Err(reason) => {
                                self.emit_vault_control_event(
                                    crate::runtime::control_events::EventKind::VaultMetadataRead,
                                    crate::runtime::control_events::Outcome::Denied,
                                    "vault:read_metadata",
                                    collection,
                                    &entry.key,
                                    &reason,
                                    Some(&entry),
                                    Vec::new(),
                                )?;
                            }
                        }
                    }
                    for entry in visible
                        .into_iter()
                        .skip(*offset)
                        .take(limit.unwrap_or(usize::MAX))
                    {
                        push_vault_metadata_record(&mut result, collection, &entry.key, &entry);
                    }
                    Ok(RuntimeQueryResult {
                        query: raw_query.to_string(),
                        mode: reddb_rql::modes::QueryMode::Sql,
                        statement: "vault_list",
                        engine: "vault",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    })
                } else {
                    let mut result = UnifiedResult::with_columns(vec![
                        "rid".into(),
                        "collection".into(),
                        "kind".into(),
                        "tenant".into(),
                        "created_at".into(),
                        "updated_at".into(),
                        "key".into(),
                        "value".into(),
                        "tags".into(),
                    ]);
                    let entries_max = match limit {
                        Some(0) => 0,
                        Some(limit) => offset.saturating_add(*limit),
                        None => usize::MAX,
                    };
                    let entries =
                        ops.latest_kv_entries(collection, prefix.as_deref(), entries_max)?;
                    if *as_json {
                        let mut tree = crate::json::Value::Object(crate::json::Map::new());
                        for (key, entity) in entries
                            .into_iter()
                            .skip(*offset)
                            .take(limit.unwrap_or(usize::MAX))
                        {
                            let Some(value) = kv_value_from_entity(&entity) else {
                                continue;
                            };
                            let relative = match prefix {
                                Some(pfx) if key == *pfx => "",
                                Some(pfx) => key
                                    .strip_prefix(pfx.as_str())
                                    .map(|tail| tail.strip_prefix('.').unwrap_or(tail))
                                    .unwrap_or(key.as_str()),
                                None => key.as_str(),
                            };
                            insert_kv_json_path(
                                &mut tree,
                                relative,
                                reddb_types::Value::to_json(&value),
                            );
                        }
                        Ok(kv_list_json_result(raw_query, collection, prefix, tree))
                    } else {
                        for (key, entity) in entries
                            .into_iter()
                            .skip(*offset)
                            .take(limit.unwrap_or(usize::MAX))
                        {
                            let mut record = UnifiedRecord::new();
                            record.set("rid", Value::UnsignedInteger(entity.id.raw()));
                            record.set("collection", Value::text(collection.clone()));
                            record.set("kind", Value::text("kv"));
                            record.set("tenant", Value::Null);
                            record.set("created_at", Value::UnsignedInteger(entity.created_at));
                            record.set("updated_at", Value::UnsignedInteger(entity.updated_at));
                            record.set("key", Value::text(key.clone()));
                            record.set(
                                "value",
                                kv_value_from_entity(&entity).unwrap_or(reddb_types::Value::Null),
                            );
                            record.set(
                                "tags",
                                kv_tags_value(&ops.try_tags_for_key(collection, &key)?),
                            );
                            result.push(record);
                        }
                        Ok(RuntimeQueryResult {
                            query: raw_query.to_string(),
                            mode: reddb_rql::modes::QueryMode::Sql,
                            statement: "kv_list",
                            engine: "kv",
                            result,
                            affected_rows: 0,
                            statement_type: "select",
                            bookmark: None,
                            notice: None,
                        })
                    }
                }
            }

            KvCommand::History { collection, key } => {
                let latest = ops.get_vault_entry(collection, key)?;
                if let Err(reason) =
                    self.check_vault_capability("vault:read_metadata", collection, key)
                {
                    self.emit_vault_control_event(
                        crate::runtime::control_events::EventKind::VaultMetadataRead,
                        crate::runtime::control_events::Outcome::Denied,
                        "vault:read_metadata",
                        collection,
                        key,
                        &reason,
                        latest.as_ref(),
                        Vec::new(),
                    )?;
                    return Err(RedDBError::Query(reason));
                }
                let versions =
                    super::keyed_spine::history_versions(ops.vault_versions(collection, key)?);
                let result = vault_history_result(collection, key, &versions);
                self.emit_vault_control_event(
                    crate::runtime::control_events::EventKind::VaultMetadataRead,
                    crate::runtime::control_events::Outcome::Allowed,
                    "vault:read_metadata",
                    collection,
                    key,
                    "ok",
                    latest.as_ref(),
                    Vec::new(),
                )?;
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "vault_history",
                    engine: "vault",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }

            KvCommand::Purge { collection, key } => {
                let entry = ops.get_vault_entry(collection, key)?;
                if let Err(reason) = self.check_vault_capability("vault:purge", collection, key) {
                    self.audit_vault_lifecycle(
                        "purge",
                        collection,
                        key,
                        crate::runtime::audit_log::Outcome::Denied,
                        &reason,
                        entry.as_ref(),
                    );
                    self.emit_vault_control_event(
                        crate::runtime::control_events::EventKind::VaultPurge,
                        crate::runtime::control_events::Outcome::Denied,
                        "vault:purge",
                        collection,
                        key,
                        &reason,
                        entry.as_ref(),
                        Vec::new(),
                    )?;
                    return Err(RedDBError::Query(reason));
                }
                self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                let purged = ops.purge_vault_versions(collection, key)?;
                self.audit_vault_lifecycle(
                    "purge",
                    collection,
                    key,
                    crate::runtime::audit_log::Outcome::Success,
                    "ok",
                    entry.as_ref(),
                );
                self.emit_vault_control_event(
                    crate::runtime::control_events::EventKind::VaultPurge,
                    crate::runtime::control_events::Outcome::Allowed,
                    "vault:purge",
                    collection,
                    key,
                    "ok",
                    entry.as_ref(),
                    vec![(
                        "purged".to_string(),
                        crate::runtime::control_events::Sensitivity::raw(purged.to_string()),
                    )],
                )?;
                let mut result = UnifiedResult::with_columns(vec![
                    "ok".into(),
                    "collection".into(),
                    "key".into(),
                    "purged".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("ok", Value::Boolean(true));
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(key.clone()));
                record.set("purged", Value::Integer(purged as i64));
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "vault_purge",
                    engine: "vault",
                    result,
                    affected_rows: purged as u64,
                    statement_type: "delete",
                    bookmark: None,
                    notice: None,
                })
            }

            KvCommand::Get {
                model,
                collection,
                key,
            } => {
                if *model == crate::catalog::CollectionModel::VAULT {
                    let entry = ops.get_vault_entry(collection, key)?;
                    if let Err(reason) =
                        self.check_vault_capability("vault:read_metadata", collection, key)
                    {
                        self.emit_vault_control_event(
                            crate::runtime::control_events::EventKind::VaultMetadataRead,
                            crate::runtime::control_events::Outcome::Denied,
                            "vault:read_metadata",
                            collection,
                            key,
                            &reason,
                            entry.as_ref(),
                            Vec::new(),
                        )?;
                        return Err(RedDBError::Query(reason));
                    }
                    let key_available = self.vault_key_available(collection);
                    let result =
                        vault_metadata_result(collection, key, entry.as_ref(), key_available);
                    self.emit_vault_control_event(
                        crate::runtime::control_events::EventKind::VaultMetadataRead,
                        crate::runtime::control_events::Outcome::Allowed,
                        "vault:read_metadata",
                        collection,
                        key,
                        "ok",
                        entry.as_ref(),
                        Vec::new(),
                    )?;
                    return Ok(RuntimeQueryResult {
                        query: raw_query.to_string(),
                        mode: reddb_rql::modes::QueryMode::Sql,
                        statement: "vault_get",
                        engine: "vault",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    });
                }

                let entry =
                    super::kv_read::KvReadResolver::for_keyed_model(self, *model, collection)?
                        .record(key)?;
                if *model == crate::catalog::CollectionModel::KV {
                    self.inner.kv_stats.incr_gets();
                }
                let mut result = UnifiedResult::with_columns(vec![
                    "rid".into(),
                    "collection".into(),
                    "kind".into(),
                    "tenant".into(),
                    "created_at".into(),
                    "updated_at".into(),
                    "key".into(),
                    "value".into(),
                    "tags".into(),
                ]);
                let mut record = UnifiedRecord::new();
                if let Some(entry) = entry.as_ref() {
                    record.set("rid", Value::UnsignedInteger(entry.id.raw()));
                    record.set("created_at", Value::UnsignedInteger(entry.created_at));
                    record.set("updated_at", Value::UnsignedInteger(entry.updated_at));
                } else {
                    record.set("rid", Value::Null);
                    record.set("created_at", Value::Null);
                    record.set("updated_at", Value::Null);
                }
                record.set("collection", Value::text(collection.clone()));
                record.set("kind", Value::text(keyed_model_name(*model).to_string()));
                record.set("tenant", Value::Null);
                record.set("key", Value::text(key.clone()));
                let has_entry = entry.is_some();
                record.set(
                    "value",
                    entry.and_then(|entry| entry.value).unwrap_or(Value::Null),
                );
                let tags = if !has_entry {
                    Vec::new()
                } else if *model == CollectionModel::KV {
                    ops.try_tags_for_key(collection, key)?
                } else {
                    ops.tags_for_key(collection, key)
                };
                record.set("tags", kv_tags_value(&tags));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "kv_get",
                    engine: "kv",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            KvCommand::Watch {
                model,
                collection,
                key,
                prefix,
                from_lsn,
            } => {
                let watch_key = if *prefix {
                    format!("{key}.*")
                } else {
                    key.clone()
                };
                let endpoint = match from_lsn {
                    Some(lsn) => format!(
                        "/collections/{collection}/{}/{watch_key}/watch?since_lsn={lsn}",
                        keyed_model_name(*model)
                    ),
                    None => format!(
                        "/collections/{collection}/{}/{watch_key}/watch",
                        keyed_model_name(*model)
                    ),
                };
                let mut result = UnifiedResult::with_columns(vec![
                    "collection".into(),
                    "key".into(),
                    "prefix".into(),
                    "from_lsn".into(),
                    "watch_url".into(),
                    "streaming".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(watch_key));
                record.set("prefix", Value::Boolean(*prefix));
                record.set(
                    "from_lsn",
                    from_lsn
                        .map(Value::UnsignedInteger)
                        .unwrap_or(reddb_types::Value::Null),
                );
                record.set("watch_url", Value::text(endpoint));
                record.set("streaming", Value::Boolean(true));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "kv_watch",
                    engine: keyed_model_name(*model),
                    result,
                    affected_rows: 0,
                    statement_type: "stream",
                    bookmark: None,
                    notice: None,
                })
            }

            KvCommand::Reveal {
                collection,
                key,
                version,
            } => {
                let latest = ops.get_vault_entry(collection, key)?;
                let entry = match version {
                    Some(version) => ops.get_vault_entry_version(collection, key, *version)?,
                    None => latest.clone(),
                };
                let action = match (version, latest.as_ref()) {
                    (Some(requested), Some(latest)) if *requested == latest.version => {
                        "vault:reveal"
                    }
                    (Some(_), _) => "vault:reveal_history",
                    _ => "vault:reveal",
                };
                let event_kind = crate::runtime::control_events::EventKind::VaultReveal;
                if let Err(reason) = self.check_vault_capability(action, collection, key) {
                    self.audit_vault_unseal(
                        collection,
                        key,
                        crate::runtime::audit_log::Outcome::Denied,
                        &reason,
                        entry.as_ref(),
                    );
                    self.emit_vault_control_event(
                        event_kind,
                        crate::runtime::control_events::Outcome::Denied,
                        action,
                        collection,
                        key,
                        &reason,
                        entry.as_ref(),
                        Vec::new(),
                    )?;
                    return Err(RedDBError::Query(reason));
                }
                let Some(entry) = entry else {
                    let reason = "not_found";
                    self.audit_vault_unseal(
                        collection,
                        key,
                        crate::runtime::audit_log::Outcome::Denied,
                        reason,
                        None,
                    );
                    self.emit_vault_control_event(
                        event_kind,
                        crate::runtime::control_events::Outcome::Denied,
                        action,
                        collection,
                        key,
                        reason,
                        None,
                        Vec::new(),
                    )?;
                    return Err(RedDBError::NotFound(format!(
                        "vault secret '{}.{}' not found",
                        collection, key
                    )));
                };
                if entry.tombstone {
                    let reason = "deleted";
                    self.audit_vault_unseal(
                        collection,
                        key,
                        crate::runtime::audit_log::Outcome::Denied,
                        reason,
                        Some(&entry),
                    );
                    self.emit_vault_control_event(
                        event_kind,
                        crate::runtime::control_events::Outcome::Denied,
                        action,
                        collection,
                        key,
                        reason,
                        Some(&entry),
                        Vec::new(),
                    )?;
                    return Err(RedDBError::NotFound(format!(
                        "vault secret '{}.{}' is deleted",
                        collection, key
                    )));
                }
                match self.unseal_vault_value(collection, &entry.value) {
                    Ok(value) => {
                        self.audit_vault_unseal(
                            collection,
                            key,
                            crate::runtime::audit_log::Outcome::Success,
                            "ok",
                            Some(&entry),
                        );
                        self.emit_vault_control_event(
                            event_kind,
                            crate::runtime::control_events::Outcome::Allowed,
                            action,
                            collection,
                            key,
                            "ok",
                            Some(&entry),
                            Vec::new(),
                        )?;
                        let mut result = UnifiedResult::with_columns(vec![
                            "collection".into(),
                            "key".into(),
                            "value".into(),
                        ]);
                        let mut record = UnifiedRecord::new();
                        record.set("collection", Value::text(collection.clone()));
                        record.set("key", Value::text(key.clone()));
                        record.set("value", value);
                        result.push(record);
                        Ok(RuntimeQueryResult {
                            query: raw_query.to_string(),
                            mode: reddb_rql::modes::QueryMode::Sql,
                            statement: "vault_reveal",
                            engine: "vault",
                            result,
                            affected_rows: 0,
                            statement_type: "select",
                            bookmark: None,
                            notice: None,
                        })
                    }
                    Err(err) => {
                        let reason = err.to_string();
                        self.audit_vault_unseal(
                            collection,
                            key,
                            crate::runtime::audit_log::Outcome::Error,
                            &reason,
                            Some(&entry),
                        );
                        self.emit_vault_control_event(
                            event_kind,
                            crate::runtime::control_events::Outcome::Error,
                            action,
                            collection,
                            key,
                            &reason,
                            Some(&entry),
                            Vec::new(),
                        )?;
                        Err(err)
                    }
                }
            }

            KvCommand::Incr {
                model,
                collection,
                key,
                by,
                ttl_ms,
            } => {
                self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                let new_value = ops.incr(*model, collection, key, *by, *ttl_ms)?;

                let mut result = UnifiedResult::with_columns(vec![
                    "ok".into(),
                    "collection".into(),
                    "key".into(),
                    "value".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("ok", Value::Boolean(true));
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(key.clone()));
                record.set("value", Value::Integer(new_value));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "kv_incr",
                    engine: "kv",
                    result,
                    affected_rows: 1,
                    statement_type: "update",
                    bookmark: None,
                    notice: None,
                })
            }

            KvCommand::Cas {
                model,
                collection,
                key,
                expected,
                new_value,
                ttl_ms,
            } => {
                self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                let (ok, current) = ops.cas(
                    *model,
                    collection,
                    key,
                    expected.as_ref(),
                    new_value.clone(),
                    *ttl_ms,
                )?;

                let mut result = UnifiedResult::with_columns(vec![
                    "ok".into(),
                    "collection".into(),
                    "key".into(),
                    "current".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("ok", Value::Boolean(ok));
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(key.clone()));
                record.set("current", current.unwrap_or(reddb_types::Value::Null));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "kv_cas",
                    engine: "kv",
                    result,
                    affected_rows: if ok { 1 } else { 0 },
                    statement_type: "update",
                    bookmark: None,
                    notice: None,
                })
            }

            KvCommand::Delete {
                model,
                collection,
                key,
            } => {
                if *model == crate::catalog::CollectionModel::VAULT {
                    self.check_system_vault_capability("vault:write", collection, key)
                        .map_err(RedDBError::Query)?;
                    self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                    let entry = ops.append_vault_version(
                        collection,
                        key,
                        Value::Null,
                        "delete",
                        true,
                        &[],
                    )?;
                    self.record_kv_watch_event(
                        crate::replication::cdc::ChangeOperation::Delete,
                        collection,
                        key,
                        entry.id.raw(),
                        None,
                        Some(vault_entry_metadata_json(&entry)),
                    );
                    self.audit_vault_lifecycle(
                        "delete",
                        collection,
                        key,
                        crate::runtime::audit_log::Outcome::Success,
                        "ok",
                        Some(&entry),
                    );
                    return Ok(vault_write_result(
                        raw_query,
                        "vault_delete",
                        "delete",
                        collection,
                        key,
                        &entry,
                        1,
                    ));
                }
                self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
                let deleted = ops.delete(*model, collection, key)?;

                let mut result = UnifiedResult::with_columns(vec![
                    "ok".into(),
                    "collection".into(),
                    "key".into(),
                    "deleted".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("ok", Value::Boolean(true));
                record.set("collection", Value::text(collection.clone()));
                record.set("key", Value::text(key.clone()));
                record.set("deleted", Value::Boolean(deleted));
                result.push(record);

                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "kv_delete",
                    engine: "kv",
                    result,
                    affected_rows: if deleted { 1 } else { 0 },
                    statement_type: "delete",
                    bookmark: None,
                    notice: None,
                })
            }
        }
    }

    pub fn vault_watch_events_since(
        &self,
        collection: &str,
        key: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<crate::replication::cdc::KvWatchEvent> {
        super::rls_injection::admitted(
            self.kv_watch_events_since(collection, key, since_lsn, max_count),
        )
        .into_iter()
        .filter(|event| {
            vault_watch_in_scope(event, current_tenant().as_deref())
                && self
                    .check_vault_capability("vault:read_metadata", &event.collection, &event.key)
                    .is_ok()
        })
        .map(vault_filter_watch_event)
        .collect()
    }

    pub fn vault_watch_events_since_prefix(
        &self,
        collection: &str,
        prefix: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<crate::replication::cdc::KvWatchEvent> {
        super::rls_injection::admitted(
            self.kv_watch_events_since_prefix(collection, prefix, since_lsn, max_count),
        )
        .into_iter()
        .filter(|event| {
            vault_watch_in_scope(event, current_tenant().as_deref())
                && self
                    .check_vault_capability("vault:read_metadata", &event.collection, &event.key)
                    .is_ok()
        })
        .map(vault_filter_watch_event)
        .collect()
    }

    fn check_kv_invalidate_policy(&self, collection: &str) -> RedDBResult<()> {
        let auth_store = match self.inner.auth_store.read().clone() {
            Some(store) => store,
            None => return Ok(()),
        };
        let (username, role) = match crate::runtime::impl_core::current_auth_identity() {
            Some(identity) => identity,
            None => return Ok(()),
        };
        if role < crate::auth::Role::Write {
            return Err(RedDBError::Query(format!(
                "principal=`{username}` role=`{role:?}` cannot invalidate KV tags"
            )));
        }
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }

        let tenant = crate::runtime::impl_core::current_tenant();
        let principal = caller_account(&username);
        let mut resource =
            crate::auth::policies::ResourceRef::new("kv".to_string(), collection.to_string());
        if let Some(tenant) = tenant.clone() {
            resource = resource.with_tenant(tenant);
        }
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        if auth_store.check_policy_authz_with_role(
            &principal,
            "kv:invalidate",
            &resource,
            &ctx,
            role,
        ) {
            Ok(())
        } else {
            Err(RedDBError::Query(format!(
                "principal=`{username}` action=`kv:invalidate` resource=`kv:{collection}` denied by IAM policy"
            )))
        }
    }
}

#[inline]
fn current_unix_ms_u64() -> u64 {
    current_unix_ms().min(u128::from(u64::MAX)) as u64
}

fn ttl_metadata(ttl_ms: Option<u64>) -> Option<Metadata> {
    let ttl_ms = ttl_ms?;
    let expires_at_ms = current_unix_ms_u64().saturating_add(ttl_ms);
    let mut fields = std::collections::HashMap::with_capacity(2);
    fields.insert(
        "_ttl_ms".to_string(),
        if ttl_ms <= i64::MAX as u64 {
            MetadataValue::Int(ttl_ms as i64)
        } else {
            MetadataValue::Timestamp(ttl_ms)
        },
    );
    fields.insert(
        "_expires_at".to_string(),
        MetadataValue::Timestamp(expires_at_ms),
    );
    Some(Metadata::with_fields(fields))
}

fn vault_write_result(
    raw_query: &str,
    statement: &'static str,
    statement_type: &'static str,
    collection: &str,
    key: &str,
    entry: &VaultEntry,
    affected_rows: u64,
) -> RuntimeQueryResult {
    let mut result = UnifiedResult::with_columns(vec![
        "ok".into(),
        "collection".into(),
        "key".into(),
        "version".into(),
        "fingerprint".into(),
        "tombstone".into(),
        "op".into(),
        "id".into(),
    ]);
    let mut record = UnifiedRecord::new();
    record.set("ok", Value::Boolean(true));
    record.set("collection", Value::text(collection.to_string()));
    record.set("key", Value::text(key.to_string()));
    record.set("version", Value::Integer(entry.version));
    if entry.tombstone {
        record.set("fingerprint", Value::Null);
    } else {
        record.set("fingerprint", Value::text(vault_fingerprint(&entry.value)));
    }
    record.set("tombstone", Value::Boolean(entry.tombstone));
    record.set("op", Value::text(entry.op.clone()));
    record.set("id", Value::Integer(entry.id.raw() as i64));
    result.push(record);
    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: reddb_rql::modes::QueryMode::Sql,
        statement,
        engine: "vault",
        result,
        affected_rows,
        statement_type,
        bookmark: None,
        notice: None,
    }
}

fn vault_history_result(collection: &str, key: &str, versions: &[VaultEntry]) -> UnifiedResult {
    let mut result = UnifiedResult::with_columns(vec![
        "collection".into(),
        "key".into(),
        "version".into(),
        "fingerprint".into(),
        "tags".into(),
        "created_at".into(),
        "updated_at".into(),
        "status".into(),
        "tombstone".into(),
        "op".into(),
    ]);
    for entry in versions {
        push_vault_metadata_record(&mut result, collection, key, entry);
    }
    result
}

fn push_vault_metadata_record(
    result: &mut UnifiedResult,
    collection: &str,
    key: &str,
    entry: &VaultEntry,
) {
    let mut record = UnifiedRecord::new();
    record.set("collection", Value::text(collection.to_string()));
    record.set("key", Value::text(key.to_string()));
    record.set("version", Value::Integer(entry.version));
    if entry.tombstone {
        record.set("fingerprint", Value::Null);
        record.set("status", Value::text("deleted"));
    } else {
        record.set("fingerprint", Value::text(vault_fingerprint(&entry.value)));
        record.set("status", Value::text("sealed"));
    }
    record.set("tags", vault_tags_value(&entry.metadata));
    record.set("created_at", Value::TimestampMs(entry.created_at as i64));
    record.set("updated_at", Value::TimestampMs(entry.updated_at as i64));
    record.set("tombstone", Value::Boolean(entry.tombstone));
    record.set("op", Value::text(entry.op.clone()));
    result.push(record);
}

fn vault_metadata_result(
    collection: &str,
    key: &str,
    entry: Option<&VaultEntry>,
    key_available: bool,
) -> UnifiedResult {
    let mut result = UnifiedResult::with_columns(vec![
        "collection".into(),
        "key".into(),
        "version".into(),
        "fingerprint".into(),
        "tags".into(),
        "created_at".into(),
        "updated_at".into(),
        "value".into(),
        "status".into(),
        "tombstone".into(),
        "op".into(),
    ]);
    let mut record = UnifiedRecord::new();
    record.set("collection", Value::text(collection.to_string()));
    record.set("key", Value::text(key.to_string()));
    match entry {
        Some(entry) => {
            record.set("version", Value::Integer(entry.version));
            if entry.tombstone {
                record.set("fingerprint", Value::Null);
            } else {
                record.set("fingerprint", Value::text(vault_fingerprint(&entry.value)));
            }
            record.set("tags", vault_tags_value(&entry.metadata));
            record.set("created_at", Value::TimestampMs(entry.created_at as i64));
            record.set("updated_at", Value::TimestampMs(entry.updated_at as i64));
            record.set("value", Value::text("***"));
            record.set(
                "status",
                Value::text(if entry.tombstone {
                    "deleted"
                } else if key_available {
                    "sealed"
                } else {
                    "sealed_unavailable"
                }),
            );
            record.set("tombstone", Value::Boolean(entry.tombstone));
            record.set("op", Value::text(entry.op.clone()));
        }
        None => {
            record.set("version", Value::Null);
            record.set("fingerprint", Value::Null);
            record.set("tags", Value::Array(Vec::new()));
            record.set("created_at", Value::Null);
            record.set("updated_at", Value::Null);
            record.set("value", Value::text(""));
            record.set("status", Value::text("missing"));
            record.set("tombstone", Value::Boolean(false));
            record.set("op", Value::Null);
        }
    }
    result.push(record);
    result
}

fn vault_fingerprint(value: &Value) -> String {
    match value {
        Value::Secret(payload) => crate::utils::to_hex(&crate::crypto::sha256::sha256(payload)),
        other => crate::utils::to_hex(&crate::crypto::sha256::sha256(&other.to_bytes())),
    }
}

fn vault_entry_metadata_json(entry: &VaultEntry) -> crate::json::Value {
    let mut object = crate::json::Map::new();
    object.insert(
        "key".to_string(),
        crate::json::Value::String(entry.key.clone()),
    );
    object.insert(
        "version".to_string(),
        crate::json::Value::Number(entry.version as f64),
    );
    object.insert(
        "fingerprint".to_string(),
        if entry.tombstone {
            crate::json::Value::Null
        } else {
            crate::json::Value::String(vault_fingerprint(&entry.value))
        },
    );
    object.insert(
        "tenant".to_string(),
        entry
            .tenant
            .as_ref()
            .map(|tenant| crate::json::Value::String(tenant.clone()))
            .unwrap_or(crate::json::Value::Null),
    );
    object.insert("tags".to_string(), vault_tags_json(&entry.metadata));
    object.insert(
        "actor".to_string(),
        crate::json::Value::String(RedDBRuntime::current_vault_actor()),
    );
    object.insert(
        "sequence_id".to_string(),
        crate::json::Value::Number(entry.sequence_id as f64),
    );
    object.insert(
        "tombstone".to_string(),
        crate::json::Value::Bool(entry.tombstone),
    );
    object.insert(
        "op".to_string(),
        crate::json::Value::String(entry.op.clone()),
    );
    crate::json::Value::Object(object)
}

fn vault_tags_json(metadata: &Metadata) -> crate::json::Value {
    match vault_tags_value(metadata) {
        Value::Array(values) => crate::json::Value::Array(
            values
                .into_iter()
                .filter_map(|value| match value {
                    Value::Text(tag) => Some(crate::json::Value::String(tag.to_string())),
                    _ => None,
                })
                .collect(),
        ),
        _ => crate::json::Value::Array(Vec::new()),
    }
}

fn vault_tags_metadata(tags: &[String]) -> std::collections::HashMap<String, MetadataValue> {
    [(
        "tags".to_string(),
        MetadataValue::Array(
            tags.iter()
                .map(|tag| MetadataValue::String(tag.clone()))
                .collect(),
        ),
    )]
    .into_iter()
    .collect()
}

fn vault_filter_watch_event(
    mut event: crate::replication::cdc::KvWatchEvent,
) -> crate::replication::cdc::KvWatchEvent {
    event.before = event.before.and_then(vault_metadata_json_only);
    event.after = event.after.and_then(vault_metadata_json_only);
    event
}

fn vault_metadata_json_only(value: crate::json::Value) -> Option<crate::json::Value> {
    let object = value.as_object()?;
    let mut out = crate::json::Map::new();
    for field in [
        "key",
        "version",
        "fingerprint",
        "tags",
        "actor",
        "sequence_id",
        "tombstone",
        "op",
    ] {
        if let Some(value) = object.get(field) {
            out.insert(field.to_string(), value.clone());
        }
    }
    Some(crate::json::Value::Object(out))
}

fn vault_tags_value(metadata: &Metadata) -> Value {
    match metadata.get("tags") {
        Some(MetadataValue::Array(values)) => Value::Array(
            values
                .iter()
                .filter_map(|value| match value {
                    MetadataValue::String(tag) => Some(Value::text(tag.clone())),
                    _ => None,
                })
                .collect(),
        ),
        Some(MetadataValue::String(tag)) if !tag.is_empty() => {
            Value::Array(vec![Value::text(tag.clone())])
        }
        _ => Value::Array(Vec::new()),
    }
}

fn decode_vault_key(hex_key: &str) -> RedDBResult<[u8; 32]> {
    let bytes = hex::decode(hex_key)
        .map_err(|_| RedDBError::Query("vault sealed_unavailable: bad key material".to_string()))?;
    let key: [u8; 32] = bytes.try_into().map_err(|_| {
        RedDBError::Query("vault sealed_unavailable: bad key material length".to_string())
    })?;
    Ok(key)
}

fn kv_stored_ttl_ms(metadata: &Metadata) -> Option<u64> {
    match metadata.get("_ttl_ms") {
        Some(MetadataValue::Int(ms)) if *ms >= 0 => Some(*ms as u64),
        Some(MetadataValue::Timestamp(ms)) => Some(*ms),
        _ => None,
    }
}

fn kv_tags_metadata(tags: &[String]) -> Option<(String, MetadataValue)> {
    if tags.is_empty() {
        return None;
    }
    let values = tags
        .iter()
        .map(|tag| MetadataValue::String(tag.clone()))
        .collect();
    Some(("_kv_tags".to_string(), MetadataValue::Array(values)))
}

impl RedDBRuntime {
    pub(crate) fn rehydrate_kv_tags(&self) -> RedDBResult<()> {
        let db = self.db();
        let store = db.store();
        for contract in db.collection_contracts() {
            if contract.declared_model != CollectionModel::KV {
                continue;
            }
            let Some(manager) = store.get_collection(&contract.name) else {
                continue;
            };
            let resolver = super::kv_read::KvReadResolver::for_keyed_model(
                self,
                CollectionModel::KV,
                &contract.name,
            )?;
            for entity in manager.scan(None, |_| true) {
                let Some(reddb_types::Value::Text(key)) =
                    entity.data.as_row().and_then(|row| row.get_field("key"))
                else {
                    continue;
                };
                let Some(metadata) = manager.get_metadata(entity.id) else {
                    continue;
                };
                let Some(MetadataValue::Array(tags)) = metadata.fields.get("_kv_tags") else {
                    continue;
                };
                if resolver
                    .record(key)?
                    .is_none_or(|record| record.id != entity.id)
                {
                    continue;
                }
                let tags: Vec<_> = tags
                    .iter()
                    .filter_map(|tag| match tag {
                        MetadataValue::String(tag) => Some(tag.clone()),
                        _ => None,
                    })
                    .collect();
                self.inner
                    .kv_tag_index
                    .replace(&contract.name, key, entity.id, &tags);
            }
        }
        Ok(())
    }
}

fn kv_tags_value(tags: &[String]) -> Value {
    let json = crate::json::Value::Array(
        tags.iter()
            .map(|tag| crate::json::Value::String(tag.clone()))
            .collect(),
    );
    Value::Json(crate::json::to_vec(&json).unwrap_or_default())
}

pub(super) fn kv_value_from_entity(entity: &crate::storage::UnifiedEntity) -> Option<Value> {
    if let crate::storage::EntityData::Row(ref row) = entity.data {
        return row.get_field("value").cloned();
    }
    None
}

/// Whether a KV row entity carries the logical `key`.
fn kv_entity_has_key(entity: &crate::storage::UnifiedEntity, key: &str) -> bool {
    if let crate::storage::EntityData::Row(ref row) = entity.data {
        if let Some(reddb_types::Value::Text(ref k)) = row.get_field("key") {
            return &**k == key;
        }
    }
    false
}

fn insert_kv_json_path(root: &mut crate::json::Value, path: &str, value: crate::json::Value) {
    let segments: Vec<&str> = path
        .split('.')
        .filter(|segment| !segment.is_empty())
        .collect();
    insert_kv_json_segments(root, &segments, value);
}

fn insert_kv_json_segments(
    root: &mut crate::json::Value,
    segments: &[&str],
    value: crate::json::Value,
) {
    if segments.is_empty() {
        *root = value;
        return;
    }

    if !matches!(root, crate::json::Value::Object(_)) {
        *root = crate::json::Value::Object(crate::json::Map::new());
    }

    let crate::json::Value::Object(map) = root else {
        return;
    };
    if segments.len() == 1 {
        map.insert(segments[0].to_string(), value);
        return;
    }
    let entry = map
        .entry(segments[0].to_string())
        .or_insert_with(|| crate::json::Value::Object(crate::json::Map::new()));
    insert_kv_json_segments(entry, &segments[1..], value);
}

fn kv_list_json_result(
    raw_query: &str,
    collection: &str,
    prefix: &Option<String>,
    value: crate::json::Value,
) -> RuntimeQueryResult {
    let mut result =
        UnifiedResult::with_columns(vec!["collection".into(), "prefix".into(), "value".into()]);
    let mut record = UnifiedRecord::new();
    record.set("collection", Value::text(collection.to_string()));
    record.set(
        "prefix",
        prefix
            .as_ref()
            .map(|prefix| Value::text(prefix.clone()))
            .unwrap_or(Value::Null),
    );
    record.set("value", Value::Json(value.to_string_compact().into_bytes()));
    result.push(record);
    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: reddb_rql::modes::QueryMode::Sql,
        statement: "kv_list_json",
        engine: "kv",
        result,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }
}

fn kv_collection_contract(name: &str) -> crate::physical::CollectionContract {
    let now = current_unix_ms();
    crate::physical::CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::KV,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    }
}

fn current_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use crate::api::RedDBOptions;
    use crate::application::ports::RuntimeEntityPort;
    use crate::auth::Role;
    use crate::catalog::CollectionModel;
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use reddb_types::Value;

    fn rt() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
    }

    #[test]
    fn limited_kv_lists_match_full_version_selection_across_segments() {
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        let runtime = rt();
        runtime
            .execute_query("CREATE KV bounded_keys")
            .expect("collection");
        let manager = runtime
            .db()
            .store()
            .get_collection("bounded_keys")
            .expect("manager");
        for (index, key) in ["z", "app.z", "a", "m", "a", "c", "app.a", "b"]
            .iter()
            .enumerate()
        {
            let mut entity = UnifiedEntity::table_row(
                EntityId::new(1_000_000 + index as u64),
                "bounded_keys",
                index as u64,
                vec![],
            );
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::text(*key), Value::Integer(index as i64)],
                vec!["key".into(), "value".into()],
            ));
            manager.insert(entity).expect("version");
            if index == 3 {
                manager.force_seal().expect("seal");
            }
        }
        for versioned in [false, true] {
            runtime
                .vcs_set_versioned("bounded_keys", versioned)
                .expect("versioning");
            let ops = super::KvAtomicOps::new(&runtime);
            for prefix in [None, Some("app."), Some("missing")] {
                let summarize = |entries: Vec<(String, UnifiedEntity)>| {
                    entries
                        .into_iter()
                        .map(|(key, entity)| (key, entity.id))
                        .collect::<Vec<_>>()
                };
                let expected = summarize(
                    ops.latest_kv_entries("bounded_keys", prefix, usize::MAX)
                        .expect("full view"),
                );
                for count in [0, 1, 3, 100] {
                    let actual = summarize(
                        ops.latest_kv_entries("bounded_keys", prefix, count)
                            .expect("bounded view"),
                    );
                    assert_eq!(
                        actual,
                        expected.iter().take(count).cloned().collect::<Vec<_>>()
                    );
                }
            }
        }
        let full = runtime
            .execute_query("KV LIST bounded_keys")
            .expect("SQL full");
        let page = runtime
            .execute_query("KV LIST bounded_keys LIMIT 2 OFFSET 1")
            .expect("SQL page");
        let keys = |rows: &[crate::storage::query::unified::UnifiedRecord]| {
            rows.iter()
                .map(|row| row.get("key").cloned())
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&page.result.records), keys(&full.result.records[1..3]));
    }

    #[test]
    fn limited_kv_lists_do_not_copy_payloads_beyond_the_key_window() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        let runtime = rt();
        runtime
            .execute_query("CREATE KV payload_keys")
            .expect("collection");
        let manager = runtime
            .db()
            .store()
            .get_collection("payload_keys")
            .expect("manager");
        for id in 0..128 {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(1_000_000 + id), "payload_keys", id, vec![]);
            entity.data = EntityData::Row(RowData {
                columns: vec![],
                schema: None,
                named: Some(Box::new(std::collections::HashMap::from([
                    ("key".into(), Value::text(format!("key{id:04}"))),
                    ("value".into(), Value::Blob(vec![7; 32 * 1024])),
                ]))),
            });
            manager.insert(entity).expect("key");
        }
        let ops = super::KvAtomicOps::new(&runtime);
        let (full, all_allocations) = measure_allocations(|| {
            ops.latest_kv_entries("payload_keys", None, usize::MAX)
                .expect("full list")
        });
        let (bounded, allocations) = measure_allocations(|| {
            ops.latest_kv_entries("payload_keys", None, 3)
                .expect("bounded list")
        });
        assert_eq!(
            bounded
                .iter()
                .map(|(key, entity)| (key, entity.id))
                .collect::<Vec<_>>(),
            full.iter()
                .take(3)
                .map(|(key, entity)| (key, entity.id))
                .collect::<Vec<_>>()
        );
        assert!(
            allocations.peak_live_bytes < all_allocations.peak_live_bytes / 8,
            "{allocations:?} / {all_allocations:?}"
        );
        eprintln!(
            "KV list temporary peak bytes, full/3 keys: {} / {}",
            all_allocations.peak_live_bytes, allocations.peak_live_bytes
        );
    }

    #[cfg(unix)]
    #[test]
    fn paged_replacements_batch_value_ttl_and_tags_across_cold_boots() {
        use crate::api::{DurabilityMode, RedDBOptions};
        use crate::storage::profile::StorageDeployPreset;

        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let directory = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(directory.path().join("keys.rdb"))
                .with_durability_mode(mode)
                .with_memory_budget(64 * 1024 * 1024)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile");
            for generation in 0..3 {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
                let ops = super::KvAtomicOps::new(&runtime);
                if generation > 0 {
                    assert_eq!(
                        ops.get(CollectionModel::KV, "keys", "item")
                            .expect("cold read"),
                        Some(Value::Integer(generation - 1))
                    );
                    assert_eq!(
                        ops.existing_ttl_ms("keys", "item").expect("TTL"),
                        Some(600_000)
                    );
                    assert_eq!(
                        runtime.inner.kv_tag_index.tags_for_key("keys", "item"),
                        vec!["daily"]
                    );
                }
                let batches = || {
                    crate::storage::wal::WalReader::open(reddb_file::unified_wal_path(
                        options.data_path.as_ref().expect("persistent path"),
                    ))
                    .expect("WAL")
                    .iter()
                    .filter(|record| {
                        matches!(
                            &record.as_ref().expect("record").1,
                            crate::storage::wal::WalRecord::TxCommitBatch { .. }
                        )
                    })
                    .count()
                };
                let before = batches();
                ops.set_with_tags(
                    "keys",
                    "item",
                    Value::Integer(generation),
                    Some(600_000),
                    &["daily".into()],
                    false,
                )
                .expect("replacement");
                if generation > 0 {
                    assert_eq!(
                        batches() - before,
                        1,
                        "value, deletion and metadata share one WAL batch"
                    );
                }
                assert!(runtime.db().store().pager().is_some());
                assert!(super::super::kv_write::atomic_available(&runtime, "keys")
                    .expect("atomic path"));
                assert_eq!(
                    ops.get(CollectionModel::KV, "keys", "item").expect("read"),
                    Some(Value::Integer(generation))
                );
                runtime.checkpoint().expect("checkpoint");
            }
        }
    }

    #[test]
    fn keyed_overwrite_and_metadata_share_one_durable_publication() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("atomic.rdb");
        {
            let runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_bounded_disk_residency(false)
                    .with_durability_mode(crate::api::DurabilityMode::Strict),
            )
            .expect("runtime");
            let ops = super::KvAtomicOps::new(&runtime);
            ops.set(
                CollectionModel::KV,
                "keys",
                "item",
                Value::Integer(1),
                None,
                false,
            )
            .expect("seed");
            let before_fsyncs = runtime.db().store().wal_fsync_count();
            let before = crate::storage::EmbeddedRdbArtifact::try_open(&path).expect("before");
            let before_payloads = crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&before)
                .expect("before wal");
            ops.set_with_tags(
                "keys",
                "item",
                Value::Integer(2),
                Some(600_000),
                &["daily".into()],
                false,
            )
            .expect("replace");
            let after_fsyncs = runtime.db().store().wal_fsync_count();
            let after = crate::storage::EmbeddedRdbArtifact::try_open(&path).expect("after");
            let after_payloads =
                crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&after).expect("after wal");
            // Single-barrier V3 embedded WAL publishes value, metadata, and
            // replacement deletion atomically inside ONE `RDBETXB1` transaction
            // envelope under ONE durability barrier with zero superblock rewrite.
            assert_eq!(after_fsyncs, before_fsyncs + 1);
            assert_eq!(after_payloads.len(), before_payloads.len() + 1);
            let envelope = after_payloads.last().expect("replacement envelope");
            assert!(reddb_file::is_store_wal_tx_batch_envelope(envelope));
            assert_eq!(
                reddb_file::decode_store_wal_tx_batch_slices(envelope)
                    .expect("decode envelope")
                    .len(),
                3
            );
            assert_eq!(
                after.selected_superblock.generation,
                before.selected_superblock.generation
            );
            assert_eq!(
                runtime.db().store().get_collection("keys").unwrap().count(),
                1
            );
        }
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("reopen");
        let ops = super::KvAtomicOps::new(&runtime);
        assert_eq!(
            ops.get(CollectionModel::KV, "keys", "item").expect("read"),
            Some(Value::Integer(2))
        );
        assert_eq!(
            ops.existing_ttl_ms("keys", "item").expect("TTL read"),
            Some(600_000)
        );
        assert_eq!(
            runtime.inner.kv_tag_index.tags_for_key("keys", "item"),
            vec!["daily".to_string()]
        );
    }

    #[test]
    fn kv_get_projection_preserves_metadata_tags_and_missing_envelope() {
        let runtime = rt();
        let ops = super::KvAtomicOps::new(&runtime);
        let value = reddb_types::Value::Array(vec![reddb_types::Value::Integer(7)]);
        let (_, id) = ops
            .set_with_tags(
                "projected",
                "item",
                value.clone(),
                None,
                &["daily".into()],
                false,
            )
            .expect("seed");
        let db = runtime.db();
        let store = db.store();
        let manager = store.get_collection("projected").expect("collection");
        let entity = manager.get(id).expect("stored row");
        manager.force_seal().expect("seal row");
        let result = runtime.execute_query("KV GET projected.item").expect("GET");
        let record = &result.result.records[0];
        assert_eq!(record.iter_fields().count(), 9);
        for (field, expected) in [
            ("rid", reddb_types::Value::UnsignedInteger(id.raw())),
            (
                "created_at",
                reddb_types::Value::UnsignedInteger(entity.created_at),
            ),
            (
                "updated_at",
                reddb_types::Value::UnsignedInteger(entity.updated_at),
            ),
            ("collection", reddb_types::Value::text("projected")),
            ("kind", reddb_types::Value::text("kv")),
            ("tenant", reddb_types::Value::Null),
            ("key", reddb_types::Value::text("item")),
            ("value", value),
            ("tags", super::kv_tags_value(&["daily".into()])),
        ] {
            assert_eq!(record.get(field), Some(&expected), "{field}");
        }
        let missing = runtime
            .execute_query("KV GET projected.absent")
            .expect("missing GET");
        let record = &missing.result.records[0];
        for field in ["rid", "created_at", "updated_at", "value", "tenant"] {
            assert_eq!(
                record.get(field),
                Some(&reddb_types::Value::Null),
                "{field}"
            );
        }
        assert_eq!(record.get("tags"), Some(&super::kv_tags_value(&[])));
    }

    #[test]
    fn kv_key_lookup_rebuilds_after_reopen() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("keys.rdb");
        {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
            for statement in [
                "KV PUT indexed.alpha = 'first'",
                "KV PUT indexed.beta = 'second'",
                "KV PUT indexed.alpha = 'updated'",
                "KV DELETE indexed.beta",
                "KV PUT indexed.gamma = 'third'",
            ] {
                runtime.execute_query(statement).expect("KV mutation");
            }
        }
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
        let ops = super::KvAtomicOps::new(&runtime);
        for (key, expected) in [
            ("alpha", Some("updated")),
            ("beta", None),
            ("gamma", Some("third")),
            ("absent", None),
        ] {
            assert_eq!(
                ops.get(CollectionModel::KV, "indexed", key).expect("read"),
                expected.map(reddb_types::Value::text)
            );
        }
        ops.set(
            CollectionModel::KV,
            "indexed",
            "beta",
            reddb_types::Value::text("reused"),
            None,
            false,
        )
        .expect("reuse deleted key");
        assert_eq!(
            ops.get(CollectionModel::KV, "indexed", "beta")
                .expect("read reused key"),
            Some(reddb_types::Value::text("reused"))
        );
    }

    #[test]
    fn concurrent_put_if_not_exists_has_exactly_one_winner() {
        // `IF NOT EXISTS` is the primitive callers build locks and once-only
        // initialisation on, so "did I insert it?" must be true for exactly
        // one racer. It reads the key, decides, then writes — the same
        // read-modify-write shape as `incr`, and it needs the same per-key
        // lock; without one, every thread could observe "absent" and claim
        // the insert.
        const THREADS: usize = 8;

        let runtime = std::sync::Arc::new(rt());
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let winners = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut handles = Vec::new();

        for i in 0..THREADS {
            let runtime = std::sync::Arc::clone(&runtime);
            let barrier = std::sync::Arc::clone(&barrier);
            let winners = std::sync::Arc::clone(&winners);
            handles.push(std::thread::spawn(move || {
                let ops = super::KvAtomicOps::new(&runtime);
                barrier.wait();
                let (inserted, _) = ops
                    .set_with_tags_and_metadata_for_model(
                        CollectionModel::KV,
                        "kv_default",
                        "once",
                        reddb_types::Value::Integer(i as i64),
                        None,
                        &[],
                        true,
                        Vec::new(),
                    )
                    .expect("put should succeed");
                if inserted {
                    winners.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }));
        }
        for handle in handles {
            handle.join().expect("worker should finish");
        }

        assert_eq!(
            winners.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "exactly one racer may report having inserted the key"
        );
    }

    fn run_as(
        rt: &RedDBRuntime,
        connection: u64,
        sql: &str,
    ) -> crate::RedDBResult<crate::runtime::RuntimeQueryResult> {
        crate::runtime::mvcc::set_current_connection_id(connection);
        let result = rt.execute_query(sql);
        crate::runtime::mvcc::clear_current_connection_id();
        result
    }

    fn counter(rt: &RedDBRuntime) -> Option<Value> {
        super::KvAtomicOps::new(rt)
            .get(CollectionModel::KV, "counts", "hits")
            .expect("counter")
    }

    fn with_deleted_counter(directory: &std::path::Path) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(directory.join("data.rdb")))
            .expect("runtime");
        for sql in [
            "CREATE KV counts",
            "KV PUT counts.hits = 10",
            "KV PUT counts.gone = 42",
        ] {
            run_as(&rt, 1, sql).expect(sql);
        }
        run_as(&rt, 2, "BEGIN").unwrap();
        for key in ["hits", "gone"] {
            let deleted = run_as(&rt, 2, &format!("KV DELETE counts.{key}")).unwrap();
            assert_eq!(deleted.affected_rows, 1);
            assert_eq!(deleted.result.records.len(), 1);
            let row = &deleted.result.records[0];
            assert_eq!(row.get("ok"), Some(&Value::Boolean(true)));
            assert_eq!(row.get("collection"), Some(&Value::text("counts")));
            assert_eq!(row.get("key"), Some(&Value::text(key)));
            assert_eq!(row.get("deleted"), Some(&Value::Boolean(true)));
        }
        assert_eq!(counter(&rt), Some(Value::Integer(10)));
        rt
    }

    fn check_counter(rt: &RedDBRuntime, committed: bool) {
        let value = Value::Integer(if committed { 1 } else { 11 });
        let mut expected = Vec::new();
        if !committed {
            expected.push(("gone".to_owned(), Value::Integer(42)));
        }
        expected.push(("hits".to_owned(), value.clone()));
        assert_eq!(counter(rt), Some(value));
        assert_eq!(b83_kv_list_pairs(rt, "counts"), expected);
        assert_eq!(b83_sql_select_pairs(rt, "counts"), expected);
    }

    fn reopen_counter(test: &str, committed: bool, write: impl FnOnce(&RedDBRuntime) -> Value) {
        const CHILD: &str = "REDDB_TEST_COUNTER_COMMIT_DIR";
        if let Some(dir) = std::env::var_os(CHILD) {
            let rt = with_deleted_counter(std::path::Path::new(&dir));
            let acknowledged = write(&rt);
            assert_eq!(counter(&rt), Some(acknowledged));
            check_counter(&rt, committed);
            eprintln!("\nwriter-ok {test}");
            std::process::exit(72);
        }
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("runtime::impl_kv::tests::{test}"),
                "--nocapture",
            ])
            .env(CHILD, dir.path())
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(72),
            "missing client reply or live comparison"
        );
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("data.rdb")))
            .unwrap();
        check_counter(&rt, committed);
        eprintln!(
            "\nreopen-ok {test} child={} rows={}",
            status.code().unwrap(),
            if committed { 1 } else { 2 }
        );
    }

    fn increment_hits(rt: &RedDBRuntime) -> Value {
        let answer = run_as(rt, 3, "KV INCR counts.hits").unwrap();
        assert_eq!(answer.affected_rows, 1);
        assert_eq!(answer.result.records.len(), 1);
        let row = &answer.result.records[0];
        assert_eq!(row.get("ok"), Some(&Value::Boolean(true)));
        assert_eq!(row.get("collection"), Some(&Value::text("counts")));
        assert_eq!(row.get("key"), Some(&Value::text("hits")));
        row.get("value").unwrap().clone()
    }

    #[test]
    fn a_counter_does_not_go_on_from_a_value_that_a_commit_deletes() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        const LONG: Duration = Duration::from_secs(30);
        reopen_counter(
            "a_counter_does_not_go_on_from_a_value_that_a_commit_deletes",
            true,
            |rt| {
                let (logged, in_log) = channel();
                let (contended, blocked) = channel();
                let (go_on, wait) = channel::<()>();
                let hook = parking_lot::Mutex::new(Some(wait));
                rt.index_store_ref()
                    .set_mutation_test_hook(Some(std::sync::Arc::new(move |collection, phase| {
                        use crate::runtime::MutationTestPhase;
                        if phase == MutationTestPhase::TransactionWalCommitted {
                            let wait = hook.lock().take().unwrap();
                            logged.send(()).unwrap();
                            wait.recv_timeout(LONG).expect("resume commit");
                        } else if collection == "counts"
                            && phase == MutationTestPhase::CounterKeyContended
                        {
                            contended.send(()).unwrap();
                        }
                    })));
                let value = std::thread::scope(|scope| {
                    let commit = scope.spawn(|| run_as(rt, 2, "COMMIT"));
                    in_log.recv_timeout(LONG).expect("the COMMIT is in the log");
                    let increment = scope.spawn(|| increment_hits(rt));
                    let collision = blocked.recv_timeout(Duration::from_secs(10));
                    go_on.send(()).expect("go on");
                    collision.expect("INCR must contend on the key");
                    commit.join().expect("COMMIT").expect("deleted");
                    increment.join().expect("INCR")
                });
                rt.index_store_ref().set_mutation_test_hook(None);
                value
            },
        );
    }

    #[test]
    fn a_commit_does_not_delete_a_counter_that_somebody_changed_meanwhile() {
        reopen_counter(
            "a_commit_does_not_delete_a_counter_that_somebody_changed_meanwhile",
            false,
            |rt| {
                let (before, id) = rt
                    .get_kv("counts", "hits")
                    .unwrap()
                    .expect("seeded counter");
                assert_eq!(before, Value::Integer(10));
                let acknowledged = increment_hits(rt);
                let error = run_as(rt, 2, "COMMIT").expect_err("both changed the key");
                let crate::RedDBError::Query(reason) = &error else {
                    panic!("expected a serialization refusal, got {error:?}");
                };
                let row = format!("serialization conflict: table row counts/{}", id.raw());
                let modified = |target: &str| {
                    reason
                        .strip_prefix(target)
                        .and_then(|rest| {
                            rest.strip_prefix(" was modified by concurrent transaction ")
                        })
                        .is_some_and(|xid| xid.parse::<u64>().is_ok())
                };
                assert!(
                    modified("serialization conflict: key counts.hits")
                        || modified(&row)
                        || reason == &format!("{row} was removed by another client"),
                    "{error:?}"
                );
                eprintln!("\nrefused counts.hits: {reason}");
                acknowledged
            },
        );
    }

    #[test]
    fn rolling_back_a_delete_releases_its_key_but_keeps_earlier_deletes() {
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("savepoint.rdb"));
        let rt = RedDBRuntime::with_options(options.clone()).unwrap();
        for sql in [
            "CREATE KV counts",
            "KV PUT counts.hits = 10",
            "KV PUT counts.gone = 42",
        ] {
            run_as(&rt, 1, sql).unwrap();
        }
        for sql in [
            "BEGIN",
            "KV DELETE counts.gone",
            "SAVEPOINT keep_hits",
            "KV DELETE counts.hits",
            "ROLLBACK TO SAVEPOINT keep_hits",
        ] {
            run_as(&rt, 2, sql).unwrap();
        }
        assert_eq!(increment_hits(&rt), Value::Integer(11));
        run_as(&rt, 2, "COMMIT").unwrap();
        let expected = vec![("hits".to_owned(), Value::Integer(11))];
        assert_eq!(b83_kv_list_pairs(&rt, "counts"), expected);
        drop(rt);
        let rt = RedDBRuntime::with_options(options).unwrap();
        assert_eq!(b83_sql_select_pairs(&rt, "counts"), expected);
    }

    #[test]
    fn incr_missing_key_initialises_at_by() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        let v = ops
            .incr(CollectionModel::KV, "kv_default", "missing", 5, None)
            .unwrap();
        assert_eq!(v, 5);
    }

    #[test]
    fn kv_runtime_stats_count_public_ops() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);

        ops.set(
            CollectionModel::KV,
            "kv_default",
            "profile",
            reddb_types::Value::text("alice"),
            None,
            false,
        )
        .unwrap();
        ops.get(CollectionModel::KV, "kv_default", "profile")
            .unwrap();
        ops.delete(CollectionModel::KV, "kv_default", "profile")
            .unwrap();
        ops.incr(CollectionModel::KV, "kv_default", "hits", 1, None)
            .unwrap();
        ops.cas(
            CollectionModel::KV,
            "kv_default",
            "profile",
            None,
            reddb_types::Value::text("created"),
            None,
        )
        .unwrap();
        ops.cas(
            CollectionModel::KV,
            "kv_default",
            "profile",
            Some(&reddb_types::Value::text("different")),
            reddb_types::Value::text("ignored"),
            None,
        )
        .unwrap();

        let stats = r.stats().kv;
        assert_eq!(stats.puts, 1);
        assert_eq!(stats.gets, 1);
        assert_eq!(stats.deletes, 1);
        assert_eq!(stats.incrs, 1);
        assert_eq!(stats.cas_success, 1);
        assert_eq!(stats.cas_conflict, 1);
    }

    #[test]
    fn kv_invalidate_tags_removes_matching_entries_only() {
        let r = rt();

        r.execute_query("KV PUT sessions.blob = 'payload' TAGS [user:42, org:7]")
            .unwrap();

        let miss = r
            .execute_query("INVALIDATE TAGS [org:99] FROM sessions")
            .unwrap();
        assert_eq!(miss.affected_rows, 0);
        assert!(matches!(
            r.execute_query("KV GET sessions.blob")
                .unwrap()
                .result
                .records[0]
                .get("value"),
            Some(reddb_types::Value::Text(value)) if &**value == "payload"
        ));

        let hit = r
            .execute_query("INVALIDATE TAGS [user:42] FROM sessions")
            .unwrap();
        assert_eq!(hit.affected_rows, 1);
        assert!(matches!(
            r.execute_query("KV GET sessions.blob")
                .unwrap()
                .result
                .records[0]
                .get("value"),
            Some(reddb_types::Value::Null)
        ));
    }

    #[test]
    fn authenticated_kv_watch_and_deletes_apply_row_level_security() {
        let runtime = rt();
        let ops = super::KvAtomicOps::new(&runtime);
        for key in ["visible", "hidden"] {
            ops.set_with_tags(
                "guarded_cache",
                key,
                Value::text(key),
                None,
                &["shared".to_string()],
                false,
            )
            .expect("seed key");
        }
        for query in [
            "CREATE POLICY watch_visible ON guarded_cache FOR SELECT USING (key='visible')",
            "CREATE POLICY delete_visible ON guarded_cache FOR DELETE USING (key='visible')",
            "ALTER TABLE guarded_cache ENABLE ROW LEVEL SECURITY",
        ] {
            runtime.execute_query(query).expect(query);
        }

        let bundle = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("alice".to_string(), Role::Write)),
            auth_principal: Some(crate::auth::UserId::platform("alice")),
            tenant: None,
        };
        with_snapshot_bundle(&bundle, || {
            let events = runtime
                .kv_watch_events_since_prefix("guarded_cache", "", 0, 100)
                .expect("watch events");
            assert!(!events.is_empty());
            assert!(events.iter().all(|event| event.key == "visible"));

            assert!(!runtime
                .delete_kv("guarded_cache", "hidden")
                .expect("hidden delete"));
            assert_eq!(
                ops.invalidate_tags("guarded_cache", &["shared".to_string()])
                    .expect("invalidate visible rows"),
                1
            );
        });

        assert_eq!(
            ops.get(CollectionModel::KV, "guarded_cache", "visible")
                .expect("visible key"),
            None
        );
        assert_eq!(
            ops.get(CollectionModel::KV, "guarded_cache", "hidden")
                .expect("hidden key"),
            Some(Value::text("hidden"))
        );
    }

    #[test]
    fn kv_runtime_stats_count_watch_streams_and_events() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        assert_eq!(r.stats().kv.watch_streams_active, 0);

        {
            let mut stream = r.kv_watch_subscribe("kv_default", "watched", None);
            assert_eq!(r.stats().kv.watch_streams_active, 1);

            ops.set(
                CollectionModel::KV,
                "kv_default",
                "watched",
                reddb_types::Value::Integer(1),
                None,
                false,
            )
            .unwrap();
            let event = stream.poll_next().expect("watch event");
            assert_eq!(event.key, "watched");
            assert_eq!(r.stats().kv.watch_events_emitted, 1);

            stream.record_drop_count(3);
            assert_eq!(r.stats().kv.watch_drops, 3);
        }

        assert_eq!(r.stats().kv.watch_streams_active, 0);
    }

    #[test]
    fn counter_carries_metadata_without_resolving_the_key_again() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        let runtime = RedDBRuntime::memory_only().expect("resident counters");
        let ops = super::KvAtomicOps::new(&runtime);
        let (_, id) = ops
            .set_with_tags(
                "rate",
                "user:minute",
                Value::Integer(1),
                Some(60_000),
                &["daily".into()],
                false,
            )
            .expect("seed counter");
        let (expected, repeated) = measure_allocations(|| {
            (
                ops.try_tags_for_key("rate", "user:minute").expect("tags"),
                ops.existing_ttl_ms("rate", "user:minute").expect("TTL"),
            )
        });
        let (actual, reused) = measure_allocations(|| {
            ops.resident_counter_metadata("rate", "user:minute", id, None)
                .expect("counter metadata")
        });
        assert_eq!(expected, actual);
        assert!(
            reused.allocs < repeated.allocs,
            "{reused:?} vs {repeated:?}"
        );
        eprintln!("counter metadata, repeated key lookup {repeated:?}, selected RID {reused:?}");
    }

    #[test]
    fn counter_reads_tags_and_expiry_from_the_selected_version() {
        let runtime = rt();
        let ops = super::KvAtomicOps::new(&runtime);
        runtime
            .execute_query("CREATE KV inventory")
            .expect("collection");
        runtime
            .vcs_set_versioned("inventory", true)
            .expect("version history");
        for (value, tag) in [(12, "old"), (7, "current")] {
            ops.set_with_tags(
                "inventory",
                "stock",
                Value::Integer(value),
                Some(60_000),
                &[tag.into()],
                false,
            )
            .expect("seed version");
        }
        runtime.inner.kv_tag_index.remove("inventory", "stock");
        assert_eq!(
            ops.incr(CollectionModel::KV, "inventory", "stock", -2, None)
                .expect("decrement"),
            5
        );
        assert_eq!(
            ops.existing_ttl_ms("inventory", "stock").expect("TTL"),
            Some(60_000)
        );
        assert_eq!(
            ops.try_tags_for_key("inventory", "stock").expect("tags"),
            ["current"]
        );
        assert_eq!(
            ops.incr(CollectionModel::KV, "inventory", "stock", 3, Some(120_000))
                .expect("increment"),
            8
        );
        assert_eq!(
            ops.existing_ttl_ms("inventory", "stock").expect("new TTL"),
            Some(120_000)
        );
        assert_eq!(
            ops.try_tags_for_key("inventory", "stock").expect("tags"),
            ["current"]
        );
    }

    #[test]
    fn incr_preserves_ttl_and_tags_it_was_not_asked_to_change() {
        // `KV INCR key [BY n] [EXPIRE dur]` has no TAGS clause and EXPIRE is
        // optional, so a plain INCR cannot restate either. It is implemented
        // as delete-then-create (that is how non-versioned KV refreshes TTL),
        // which drops whatever the previous version carried — so an INCR
        // silently made an expiring key permanent and cleared its tags.
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);

        ops.set_with_tags_and_metadata_for_model(
            CollectionModel::KV,
            "kv_default",
            "hits",
            reddb_types::Value::Integer(1),
            Some(60_000),
            &["daily".to_string()],
            false,
            Vec::new(),
        )
        .expect("seed put");

        ops.incr(CollectionModel::KV, "kv_default", "hits", 1, None)
            .expect("incr");

        assert_eq!(
            r.inner.kv_tag_index.tags_for_key("kv_default", "hits"),
            vec!["daily".to_string()],
            "INCR must not drop the key's tags"
        );
        let entity = ops
            .get_entity(CollectionModel::KV, "kv_default", "hits")
            .expect("lookup")
            .expect("key still present");
        let metadata = r
            .inner
            .db
            .snapshot()
            .store()
            .get_metadata("kv_default", entity.id)
            .expect("kv entry carries metadata");
        assert!(
            metadata.get("_ttl_ms").is_some(),
            "INCR without EXPIRE must not make an expiring key permanent; metadata was {:?}",
            metadata
        );
    }

    #[test]
    fn cas_preserves_ttl_and_tags_it_was_not_asked_to_change() {
        // `KV CAS key EXPECT <v> SET <v> [EXPIRE dur]` has the same shape as
        // INCR — no TAGS clause, optional EXPIRE — and the same
        // delete-then-create underneath, so it had the same defect.
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);

        ops.set_with_tags_and_metadata_for_model(
            CollectionModel::KV,
            "kv_default",
            "flag",
            reddb_types::Value::Integer(1),
            Some(60_000),
            &["daily".to_string()],
            false,
            Vec::new(),
        )
        .expect("seed put");

        let (swapped, _) = ops
            .cas(
                CollectionModel::KV,
                "kv_default",
                "flag",
                Some(&reddb_types::Value::Integer(1)),
                reddb_types::Value::Integer(2),
                None,
            )
            .expect("cas");
        assert!(swapped, "expected value matched, so the swap must apply");

        assert_eq!(
            r.inner.kv_tag_index.tags_for_key("kv_default", "flag"),
            vec!["daily".to_string()],
            "CAS must not drop the key's tags"
        );
        let entity = ops
            .get_entity(CollectionModel::KV, "kv_default", "flag")
            .expect("lookup")
            .expect("key still present");
        let metadata = r
            .inner
            .db
            .snapshot()
            .store()
            .get_metadata("kv_default", entity.id)
            .expect("kv entry carries metadata");
        assert!(
            metadata.get("_ttl_ms").is_some(),
            "CAS without EXPIRE must not make an expiring key permanent; metadata was {:?}",
            metadata
        );
    }

    #[test]
    fn incr_existing_integer_accumulates() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        ops.incr(CollectionModel::KV, "kv_default", "ctr", 1, None)
            .unwrap();
        ops.incr(CollectionModel::KV, "kv_default", "ctr", 1, None)
            .unwrap();
        let v = ops
            .incr(CollectionModel::KV, "kv_default", "ctr", 1, None)
            .unwrap();
        assert_eq!(v, 3);
    }

    #[test]
    fn decr_via_negative_by() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        ops.incr(CollectionModel::KV, "kv_default", "stock", 10, None)
            .unwrap();
        let v = ops
            .incr(CollectionModel::KV, "kv_default", "stock", -3, None)
            .unwrap();
        assert_eq!(v, 7);
    }

    #[test]
    fn concurrent_incr_single_key_is_atomic() {
        const THREADS: usize = 8;
        const ITERS: usize = 1000;

        let runtime = std::sync::Arc::new(rt());
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let mut handles = Vec::new();

        for _ in 0..THREADS {
            let runtime = std::sync::Arc::clone(&runtime);
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let ops = super::KvAtomicOps::new(&runtime);
                barrier.wait();
                for _ in 0..ITERS {
                    ops.incr(CollectionModel::KV, "kv_default", "counter", 1, None)
                        .unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().expect("worker should finish");
        }

        let ops = super::KvAtomicOps::new(&runtime);
        assert_eq!(
            ops.get(CollectionModel::KV, "kv_default", "counter")
                .unwrap(),
            Some(reddb_types::Value::Integer((THREADS * ITERS) as i64))
        );
    }

    #[test]
    fn incr_on_string_value_returns_error() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "name",
            reddb_types::Value::text("alice"),
            None,
            false,
        )
        .unwrap();
        let err = ops
            .incr(CollectionModel::KV, "kv_default", "name", 1, None)
            .unwrap_err();
        assert!(err.to_string().contains("non-integer"));
        assert!(!err.to_string().contains("alice"), "{err}");

        // The server log gets these texts, so they do not name the value.
        let large = i64::MAX - 5;
        for value in [
            reddb_types::Value::Integer(large),
            reddb_types::Value::Float(4e300),
        ] {
            ops.set(
                CollectionModel::KV,
                "kv_default",
                "large",
                value,
                None,
                false,
            )
            .unwrap();
            let err = ops
                .incr(CollectionModel::KV, "kv_default", "large", 10, None)
                .unwrap_err()
                .to_string();
            assert!(err.contains("INCR overflow in 'kv_default'"), "{err}");
            assert!(!err.contains(&large.to_string()) && !err.contains("4000"));
        }
    }

    // --- CAS tests ---

    #[test]
    fn cas_matching_value_succeeds() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "lock",
            reddb_types::Value::text("free"),
            None,
            false,
        )
        .unwrap();
        let (ok, prev) = ops
            .cas(
                CollectionModel::KV,
                "kv_default",
                "lock",
                Some(&reddb_types::Value::text("free")),
                reddb_types::Value::text("held"),
                None,
            )
            .unwrap();
        assert!(ok);
        assert_eq!(prev, Some(reddb_types::Value::text("free")));
        // Value actually changed.
        assert_eq!(
            ops.get(CollectionModel::KV, "kv_default", "lock").unwrap(),
            Some(reddb_types::Value::text("held"))
        );
    }

    #[test]
    fn concurrent_cas_allows_one_success_per_round() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 100;

        let runtime = std::sync::Arc::new(rt());
        let ops = super::KvAtomicOps::new(&runtime);
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "cas_counter",
            reddb_types::Value::Integer(0),
            None,
            false,
        )
        .unwrap();

        let start_round = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let finish_round = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let successes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut handles = Vec::new();

        for _ in 0..THREADS {
            let runtime = std::sync::Arc::clone(&runtime);
            let start_round = std::sync::Arc::clone(&start_round);
            let finish_round = std::sync::Arc::clone(&finish_round);
            let successes = std::sync::Arc::clone(&successes);
            handles.push(std::thread::spawn(move || {
                let ops = super::KvAtomicOps::new(&runtime);
                for round in 0..ROUNDS {
                    start_round.wait();
                    let (ok, _) = ops
                        .cas(
                            CollectionModel::KV,
                            "kv_default",
                            "cas_counter",
                            Some(&reddb_types::Value::Integer(round as i64)),
                            reddb_types::Value::Integer((round + 1) as i64),
                            None,
                        )
                        .unwrap();
                    if ok {
                        successes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    finish_round.wait();
                }
            }));
        }

        for handle in handles {
            handle.join().expect("worker should finish");
        }

        assert_eq!(successes.load(std::sync::atomic::Ordering::SeqCst), ROUNDS);
        assert_eq!(
            ops.get(CollectionModel::KV, "kv_default", "cas_counter")
                .unwrap(),
            Some(reddb_types::Value::Integer(ROUNDS as i64))
        );
    }

    #[test]
    fn cas_mismatching_value_fails() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "lock",
            reddb_types::Value::text("free"),
            None,
            false,
        )
        .unwrap();
        let (ok, current) = ops
            .cas(
                CollectionModel::KV,
                "kv_default",
                "lock",
                Some(&reddb_types::Value::text("held")),
                reddb_types::Value::text("worker-7"),
                None,
            )
            .unwrap();
        assert!(!ok);
        assert_eq!(current, Some(reddb_types::Value::text("free")));
        // Value unchanged.
        assert_eq!(
            ops.get(CollectionModel::KV, "kv_default", "lock").unwrap(),
            Some(reddb_types::Value::text("free"))
        );
    }

    #[test]
    fn cas_expect_null_on_missing_key_creates() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        let (ok, prev) = ops
            .cas(
                CollectionModel::KV,
                "kv_default",
                "new_key",
                None,
                reddb_types::Value::text("created"),
                None,
            )
            .unwrap();
        assert!(ok);
        assert_eq!(prev, None);
        assert_eq!(
            ops.get(CollectionModel::KV, "kv_default", "new_key")
                .unwrap(),
            Some(reddb_types::Value::text("created"))
        );
    }

    #[test]
    fn cas_expect_null_on_existing_key_fails() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "taken",
            reddb_types::Value::text("worker-1"),
            None,
            false,
        )
        .unwrap();
        let (ok, current) = ops
            .cas(
                CollectionModel::KV,
                "kv_default",
                "taken",
                None,
                reddb_types::Value::text("worker-2"),
                None,
            )
            .unwrap();
        assert!(!ok);
        assert_eq!(current, Some(reddb_types::Value::text("worker-1")));
    }

    #[test]
    fn cas_via_sql_roundtrip() {
        let r = rt();
        // Seed value.
        r.execute_query("KV PUT lock = 'free'").unwrap();
        // CAS: free → held — should succeed.
        let res = r
            .execute_query("KV CAS lock EXPECT 'free' SET 'held'")
            .unwrap();
        let row = &res.result.records[0];
        assert_eq!(row.get("ok"), Some(&reddb_types::Value::Boolean(true)));
        // CAS: free → held again — should fail (value is now 'held').
        let res2 = r
            .execute_query("KV CAS lock EXPECT 'free' SET 'held'")
            .unwrap();
        let row2 = &res2.result.records[0];
        assert_eq!(row2.get("ok"), Some(&reddb_types::Value::Boolean(false)));
    }

    #[test]
    fn cas_expect_null_via_sql() {
        let r = rt();
        let res = r
            .execute_query("KV CAS singleton EXPECT NULL SET 'first'")
            .unwrap();
        let row = &res.result.records[0];
        assert_eq!(row.get("ok"), Some(&reddb_types::Value::Boolean(true)));
        // Second call must fail.
        let res2 = r
            .execute_query("KV CAS singleton EXPECT NULL SET 'second'")
            .unwrap();
        let row2 = &res2.result.records[0];
        assert_eq!(row2.get("ok"), Some(&reddb_types::Value::Boolean(false)));
    }

    #[test]
    fn incr_via_sql_roundtrip() {
        let r = rt();
        let res = r.execute_query("KV INCR hits").unwrap();
        let row = &res.result.records[0];
        assert_eq!(row.get("value"), Some(&reddb_types::Value::Integer(1)));
        let res2 = r.execute_query("KV INCR hits BY 4").unwrap();
        let row2 = &res2.result.records[0];
        assert_eq!(row2.get("value"), Some(&reddb_types::Value::Integer(5)));
    }

    #[test]
    fn concurrent_self_referential_update_is_atomic() {
        const THREADS: usize = 8;
        const ITERS: usize = 100;

        let runtime = std::sync::Arc::new(rt());
        runtime
            .execute_query("CREATE TABLE counters (id INT, n INT)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO counters (id, n) VALUES (1, 0)")
            .unwrap();

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let mut handles = Vec::new();
        for _ in 0..THREADS {
            let runtime = std::sync::Arc::clone(&runtime);
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..ITERS {
                    runtime
                        .execute_query("UPDATE counters SET n = n + 1 WHERE id = 1")
                        .unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().expect("worker should finish");
        }

        let selected = runtime
            .execute_query("SELECT n FROM counters WHERE id = 1")
            .unwrap();
        assert_eq!(
            selected.result.records[0].get("n"),
            Some(&reddb_types::Value::Integer((THREADS * ITERS) as i64))
        );
    }

    #[test]
    fn watch_stream_delivers_key_events_in_lsn_order() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        let mut stream = r.kv_watch_subscribe("kv_default", "seq", None);

        ops.set(
            CollectionModel::KV,
            "kv_default",
            "seq",
            reddb_types::Value::Integer(1),
            None,
            false,
        )
        .unwrap();
        ops.incr(CollectionModel::KV, "kv_default", "seq", 1, None)
            .unwrap();
        ops.delete(CollectionModel::KV, "kv_default", "seq")
            .unwrap();
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "seq",
            reddb_types::Value::Integer(9),
            None,
            false,
        )
        .unwrap();

        let mut events = Vec::new();
        while let Some(event) = stream.poll_next() {
            events.push(event);
            if events.len() == 4 {
                break;
            }
        }

        assert_eq!(events.len(), 4);
        assert_eq!(
            events[0].op,
            crate::replication::cdc::ChangeOperation::Insert
        );
        assert_eq!(
            events[1].op,
            crate::replication::cdc::ChangeOperation::Update
        );
        assert_eq!(
            events[2].op,
            crate::replication::cdc::ChangeOperation::Delete
        );
        assert_eq!(
            events[3].op,
            crate::replication::cdc::ChangeOperation::Insert
        );
        assert!(events.windows(2).all(|pair| pair[0].lsn < pair[1].lsn));
    }

    #[test]
    fn watch_prefix_stream_delivers_matching_events_only() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        let mut stream = r.kv_watch_subscribe_prefix("kv_default", "acct:", None);

        ops.set(
            CollectionModel::KV,
            "kv_default",
            "acct:1",
            reddb_types::Value::Integer(1),
            None,
            false,
        )
        .unwrap();
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "session:1",
            reddb_types::Value::Integer(2),
            None,
            false,
        )
        .unwrap();
        ops.set(
            CollectionModel::KV,
            "kv_default",
            "acct:2",
            reddb_types::Value::Integer(3),
            None,
            false,
        )
        .unwrap();

        let first = stream.poll_next().expect("first prefix event");
        let second = stream.poll_next().expect("second prefix event");
        assert_eq!(first.key, "acct:1");
        assert_eq!(second.key, "acct:2");
        assert!(stream.poll_next().is_none());
    }

    #[test]
    fn watch_stream_resume_from_lsn_delivers_missed_events_without_duplicates() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        let mut stream = r.kv_watch_subscribe("kv_default", "resume", None);

        let mut last_seen_lsn = 0;
        for value in 0..5 {
            ops.set(
                CollectionModel::KV,
                "kv_default",
                "resume",
                reddb_types::Value::Integer(value),
                None,
                false,
            )
            .unwrap();
            last_seen_lsn = stream.poll_next().expect("initial event").lsn;
        }
        drop(stream);

        for value in 5..55 {
            ops.set(
                CollectionModel::KV,
                "kv_default",
                "resume",
                reddb_types::Value::Integer(value),
                None,
                false,
            )
            .unwrap();
        }

        let expected_lsns: Vec<u64> = r
            .kv_watch_events_since("kv_default", "resume", last_seen_lsn, 200)
            .expect("watch events")
            .into_iter()
            .map(|event| event.lsn)
            .collect();
        assert!(!expected_lsns.is_empty());

        let mut resumed = r.kv_watch_subscribe("kv_default", "resume", Some(last_seen_lsn));
        let mut lsns = Vec::new();
        while let Some(event) = resumed.poll_next() {
            lsns.push(event.lsn);
            if lsns.len() == expected_lsns.len() {
                break;
            }
        }

        assert_eq!(lsns, expected_lsns);
        assert!(lsns.iter().all(|lsn| *lsn > last_seen_lsn));
        assert!(lsns.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(resumed.poll_next().is_none());
    }

    #[test]
    fn watch_stream_slow_consumer_drops_oldest_buffered_events() {
        let r = rt();
        let ops = super::KvAtomicOps::new(&r);
        let mut stream = r.kv_watch_subscribe("kv_default", "slow", None);

        for value in 0..1_200 {
            ops.set(
                CollectionModel::KV,
                "kv_default",
                "slow",
                reddb_types::Value::Integer(value),
                None,
                false,
            )
            .unwrap();
        }

        let event = stream.poll_next().expect("tail event after drops");
        assert!(event.lsn > 1);
        assert!(event.dropped_event_count > 0);
        assert_eq!(stream.dropped_event_count(), event.dropped_event_count);
        assert_eq!(r.stats().kv.watch_drops, event.dropped_event_count);
    }

    #[test]
    fn watch_stream_idle_timeout_closes_subscription() {
        let r = rt();
        r.execute_query("SET CONFIG kv.watch.idle_timeout_ms = 1")
            .unwrap();

        let mut stream = r.kv_watch_subscribe("kv_default", "idle", None);
        assert_eq!(r.stats().kv.watch_streams_active, 1);
        std::thread::sleep(std::time::Duration::from_millis(5));

        assert!(stream.poll_next().is_none());
        assert_eq!(r.stats().kv.watch_streams_active, 0);
    }

    #[test]
    fn watch_stream_does_not_emit_rolled_back_put() {
        let r = rt();
        let mut stream = r.kv_watch_subscribe("kv_default", "rollback_key", None);

        r.execute_query("BEGIN").unwrap();
        r.execute_query("KV PUT rollback_key = 'dirty'").unwrap();
        r.execute_query("ROLLBACK").unwrap();

        assert!(stream.poll_next().is_none());
    }

    #[test]
    fn b46_kv_gt_ram_bounded_disk_residency_overwrites_and_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("kv_gt_ram.rdb");
        let budget = 32 * 1024 * 1024u64;
        let options = || {
            let mut opts = RedDBOptions::persistent(&path)
                .with_memory_budget(budget)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
            opts.group_commit.window_us_override = Some(0);
            opts
        };

        let payload_v1 = "v".repeat(4096);
        let payload_v2 = "w".repeat(4096);
        let total_keys = 10_000usize; // ~40 MiB raw > 32 MiB total budget (3x SegmentArena share)

        {
            let runtime = RedDBRuntime::with_options(options()).expect("runtime");
            let store = runtime.db().store();
            assert!(store.is_paged());
            let resident_max = store
                .config()
                .resident_memory_bytes_max
                .expect("automatic disk residency active");
            let expected_cdc_cap = runtime.cdc_kv_payload_budget_bytes();
            assert_eq!(expected_cdc_cap, 512 * 1024);

            let _ = crate::storage::unified::store::take_republished_collections();
            for i in 0..total_keys {
                let sql = format!("KV PUT bench_kv.k{i:06} = '{payload_v1}'");
                runtime.execute_query(&sql).expect("kv put");
            }

            // Overwrite 3,000 cold keys and delete 500 cold keys.
            let _ = crate::storage::unified::store::take_republished_collections();
            for i in 0..3_000usize {
                let sql = format!("KV PUT bench_kv.k{i:06} = '{payload_v2}'");
                runtime.execute_query(&sql).expect("kv overwrite");
            }
            for i in 3_000..3_500usize {
                let sql = format!("KV DELETE bench_kv.k{i:06}");
                runtime.execute_query(&sql).expect("kv delete");
            }
            // Exercise INCR and CAS on cold-backed KV collection.
            runtime
                .execute_query("KV PUT bench_kv.counter = 10")
                .expect("seed counter");
            runtime
                .execute_query("KV INCR bench_kv.counter BY 5")
                .expect("incr counter");
            let cas = runtime
                .execute_query("KV CAS bench_kv.counter EXPECT 15 SET 42")
                .expect("cas counter");
            assert_eq!(cas.result.records[0].get("ok"), Some(&Value::Boolean(true)));

            let repub_ovr = crate::storage::unified::store::take_republished_collections();
            assert!(
                repub_ovr.iter().all(|entry| !entry.starts_with("bench_kv:")),
                "cold KV overwrites/deletes must use sparse cold deltas without full republish: {repub_ovr:?}"
            );

            runtime.refresh_memory_accounting();
            let acc = runtime.memory_accounting();
            let seg = acc.used_bytes(crate::storage::memory_pools::MemoryPool::SegmentArena);
            let total_used = acc.total_used_bytes();
            let cdc_bytes = runtime.inner.cdc.kv_payload_bytes();
            let plan_cache_size = runtime.inner.query_cache.read().stats().size;
            let mgr = store.get_collection("bench_kv").expect("bench_kv");

            assert!(mgr.has_backing(), "KV collection must page to disk");
            assert_eq!(mgr.count(), total_keys - 500 + 1);
            assert!(
                seg <= resident_max,
                "SegmentArena {seg} exceeded resident_max {resident_max}"
            );
            assert!(
                total_used <= budget,
                "total_used {total_used} exceeded budget {budget}"
            );
            assert!(
                cdc_bytes <= expected_cdc_cap,
                "CdcBuffer KV payload bytes {cdc_bytes} exceeded cap {expected_cdc_cap}"
            );
            assert_eq!(plan_cache_size, 0, "KV commands must not pollute PlanCache");

            // Verify live reads across untouched, overwritten, deleted, and CAS keys.
            let ops = super::KvAtomicOps::new(&runtime);
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "k000042").unwrap(),
                Some(Value::text(payload_v2.clone()))
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "k003123").unwrap(),
                None
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "k009999").unwrap(),
                Some(Value::text(payload_v1.clone()))
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "counter").unwrap(),
                Some(Value::Integer(42))
            );
            runtime.checkpoint().expect("final checkpoint");
        }

        // Cold reopen verification.
        {
            let reopened = RedDBRuntime::with_options(options()).expect("reopen");
            let ops = super::KvAtomicOps::new(&reopened);
            assert!(reopened
                .db()
                .store()
                .get_collection("bench_kv")
                .expect("bench_kv")
                .has_backing());
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "k000042").unwrap(),
                Some(Value::text(payload_v2))
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "k003123").unwrap(),
                None
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "k009999").unwrap(),
                Some(Value::text(payload_v1))
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "bench_kv", "counter").unwrap(),
                Some(Value::Integer(42))
            );
        }
    }

    #[test]
    fn b46_kv_gt_ram_json_and_tags_bound_plan_cache_cdc_and_tag_index() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("kv_gt_ram_tags.rdb");
        let budget = 32 * 1024 * 1024u64;
        let options = || {
            let mut opts = RedDBOptions::persistent(&path)
                .with_memory_budget(budget)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
            opts.group_commit.window_us_override = Some(0);
            opts
        };

        let payload = "x".repeat(4096);
        let expected_value = Value::text(format!("{{\"p\":\"{payload}\"}}"));

        {
            let runtime = RedDBRuntime::with_options(options()).expect("runtime");
            for i in 0..3_200usize {
                let shard = i % 16;
                let sql = format!(
                    "KV PUT tagged_kv.k{i:06} = '{{\"p\":\"{payload}\"}}' EXPIRE 10m TAGS [env:prod, shard:s{shard}]"
                );
                runtime.execute_query(&sql).expect("kv json+tag put");
            }
            let store = runtime.db().store();
            assert!(
                store
                    .get_collection("tagged_kv")
                    .expect("tagged_kv")
                    .has_backing(),
                "tagged KV collection must page to disk under pressure"
            );
            assert_eq!(
                runtime.inner.query_cache.read().stats().size,
                0,
                "JSON/tagged KV PUT must not retain copies in PlanCache"
            );
            assert!(
                runtime.inner.kv_tag_index.is_empty(),
                "disk-backed bounded KV collection must shed resident kv_tag_index entries"
            );
            assert!(
                runtime.inner.cdc.kv_payload_bytes() <= runtime.cdc_kv_payload_budget_bytes(),
                "CdcBuffer KV payload bytes must stay within budget"
            );

            // Authoritative cold tag reads and tag invalidation still work via persisted metadata.
            let ops = super::KvAtomicOps::new(&runtime);
            let mut tags = ops.try_tags_for_key("tagged_kv", "k000005").expect("tags");
            tags.sort();
            assert_eq!(tags, vec!["env:prod", "shard:s5"]);
            assert_eq!(
                ops.get(CollectionModel::KV, "tagged_kv", "k000005")
                    .unwrap(),
                Some(expected_value.clone())
            );
            let removed = ops
                .invalidate_tags("tagged_kv", &["shard:s5".to_string()])
                .expect("invalidate tag");
            assert_eq!(removed, 3_200 / 16);
            assert_eq!(
                ops.get(CollectionModel::KV, "tagged_kv", "k000005")
                    .unwrap(),
                None
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "tagged_kv", "k000006")
                    .unwrap(),
                Some(expected_value.clone())
            );
            runtime.checkpoint().expect("checkpoint");
        }

        // Cold reopen preserves remaining keys & authoritative metadata tags.
        {
            let reopened = RedDBRuntime::with_options(options()).expect("reopen");
            let ops = super::KvAtomicOps::new(&reopened);
            assert_eq!(
                ops.get(CollectionModel::KV, "tagged_kv", "k000005")
                    .unwrap(),
                None
            );
            assert_eq!(
                ops.get(CollectionModel::KV, "tagged_kv", "k000006")
                    .unwrap(),
                Some(expected_value)
            );
            let mut tags = ops.try_tags_for_key("tagged_kv", "k000006").expect("tags");
            tags.sort();
            assert_eq!(tags, vec!["env:prod", "shard:s6"]);
        }
    }

    #[test]
    fn b46b_kv_gt_ram_txn_batch_insert_pages_under_memory_cap() {
        fn incompressible_hex_8k(seed: usize) -> String {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut x = (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
            let mut out = String::with_capacity(8192);
            for _ in 0..512 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let mut v = x;
                for _ in 0..16 {
                    out.push(HEX[(v & 0xF) as usize] as char);
                    v >>= 4;
                }
            }
            out
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("kv_gt_ram_txn.rdb");
        // 64 MiB budget (resident_max = 25.6 MiB, threshold = 19.2 MiB):
        // 128 batches x 64 keys x 8 KiB = 64 MiB raw (> 2.5x resident_max, 1x full budget)
        // Mirrors the exact BEGIN -> INSERT INTO bench_kv KV (64 x 8 KiB) -> COMMIT shape.
        let budget = 64 * 1024 * 1024u64;
        let mut opts = RedDBOptions::persistent(&path)
            .with_memory_budget(budget)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        opts.group_commit.window_us_override = Some(0);
        let mut runtime = RedDBRuntime::with_options(opts.clone()).expect("runtime");
        // Stop background maintenance/pressure threads so the test proves
        // foreground transaction-boundary (`COMMIT`/`BEGIN`) residency eviction
        // works strictly without relying on the 5 s `AllocatorPressure` timer.
        runtime.stop_background_tasks_for_test();
        let store = runtime.db().store();
        assert!(store.is_paged());
        let resident_max = store
            .config()
            .resident_memory_bytes_max
            .expect("automatic disk residency active");

        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        runtime
            .execute_query("CREATE KV IF NOT EXISTS bench_kv")
            .expect("create kv");

        let batches = 128usize;
        let batch_size = 64usize;
        let mut peak_segment_bytes = 0u64;
        let mut peak_live_segment_bytes = 0u64;
        let mut peak_total_bytes = 0u64;
        let mut plan_cache_after_batch0 = 0usize;
        let mut sql = String::with_capacity(batch_size * 8300 + 128);
        for batch in 0..batches {
            runtime.execute_query("BEGIN").expect("begin");
            sql.clear();
            sql.push_str("INSERT INTO bench_kv KV (key, value) VALUES ");
            for j in 0..batch_size {
                if j > 0 {
                    sql.push(',');
                }
                let id = batch * batch_size + j + 1;
                let val = incompressible_hex_8k(id);
                use std::fmt::Write as _;
                let _ = write!(&mut sql, "('g_{id:06}','{val}')");
            }
            runtime
                .execute_query(&sql)
                .unwrap_or_else(|err| panic!("batch {batch} insert failed: {err}"));
            runtime.execute_query("COMMIT").expect("commit");
            if batch == 0 {
                plan_cache_after_batch0 = runtime.inner.query_cache.read().stats().size;
            }

            let live_seg = store.segment_memory_bytes();
            let acc = runtime.memory_accounting();
            let seg = acc.used_bytes(crate::storage::memory_pools::MemoryPool::SegmentArena);
            let page = acc.used_bytes(crate::storage::memory_pools::MemoryPool::PageCache);
            let total = acc.total_used_bytes();
            peak_segment_bytes = peak_segment_bytes.max(seg);
            peak_live_segment_bytes = peak_live_segment_bytes.max(live_seg);
            peak_total_bytes = peak_total_bytes.max(total);
            if (batch + 1) % 32 == 0 || batch + 1 == batches {
                let backed = store
                    .get_collection("bench_kv")
                    .is_some_and(|m| m.has_backing());
                eprintln!(
                    "b46b batch={} keys={} backed={} live_seg_mib={:.2} seg_mib={:.2} page_mib={:.2} total_mib={:.2} resident_max_mib={:.2} plan_cache={}",
                    batch + 1,
                    (batch + 1) * batch_size,
                    backed,
                    live_seg as f64 / (1024.0 * 1024.0),
                    seg as f64 / (1024.0 * 1024.0),
                    page as f64 / (1024.0 * 1024.0),
                    total as f64 / (1024.0 * 1024.0),
                    resident_max as f64 / (1024.0 * 1024.0),
                    runtime.inner.query_cache.read().stats().size,
                );
            }
        }

        let mgr = store.get_collection("bench_kv").expect("bench_kv");
        assert!(
            mgr.has_backing(),
            "KV collection loaded via BEGIN/INSERT/COMMIT must page to disk before blowing SegmentArena (peak_live_segment_bytes={peak_live_segment_bytes}, peak_segment_bytes={peak_segment_bytes}, resident_max={resident_max})"
        );
        assert!(
            peak_live_segment_bytes <= resident_max,
            "live SegmentArena peak {peak_live_segment_bytes} exceeded resident_max {resident_max}"
        );
        assert!(
            peak_segment_bytes <= resident_max,
            "SegmentArena peak {peak_segment_bytes} exceeded resident_max {resident_max}"
        );
        assert!(
            peak_total_bytes <= budget,
            "total_used peak {peak_total_bytes} exceeded budget {budget}"
        );
        // Only the 4 tiny control statements (`SET CONFIG`, `CREATE KV`, `BEGIN`,
        // `COMMIT`) may enter the plan cache; zero oversized bulk INSERTs may grow it.
        let plan_cache_final = runtime.inner.query_cache.read().stats().size;
        assert!(
            plan_cache_final <= 4 && plan_cache_final == plan_cache_after_batch0,
            "plan cache grew across bulk KV inserts: after_batch0={plan_cache_after_batch0}, final={plan_cache_final}"
        );

        // Verify both early (paged-out) and late (overlay/paged) keys read back
        // intact live AND after cold reopen, with a clean pager scrub.
        for sample_id in [1usize, 1024, 4096, batches * batch_size] {
            let key = format!("g_{sample_id:06}");
            let expected = Value::text(incompressible_hex_8k(sample_id));
            let actual = runtime
                .get_kv("bench_kv", &key)
                .expect("live get_kv")
                .expect("key present live")
                .0;
            assert_eq!(actual, expected, "live mismatch for {key}");
        }

        drop(mgr);
        drop(store);
        runtime.checkpoint().expect("final checkpoint");
        runtime.graceful_shutdown(true).expect("graceful shutdown");
        drop(runtime);

        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub paged");
        assert!(
            scrub.trees.findings.is_empty(),
            "scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        let reopened = RedDBRuntime::with_options(opts).expect("reopen runtime");
        for sample_id in [1usize, 1024, 4096, batches * batch_size] {
            let key = format!("g_{sample_id:06}");
            let expected = Value::text(incompressible_hex_8k(sample_id));
            let actual = reopened
                .get_kv("bench_kv", &key)
                .expect("reopened get_kv")
                .expect("key present after reopen")
                .0;
            assert_eq!(actual, expected, "reopened mismatch for {key}");
        }
        reopened.graceful_shutdown(true).expect("reopened shutdown");
    }

    #[test]
    fn b67_kv_expire_1s_anchors_exact_ms_and_never_expires_early() {
        use super::current_unix_ms_u64;

        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("CREATE KV exact_ttl")
            .expect("create kv");

        let before_ms = current_unix_ms_u64();
        runtime
            .execute_query("KV PUT exact_ttl.k1 = 'live_val' EXPIRE 1s")
            .expect("put 1s ttl");
        let after_ms = current_unix_ms_u64();

        let store = runtime.db().store();
        let manager = store.get_collection("exact_ttl").expect("manager");
        let entries = manager.metadata_expiry_entries();
        assert_eq!(entries.len(), 1);
        let (deadline_ms, id) = entries[0];
        assert!(
            deadline_ms >= before_ms.saturating_add(1_000)
                && deadline_ms <= after_ms.saturating_add(1_000),
            "KV EXPIRE 1s deadline {deadline_ms} must be anchored in exact ms [{}, {}]",
            before_ms.saturating_add(1_000),
            after_ms.saturating_add(1_000)
        );
        let entity = manager.get(id).expect("entity");
        assert!(
            !runtime
                .db()
                .try_entity_expired_at("exact_ttl", &entity, before_ms.saturating_add(58))
                .expect("check 58ms"),
            "1s TTL must never expire at 58 ms"
        );
        assert!(
            !runtime
                .db()
                .try_entity_expired_at("exact_ttl", &entity, before_ms.saturating_add(500))
                .expect("check 500ms"),
            "1s TTL must never expire at 500 ms"
        );
        assert!(
            runtime
                .db()
                .try_entity_expired_at("exact_ttl", &entity, after_ms.saturating_add(1_000))
                .expect("check 1000ms"),
            "1s TTL must expire once 1000 ms has elapsed"
        );

        // Immediately after write (well inside 1s), all four read surfaces agree it is live.
        assert_eq!(
            runtime
                .get_kv("exact_ttl", "k1")
                .expect("get_kv")
                .map(|(v, _)| v),
            Some(Value::text("live_val"))
        );
        assert_eq!(
            runtime
                .execute_query("KV LIST exact_ttl")
                .expect("kv list")
                .result
                .records
                .len(),
            1
        );
        let sql_rows = runtime
            .execute_query("SELECT key, value FROM exact_ttl")
            .expect("sql select")
            .result
            .records;
        assert_eq!(sql_rows.len(), 1);
        assert_eq!(sql_rows[0].get("key"), Some(&Value::text("k1")));
    }

    #[test]
    fn b67_kv_list_limit_1_as_json_and_sql_select_exclude_expired_without_sweeper() {
        use super::{current_unix_ms_u64, Metadata, MetadataValue};
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b67_list.rdb");
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_memory_budget(128 * 1024 * 1024),
        )
        .expect("persistent runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("CREATE KV bench_kv")
            .expect("create kv");

        let now_ms = current_unix_ms_u64();
        let expired_ms = now_ms.saturating_sub(2_000);
        let store = runtime.db().store();

        // Seed 80 expired keys (`ttl_000`..`ttl_079`, exceeding the 64-key refill
        // window) ahead of one permanent key (`ttl_z`).
        for i in 0..80usize {
            let key = format!("ttl_{i:03}");
            runtime
                .execute_query(&format!("KV PUT bench_kv.{key} = 'gone_{i}'"))
                .expect("put expired");
            let (_, id) = runtime
                .get_kv("bench_kv", &key)
                .expect("get seeded")
                .expect("present");
            let mut meta = Metadata::new();
            meta.set("_ttl_ms", MetadataValue::Int(1_000));
            meta.set("_expires_at", MetadataValue::Timestamp(expired_ms));
            store
                .set_metadata("bench_kv", id, meta)
                .expect("stamp expired");
        }
        runtime
            .execute_query("KV PUT bench_kv.ttl_z = 'keep'")
            .expect("put permanent");

        let assert_all_surfaces_only_ttl_z = |rt: &RedDBRuntime, label: &str| {
            assert_eq!(
                rt.get_kv("bench_kv", "ttl_000").expect("get exp"),
                None,
                "{label}: KV GET must hide expired key"
            );
            assert_eq!(
                rt.get_kv("bench_kv", "ttl_z")
                    .expect("get live")
                    .map(|(v, _)| v),
                Some(Value::text("keep")),
                "{label}: KV GET must return permanent ttl_z"
            );

            let list_all = rt
                .execute_query("KV LIST bench_kv PREFIX ttl_")
                .expect("kv list all")
                .result
                .records;
            assert_eq!(
                list_all.len(),
                1,
                "{label}: KV LIST PREFIX must return only ttl_z, got {}",
                list_all.len()
            );
            assert_eq!(list_all[0].get("key"), Some(&Value::text("ttl_z")));

            let list_limit1 = rt
                .execute_query("KV LIST bench_kv PREFIX ttl_ LIMIT 1")
                .expect("kv list limit 1")
                .result
                .records;
            assert_eq!(
                list_limit1.len(),
                1,
                "{label}: KV LIST LIMIT 1 must refill past expired keys and return ttl_z"
            );
            assert_eq!(list_limit1[0].get("key"), Some(&Value::text("ttl_z")));

            let list_json = rt
                .execute_query("KV LIST bench_kv PREFIX ttl_ AS JSON")
                .expect("kv list as json")
                .result
                .records;
            assert_eq!(list_json.len(), 1);
            let json_val = list_json[0]
                .get("json")
                .or_else(|| list_json[0].get("value"))
                .expect("json column")
                .to_json();
            let obj = json_val.as_object().expect("json object");
            assert_eq!(
                obj.len(),
                1,
                "{label}: KV LIST AS JSON must contain only live key, got {obj:?}"
            );
            assert_eq!(obj.get("z").and_then(|v| v.as_str()), Some("keep"));

            let sql_rows = rt
                .execute_query("SELECT key, value FROM bench_kv ORDER BY key")
                .expect("sql select")
                .result
                .records;
            assert_eq!(
                sql_rows.len(),
                1,
                "{label}: SQL SELECT over KV must match KV LIST and hide expired keys"
            );
            assert_eq!(sql_rows[0].get("key"), Some(&Value::text("ttl_z")));
            assert_eq!(sql_rows[0].get("value"), Some(&Value::text("keep")));
        };

        // 1. Resident path (no sweeper).
        assert_all_surfaces_only_ttl_z(&runtime, "resident");

        // 2. Backed paged path (no sweeper).
        store.persist().expect("persist");
        let manager = store.get_collection("bench_kv").expect("manager");
        let root = store.collection_root_page("bench_kv").expect("root");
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
        assert_all_surfaces_only_ttl_z(&runtime, "backed");

        // 3. Rewriting an expired key before sweeper deletes the old row exposes
        // the new live value across KV GET, KV LIST, and SQL SELECT.
        runtime
            .execute_query("KV PUT bench_kv.ttl_000 = 'reborn'")
            .expect("rewrite expired");
        assert_eq!(
            runtime
                .get_kv("bench_kv", "ttl_000")
                .expect("get reborn")
                .map(|(v, _)| v),
            Some(Value::text("reborn"))
        );
        let list_after_reborn = runtime
            .execute_query("KV LIST bench_kv PREFIX ttl_ LIMIT 1")
            .expect("list reborn limit 1")
            .result
            .records;
        assert_eq!(list_after_reborn.len(), 1);
        assert_eq!(
            list_after_reborn[0].get("key"),
            Some(&Value::text("ttl_000"))
        );
        assert_eq!(
            list_after_reborn[0].get("value"),
            Some(&Value::text("reborn"))
        );
    }

    #[test]
    fn b67_kv_legacy_relative_ttl_and_explicit_renewal_preserved() {
        use super::{kv_stored_ttl_ms, Metadata, MetadataValue};

        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("CREATE KV renew_kv")
            .expect("create kv");

        // 1. Explicit TTL renewal via KV INCR preserves `_ttl_ms` AND re-anchors
        // authoritative millisecond `_expires_at`.
        runtime
            .execute_query("KV PUT renew_kv.ctr = 1 EXPIRE 2s")
            .expect("put counter with 2s ttl");
        let (_, id1) = runtime
            .get_kv("renew_kv", "ctr")
            .expect("get ctr")
            .expect("ctr present");
        let store = runtime.db().store();
        let meta1 = store
            .try_get_metadata("renew_kv", id1, usize::MAX)
            .expect("meta1")
            .expect("has meta1");
        let exp1 = match meta1.get("_expires_at") {
            Some(MetadataValue::Timestamp(ms)) => *ms,
            other => panic!("expected Timestamp _expires_at, got {other:?}"),
        };
        assert_eq!(kv_stored_ttl_ms(&meta1), Some(2_000));

        std::thread::sleep(std::time::Duration::from_millis(25));
        runtime
            .execute_query("KV INCR renew_kv.ctr BY 1")
            .expect("incr counter");
        let (val2, id2) = runtime
            .get_kv("renew_kv", "ctr")
            .expect("get ctr 2")
            .expect("ctr present 2");
        assert_eq!(val2, Value::Integer(2));
        let meta2 = store
            .try_get_metadata("renew_kv", id2, usize::MAX)
            .expect("meta2")
            .expect("has meta2");
        let exp2 = match meta2.get("_expires_at") {
            Some(MetadataValue::Timestamp(ms)) => *ms,
            other => panic!("expected Timestamp _expires_at after INCR, got {other:?}"),
        };
        assert_eq!(kv_stored_ttl_ms(&meta2), Some(2_000));
        assert!(
            exp2 >= exp1.saturating_add(15),
            "renewal must advance authoritative _expires_at ({exp1} -> {exp2})"
        );

        // 2. Legacy row carrying only `_ttl_ms` (without `_expires_at`) still
        // expires cleanly on read via `created_at * 1000 + _ttl_ms`.
        runtime
            .execute_query("KV PUT renew_kv.legacy = 'old'")
            .expect("put legacy");
        let (_, legacy_id) = runtime
            .get_kv("renew_kv", "legacy")
            .expect("get legacy")
            .expect("legacy present");
        let mut legacy_meta = Metadata::new();
        legacy_meta.set("_ttl_ms", MetadataValue::Int(0));
        store
            .set_metadata("renew_kv", legacy_id, legacy_meta)
            .expect("set legacy meta");
        assert_eq!(
            runtime
                .get_kv("renew_kv", "legacy")
                .expect("get expired legacy"),
            None,
            "legacy _ttl_ms-only row without _expires_at must still expire on KV GET"
        );
        let listed = runtime
            .execute_query("KV LIST renew_kv PREFIX legacy")
            .expect("list legacy")
            .result
            .records;
        assert!(
            listed.is_empty(),
            "legacy _ttl_ms-only row without _expires_at must still expire on KV LIST"
        );
    }

    fn b83_kv_get_value(runtime: &RedDBRuntime, collection: &str, key: &str) -> Value {
        let res = runtime
            .execute_query(&format!("KV GET {collection}.{key}"))
            .expect("kv get");
        res.result.records[0]
            .get("value")
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn b83_kv_list_pairs(runtime: &RedDBRuntime, collection: &str) -> Vec<(String, Value)> {
        let res = runtime
            .execute_query(&format!("KV LIST {collection}"))
            .expect("kv list");
        let mut pairs: Vec<(String, Value)> = res
            .result
            .records
            .iter()
            .map(|r| {
                let k = match r.get("key") {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("expected text key in KV LIST, got {other:?}"),
                };
                let v = r.get("value").cloned().unwrap_or(Value::Null);
                (k, v)
            })
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        pairs
    }

    fn b83_sql_select_pairs(runtime: &RedDBRuntime, collection: &str) -> Vec<(String, Value)> {
        let res = runtime
            .execute_query(&format!("SELECT key, value FROM {collection} ORDER BY key"))
            .expect("sql select kv");
        res.result
            .records
            .iter()
            .map(|r| {
                let k = match r.get("key") {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("expected text key in SELECT, got {other:?}"),
                };
                let v = r.get("value").cloned().unwrap_or(Value::Null);
                (k, v)
            })
            .collect()
    }

    fn b83_kv_expires_at_ms(runtime: &RedDBRuntime, collection: &str, key: &str) -> Option<u64> {
        let (_, id) = runtime.get_kv(collection, key).expect("get_kv")?;
        let meta = runtime
            .db()
            .store()
            .try_get_metadata(collection, id, usize::MAX)
            .expect("try_get_metadata")?;
        match meta.get("_expires_at") {
            Some(crate::storage::unified::MetadataValue::Timestamp(ms)) => Some(*ms),
            _ => None,
        }
    }

    #[test]
    fn b83_mixed_sql_and_kv_rollback_restores_old_key_and_survives_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("b83_mixed.rdb"))
            .with_memory_budget(128 * 1024 * 1024);

        let orig_expires_at = {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query("CREATE TABLE tx_control (id INT PRIMARY KEY)")
                .expect("create table");
            rt.execute_query("CREATE KV scratch").expect("create kv");
            rt.execute_query("KV PUT scratch.old_key = 'before' EXPIRE 600 s TAGS ['orig']")
                .expect("seed old_key");
            let orig_exp =
                b83_kv_expires_at_ms(&rt, "scratch", "old_key").expect("old_key has _expires_at");
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::text("before")
            );

            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("INSERT INTO tx_control (id) VALUES (101)")
                .expect("insert sql");
            rt.execute_query("KV PUT scratch.new_key = 'temp' TAGS ['temp_tag']")
                .expect("put new_key");
            rt.execute_query("KV PUT scratch.old_key = 'changed' EXPIRE 3600 s TAGS ['mut_tag']")
                .expect("overwrite old_key");

            // Read-your-writes inside open txn must agree across SQL, KV GET, KV LIST, SELECT.
            assert_eq!(
                rt.execute_query("SELECT id FROM tx_control WHERE id = 101")
                    .expect("sql in tx")
                    .result
                    .records
                    .len(),
                1
            );
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "new_key"),
                Value::text("temp")
            );
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::text("changed")
            );
            let expected_in_tx = vec![
                ("new_key".to_string(), Value::text("temp")),
                ("old_key".to_string(), Value::text("changed")),
            ];
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected_in_tx);
            assert_eq!(b83_sql_select_pairs(&rt, "scratch"), expected_in_tx);

            rt.execute_query("ROLLBACK").expect("rollback");

            // Immediately after ROLLBACK: SQL row 101 gone, new_key Null, old_key restored with exact TTL & tags.
            assert_eq!(
                rt.execute_query("SELECT id FROM tx_control WHERE id = 101")
                    .expect("sql after rollback")
                    .result
                    .records
                    .len(),
                0
            );
            assert_eq!(b83_kv_get_value(&rt, "scratch", "new_key"), Value::Null);
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::text("before")
            );
            let expected_after = vec![("old_key".to_string(), Value::text("before"))];
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected_after);
            assert_eq!(b83_sql_select_pairs(&rt, "scratch"), expected_after);
            assert_eq!(
                b83_kv_expires_at_ms(&rt, "scratch", "old_key"),
                Some(orig_exp),
                "rollback must preserve exact original _expires_at ms deadline"
            );
            let ops = super::KvAtomicOps::new(&rt);
            assert_eq!(
                ops.try_tags_for_key("scratch", "old_key").expect("tags"),
                vec!["orig".to_string()]
            );
            orig_exp
        };

        // Close + reopen: previously committed old_key & exact TTL must survive; new_key & SQL 101 stay absent!
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            reopened
                .execute_query("SELECT id FROM tx_control WHERE id = 101")
                .expect("sql reopened")
                .result
                .records
                .len(),
            0
        );
        assert_eq!(
            b83_kv_get_value(&reopened, "scratch", "new_key"),
            Value::Null
        );
        assert_eq!(
            b83_kv_get_value(&reopened, "scratch", "old_key"),
            Value::text("before")
        );
        let expected_reopened = vec![("old_key".to_string(), Value::text("before"))];
        assert_eq!(b83_kv_list_pairs(&reopened, "scratch"), expected_reopened);
        assert_eq!(
            b83_sql_select_pairs(&reopened, "scratch"),
            expected_reopened
        );
        assert_eq!(
            b83_kv_expires_at_ms(&reopened, "scratch", "old_key"),
            Some(orig_expires_at)
        );
    }

    #[test]
    fn b83_kv_only_put_del_incr_cas_ttl_savepoint_and_batch_insert_rollback_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");

        // Sub-cases 1-5: PUT, DEL, INCR, CAS, and 3600s TTL overwrite rolled back on isolated persistent `.rdb`s.
        for (label, tx_stmt) in [
            ("put", "KV PUT scratch.old_key = 17"),
            ("del", "KV DELETE scratch.old_key"),
            ("incr", "KV INCR scratch.old_key BY 7"),
            ("cas", "KV CAS scratch.old_key EXPECT 10 SET 17"),
            ("ttl_overwrite", "KV PUT scratch.old_key = 17 EXPIRE 3600 s"),
        ] {
            let options =
                crate::RedDBOptions::persistent(dir.path().join(format!("b83_{label}.rdb")))
                    .with_memory_budget(128 * 1024 * 1024);
            let orig_exp = {
                let rt = RedDBRuntime::with_options(options.clone()).expect("open");
                rt.execute_query("CREATE KV scratch").expect("create kv");
                rt.execute_query("KV PUT scratch.old_key = 10 EXPIRE 600 s")
                    .expect("seed 10");
                let exp = b83_kv_expires_at_ms(&rt, "scratch", "old_key").expect("orig exp");
                rt.execute_query("BEGIN").expect("begin");
                rt.execute_query(tx_stmt).expect(label);
                rt.execute_query("ROLLBACK").expect("rollback");
                assert_eq!(
                    b83_kv_get_value(&rt, "scratch", "old_key"),
                    Value::Integer(10),
                    "{label}: KV GET after ROLLBACK"
                );
                assert_eq!(
                    b83_kv_list_pairs(&rt, "scratch"),
                    vec![("old_key".to_string(), Value::Integer(10))],
                    "{label}: KV LIST after ROLLBACK"
                );
                assert_eq!(
                    b83_sql_select_pairs(&rt, "scratch"),
                    vec![("old_key".to_string(), Value::Integer(10))],
                    "{label}: SELECT after ROLLBACK"
                );
                assert_eq!(
                    b83_kv_expires_at_ms(&rt, "scratch", "old_key"),
                    Some(exp),
                    "{label}: exact TTL after ROLLBACK"
                );
                exp
            };
            let reopened = RedDBRuntime::with_options(options).expect("reopen");
            assert_eq!(
                b83_kv_get_value(&reopened, "scratch", "old_key"),
                Value::Integer(10),
                "{label}: KV GET after reopen"
            );
            assert_eq!(
                b83_kv_list_pairs(&reopened, "scratch"),
                vec![("old_key".to_string(), Value::Integer(10))],
                "{label}: KV LIST after reopen"
            );
            assert_eq!(
                b83_sql_select_pairs(&reopened, "scratch"),
                vec![("old_key".to_string(), Value::Integer(10))],
                "{label}: SELECT after reopen"
            );
            assert_eq!(
                b83_kv_expires_at_ms(&reopened, "scratch", "old_key"),
                Some(orig_exp),
                "{label}: exact TTL after reopen"
            );
        }

        // Sub-case 6: SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT preserves pre-savepoint new_key=33
        // while restoring post-savepoint overwritten old_key=10 and deleted del_key=55 across reopen!
        let sp_opts = crate::RedDBOptions::persistent(dir.path().join("b83_savepoint.rdb"))
            .with_memory_budget(128 * 1024 * 1024);
        {
            let rt = RedDBRuntime::with_options(sp_opts.clone()).expect("open sp");
            rt.execute_query("CREATE KV scratch").expect("create kv");
            rt.execute_query("KV PUT scratch.old_key = 10")
                .expect("seed old");
            rt.execute_query("KV PUT scratch.del_key = 55")
                .expect("seed del");
            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("KV PUT scratch.new_key = 33")
                .expect("pre-savepoint put");
            rt.execute_query("SAVEPOINT here").expect("savepoint");
            rt.execute_query("KV PUT scratch.old_key = 17")
                .expect("post-savepoint overwrite");
            rt.execute_query("KV DELETE scratch.del_key")
                .expect("post-savepoint del");
            rt.execute_query("KV PUT scratch.aborted_sp_key = 99")
                .expect("post-savepoint new");
            rt.execute_query("ROLLBACK TO SAVEPOINT here")
                .expect("rollback to savepoint");
            rt.execute_query("COMMIT").expect("commit");
            let expected = vec![
                ("del_key".to_string(), Value::Integer(55)),
                ("new_key".to_string(), Value::Integer(33)),
                ("old_key".to_string(), Value::Integer(10)),
            ];
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::Integer(10)
            );
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "del_key"),
                Value::Integer(55)
            );
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "new_key"),
                Value::Integer(33)
            );
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "aborted_sp_key"),
                Value::Null
            );
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected);
            assert_eq!(b83_sql_select_pairs(&rt, "scratch"), expected);
        }
        let sp_reopened = RedDBRuntime::with_options(sp_opts).expect("reopen sp");
        let expected_sp = vec![
            ("del_key".to_string(), Value::Integer(55)),
            ("new_key".to_string(), Value::Integer(33)),
            ("old_key".to_string(), Value::Integer(10)),
        ];
        assert_eq!(
            b83_kv_get_value(&sp_reopened, "scratch", "old_key"),
            Value::Integer(10)
        );
        assert_eq!(
            b83_kv_get_value(&sp_reopened, "scratch", "new_key"),
            Value::Integer(33)
        );
        assert_eq!(
            b83_kv_get_value(&sp_reopened, "scratch", "aborted_sp_key"),
            Value::Null
        );
        assert_eq!(b83_kv_list_pairs(&sp_reopened, "scratch"), expected_sp);
        assert_eq!(b83_sql_select_pairs(&sp_reopened, "scratch"), expected_sp);

        // Sub-cases 7-8: Batch `INSERT INTO scratch KV (key, value) VALUES (...)`
        // both overwriting an existing key AND inserting brand-new-only keys inside BEGIN..ROLLBACK.
        let batch_opts = crate::RedDBOptions::persistent(dir.path().join("b83_batch.rdb"))
            .with_memory_budget(128 * 1024 * 1024);
        {
            let rt = RedDBRuntime::with_options(batch_opts.clone()).expect("open batch");
            rt.execute_query("CREATE KV scratch").expect("create kv");
            rt.execute_query("KV PUT scratch.old_key = 10")
                .expect("seed old");

            // 7. Overwrite + new key in one batch: ZERO duplicates in-tx, exact restore on ROLLBACK.
            rt.execute_query("BEGIN").expect("begin batch overwrite");
            rt.execute_query(
                "INSERT INTO scratch KV (key, value) VALUES ('old_key', 17), ('batch_new', 23)",
            )
            .expect("batch insert overwrite");
            let expected_in_tx = vec![
                ("batch_new".to_string(), Value::Integer(23)),
                ("old_key".to_string(), Value::Integer(17)),
            ];
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::Integer(17)
            );
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "batch_new"),
                Value::Integer(23)
            );
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected_in_tx);
            assert_eq!(
                b83_sql_select_pairs(&rt, "scratch"),
                expected_in_tx,
                "SELECT inside open txn must not return duplicate old_key rows"
            );
            rt.execute_query("ROLLBACK")
                .expect("rollback batch overwrite");
            let expected_after = vec![("old_key".to_string(), Value::Integer(10))];
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::Integer(10)
            );
            assert_eq!(b83_kv_get_value(&rt, "scratch", "batch_new"), Value::Null);
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected_after);
            assert_eq!(b83_sql_select_pairs(&rt, "scratch"), expected_after);

            // 8. Brand-new-only batch INSERT inside BEGIN..ROLLBACK must NOT leak via KV GET!
            rt.execute_query("BEGIN").expect("begin batch new-only");
            rt.execute_query("INSERT INTO scratch KV (key, value) VALUES ('only_new', 99)")
                .expect("batch new-only");
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "only_new"),
                Value::Integer(99)
            );
            rt.execute_query("ROLLBACK").expect("rollback new-only");
            assert_eq!(b83_kv_get_value(&rt, "scratch", "only_new"), Value::Null);
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected_after);
            assert_eq!(b83_sql_select_pairs(&rt, "scratch"), expected_after);
        }
        let batch_reopened = RedDBRuntime::with_options(batch_opts).expect("reopen batch");
        let expected_final = vec![("old_key".to_string(), Value::Integer(10))];
        assert_eq!(
            b83_kv_get_value(&batch_reopened, "scratch", "old_key"),
            Value::Integer(10)
        );
        assert_eq!(
            b83_kv_get_value(&batch_reopened, "scratch", "batch_new"),
            Value::Null
        );
        assert_eq!(
            b83_kv_get_value(&batch_reopened, "scratch", "only_new"),
            Value::Null
        );
        assert_eq!(
            b83_kv_list_pairs(&batch_reopened, "scratch"),
            expected_final
        );
        assert_eq!(
            b83_sql_select_pairs(&batch_reopened, "scratch"),
            expected_final
        );
    }

    #[test]
    fn b83_mixed_sql_and_kv_commit_and_autocommit_controls_persist_across_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("b83_commit.rdb"))
            .with_memory_budget(128 * 1024 * 1024);

        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query("CREATE TABLE tx_control (id INT PRIMARY KEY)")
                .expect("create table");
            rt.execute_query("CREATE KV scratch").expect("create kv");
            rt.execute_query("KV PUT scratch.old_key = 'before'")
                .expect("seed old");
            rt.execute_query("KV PUT scratch.ctr = 10")
                .expect("seed ctr");
            rt.execute_query("KV PUT scratch.gone = 'bye'")
                .expect("seed gone");

            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("INSERT INTO tx_control (id) VALUES (101)")
                .expect("insert sql");
            rt.execute_query("KV PUT scratch.new_key = 'temp'")
                .expect("put new");
            rt.execute_query("KV PUT scratch.old_key = 'changed'")
                .expect("put old");
            rt.execute_query("KV INCR scratch.ctr BY 5")
                .expect("incr ctr");
            rt.execute_query("KV DELETE scratch.gone")
                .expect("del gone");
            rt.execute_query("COMMIT").expect("commit");

            // Autocommit follow-up after committed txn overwrite must also work cleanly.
            rt.execute_query("KV PUT scratch.auto_key = 'auto_val'")
                .expect("autocommit put");

            let expected = vec![
                ("auto_key".to_string(), Value::text("auto_val")),
                ("ctr".to_string(), Value::Integer(15)),
                ("new_key".to_string(), Value::text("temp")),
                ("old_key".to_string(), Value::text("changed")),
            ];
            assert_eq!(
                b83_kv_get_value(&rt, "scratch", "old_key"),
                Value::text("changed")
            );
            assert_eq!(b83_kv_get_value(&rt, "scratch", "gone"), Value::Null);
            assert_eq!(b83_kv_list_pairs(&rt, "scratch"), expected);
            assert_eq!(b83_sql_select_pairs(&rt, "scratch"), expected);
        }

        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            reopened
                .execute_query("SELECT id FROM tx_control WHERE id = 101")
                .expect("sql reopened")
                .result
                .records
                .len(),
            1
        );
        let expected = vec![
            ("auto_key".to_string(), Value::text("auto_val")),
            ("ctr".to_string(), Value::Integer(15)),
            ("new_key".to_string(), Value::text("temp")),
            ("old_key".to_string(), Value::text("changed")),
        ];
        assert_eq!(
            b83_kv_get_value(&reopened, "scratch", "old_key"),
            Value::text("changed")
        );
        assert_eq!(b83_kv_get_value(&reopened, "scratch", "gone"), Value::Null);
        assert_eq!(b83_kv_list_pairs(&reopened, "scratch"), expected);
        assert_eq!(b83_sql_select_pairs(&reopened, "scratch"), expected);
    }

    #[test]
    fn b83_concurrent_reader_isolation_during_uncommitted_kv_txn() {
        use std::sync::{Arc, Barrier};

        let rt = Arc::new(RedDBRuntime::in_memory().expect("in_memory"));
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE KV scratch").expect("create kv");
        rt.execute_query("KV PUT scratch.old_key = 'before'")
            .expect("seed old");

        let writer_ready = Arc::new(Barrier::new(2));
        let reader_done = Arc::new(Barrier::new(2));

        std::thread::scope(|s| {
            let rt_w = Arc::clone(&rt);
            let wr_w = Arc::clone(&writer_ready);
            let rd_w = Arc::clone(&reader_done);
            let writer = s.spawn(move || {
                crate::runtime::execution_context::set_current_connection_id(901);
                rt_w.execute_query("BEGIN").expect("begin");
                rt_w.execute_query("KV PUT scratch.new_key = 'temp'")
                    .expect("put new");
                rt_w.execute_query("KV PUT scratch.old_key = 'changed'")
                    .expect("put old");
                assert_eq!(
                    b83_kv_get_value(&rt_w, "scratch", "old_key"),
                    Value::text("changed")
                );
                assert_eq!(
                    b83_kv_get_value(&rt_w, "scratch", "new_key"),
                    Value::text("temp")
                );
                wr_w.wait();
                rd_w.wait();
                rt_w.execute_query("ROLLBACK").expect("rollback");
                crate::runtime::execution_context::clear_current_connection_id();
            });

            let rt_r = Arc::clone(&rt);
            let wr_r = Arc::clone(&writer_ready);
            let rd_r = Arc::clone(&reader_done);
            let reader = s.spawn(move || {
                crate::runtime::execution_context::set_current_connection_id(902);
                wr_r.wait();
                // Concurrent reader MUST see committed 'before' and MUST NOT see uncommitted 'temp' or 'changed'!
                assert_eq!(
                    b83_kv_get_value(&rt_r, "scratch", "old_key"),
                    Value::text("before")
                );
                assert_eq!(b83_kv_get_value(&rt_r, "scratch", "new_key"), Value::Null);
                let expected = vec![("old_key".to_string(), Value::text("before"))];
                assert_eq!(b83_kv_list_pairs(&rt_r, "scratch"), expected);
                assert_eq!(b83_sql_select_pairs(&rt_r, "scratch"), expected);
                rd_r.wait();
                crate::runtime::execution_context::clear_current_connection_id();
            });

            writer.join().unwrap();
            reader.join().unwrap();
        });

        assert_eq!(
            b83_kv_get_value(&rt, "scratch", "old_key"),
            Value::text("before")
        );
        assert_eq!(b83_kv_get_value(&rt, "scratch", "new_key"), Value::Null);
    }

    #[test]
    fn b83_versioned_kv_rollback_parity_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("b83_versioned.rdb"))
            .with_memory_budget(128 * 1024 * 1024);

        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query("CREATE KV vscratch").expect("create kv");
            rt.execute_query("ALTER TABLE vscratch SET VERSIONED = true")
                .expect("set versioned");
            rt.execute_query("KV PUT vscratch.old_key = 10")
                .expect("seed old");
            rt.execute_query("KV PUT vscratch.del_key = 50")
                .expect("seed del");

            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("KV PUT vscratch.new_key = 99")
                .expect("put new");
            rt.execute_query("KV INCR vscratch.old_key BY 7")
                .expect("incr old");
            rt.execute_query("KV DELETE vscratch.del_key")
                .expect("del key");
            assert_eq!(
                b83_kv_get_value(&rt, "vscratch", "old_key"),
                Value::Integer(17)
            );
            assert_eq!(b83_kv_get_value(&rt, "vscratch", "del_key"), Value::Null);
            rt.execute_query("ROLLBACK").expect("rollback");

            let expected = vec![
                ("del_key".to_string(), Value::Integer(50)),
                ("old_key".to_string(), Value::Integer(10)),
            ];
            assert_eq!(
                b83_kv_get_value(&rt, "vscratch", "old_key"),
                Value::Integer(10)
            );
            assert_eq!(
                b83_kv_get_value(&rt, "vscratch", "del_key"),
                Value::Integer(50)
            );
            assert_eq!(b83_kv_get_value(&rt, "vscratch", "new_key"), Value::Null);
            assert_eq!(b83_kv_list_pairs(&rt, "vscratch"), expected);
            assert_eq!(b83_sql_select_pairs(&rt, "vscratch"), expected);
        }

        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        let expected = vec![
            ("del_key".to_string(), Value::Integer(50)),
            ("old_key".to_string(), Value::Integer(10)),
        ];
        assert_eq!(
            b83_kv_get_value(&reopened, "vscratch", "old_key"),
            Value::Integer(10)
        );
        assert_eq!(
            b83_kv_get_value(&reopened, "vscratch", "del_key"),
            Value::Integer(50)
        );
        assert_eq!(
            b83_kv_get_value(&reopened, "vscratch", "new_key"),
            Value::Null
        );
        assert_eq!(b83_kv_list_pairs(&reopened, "vscratch"), expected);
        assert_eq!(b83_sql_select_pairs(&reopened, "vscratch"), expected);
    }
}

/// Under bounded disk residency, once a KV collection has paged backing on
/// disk its authoritative tags are read directly from persisted entity metadata
/// (`try_tags_for_key`, `invalidate_tags`). Skipping the resident tag mirror
/// keeps tagged `>RAM` KV workloads from leaking unbounded keys (`B-46`).
pub(super) fn kv_tag_index_shed_for_backed(
    store: &crate::storage::UnifiedStore,
    collection: &str,
) -> bool {
    store.config().resident_memory_bytes_max.is_some()
        && store
            .get_collection(collection)
            .is_some_and(|manager| manager.has_backing())
}

/// Restore `kv_tag_index` for a revived KV entity after transaction rollback
/// or savepoint rollback (`B-83`).
pub(super) fn restore_kv_tag_index_for_entity(
    runtime: &RedDBRuntime,
    store: &crate::storage::UnifiedStore,
    collection: &str,
    entity: &crate::storage::UnifiedEntity,
) {
    if kv_tag_index_shed_for_backed(store, collection) {
        return;
    }
    if !runtime
        .db()
        .collection_contract_arc(collection)
        .is_some_and(|c| c.declared_model == CollectionModel::KV)
    {
        return;
    }
    let Some(Value::Text(key)) = entity.data.as_row().and_then(|row| row.get_field("key")) else {
        return;
    };
    let tags: Vec<String> = store
        .try_get_metadata(collection, entity.id, usize::MAX)
        .ok()
        .flatten()
        .and_then(|meta| match meta.get("_kv_tags") {
            Some(MetadataValue::Array(items)) => Some(
                items
                    .iter()
                    .filter_map(|item| match item {
                        MetadataValue::String(s) => Some(s.clone()),
                        _ => None,
                    })
                    .collect(),
            ),
            _ => None,
        })
        .unwrap_or_default();
    runtime
        .inner
        .kv_tag_index
        .replace(collection, key, entity.id, &tags);
}

fn vault_value_aad(collection: &str, tenant: Option<&str>) -> String {
    match tenant {
        Some(tenant) => format!("reddb.vault.{collection}.tenant/{}", hex::encode(tenant)),
        None => format!("reddb.vault.{collection}"),
    }
}

fn vault_watch_in_scope(
    event: &crate::replication::cdc::KvWatchEvent,
    tenant: Option<&str>,
) -> bool {
    let stored_tenant = event
        .after
        .as_ref()
        .or(event.before.as_ref())
        .and_then(|metadata| metadata.get("tenant"))
        .and_then(|value| value.as_str());
    stored_tenant == tenant
}
