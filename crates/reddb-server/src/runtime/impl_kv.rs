//! KV DSL command execution and KvAtomicOps module.
//!
//! Handles `KV PUT key = value [EXPIRE n] [TAGS [...]] [IF NOT EXISTS]`,
//! `KV GET key`, and `KV DELETE key`.

use crate::application::ports::RuntimeEntityPort;
use crate::catalog::CollectionModel;
use crate::storage::unified::{Metadata, MetadataValue};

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
        crate::catalog::CollectionModel::Kv => "kv",
        crate::catalog::CollectionModel::Vault => "vault",
        crate::catalog::CollectionModel::Config => "config",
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
    reject_query_if!(is_red_config_name(collection), "permission denied: red.config is not a KV collection; use SET CONFIG, SHOW CONFIG or the /config API");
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
            crate::catalog::CollectionModel::Kv,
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
            crate::catalog::CollectionModel::Kv,
            collection,
            key,
            value,
            ttl_ms,
            tags,
            if_not_exists,
            metadata,
        )
    }

    fn vault_lock_key(&self, key: &str) -> String {
        format!("vault/{}/{}", self.tenant.as_deref().unwrap_or(""), key)
    }

    fn acquire_version_xid(&self) -> u64 {
        self.runtime.current_xid().unwrap_or_else(|| {
            let mgr = self.runtime.snapshot_manager();
            let xid = mgr.begin();
            mgr.commit(xid);
            xid
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn write_kv_replacement_unlocked(
        &self,
        model: CollectionModel,
        collection: &str,
        key: &str,
        existing: Option<&(Value, crate::storage::EntityId)>,
        new_value: Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        id_only_create: bool,
        versioned: bool,
    ) -> RedDBResult<()> {
        if versioned {
            self.set_with_tags_and_metadata_unlocked(
                model,
                collection,
                key,
                new_value,
                ttl_ms,
                tags,
                false,
                Vec::new(),
            )?;
        } else {
            self.replace_non_versioned_kv_unlocked(
                collection,
                key,
                existing,
                new_value,
                ttl_ms,
                tags,
                id_only_create,
            )?;
        }
        Ok(())
    }

    fn with_vault_write_lock<T>(
        &self,
        collection: &str,
        key: &str,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let lock_key = self.vault_lock_key(key);
        let lock = self.runtime.inner.rmw_locks.lock_for(collection, &lock_key);
        let _guard = lock.lock();
        let vault_store = self.runtime.inner.db.snapshot().store();
        let _vault_guard = vault_store.vault_publication_lock.lock();
        let _snapshot_guard = super::execution_context::CurrentSnapshotGuard::install(
            self.runtime.vault_write_snapshot()?,
        );
        f()
    }

    fn decode_vault_record(
        &self,
        entity: crate::storage::UnifiedEntity,
        metadata: Option<Metadata>,
    ) -> Option<VaultEntry> {
        let crate::storage::EntityData::Row(row) = entity.data else {
            return None;
        };
        if !self.vault_row_in_scope(&row) {
            return None;
        }
        let version =
            super::keyed_spine::row_version_owned(entity.id, row, entity.sequence_id as i64)?;
        Some(VaultEntry::from_keyed_row(
            version,
            metadata.unwrap_or_default(),
            entity.created_at,
            entity.updated_at,
            entity.sequence_id,
            self.tenant.clone(),
        ))
    }

    fn replace_non_versioned_kv_unlocked(
        &self,
        collection: &str,
        key: &str,
        existing: Option<&(Value, crate::storage::EntityId)>,
        new_value: Value,
        ttl_ms: Option<u64>,
        tags: &[String],
        id_only_create: bool,
    ) -> RedDBResult<crate::storage::EntityId> {
        let atomic = super::kv_write::atomic_available(self.runtime, collection)?;
        let previous = atomic.then(|| existing.map(|(_, id)| *id)).flatten();
        if !atomic {
            if let Some((_, id)) = existing {
                self.delete_existing_for_replace_unlocked(collection, *id)?;
            }
        }
        let mut meta_vec: Vec<(String, MetadataValue)> = ttl_metadata(ttl_ms)
            .map(|m| m.fields.into_iter().collect())
            .unwrap_or_default();
        if let Some(tags_metadata) = kv_tags_metadata(tags) {
            meta_vec.push(tags_metadata);
        }
        let after_json = Some(Value::to_json(&new_value));
        let input = crate::application::entity::CreateKvInput {
            collection: collection.to_string(),
            key: key.to_string(),
            value: new_value,
            metadata: meta_vec,
        };
        let id = if id_only_create {
            super::kv_write::create_returning_id(self.runtime, input, previous)?
        } else {
            super::kv_write::create(self.runtime, input, previous)?.id
        };
        self.runtime
            .inner
            .kv_tag_index
            .replace(collection, key, id, tags);
        self.runtime.record_kv_watch_event(
            if existing.is_some() {
                crate::replication::cdc::ChangeOperation::Update
            } else {
                crate::replication::cdc::ChangeOperation::Insert
            },
            collection,
            key,
            id.raw(),
            existing.map(|(value, _)| Value::to_json(value)),
            after_json,
        );
        Ok(id)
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
        // PUT, INCR and CAS serialize replacement of the same physical key.
        let vault_model = model == crate::catalog::CollectionModel::Vault;
        if vault_model {
            self.runtime
                .check_vault_capability("vault:write", collection, key)
                .map_err(RedDBError::Query)?;
        }
        let lock_key = if vault_model {
            self.vault_lock_key(key)
        } else {
            key.to_string()
        };
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, &lock_key);
        let _rmw_guard = rmw_lock.lock();
        let vault_store = self.runtime.inner.db.snapshot().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let _vault_guard =
            (vault_model || versioned).then(|| vault_store.vault_publication_lock.lock());
        let _snapshot_guard = if vault_model {
            Some(super::execution_context::CurrentSnapshotGuard::install(
                self.runtime.vault_write_snapshot()?,
            ))
        } else {
            None
        };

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
        let versioned = self.is_versioned_collection(model, collection)?;
        self.ensure_keyed_collection(model, collection)?;

        if model == crate::catalog::CollectionModel::Vault {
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

        let existing = self.get_entry(model, collection, key)?;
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

        // Versioned KV retains MVCC history: the prior visible version is
        // tombstoned (set_xmax) *after* the new version is created, so both
        // coexist physically — exactly like a table-row update. Non-versioned
        // KV publishes the replacement and TTL in one durable WAL batch.
        // Capture the prior *visible* version (if any) before the write so we
        // can tombstone it. On a re-PUT after a delete (`was_present` false)
        // there is no visible prior, but earlier versions still exist
        // physically — see the xmin restamp below.
        let prior_versioned_entity = if versioned && was_present {
            self.get_entity(model, collection, key)?
        } else {
            None
        };
        let atomic = super::kv_write::atomic_available(self.runtime, collection)?;
        let previous = atomic
            .then(|| existing.as_ref().map(|(_, id)| *id))
            .flatten();
        if was_present && !versioned && !atomic {
            self.delete_unlocked(model, collection, key)?;
        }

        if let Some(ttl_metadata) = ttl_metadata(ttl_ms) {
            metadata.extend(ttl_metadata.fields);
        }
        if let Some(tags_metadata) = kv_tags_metadata(tags) {
            metadata.push(tags_metadata);
        }

        let output = super::kv_write::create(
            self.runtime,
            crate::application::entity::CreateKvInput {
                collection: collection.to_string(),
                key: key.to_string(),
                value,
                metadata,
            },
            previous,
        )?;

        // Every versioned PUT stamps the new version's xmin from ONE monotonic
        // xid (begin()/commit() or the active tx xid) — NOT the autocommit
        // pool, whose batched reservation is not monotonic against commit
        // root_xids and would let AS OF resolve the wrong version. The prior
        // visible version (if any) is tombstoned with that SAME xid, so
        // old.xmax == new.xmin and exactly one version is visible to any
        // snapshot (mirrors `apply_loaded_sql_update_row_core`). Restamping
        // unconditionally also fixes the re-PUT-after-delete case, where no
        // visible prior exists but the pool xmin would still scramble ordering
        // against existing tombstoned versions.
        if versioned {
            let version_xid = self.acquire_version_xid();
            if let Some(mut new_entity) = output.entity.clone() {
                if let Some(prior) = &prior_versioned_entity {
                    new_entity.set_logical_id(prior.logical_id());
                }
                self.restamp_xmin(collection, new_entity, version_xid)?;
            }
            if let Some(prior) = prior_versioned_entity {
                // First-committer-wins (ADR 0014): inside an explicit
                // transaction, defer the prior version's tombstone to the
                // commit-time conflict check by recording it as a pending
                // versioned update — exactly like a table-row versioned
                // UPDATE (`persist_applied_entity_mutations`). The check
                // rejects this txn's COMMIT if the prior version was
                // already tombstoned by a concurrent committed writer.
                // Autocommit (`current_xid()` is None) commits eagerly and
                // records nothing, matching the table path.
                let epoch = self.runtime.vcs_writer_epoch(collection)?;
                let previous_xmax = epoch.map_or(prior.xmax, |epoch| prior.branch_xmax(epoch));
                let old_id = prior.id;
                self.tombstone_version(collection, prior, version_xid)?;
                if self.runtime.current_xid().is_some() {
                    self.runtime.record_pending_versioned_update(
                        crate::runtime::impl_core::current_connection_id(),
                        collection,
                        old_id,
                        output.id,
                        version_xid,
                        previous_xmax,
                    );
                }
            }
        }
        if model == crate::catalog::CollectionModel::Kv {
            self.runtime
                .inner
                .kv_tag_index
                .replace(collection, key, output.id, tags);
        }

        if model == crate::catalog::CollectionModel::Kv {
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
                .record_kv_watch_event(op, collection, key, output.id.raw(), before, after);
        }

        if model == crate::catalog::CollectionModel::Kv {
            self.runtime.inner.kv_stats.incr_puts();
        }
        Ok((!was_present, output.id))
    }

    /// Retrieve a KV value by key. Returns `None` when not found.
    pub fn get(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<reddb_types::Value>> {
        reject_red_config_kv(collection)?;
        if model == CollectionModel::Vault {
            self.runtime
                .check_vault_capability("vault:read_metadata", collection, key)
                .map_err(RedDBError::Query)?;
            return Ok(self
                .get_vault_entry(collection, key)?
                .filter(|entry| !entry.tombstone)
                .map(|entry| entry.value));
        }
        let result = self.get_entry(model, collection, key)?;
        if model == crate::catalog::CollectionModel::Kv {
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
        let lock = (model != CollectionModel::Vault)
            .then(|| self.runtime.inner.rmw_locks.lock_for(collection, key));
        let _guard = lock.as_ref().map(|lock| lock.lock());
        let history_store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let _publication = versioned.then(|| history_store.vault_publication_lock.lock());
        if model == CollectionModel::Kv {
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
            ) {
                return Ok(false);
            }
        }
        self.delete_unlocked(model, collection, key)
    }

    fn delete_unlocked(
        &self,
        model: crate::catalog::CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<bool> {
        self.ensure_declared_model(model, collection)?;
        if model == CollectionModel::Vault {
            self.runtime
                .check_vault_capability("vault:write", collection, key)
                .map_err(RedDBError::Query)?;
            let existed = self
                .get_vault_entry(collection, key)?
                .is_some_and(|entry| !entry.tombstone);
            self.append_vault_version(collection, key, Value::Null, "delete", true, &[])?;
            return Ok(existed);
        }

        // Versioned KV deletes tombstone the prior visible version
        // (set_xmax) instead of reclaiming it physically, so history and
        // time-travel reads survive — VACUUM reclaims the version later.
        if self.is_versioned_collection(model, collection)? {
            let Some(entity) = self.get_entity(model, collection, key)? else {
                return Ok(false);
            };
            let id = entity.id;
            let value = kv_value_from_entity(&entity);
            let xid = self.acquire_version_xid();
            // First-committer-wins (ADR 0014): inside an explicit
            // transaction, defer this tombstone to the commit-time
            // conflict check by recording it as a pending tombstone —
            // exactly like a table-row DELETE (`delete_entities_batch`).
            // The check rejects this txn's COMMIT if the version was
            // already tombstoned by a concurrent committed writer.
            // Autocommit (`current_xid()` is None) commits eagerly and
            // records nothing, matching the table path.
            let epoch = self.runtime.vcs_writer_epoch(collection)?;
            let previous_xmax = epoch.map_or(entity.xmax, |epoch| entity.branch_xmax(epoch));
            self.tombstone_version(collection, entity, xid)?;
            if self.runtime.current_xid().is_some() {
                self.runtime.record_pending_tombstone(
                    crate::runtime::impl_core::current_connection_id(),
                    collection,
                    id,
                    xid,
                    previous_xmax,
                    epoch,
                );
            }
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
            return Ok(true);
        }

        let found = self.get_entry(model, collection, key)?;
        if let Some((value, id)) = found {
            let store = self.runtime.inner.db.snapshot().store();
            let deleted = store.delete(collection, id).map_err(RedDBError::internal)?;
            if deleted {
                store.context_index().remove_entity(id);
                if model == crate::catalog::CollectionModel::Kv {
                    self.runtime.inner.kv_tag_index.remove(collection, key);
                    self.runtime.record_kv_watch_event(
                        crate::replication::cdc::ChangeOperation::Delete,
                        collection,
                        key,
                        id.raw(),
                        Some(reddb_types::Value::to_json(&value)),
                        None,
                    );
                    self.runtime.inner.kv_stats.incr_deletes();
                }
            }
            Ok(deleted)
        } else {
            Ok(false)
        }
    }

    fn delete_existing_for_replace_unlocked(
        &self,
        collection: &str,
        id: crate::storage::EntityId,
    ) -> RedDBResult<()> {
        let store = self.runtime.inner.db.snapshot().store();
        let deleted = store.delete(collection, id).map_err(RedDBError::internal)?;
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
            .map_err(RedDBError::internal)?;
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
            .map_err(RedDBError::internal)?;
        Ok(())
    }

    /// The `_ttl_ms` currently recorded for `key`, if it has one.
    ///
    /// Used to carry an existing expiry across the delete-then-create that
    /// non-versioned KV updates go through, so an operation that does not
    /// mention TTL does not silently clear it.
    fn existing_ttl_ms(&self, collection: &str, key: &str) -> RedDBResult<Option<u64>> {
        let Some(entity) = self.get_entity(crate::catalog::CollectionModel::Kv, collection, key)?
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

    // The resident tag index is authoritative for ordinary in-memory KV. Under
    // the key lock its selected RID also identifies the TTL for this mutation.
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
        if model == crate::catalog::CollectionModel::Vault {
            return Err(RedDBError::InvalidOperation(
                "VAULT INCR is not supported for sealed secrets".to_string(),
            ));
        }
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, key);
        if model == crate::catalog::CollectionModel::Kv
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
        if model == crate::catalog::CollectionModel::Kv && by == 1 {
            if let Some(ttl) = ttl_ms {
                if let Some(result) = super::kv_counter_queue::increment(
                    self.runtime,
                    &rmw_lock,
                    collection,
                    key,
                    ttl,
                )? {
                    return Ok(result);
                }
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
        let history_store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let _publication = versioned.then(|| history_store.vault_publication_lock.lock());
        self.ensure_kv_collection(collection)?;
        let existing = self.runtime.get_kv(collection, key)?;
        let current: i64 = match existing.as_ref() {
            None => 0,
            Some((reddb_types::Value::Integer(n), _)) => *n,
            Some((reddb_types::Value::Float(f), _)) => *f as i64,
            Some((other, _)) => {
                return Err(RedDBError::Internal(format!(
                    "INCR on non-integer value: {:?}",
                    other
                )));
            }
        };

        let next = current
            .checked_add(by)
            .ok_or_else(|| RedDBError::Internal(format!("INCR overflow: {current} + {by}")))?;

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

        self.write_kv_replacement_unlocked(
            model,
            collection,
            key,
            existing.as_ref(),
            Value::Integer(next),
            ttl_ms,
            &carried_tags,
            resident_id.is_some(),
            versioned,
        )?;
        self.runtime.inner.kv_stats.incr_incrs();
        Ok(next)
    }

    /// Publish a chain of positive unit increments while the caller holds the
    /// key lock. A decline is always before the first durable mutation.
    pub(super) fn try_increment_group(
        &self,
        collection: &str,
        key: &str,
        ttl_ms: u64,
        count: usize,
    ) -> RedDBResult<Option<Vec<i64>>> {
        let db = self.runtime.db();
        let store = db.store();
        let topology = self
            .runtime
            .index_store_ref()
            .collection_topology_lock(collection);
        let _topology = topology.read();
        // Replication and subscription payloads can read the row by RID
        // after publication. They need the scalar path to see each version.
        if !super::kv_write::atomic_available(self.runtime, collection)?
            || self.runtime.primary_replication().is_some()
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
        let Some(last) = start.checked_add(count as i64) else {
            // The valid prefix must still succeed on each caller's scalar path.
            return Ok(None);
        };
        let tags = self.try_tags_for_key(collection, key)?;
        let mut metadata = ttl_metadata(Some(ttl_ms)).expect("explicit counter expiry");
        if let Some((name, value)) = kv_tags_metadata(&tags) {
            metadata.fields.insert(name, value);
        }
        let values: Vec<_> = (start + 1..=last).collect();
        let fields = |value| {
            vec![
                ("key".to_owned(), Value::text(key)),
                ("value".to_owned(), Value::Integer(value)),
            ]
        };
        let bytes = super::memory_admission::estimate_row_growth(&fields(last))
            .saturating_mul(count as u64);
        let Ok(_reservation) = self.runtime.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            collection,
            bytes,
        ) else {
            return Ok(None);
        };
        let mut entities = Vec::with_capacity(count);
        let mut ids = Vec::with_capacity(count);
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
            .publish_keyed_chain(collection, key, entities, &metadata, previous)
            .map_err(|e| RedDBError::Internal(format!("{e:?}")))?
        {
            return Ok(None);
        }
        drop(publication);
        drop(_topology);
        self.runtime.inner.kv_tag_index.replace(
            collection,
            key,
            *ids.last().expect("nonempty group"),
            &tags,
        );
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
        if model == crate::catalog::CollectionModel::Vault {
            return Err(RedDBError::InvalidOperation(
                "VAULT CAS is not supported for sealed secrets".to_string(),
            ));
        }
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(collection, key);
        let _rmw_guard = rmw_lock.lock();
        let history_store = self.runtime.db().store();
        let versioned = self.is_versioned_collection(model, collection)?;
        let _publication = versioned.then(|| history_store.vault_publication_lock.lock());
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

        self.write_kv_replacement_unlocked(
            model,
            collection,
            key,
            existing.as_ref(),
            new_value,
            ttl_ms.or(carried_ttl_ms),
            &carried_tags,
            false,
            versioned,
        )?;
        self.runtime.inner.kv_stats.incr_cas_success();
        Ok((true, current))
    }

    pub fn invalidate_tags(&self, collection: &str, tags: &[String]) -> RedDBResult<usize> {
        reject_red_config_kv(collection)?;
        self.runtime
            .check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.runtime.check_kv_invalidate_policy(collection)?;
        self.ensure_kv_collection(collection)?;
        if tags.is_empty() {
            return Ok(0);
        }
        let store = self.runtime.inner.db.snapshot().store();
        let versioned = self.is_versioned_collection(CollectionModel::Kv, collection)?;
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
                CollectionModel::Kv,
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
        for (key, id) in entries {
            if versioned {
                if self.delete(CollectionModel::Kv, collection, &key)? {
                    removed += 1;
                }
                continue;
            }
            let Some(entity) = store.get(collection, id) else {
                continue;
            };
            if !crate::runtime::rls_injection::entity_passes_rls_action(
                self.runtime,
                collection,
                reddb_rql::ast::PolicyAction::Delete,
                &entity,
            ) {
                continue;
            }
            let before = kv_value_from_entity(&entity);
            let deleted = store.delete(collection, id).map_err(RedDBError::internal)?;
            if deleted {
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
        if !self.is_versioned_collection(CollectionModel::Kv, collection)?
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
            CollectionModel::Kv,
            collection,
        )?;
        let Some(id) = resolver.identity(key)? else {
            return Ok(Vec::new());
        };
        let metadata = store.try_get_metadata(collection, id, usize::MAX)?;
        Ok(metadata
            .as_ref()
            .map(|m| metadata_string_array(m, "_kv_tags"))
            .unwrap_or_default())
    }

    /// Auto-create a KV collection if it does not exist yet.
    fn ensure_kv_collection(&self, collection: &str) -> RedDBResult<()> {
        self.ensure_keyed_collection(crate::catalog::CollectionModel::Kv, collection)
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
        if model != crate::catalog::CollectionModel::Kv {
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
        store
            .create_collection(collection)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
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
        self.ensure_declared_model(crate::catalog::CollectionModel::Kv, collection)?;
        let store = self.runtime.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(Vec::new());
        };
        let _publication = manager
            .has_backing()
            .then(|| store.vault_publication_lock.lock());
        // Versioned KV: per logical key, keep the snapshot-visible
        // version with the greatest xmin; keys whose every version is
        // tombstoned (no visible version) drop out entirely. Mirrors
        // the per-key version-selection used by `get_entity`.
        let versioned =
            self.is_versioned_collection(crate::catalog::CollectionModel::Kv, collection)?;
        let snapshot = crate::runtime::impl_core::capture_current_snapshot();
        let mut entries: std::collections::BTreeMap<String, crate::storage::UnifiedEntity> =
            std::collections::BTreeMap::new();
        super::function_budget::try_scan(
            |visit| manager.try_scan_for_each(snapshot.as_ref(), usize::MAX, visit),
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
                    Some(existing) if versioned => entity.xmin >= existing.xmin,
                    Some(existing) => entity.id.raw() >= existing.id.raw(),
                    None => true,
                };
                if should_replace {
                    entries.insert(key.to_string(), entity.clone());
                    if entries.len() > entries_max {
                        entries.pop_last();
                    }
                }
                true
            },
        )?;
        Ok(entries.into_iter().collect())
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
        self.ensure_declared_model(crate::catalog::CollectionModel::Vault, collection)?;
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
            let Some(entry) = self.decode_vault_record(entity, metadata) else {
                continue;
            };
            if entry.key != key {
                continue;
            }
            found = true;
            visit(entry);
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
        self.ensure_declared_model(crate::catalog::CollectionModel::Vault, collection)?;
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
            if let Some(entry) = self.decode_vault_record(entity, metadata) {
                super::keyed_spine::retain_latest_version(&mut latest, entry);
            }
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
        self.with_vault_write_lock(collection, key, || {
            self.append_vault_version_unlocked(collection, key, value, op, tombstone, tags)
        })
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
        self.ensure_declared_model(crate::catalog::CollectionModel::Vault, collection)?;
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
        self.stage_or_store_vault_version(
            collection,
            key,
            entity,
            Metadata::with_fields(vault_tags_metadata(tags)),
            previous.as_ref().map(|entry| entry.id),
        )
    }

    fn purge_vault_versions(&self, collection: &str, key: &str) -> RedDBResult<usize> {
        if self.runtime.vcs_is_versioned(collection)? {
            return Err(RedDBError::InvalidOperation(
                "cannot purge vault versions retained by VCS".into(),
            ));
        }
        self.runtime.reject_vault_transaction()?;
        self.with_vault_write_lock(collection, key, || {
            self.ensure_declared_model(crate::catalog::CollectionModel::Vault, collection)?;
            let versions = self.vault_versions(collection, key)?;
            let store = self.runtime.inner.db.snapshot().store();
            let mut purged = 0usize;
            for entry in versions {
                if store
                    .delete(collection, entry.id)
                    .map_err(RedDBError::internal)?
                {
                    store.context_index().remove_entity(entry.id);
                    purged += 1;
                }
            }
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
        })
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
        reject_query_if!(
            contract.declared_model != CollectionModel::Vault,
            "native vault export requires a vault collection"
        );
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
        reject_query_if!(
            collection.is_empty() || (collection.starts_with("red.") && collection != "red.vault"),
            "invalid vault import collection"
        );
        if let Some(contract) = self.inner.db.snapshot().collection_contract(collection) {
            reject_query_if!(
                contract.declared_model != CollectionModel::Vault,
                "cannot restore vault records into another collection model"
            );
        }
        reject_query_if!(
            store
                .get_collection(collection)
                .is_some_and(|manager| manager.count() != 0),
            "vault restore requires an empty collection"
        );
        let auth = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("vault restore requires imported vault keys".into())
        })?;
        reject_query_if!(
            !auth.is_vault_backed() || auth.vault_secret_key().is_none(),
            "vault restore requires imported vault keys"
        );
        reject_query_if!(
            format_version > store.format_version(),
            "vault dump uses a newer storage format"
        );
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
        self.ensure_vault_collection_contract(collection)?;
        let count = decoded.len();
        for (entity, metadata) in decoded {
            let id = store
                .insert(collection, entity)
                .map_err(RedDBError::internal)?;
            if let Some(metadata) = metadata {
                store
                    .set_metadata(collection, id, metadata)
                    .map_err(RedDBError::internal)?;
            }
        }
        self.invalidate_result_cache();
        Ok(count)
    }

    pub(crate) fn reject_vault_transaction(&self) -> RedDBResult<()> {
        reject_query_if!(self
            .inner
            .transaction_state
            .in_transaction(current_connection_id()), "vault administration cannot run inside a transaction; execute after COMMIT or ROLLBACK");
        Ok(())
    }

    fn ensure_vault_collection_contract(&self, collection: &str) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let store = db.store();
        if store.get_collection(collection).is_none() {
            store
                .create_collection(collection)
                .map_err(RedDBError::internal)?;
        }
        let mut contract = kv_collection_contract(collection);
        contract.declared_model = CollectionModel::Vault;
        db.save_collection_contract(contract)
            .map_err(RedDBError::internal)?;
        db.persist_metadata().map_err(RedDBError::internal)?;
        Ok(())
    }

    fn ensure_default_vault(&self) -> RedDBResult<()> {
        self.provision_default_vault_key()?;
        let lock = self.inner.rmw_locks.lock_for("red.vault", "initialize");
        let _guard = lock.lock();
        if self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("red.vault")
            .is_none()
        {
            self.ensure_vault_collection_contract("red.vault")?;
        }
        Ok(())
    }

    fn provision_default_vault_key(&self) -> RedDBResult<()> {
        let auth = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::Query("secret storage requires an enabled, unsealed vault".into())
        })?;
        reject_query_if!(
            !auth.is_vault_backed(),
            "secret storage requires an enabled, unsealed vault"
        );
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
                model: CollectionModel::Vault,
                collection: "red.vault".into(),
                key: key.into(),
                value: Value::text(value),
                ttl_ms: None,
                tags: Vec::new(),
                if_not_exists: false,
            },
            None => reddb_rql::ast::KvCommand::Delete {
                model: CollectionModel::Vault,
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
            self.record_vault_lifecycle_and_event(
                "use",
                crate::runtime::control_events::EventKind::VaultUse,
                "vault:use",
                crate::runtime::audit_log::Outcome::Denied,
                crate::runtime::control_events::Outcome::Denied,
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
        self.record_vault_lifecycle_and_event(
            "use",
            crate::runtime::control_events::EventKind::VaultUse,
            "vault:use",
            crate::runtime::audit_log::Outcome::Success,
            crate::runtime::control_events::Outcome::Allowed,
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
        let push_secret = |result: &mut UnifiedResult, collection: String, key: String| {
            result.push(kv_record([
                ("collection", Value::text(collection)),
                ("key", Value::text(key)),
                ("value", Value::text("***")),
                ("status", Value::text("active")),
            ]));
        };
        let mut default_keys = std::collections::HashSet::new();
        for collection in self.inner.db.snapshot().store().list_collections() {
            let model = self
                .inner
                .db
                .snapshot()
                .collection_contract(&collection)
                .map(|contract| contract.declared_model);
            if model != Some(CollectionModel::Vault) {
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
                push_secret(&mut result, collection.clone(), display_key);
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
                    push_secret(&mut result, "red.vault".to_string(), key);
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
        reject_query_if!(
            !auth_store.is_vault_backed(),
            "vault sealed_unavailable: key provider is sealed"
        );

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
            return Err(query_error!(
                "vault unseal failed: stored value is not sealed"
            ));
        };
        reject_query_if!(
            payload.len() < 12,
            "vault unseal failed: sealed payload is truncated"
        );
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
        reject_query_if!(
            consumed != plaintext.len(),
            "vault unseal failed: trailing plaintext bytes"
        );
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
            if !auth_store.iam_authorization_enabled() {
                return Ok(());
            }
            return Err(
                "IAM authorization is enabled; vault capability check requires an authenticated principal"
                    .to_string(),
            );
        };
        let tenant = current_tenant();
        let principal_id = crate::auth::UserId::from_parts(tenant.as_deref(), &principal);
        let mut resource = crate::auth::policies::ResourceRef::new(
            "vault",
            Self::vault_target_resource(collection, key),
        );
        if let Some(owner_tenant) = owner_tenant {
            resource = resource.with_tenant(owner_tenant.to_string());
        } else if tenant.is_some() {
            resource.name = format!("tenant/platform/{}", resource.name);
        }
        let ctx = super::authz::policy_columns::runtime_iam_context(role, tenant.as_deref());
        let allowed = if owner_tenant != ctx.principal_tenant.as_deref() {
            // Legacy admin role is authority inside its own tenant, never an
            // implicit platform or cross-tenant secret grant.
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

    fn audit_vault_event(
        &self,
        operation: &str,
        collection: &str,
        key: &str,
        outcome: crate::runtime::audit_log::Outcome,
        reason: &str,
        entry: Option<&VaultEntry>,
        include_version: bool,
    ) {
        use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper};
        let actor = Self::current_vault_actor();
        let request_id = Self::vault_request_id();
        let target = Self::vault_target_resource(collection, key);
        let event_action = format!("vault/{operation}");
        let resource = format!("vault:{target}");
        let mut builder = AuditEvent::builder(event_action)
            .principal(actor.clone())
            .source(AuditAuthSource::Password)
            .resource(resource)
            .outcome(outcome)
            .correlation_id(request_id.clone())
            .fields([
                AuditFieldEscaper::field("actor", actor),
                AuditFieldEscaper::field("collection", collection),
                AuditFieldEscaper::field("key", key),
                AuditFieldEscaper::field("target", target),
                AuditFieldEscaper::field("reason", reason),
                AuditFieldEscaper::field("request_id", request_id),
                AuditFieldEscaper::field("connection_id", current_connection_id()),
            ]);
        if let Some(tenant) = current_tenant() {
            builder = builder.tenant(tenant);
        }
        if let Some(entry) = entry {
            builder = builder.fields([
                AuditFieldEscaper::field("entity_id", entry.id.raw()),
                AuditFieldEscaper::field("sequence_id", entry.sequence_id),
            ]);
            if include_version {
                builder = builder.fields([AuditFieldEscaper::field("version", entry.version)]);
            }
        }
        self.audit_log().record_event(builder.build());
    }

    fn audit_vault_unseal(
        &self,
        collection: &str,
        key: &str,
        outcome: crate::runtime::audit_log::Outcome,
        reason: &str,
        entry: Option<&VaultEntry>,
    ) {
        self.audit_vault_event("reveal", collection, key, outcome, reason, entry, false);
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
        self.audit_vault_event(operation, collection, key, outcome, reason, entry, true);
    }

    #[allow(clippy::too_many_arguments)]
    fn record_vault_lifecycle_and_event(
        &self,
        operation: &str,
        kind: crate::runtime::control_events::EventKind,
        action: &'static str,
        audit_outcome: crate::runtime::audit_log::Outcome,
        ctrl_outcome: crate::runtime::control_events::Outcome,
        collection: &str,
        key: &str,
        reason: &str,
        entry: Option<&VaultEntry>,
        extra_fields: Vec<(String, crate::runtime::control_events::Sensitivity)>,
    ) -> RedDBResult<()> {
        self.audit_vault_lifecycle(operation, collection, key, audit_outcome, reason, entry);
        self.emit_vault_control_event(
            kind,
            ctrl_outcome,
            action,
            collection,
            key,
            reason,
            entry,
            extra_fields,
        )
    }

    fn emit_vault_metadata_read(
        &self,
        outcome: crate::runtime::control_events::Outcome,
        collection: &str,
        key: &str,
        reason: &str,
        entry: Option<&VaultEntry>,
    ) -> RedDBResult<()> {
        self.emit_vault_control_event(
            crate::runtime::control_events::EventKind::VaultMetadataRead,
            outcome,
            "vault:read_metadata",
            collection,
            key,
            reason,
            entry,
            Vec::new(),
        )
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
            ActorRef, ControlEvent, ControlEventCtx, Sensitivity,
        };
        use std::borrow::Cow;

        let tenant = current_tenant();
        let principal = current_auth_identity().map(|(principal, _)| principal);
        let actor_user = principal
            .as_ref()
            .map(|principal| crate::auth::UserId::from_parts(tenant.as_deref(), principal));
        let request_id = Self::vault_request_id();
        let ctx = ControlEventCtx {
            actor: actor_user
                .as_ref()
                .map_or(ActorRef::Anonymous, ActorRef::User),
            scope: tenant.as_ref().map(|scope| Cow::Borrowed(scope.as_str())),
            request_id: Some(Cow::Borrowed(request_id.as_str())),
            trace_id: None,
        };

        let target = Self::vault_target_resource(collection, key);
        let mut fields = std::collections::HashMap::from([
            ("path".to_string(), Sensitivity::raw(target.clone())),
            ("collection".to_string(), Sensitivity::raw(collection)),
            ("key".to_string(), Sensitivity::raw(key)),
            (
                "connection_id".to_string(),
                Sensitivity::raw(current_connection_id().to_string()),
            ),
        ]);
        if let Some(entry) = entry {
            fields.extend([
                (
                    "entity_id".into(),
                    Sensitivity::raw(entry.id.raw().to_string()),
                ),
                (
                    "sequence_id".into(),
                    Sensitivity::raw(entry.sequence_id.to_string()),
                ),
                (
                    "version".into(),
                    Sensitivity::raw(entry.version.to_string()),
                ),
                ("op".into(), Sensitivity::raw(entry.op.clone())),
                (
                    "tombstone".into(),
                    Sensitivity::raw(entry.tombstone.to_string()),
                ),
                (
                    "tags".into(),
                    Sensitivity::raw(format!("{:?}", vault_tags_value(&entry.metadata))),
                ),
            ]);
            if !entry.tombstone {
                fields.insert(
                    "fingerprint".into(),
                    Sensitivity::raw(vault_fingerprint(&entry.value)),
                );
            }
        }
        fields.extend(extra_fields);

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

    fn unseal_vault_entry_audited(
        &self,
        action: &'static str,
        collection: &str,
        key: &str,
        entry: Option<VaultEntry>,
    ) -> RedDBResult<Value> {
        use crate::runtime::audit_log::Outcome as AuditOutcome;
        use crate::runtime::control_events::{EventKind, Outcome as CtrlOutcome};
        let record = |audit_out, ctrl_out, reason: &str, ent: Option<&VaultEntry>| {
            self.audit_vault_unseal(collection, key, audit_out, reason, ent);
            self.emit_vault_control_event(
                EventKind::VaultReveal,
                ctrl_out,
                action,
                collection,
                key,
                reason,
                ent,
                Vec::new(),
            )
        };
        if let Err(reason) = self.check_vault_capability(action, collection, key) {
            record(
                AuditOutcome::Denied,
                CtrlOutcome::Denied,
                &reason,
                entry.as_ref(),
            )?;
            return Err(RedDBError::Query(reason));
        }
        let Some(entry) = entry else {
            record(AuditOutcome::Denied, CtrlOutcome::Denied, "not_found", None)?;
            return Err(RedDBError::NotFound(format!(
                "vault secret '{collection}.{key}' not found"
            )));
        };
        if entry.tombstone {
            record(
                AuditOutcome::Denied,
                CtrlOutcome::Denied,
                "deleted",
                Some(&entry),
            )?;
            return Err(RedDBError::NotFound(format!(
                "vault secret '{collection}.{key}' is deleted"
            )));
        }
        match self.unseal_vault_value(collection, &entry.value) {
            Ok(value) => {
                record(
                    AuditOutcome::Success,
                    CtrlOutcome::Allowed,
                    "ok",
                    Some(&entry),
                )?;
                Ok(value)
            }
            Err(err) => {
                let reason = err.to_string();
                record(
                    AuditOutcome::Error,
                    CtrlOutcome::Error,
                    &reason,
                    Some(&entry),
                )?;
                Err(err)
            }
        }
    }

    pub(crate) fn resolve_vault_secret_value(
        &self,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Value> {
        let entry = KvAtomicOps::new(self).get_vault_entry(collection, key)?;
        self.unseal_vault_entry_audited("vault:reveal", collection, key, entry)
    }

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
                let is_vault = *model == CollectionModel::Vault;
                if is_vault {
                    self.check_vault_capability("vault:write", collection, key)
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
                let result = kv_single_row([
                    ("ok", Value::Boolean(true)),
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(key.clone())),
                    ("id", Value::Integer(id.raw() as i64)),
                    ("created", Value::Boolean(created)),
                    ("tags", kv_tags_value(tags)),
                ]);
                Ok(kv_query_result(
                    raw_query,
                    if is_vault { "vault_put" } else { "kv_put" },
                    if is_vault { "vault" } else { "kv" },
                    if created { "insert" } else { "update" },
                    1,
                    result,
                ))
            }
            KvCommand::InvalidateTags { collection, tags } => {
                let invalidated = ops.invalidate_tags(collection, tags)?;
                let result = kv_single_row([
                    ("ok", Value::Boolean(true)),
                    ("collection", Value::text(collection.clone())),
                    ("invalidated", Value::Integer(invalidated as i64)),
                    ("tags", kv_tags_value(tags)),
                ]);
                Ok(kv_query_result(
                    raw_query,
                    "kv_invalidate_tags",
                    "kv",
                    "delete",
                    invalidated as u64,
                    result,
                ))
            }

            KvCommand::Rotate {
                collection,
                key,
                value,
                tags,
            } => {
                self.check_vault_capability("vault:write", collection, key)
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
                self.record_vault_lifecycle_and_event(
                    "rotate",
                    crate::runtime::control_events::EventKind::VaultRotate,
                    "vault:rotate",
                    crate::runtime::audit_log::Outcome::Success,
                    crate::runtime::control_events::Outcome::Allowed,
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
                if *model == CollectionModel::Vault {
                    if *as_json {
                        return Err(RedDBError::Query(
                            "LIST VAULT AS JSON is not supported; vault list only exposes metadata"
                                .to_string(),
                        ));
                    }
                    let mut entries = ops.latest_vault_entries(collection, prefix.as_deref())?;
                    entries.sort_by(|left, right| left.key.cmp(&right.key));
                    let mut result = UnifiedResult::with_columns(vault_metadata_columns());
                    let mut visible = Vec::new();
                    for entry in entries {
                        match self.check_vault_capability(
                            "vault:read_metadata",
                            collection,
                            &entry.key,
                        ) {
                            Ok(()) => {
                                self.emit_vault_metadata_read(
                                    crate::runtime::control_events::Outcome::Allowed,
                                    collection,
                                    &entry.key,
                                    "ok",
                                    Some(&entry),
                                )?;
                                visible.push(entry);
                            }
                            Err(reason) => {
                                self.emit_vault_metadata_read(
                                    crate::runtime::control_events::Outcome::Denied,
                                    collection,
                                    &entry.key,
                                    &reason,
                                    Some(&entry),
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
                    Ok(kv_query_result(
                        raw_query,
                        "vault_list",
                        "vault",
                        "select",
                        0,
                        result,
                    ))
                } else {
                    let entries_max = match limit {
                        Some(0) => 0,
                        Some(limit) => offset.saturating_add(*limit),
                        None => usize::MAX,
                    };
                    let entries =
                        ops.latest_kv_entries(collection, prefix.as_deref(), entries_max)?;
                    let page = entries
                        .into_iter()
                        .skip(*offset)
                        .take(limit.unwrap_or(usize::MAX));
                    if *as_json {
                        let mut tree = crate::json::Value::Object(crate::json::Map::new());
                        for (key, entity) in page {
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
                            insert_kv_json_path(&mut tree, relative, Value::to_json(&value));
                        }
                        Ok(kv_list_json_result(raw_query, collection, prefix, tree))
                    } else {
                        let mut result = UnifiedResult::with_columns(kv_row_columns());
                        for (key, entity) in page {
                            result.push(kv_record([
                                ("rid", Value::UnsignedInteger(entity.id.raw())),
                                ("collection", Value::text(collection.clone())),
                                ("kind", Value::text("kv")),
                                ("tenant", Value::Null),
                                ("created_at", Value::UnsignedInteger(entity.created_at)),
                                ("updated_at", Value::UnsignedInteger(entity.updated_at)),
                                ("key", Value::text(key.clone())),
                                (
                                    "value",
                                    kv_value_from_entity(&entity).unwrap_or(Value::Null),
                                ),
                                (
                                    "tags",
                                    kv_tags_value(&ops.try_tags_for_key(collection, &key)?),
                                ),
                            ]));
                        }
                        Ok(kv_query_result(
                            raw_query, "kv_list", "kv", "select", 0, result,
                        ))
                    }
                }
            }

            KvCommand::History { collection, key } => {
                let latest = ops.get_vault_entry(collection, key)?;
                if let Err(reason) =
                    self.check_vault_capability("vault:read_metadata", collection, key)
                {
                    self.emit_vault_metadata_read(
                        crate::runtime::control_events::Outcome::Denied,
                        collection,
                        key,
                        &reason,
                        latest.as_ref(),
                    )?;
                    return Err(RedDBError::Query(reason));
                }
                let versions =
                    super::keyed_spine::history_versions(ops.vault_versions(collection, key)?);
                let result = vault_history_result(collection, key, &versions);
                self.emit_vault_metadata_read(
                    crate::runtime::control_events::Outcome::Allowed,
                    collection,
                    key,
                    "ok",
                    latest.as_ref(),
                )?;
                Ok(kv_query_result(
                    raw_query,
                    "vault_history",
                    "vault",
                    "select",
                    0,
                    result,
                ))
            }

            KvCommand::Purge { collection, key } => {
                let entry = ops.get_vault_entry(collection, key)?;
                if let Err(reason) = self.check_vault_capability("vault:purge", collection, key) {
                    self.record_vault_lifecycle_and_event(
                        "purge",
                        crate::runtime::control_events::EventKind::VaultPurge,
                        "vault:purge",
                        crate::runtime::audit_log::Outcome::Denied,
                        crate::runtime::control_events::Outcome::Denied,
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
                self.record_vault_lifecycle_and_event(
                    "purge",
                    crate::runtime::control_events::EventKind::VaultPurge,
                    "vault:purge",
                    crate::runtime::audit_log::Outcome::Success,
                    crate::runtime::control_events::Outcome::Allowed,
                    collection,
                    key,
                    "ok",
                    entry.as_ref(),
                    vec![(
                        "purged".to_string(),
                        crate::runtime::control_events::Sensitivity::raw(purged.to_string()),
                    )],
                )?;
                let result = kv_single_row([
                    ("ok", Value::Boolean(true)),
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(key.clone())),
                    ("purged", Value::Integer(purged as i64)),
                ]);
                Ok(kv_query_result(
                    raw_query,
                    "vault_purge",
                    "vault",
                    "delete",
                    purged as u64,
                    result,
                ))
            }

            KvCommand::Get {
                model,
                collection,
                key,
            } => {
                if *model == CollectionModel::Vault {
                    let entry = ops.get_vault_entry(collection, key)?;
                    if let Err(reason) =
                        self.check_vault_capability("vault:read_metadata", collection, key)
                    {
                        self.emit_vault_metadata_read(
                            crate::runtime::control_events::Outcome::Denied,
                            collection,
                            key,
                            &reason,
                            entry.as_ref(),
                        )?;
                        return Err(RedDBError::Query(reason));
                    }
                    let key_available = self.vault_key_available(collection);
                    let result =
                        vault_metadata_result(collection, key, entry.as_ref(), key_available);
                    self.emit_vault_metadata_read(
                        crate::runtime::control_events::Outcome::Allowed,
                        collection,
                        key,
                        "ok",
                        entry.as_ref(),
                    )?;
                    return Ok(kv_query_result(
                        raw_query,
                        "vault_get",
                        "vault",
                        "select",
                        0,
                        result,
                    ));
                }

                let entry =
                    super::kv_read::KvReadResolver::for_keyed_model(self, *model, collection)?
                        .record(key)?;
                if *model == CollectionModel::Kv {
                    self.inner.kv_stats.incr_gets();
                }
                let tags = if *model == CollectionModel::Kv {
                    ops.try_tags_for_key(collection, key)?
                } else {
                    ops.tags_for_key(collection, key)
                };
                let (rid, created_at, updated_at) = match entry.as_ref() {
                    Some(e) => (
                        Value::UnsignedInteger(e.id.raw()),
                        Value::UnsignedInteger(e.created_at),
                        Value::UnsignedInteger(e.updated_at),
                    ),
                    None => (Value::Null, Value::Null, Value::Null),
                };
                let result = kv_single_row([
                    ("rid", rid),
                    ("collection", Value::text(collection.clone())),
                    ("kind", Value::text(keyed_model_name(*model).to_string())),
                    ("tenant", Value::Null),
                    ("created_at", created_at),
                    ("updated_at", updated_at),
                    ("key", Value::text(key.clone())),
                    ("value", entry.and_then(|e| e.value).unwrap_or(Value::Null)),
                    ("tags", kv_tags_value(&tags)),
                ]);
                Ok(kv_query_result(
                    raw_query, "kv_get", "kv", "select", 0, result,
                ))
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
                let model_name = keyed_model_name(*model);
                let endpoint = match from_lsn {
                    Some(lsn) => {
                        format!("/collections/{collection}/{model_name}/{watch_key}/watch?since_lsn={lsn}")
                    }
                    None => format!("/collections/{collection}/{model_name}/{watch_key}/watch"),
                };
                let result = kv_single_row([
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(watch_key)),
                    ("prefix", Value::Boolean(*prefix)),
                    (
                        "from_lsn",
                        from_lsn.map(Value::UnsignedInteger).unwrap_or(Value::Null),
                    ),
                    ("watch_url", Value::text(endpoint)),
                    ("streaming", Value::Boolean(true)),
                ]);
                Ok(kv_query_result(
                    raw_query, "kv_watch", model_name, "stream", 0, result,
                ))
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
                let value = self.unseal_vault_entry_audited(action, collection, key, entry)?;
                let result = kv_single_row([
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(key.clone())),
                    ("value", value),
                ]);
                Ok(kv_query_result(
                    raw_query,
                    "vault_reveal",
                    "vault",
                    "select",
                    0,
                    result,
                ))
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
                let result = kv_single_row([
                    ("ok", Value::Boolean(true)),
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(key.clone())),
                    ("value", Value::Integer(new_value)),
                ]);
                Ok(kv_query_result(
                    raw_query, "kv_incr", "kv", "update", 1, result,
                ))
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
                let result = kv_single_row([
                    ("ok", Value::Boolean(ok)),
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(key.clone())),
                    ("current", current.unwrap_or(Value::Null)),
                ]);
                Ok(kv_query_result(
                    raw_query,
                    "kv_cas",
                    "kv",
                    "update",
                    u64::from(ok),
                    result,
                ))
            }

            KvCommand::Delete {
                model,
                collection,
                key,
            } => {
                if *model == CollectionModel::Vault {
                    self.check_vault_capability("vault:write", collection, key)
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
                let result = kv_single_row([
                    ("ok", Value::Boolean(true)),
                    ("collection", Value::text(collection.clone())),
                    ("key", Value::text(key.clone())),
                    ("deleted", Value::Boolean(deleted)),
                ]);
                Ok(kv_query_result(
                    raw_query,
                    "kv_delete",
                    "kv",
                    "delete",
                    u64::from(deleted),
                    result,
                ))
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
        self.visible_vault_events(self.kv_watch_events_since(collection, key, since_lsn, max_count))
    }

    pub fn vault_watch_events_since_prefix(
        &self,
        collection: &str,
        prefix: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<crate::replication::cdc::KvWatchEvent> {
        self.visible_vault_events(
            self.kv_watch_events_since_prefix(collection, prefix, since_lsn, max_count),
        )
    }

    fn visible_vault_events(
        &self,
        events: Vec<crate::replication::cdc::KvWatchEvent>,
    ) -> Vec<crate::replication::cdc::KvWatchEvent> {
        events
            .into_iter()
            .filter(|event| {
                vault_watch_in_scope(event, current_tenant().as_deref())
                    && self
                        .check_vault_capability(
                            "vault:read_metadata",
                            &event.collection,
                            &event.key,
                        )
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
        reject_query_if!(
            role < crate::auth::Role::Write,
            "principal=`{username}` role=`{role:?}` cannot invalidate KV tags"
        );
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }

        let tenant = crate::runtime::impl_core::current_tenant();
        let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
        let mut resource =
            crate::auth::policies::ResourceRef::new("kv".to_string(), collection.to_string());
        if let Some(tenant) = tenant.clone() {
            resource = resource.with_tenant(tenant);
        }
        let ctx = super::authz::policy_columns::runtime_iam_context(role, tenant.as_deref());
        if auth_store.check_policy_authz_with_role(
            &principal,
            "kv:invalidate",
            &resource,
            &ctx,
            role,
        ) {
            Ok(())
        } else {
            Err(query_error!("principal=`{username}` action=`kv:invalidate` resource=`kv:{collection}` denied by IAM policy"))
        }
    }
}

fn ttl_metadata(ttl_ms: Option<u64>) -> Option<Metadata> {
    let ttl_ms = ttl_ms?;
    Some(Metadata::with_fields(
        [(
            "_ttl_ms".to_string(),
            super::impl_dml_support::metadata_u64_to_value(ttl_ms),
        )]
        .into_iter()
        .collect(),
    ))
}

fn kv_query_result(
    raw_query: &str,
    statement: &'static str,
    engine: &'static str,
    statement_type: &'static str,
    affected_rows: u64,
    result: UnifiedResult,
) -> RuntimeQueryResult {
    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: reddb_rql::modes::QueryMode::Sql,
        statement,
        engine,
        result,
        affected_rows,
        statement_type,
        bookmark: None,
        notice: None,
    }
}

fn kv_record<const N: usize>(fields: [(&str, Value); N]) -> UnifiedRecord {
    let mut record = UnifiedRecord::new();
    for (k, v) in fields {
        record.set(k, v);
    }
    record
}

fn kv_single_row<const N: usize>(fields: [(&str, Value); N]) -> UnifiedResult {
    let mut result = UnifiedResult::with_columns(fields.iter().map(|(k, _)| (*k).into()).collect());
    result.push(kv_record(fields));
    result
}

fn kv_row_columns() -> Vec<String> {
    [
        "rid",
        "collection",
        "kind",
        "tenant",
        "created_at",
        "updated_at",
        "key",
        "value",
        "tags",
    ]
    .map(String::from)
    .to_vec()
}

fn vault_metadata_columns() -> Vec<String> {
    [
        "collection",
        "key",
        "version",
        "fingerprint",
        "tags",
        "created_at",
        "updated_at",
        "status",
        "tombstone",
        "op",
    ]
    .map(String::from)
    .to_vec()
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
    let fingerprint = if entry.tombstone {
        Value::Null
    } else {
        Value::text(vault_fingerprint(&entry.value))
    };
    let result = kv_single_row([
        ("ok", Value::Boolean(true)),
        ("collection", Value::text(collection.to_string())),
        ("key", Value::text(key.to_string())),
        ("version", Value::Integer(entry.version)),
        ("fingerprint", fingerprint),
        ("tombstone", Value::Boolean(entry.tombstone)),
        ("op", Value::text(entry.op.clone())),
        ("id", Value::Integer(entry.id.raw() as i64)),
    ]);
    kv_query_result(
        raw_query,
        statement,
        "vault",
        statement_type,
        affected_rows,
        result,
    )
}

fn vault_history_result(collection: &str, key: &str, versions: &[VaultEntry]) -> UnifiedResult {
    let mut result = UnifiedResult::with_columns(vault_metadata_columns());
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
    let (fingerprint, status) = if entry.tombstone {
        (Value::Null, "deleted")
    } else {
        (Value::text(vault_fingerprint(&entry.value)), "sealed")
    };
    result.push(kv_record([
        ("collection", Value::text(collection.to_string())),
        ("key", Value::text(key.to_string())),
        ("version", Value::Integer(entry.version)),
        ("fingerprint", fingerprint),
        ("tags", vault_tags_value(&entry.metadata)),
        ("created_at", Value::TimestampMs(entry.created_at as i64)),
        ("updated_at", Value::TimestampMs(entry.updated_at as i64)),
        ("status", Value::text(status)),
        ("tombstone", Value::Boolean(entry.tombstone)),
        ("op", Value::text(entry.op.clone())),
    ]));
}

fn vault_metadata_result(
    collection: &str,
    key: &str,
    entry: Option<&VaultEntry>,
    key_available: bool,
) -> UnifiedResult {
    let (version, fingerprint, tags, created_at, updated_at, value, status, tombstone, op) =
        match entry {
            Some(entry) => (
                Value::Integer(entry.version),
                if entry.tombstone {
                    Value::Null
                } else {
                    Value::text(vault_fingerprint(&entry.value))
                },
                vault_tags_value(&entry.metadata),
                Value::TimestampMs(entry.created_at as i64),
                Value::TimestampMs(entry.updated_at as i64),
                Value::text("***"),
                Value::text(if entry.tombstone {
                    "deleted"
                } else if key_available {
                    "sealed"
                } else {
                    "sealed_unavailable"
                }),
                Value::Boolean(entry.tombstone),
                Value::text(entry.op.clone()),
            ),
            None => (
                Value::Null,
                Value::Null,
                Value::Array(Vec::new()),
                Value::Null,
                Value::Null,
                Value::text(""),
                Value::text("missing"),
                Value::Boolean(false),
                Value::Null,
            ),
        };
    kv_single_row([
        ("collection", Value::text(collection.to_string())),
        ("key", Value::text(key.to_string())),
        ("version", version),
        ("fingerprint", fingerprint),
        ("tags", tags),
        ("created_at", created_at),
        ("updated_at", updated_at),
        ("value", value),
        ("status", status),
        ("tombstone", tombstone),
        ("op", op),
    ])
}

fn vault_fingerprint(value: &Value) -> String {
    match value {
        Value::Secret(payload) => crate::utils::to_hex(&crate::crypto::sha256::sha256(payload)),
        other => crate::utils::to_hex(&crate::crypto::sha256::sha256(&other.to_bytes())),
    }
}

fn vault_entry_metadata_json(entry: &VaultEntry) -> crate::json::Value {
    let fingerprint = (!entry.tombstone).then(|| vault_fingerprint(&entry.value));
    crate::json_conversion::json_obj! {
        "key": entry.key.clone(),
        "version": entry.version,
        "fingerprint": fingerprint,
        "tenant": entry.tenant.clone(),
        "tags": vault_tags_json(&entry.metadata),
        "actor": RedDBRuntime::current_vault_actor(),
        "sequence_id": entry.sequence_id,
        "tombstone": entry.tombstone,
        "op": entry.op.clone(),
    }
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

fn metadata_string_array(metadata: &Metadata, key: &str) -> Vec<String> {
    match metadata.get(key) {
        Some(MetadataValue::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                MetadataValue::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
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
            if contract.declared_model != CollectionModel::Kv {
                continue;
            }
            let Some(manager) = store.get_collection(&contract.name) else {
                continue;
            };
            let resolver = super::kv_read::KvReadResolver::for_keyed_model(
                self,
                CollectionModel::Kv,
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
                let tags = metadata_string_array(&metadata, "_kv_tags");
                if tags.is_empty()
                    || resolver
                        .record(key)?
                        .is_none_or(|record| record.id != entity.id)
                {
                    continue;
                }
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
    let result = kv_single_row([
        ("collection", Value::text(collection.to_string())),
        (
            "prefix",
            prefix
                .as_ref()
                .map(|prefix| Value::text(prefix.clone()))
                .unwrap_or(Value::Null),
        ),
        ("value", Value::Json(value.to_string_compact().into_bytes())),
    ]);
    kv_query_result(raw_query, "kv_list_json", "kv", "select", 0, result)
}

fn kv_collection_contract(name: &str) -> crate::physical::CollectionContract {
    super::impl_ddl::base_collection_contract(
        name.to_string(),
        crate::catalog::CollectionModel::Kv,
        crate::catalog::SchemaMode::Dynamic,
        crate::physical::ContractOrigin::Implicit,
    )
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};

    fn rt() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
    }

    fn ops(rt: &RedDBRuntime) -> super::KvAtomicOps<'_> {
        super::KvAtomicOps::new(rt)
    }

    fn kv_set(rt: &RedDBRuntime, coll: &str, key: &str, val: Value) {
        ops(rt)
            .set(CollectionModel::Kv, coll, key, val, None, false)
            .unwrap();
    }

    fn kv_get(rt: &RedDBRuntime, coll: &str, key: &str) -> Option<Value> {
        ops(rt).get(CollectionModel::Kv, coll, key).unwrap()
    }

    fn kv_incr(rt: &RedDBRuntime, key: &str, by: i64) -> i64 {
        ops(rt)
            .incr(CollectionModel::Kv, "kv_default", key, by, None)
            .unwrap()
    }

    fn kv_cas(
        rt: &RedDBRuntime,
        key: &str,
        expected: Option<&Value>,
        new_val: Value,
    ) -> (bool, Option<Value>) {
        ops(rt)
            .cas(
                CollectionModel::Kv,
                "kv_default",
                key,
                expected,
                new_val,
                None,
            )
            .unwrap()
    }

    fn sql_col(rt: &RedDBRuntime, sql: &str, col: &str) -> Option<Value> {
        rt.execute_query(sql).unwrap().result.records[0]
            .get(col)
            .cloned()
    }

    fn run_concurrent<F>(rt: &Arc<RedDBRuntime>, threads: usize, f: F)
    where
        F: Fn(usize, &RedDBRuntime, &Barrier) + Send + Sync + 'static,
    {
        let barrier = Arc::new(Barrier::new(threads));
        let f = Arc::new(f);
        let handles: Vec<_> = (0..threads)
            .map(|i| {
                let (rt, barrier, f) = (Arc::clone(rt), Arc::clone(&barrier), Arc::clone(&f));
                std::thread::spawn(move || f(i, &rt, &barrier))
            })
            .collect();
        for h in handles {
            h.join().expect("worker should finish");
        }
    }

    fn seed_expiring_tagged(rt: &RedDBRuntime, key: &str, val: i64) {
        ops(rt)
            .set_with_tags_and_metadata_for_model(
                CollectionModel::Kv,
                "kv_default",
                key,
                Value::Integer(val),
                Some(60_000),
                &["daily".to_string()],
                false,
                Vec::new(),
            )
            .expect("seed put");
    }

    fn assert_preserved_tags_and_ttl(rt: &RedDBRuntime, key: &str, label: &str) {
        assert_eq!(
            rt.inner.kv_tag_index.tags_for_key("kv_default", key),
            vec!["daily".to_string()],
            "{label} must not drop the key's tags"
        );
        let entity = ops(rt)
            .get_entity(CollectionModel::Kv, "kv_default", key)
            .expect("lookup")
            .expect("key still present");
        let meta = rt
            .inner
            .db
            .snapshot()
            .store()
            .get_metadata("kv_default", entity.id)
            .expect("kv entry carries metadata");
        assert!(
            meta.get("_ttl_ms").is_some(),
            "{label} without EXPIRE must not make an expiring key permanent; metadata was {meta:?}"
        );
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
        let summarize = |entries: Vec<(String, UnifiedEntity)>| {
            entries
                .into_iter()
                .map(|(k, e)| (k, e.id))
                .collect::<Vec<_>>()
        };
        for versioned in [false, true] {
            runtime
                .vcs_set_versioned("bounded_keys", versioned)
                .expect("versioning");
            let kv = ops(&runtime);
            for prefix in [None, Some("app."), Some("missing")] {
                let expected = summarize(
                    kv.latest_kv_entries("bounded_keys", prefix, usize::MAX)
                        .expect("full"),
                );
                for count in [0, 1, 3, 100] {
                    let actual = summarize(
                        kv.latest_kv_entries("bounded_keys", prefix, count)
                            .expect("bounded"),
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
                .map(|r| r.get("key").cloned())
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
        let kv = ops(&runtime);
        let (full, all_allocs) = measure_allocations(|| {
            kv.latest_kv_entries("payload_keys", None, usize::MAX)
                .expect("full")
        });
        let (bounded, allocs) = measure_allocations(|| {
            kv.latest_kv_entries("payload_keys", None, 3)
                .expect("bounded")
        });
        assert_eq!(
            bounded.iter().map(|(k, e)| (k, e.id)).collect::<Vec<_>>(),
            full.iter()
                .take(3)
                .map(|(k, e)| (k, e.id))
                .collect::<Vec<_>>()
        );
        assert!(
            allocs.peak_live_bytes < all_allocs.peak_live_bytes / 8,
            "{allocs:?} / {all_allocs:?}"
        );
        eprintln!(
            "KV list temporary peak bytes, full/3 keys: {} / {}",
            all_allocs.peak_live_bytes, allocs.peak_live_bytes
        );
    }

    #[cfg(unix)]
    #[test]
    fn paged_replacements_batch_value_ttl_and_tags_across_cold_boots() {
        use crate::api::DurabilityMode;
        use crate::storage::profile::StorageDeployPreset;

        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let dir = tempfile::tempdir().expect("directory");
            let options = RedDBOptions::persistent(dir.path().join("keys.rdb"))
                .with_durability_mode(mode)
                .with_memory_budget(64 * 1024 * 1024)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile");
            for generation in 0..3 {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
                let kv = ops(&runtime);
                if generation > 0 {
                    assert_eq!(
                        kv_get(&runtime, "keys", "item"),
                        Some(Value::Integer(generation - 1))
                    );
                    assert_eq!(
                        kv.existing_ttl_ms("keys", "item").expect("TTL"),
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
                    .filter(|r| {
                        matches!(
                            &r.as_ref().expect("record").1,
                            crate::storage::wal::WalRecord::TxCommitBatch { .. }
                        )
                    })
                    .count()
                };
                let before = batches();
                kv.set_with_tags(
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
                assert!(super::super::kv_write::atomic_available(&runtime, "keys").expect("atomic"));
                assert_eq!(
                    kv_get(&runtime, "keys", "item"),
                    Some(Value::Integer(generation))
                );
                runtime.checkpoint().expect("checkpoint");
            }
        }
    }

    #[test]
    fn keyed_overwrite_and_metadata_share_one_durable_publication() {
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join("atomic.rdb");
        {
            let runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_durability_mode(crate::api::DurabilityMode::Strict),
            )
            .expect("runtime");
            kv_set(&runtime, "keys", "item", Value::Integer(1));
            let before = crate::storage::EmbeddedRdbArtifact::open(&path).expect("before");
            ops(&runtime)
                .set_with_tags(
                    "keys",
                    "item",
                    Value::Integer(2),
                    Some(600_000),
                    &["daily".into()],
                    false,
                )
                .expect("replace");
            let after = crate::storage::EmbeddedRdbArtifact::open(&path).expect("after");
            assert_eq!(
                after.selected_superblock.generation,
                before.selected_superblock.generation + 1
            );
            assert_eq!(
                runtime.db().store().get_collection("keys").unwrap().count(),
                1
            );
        }
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
        assert_eq!(kv_get(&runtime, "keys", "item"), Some(Value::Integer(2)));
        assert_eq!(
            ops(&runtime).existing_ttl_ms("keys", "item").expect("TTL"),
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
        let value = Value::Array(vec![Value::Integer(7)]);
        let (_, id) = ops(&runtime)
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
            ("rid", Value::UnsignedInteger(id.raw())),
            ("created_at", Value::UnsignedInteger(entity.created_at)),
            ("updated_at", Value::UnsignedInteger(entity.updated_at)),
            ("collection", Value::text("projected")),
            ("kind", Value::text("kv")),
            ("tenant", Value::Null),
            ("key", Value::text("item")),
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
            assert_eq!(record.get(field), Some(&Value::Null), "{field}");
        }
        assert_eq!(record.get("tags"), Some(&super::kv_tags_value(&[])));
    }

    #[test]
    fn kv_key_lookup_rebuilds_after_reopen() {
        let dir = tempfile::tempdir().expect("temporary database");
        let path = dir.path().join("keys.rdb");
        {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
            for stmt in [
                "KV PUT indexed.alpha = 'first'",
                "KV PUT indexed.beta = 'second'",
                "KV PUT indexed.alpha = 'updated'",
                "KV DELETE indexed.beta",
                "KV PUT indexed.gamma = 'third'",
            ] {
                runtime.execute_query(stmt).expect("KV mutation");
            }
        }
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
        for (key, expected) in [
            ("alpha", Some("updated")),
            ("beta", None),
            ("gamma", Some("third")),
            ("absent", None),
        ] {
            assert_eq!(kv_get(&runtime, "indexed", key), expected.map(Value::text));
        }
        kv_set(&runtime, "indexed", "beta", Value::text("reused"));
        assert_eq!(
            kv_get(&runtime, "indexed", "beta"),
            Some(Value::text("reused"))
        );
    }

    #[test]
    fn concurrent_put_if_not_exists_has_exactly_one_winner() {
        const THREADS: usize = 8;
        let runtime = Arc::new(rt());
        let winners = Arc::new(AtomicUsize::new(0));
        let winners_ref = Arc::clone(&winners);
        run_concurrent(&runtime, THREADS, move |i, runtime, barrier| {
            barrier.wait();
            let (inserted, _) = ops(runtime)
                .set_with_tags_and_metadata_for_model(
                    CollectionModel::Kv,
                    "kv_default",
                    "once",
                    Value::Integer(i as i64),
                    None,
                    &[],
                    true,
                    Vec::new(),
                )
                .expect("put should succeed");
            if inserted {
                winners_ref.fetch_add(1, Ordering::Relaxed);
            }
        });
        assert_eq!(
            winners.load(Ordering::Relaxed),
            1,
            "exactly one racer may report having inserted the key"
        );
    }

    #[test]
    fn incr_missing_key_initialises_at_by() {
        let r = rt();
        assert_eq!(kv_incr(&r, "missing", 5), 5);
    }

    #[test]
    fn kv_runtime_stats_count_public_ops() {
        let r = rt();
        kv_set(&r, "kv_default", "profile", Value::text("alice"));
        let _ = kv_get(&r, "kv_default", "profile");
        ops(&r)
            .delete(CollectionModel::Kv, "kv_default", "profile")
            .unwrap();
        kv_incr(&r, "hits", 1);
        kv_cas(&r, "profile", None, Value::text("created"));
        kv_cas(
            &r,
            "profile",
            Some(&Value::text("different")),
            Value::text("ignored"),
        );

        let stats = r.stats().kv;
        assert_eq!(
            (
                stats.puts,
                stats.gets,
                stats.deletes,
                stats.incrs,
                stats.cas_success,
                stats.cas_conflict
            ),
            (1, 1, 1, 1, 1, 1)
        );
    }

    #[test]
    fn kv_invalidate_tags_removes_matching_entries_only() {
        let r = rt();
        r.execute_query("KV PUT sessions.blob = 'payload' TAGS [user:42, org:7]")
            .unwrap();
        assert_eq!(
            r.execute_query("INVALIDATE TAGS [org:99] FROM sessions")
                .unwrap()
                .affected_rows,
            0
        );
        assert_eq!(
            sql_col(&r, "KV GET sessions.blob", "value"),
            Some(Value::text("payload"))
        );
        assert_eq!(
            r.execute_query("INVALIDATE TAGS [user:42] FROM sessions")
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(
            sql_col(&r, "KV GET sessions.blob", "value"),
            Some(Value::Null)
        );
    }

    #[test]
    fn authenticated_kv_watch_and_deletes_apply_row_level_security() {
        let runtime = rt();
        let kv = ops(&runtime);
        for key in ["visible", "hidden"] {
            kv.set_with_tags(
                "guarded_cache",
                key,
                Value::text(key),
                None,
                &["shared".to_string()],
                false,
            )
            .expect("seed key");
        }
        for sql in [
            "CREATE POLICY watch_visible ON guarded_cache FOR SELECT USING (key='visible')",
            "CREATE POLICY delete_visible ON guarded_cache FOR DELETE USING (key='visible')",
            "ALTER TABLE guarded_cache ENABLE ROW LEVEL SECURITY",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let bundle = SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some(("alice".to_string(), Role::Write)),
            auth_principal: Some(crate::auth::UserId::platform("alice")),
            tenant: None,
        };
        with_snapshot_bundle(&bundle, || {
            let events = runtime.kv_watch_events_since_prefix("guarded_cache", "", 0, 100);
            assert!(!events.is_empty() && events.iter().all(|e| e.key == "visible"));
            assert!(!runtime
                .delete_kv("guarded_cache", "hidden")
                .expect("hidden delete"));
            assert_eq!(
                kv.invalidate_tags("guarded_cache", &["shared".to_string()])
                    .expect("invalidate"),
                1
            );
        });
        assert_eq!(kv_get(&runtime, "guarded_cache", "visible"), None);
        assert_eq!(
            kv_get(&runtime, "guarded_cache", "hidden"),
            Some(Value::text("hidden"))
        );
    }

    #[test]
    fn kv_runtime_stats_count_watch_streams_and_events() {
        let r = rt();
        assert_eq!(r.stats().kv.watch_streams_active, 0);
        {
            let mut stream = r.kv_watch_subscribe("kv_default", "watched", None);
            assert_eq!(r.stats().kv.watch_streams_active, 1);
            kv_set(&r, "kv_default", "watched", Value::Integer(1));
            assert_eq!(stream.poll_next().expect("watch event").key, "watched");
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
        let kv = ops(&runtime);
        let (_, id) = kv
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
                kv.try_tags_for_key("rate", "user:minute").expect("tags"),
                kv.existing_ttl_ms("rate", "user:minute").expect("TTL"),
            )
        });
        let (actual, reused) = measure_allocations(|| {
            kv.resident_counter_metadata("rate", "user:minute", id, None)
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
        let kv = ops(&runtime);
        runtime
            .execute_query("CREATE KV inventory")
            .expect("collection");
        runtime
            .vcs_set_versioned("inventory", true)
            .expect("version history");
        for (value, tag) in [(12, "old"), (7, "current")] {
            kv.set_with_tags(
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
            kv.incr(CollectionModel::Kv, "inventory", "stock", -2, None)
                .expect("dec"),
            5
        );
        assert_eq!(
            kv.existing_ttl_ms("inventory", "stock").expect("TTL"),
            Some(60_000)
        );
        assert_eq!(
            kv.try_tags_for_key("inventory", "stock").expect("tags"),
            ["current"]
        );
        assert_eq!(
            kv.incr(CollectionModel::Kv, "inventory", "stock", 3, Some(120_000))
                .expect("inc"),
            8
        );
        assert_eq!(
            kv.existing_ttl_ms("inventory", "stock").expect("new TTL"),
            Some(120_000)
        );
        assert_eq!(
            kv.try_tags_for_key("inventory", "stock").expect("tags"),
            ["current"]
        );
    }

    #[test]
    fn incr_preserves_ttl_and_tags_it_was_not_asked_to_change() {
        let r = rt();
        seed_expiring_tagged(&r, "hits", 1);
        kv_incr(&r, "hits", 1);
        assert_preserved_tags_and_ttl(&r, "hits", "INCR");
    }

    #[test]
    fn cas_preserves_ttl_and_tags_it_was_not_asked_to_change() {
        let r = rt();
        seed_expiring_tagged(&r, "flag", 1);
        let (swapped, _) = kv_cas(&r, "flag", Some(&Value::Integer(1)), Value::Integer(2));
        assert!(swapped, "expected value matched, so the swap must apply");
        assert_preserved_tags_and_ttl(&r, "flag", "CAS");
    }

    #[test]
    fn incr_existing_integer_accumulates() {
        let r = rt();
        kv_incr(&r, "ctr", 1);
        kv_incr(&r, "ctr", 1);
        assert_eq!(kv_incr(&r, "ctr", 1), 3);
    }

    #[test]
    fn decr_via_negative_by() {
        let r = rt();
        kv_incr(&r, "stock", 10);
        assert_eq!(kv_incr(&r, "stock", -3), 7);
    }

    #[test]
    fn concurrent_incr_single_key_is_atomic() {
        const THREADS: usize = 8;
        const ITERS: usize = 1000;
        let runtime = Arc::new(rt());
        run_concurrent(&runtime, THREADS, |_, runtime, barrier| {
            barrier.wait();
            for _ in 0..ITERS {
                kv_incr(runtime, "counter", 1);
            }
        });
        assert_eq!(
            kv_get(&runtime, "kv_default", "counter"),
            Some(Value::Integer((THREADS * ITERS) as i64))
        );
    }

    #[test]
    fn incr_on_string_value_returns_error() {
        let r = rt();
        kv_set(&r, "kv_default", "name", Value::text("alice"));
        let err = ops(&r)
            .incr(CollectionModel::Kv, "kv_default", "name", 1, None)
            .unwrap_err();
        assert!(err.to_string().contains("non-integer"));
    }

    #[test]
    fn cas_matching_value_succeeds() {
        let r = rt();
        kv_set(&r, "kv_default", "lock", Value::text("free"));
        assert_eq!(
            kv_cas(&r, "lock", Some(&Value::text("free")), Value::text("held")),
            (true, Some(Value::text("free")))
        );
        assert_eq!(kv_get(&r, "kv_default", "lock"), Some(Value::text("held")));
    }

    #[test]
    fn concurrent_cas_allows_one_success_per_round() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 100;
        let runtime = Arc::new(rt());
        kv_set(&runtime, "kv_default", "cas_counter", Value::Integer(0));
        let finish_round = Arc::new(Barrier::new(THREADS));
        let successes = Arc::new(AtomicUsize::new(0));
        let (finish_ref, successes_ref) = (Arc::clone(&finish_round), Arc::clone(&successes));
        run_concurrent(&runtime, THREADS, move |_, runtime, start_round| {
            for round in 0..ROUNDS {
                start_round.wait();
                if kv_cas(
                    runtime,
                    "cas_counter",
                    Some(&Value::Integer(round as i64)),
                    Value::Integer((round + 1) as i64),
                )
                .0
                {
                    successes_ref.fetch_add(1, Ordering::SeqCst);
                }
                finish_ref.wait();
            }
        });
        assert_eq!(successes.load(Ordering::SeqCst), ROUNDS);
        assert_eq!(
            kv_get(&runtime, "kv_default", "cas_counter"),
            Some(Value::Integer(ROUNDS as i64))
        );
    }

    #[test]
    fn cas_mismatching_value_fails() {
        let r = rt();
        kv_set(&r, "kv_default", "lock", Value::text("free"));
        assert_eq!(
            kv_cas(
                &r,
                "lock",
                Some(&Value::text("held")),
                Value::text("worker-7")
            ),
            (false, Some(Value::text("free")))
        );
        assert_eq!(kv_get(&r, "kv_default", "lock"), Some(Value::text("free")));
    }

    #[test]
    fn cas_expect_null_on_missing_key_creates() {
        let r = rt();
        assert_eq!(
            kv_cas(&r, "new_key", None, Value::text("created")),
            (true, None)
        );
        assert_eq!(
            kv_get(&r, "kv_default", "new_key"),
            Some(Value::text("created"))
        );
    }

    #[test]
    fn cas_expect_null_on_existing_key_fails() {
        let r = rt();
        kv_set(&r, "kv_default", "taken", Value::text("worker-1"));
        assert_eq!(
            kv_cas(&r, "taken", None, Value::text("worker-2")),
            (false, Some(Value::text("worker-1")))
        );
    }

    #[test]
    fn cas_via_sql_roundtrip() {
        let r = rt();
        r.execute_query("KV PUT lock = 'free'").unwrap();
        assert_eq!(
            sql_col(&r, "KV CAS lock EXPECT 'free' SET 'held'", "ok"),
            Some(Value::Boolean(true))
        );
        assert_eq!(
            sql_col(&r, "KV CAS lock EXPECT 'free' SET 'held'", "ok"),
            Some(Value::Boolean(false))
        );
    }

    #[test]
    fn cas_expect_null_via_sql() {
        let r = rt();
        assert_eq!(
            sql_col(&r, "KV CAS singleton EXPECT NULL SET 'first'", "ok"),
            Some(Value::Boolean(true))
        );
        assert_eq!(
            sql_col(&r, "KV CAS singleton EXPECT NULL SET 'second'", "ok"),
            Some(Value::Boolean(false))
        );
    }

    #[test]
    fn incr_via_sql_roundtrip() {
        let r = rt();
        assert_eq!(
            sql_col(&r, "KV INCR hits", "value"),
            Some(Value::Integer(1))
        );
        assert_eq!(
            sql_col(&r, "KV INCR hits BY 4", "value"),
            Some(Value::Integer(5))
        );
    }

    #[test]
    fn concurrent_self_referential_update_is_atomic() {
        const THREADS: usize = 8;
        const ITERS: usize = 100;
        let runtime = Arc::new(rt());
        runtime
            .execute_query("CREATE TABLE counters (id INT, n INT)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO counters (id, n) VALUES (1, 0)")
            .unwrap();
        run_concurrent(&runtime, THREADS, |_, runtime, barrier| {
            barrier.wait();
            for _ in 0..ITERS {
                runtime
                    .execute_query("UPDATE counters SET n = n + 1 WHERE id = 1")
                    .unwrap();
            }
        });
        assert_eq!(
            sql_col(&runtime, "SELECT n FROM counters WHERE id = 1", "n"),
            Some(Value::Integer((THREADS * ITERS) as i64))
        );
    }

    #[test]
    fn watch_stream_delivers_key_events_in_lsn_order() {
        use crate::replication::cdc::ChangeOperation;
        let r = rt();
        let kv = ops(&r);
        let mut stream = r.kv_watch_subscribe("kv_default", "seq", None);
        kv_set(&r, "kv_default", "seq", Value::Integer(1));
        kv.incr(CollectionModel::Kv, "kv_default", "seq", 1, None)
            .unwrap();
        kv.delete(CollectionModel::Kv, "kv_default", "seq").unwrap();
        kv_set(&r, "kv_default", "seq", Value::Integer(9));
        let mut events = Vec::new();
        while let Some(event) = stream.poll_next() {
            events.push(event);
            if events.len() == 4 {
                break;
            }
        }
        assert_eq!(
            events.iter().map(|e| e.op).collect::<Vec<_>>(),
            vec![
                ChangeOperation::Insert,
                ChangeOperation::Update,
                ChangeOperation::Delete,
                ChangeOperation::Insert
            ]
        );
        assert!(events.windows(2).all(|p| p[0].lsn < p[1].lsn));
    }

    #[test]
    fn watch_prefix_stream_delivers_matching_events_only() {
        let r = rt();
        let mut stream = r.kv_watch_subscribe_prefix("kv_default", "acct:", None);
        kv_set(&r, "kv_default", "acct:1", Value::Integer(1));
        kv_set(&r, "kv_default", "session:1", Value::Integer(2));
        kv_set(&r, "kv_default", "acct:2", Value::Integer(3));
        assert_eq!(stream.poll_next().expect("first").key, "acct:1");
        assert_eq!(stream.poll_next().expect("second").key, "acct:2");
        assert!(stream.poll_next().is_none());
    }

    #[test]
    fn watch_stream_resume_from_lsn_delivers_missed_events_without_duplicates() {
        let r = rt();
        let mut stream = r.kv_watch_subscribe("kv_default", "resume", None);
        let mut last_lsn = 0;
        for value in 0..5 {
            kv_set(&r, "kv_default", "resume", Value::Integer(value));
            last_lsn = stream.poll_next().expect("initial event").lsn;
        }
        drop(stream);
        for value in 5..55 {
            kv_set(&r, "kv_default", "resume", Value::Integer(value));
        }
        let expected_lsns: Vec<u64> = r
            .kv_watch_events_since("kv_default", "resume", last_lsn, 200)
            .into_iter()
            .map(|e| e.lsn)
            .collect();
        assert!(!expected_lsns.is_empty());
        let mut resumed = r.kv_watch_subscribe("kv_default", "resume", Some(last_lsn));
        let mut lsns = Vec::new();
        while let Some(event) = resumed.poll_next() {
            lsns.push(event.lsn);
            if lsns.len() == expected_lsns.len() {
                break;
            }
        }
        assert_eq!(lsns, expected_lsns);
        assert!(lsns.iter().all(|lsn| *lsn > last_lsn));
        assert!(lsns.windows(2).all(|p| p[0] < p[1]));
        assert!(resumed.poll_next().is_none());
    }

    #[test]
    fn watch_stream_slow_consumer_drops_oldest_buffered_events() {
        let r = rt();
        let mut stream = r.kv_watch_subscribe("kv_default", "slow", None);
        for value in 0..1_200 {
            kv_set(&r, "kv_default", "slow", Value::Integer(value));
        }
        let event = stream.poll_next().expect("tail event after drops");
        assert!(event.lsn > 1 && event.dropped_event_count > 0);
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
        for sql in ["BEGIN", "KV PUT rollback_key = 'dirty'", "ROLLBACK"] {
            r.execute_query(sql).unwrap();
        }
        assert!(stream.poll_next().is_none());
    }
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
