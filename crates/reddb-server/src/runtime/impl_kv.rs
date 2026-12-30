use crate::application::entity::CreateKvInput;
use crate::application::ports::RuntimeEntityPort;
use crate::auth::policies::ResourceRef;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::replication::cdc::{ChangeOperation, KvWatchEvent};
use crate::runtime::audit_log::{
    AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome as AuditOutcome,
};
use crate::runtime::control_events::{
    ActorRef, ControlEvent, ControlEventCtx, ControlEventLedger, EventKind,
    Outcome as ControlOutcome, Sensitivity,
};
use crate::runtime::mvcc_lifecycle::ReplacedVersion;
use crate::runtime::rls_injection::entity_passes_rls_action;
use crate::runtime::write_gate::WriteKind;
use crate::storage::memory_pools::MemoryPool;
use crate::storage::transaction::snapshot::Xid;
use crate::storage::unified::{Metadata, MetadataValue};
use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity, UnifiedStore};
use reddb_rql::ast::{KvCommand, PolicyAction, QueryExpr};
use reddb_rql::modes::QueryMode;
use reddb_types::encoding::hex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use super::authz::policy_columns::runtime_iam_context;
use super::execution_context::{caller_account, CurrentSnapshotGuard};
use super::impl_config_secret::show_secrets_allows_key;
use super::impl_core::{current_auth_identity, current_connection_id, current_tenant};
use super::kv_read::KvReadResolver;
use super::kv_write;
use super::*;

mod transactions;

#[derive(Clone)]
pub(super) struct PendingVaultWrite {
    collection: String,
    entity: UnifiedEntity,
    metadata: Metadata,
    tenant: Option<String>,
    key: String,
    base_id: Option<EntityId>,
    previous_id: Option<EntityId>,
    writer_xid: u64,
    applied: bool,
}

pub const KV_DEFAULT_COLLECTION: &str = "kv_default";

fn vault_master_key_ref(collection: &str) -> String {
    format!("red.vault.{collection}.master_key")
}

pub(super) fn keyed_model_name(model: CollectionModel) -> &'static str {
    match model {
        CollectionModel::KV => "kv",
        CollectionModel::VAULT => "vault",
        CollectionModel::CONFIG => "config",
        _ => "collection",
    }
}

#[derive(Debug, Clone)]
struct VaultEntry {
    id: EntityId,
    key: String,
    value: Value,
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

pub(crate) fn is_retired_config_alias(collection: &str) -> bool {
    collection
        .trim()
        .trim_matches('.')
        .eq_ignore_ascii_case("red_config")
}

pub(crate) fn is_red_config_name(collection: &str) -> bool {
    let normalized = collection.trim().trim_matches('.').to_ascii_lowercase();
    normalized == "red" || normalized == "red.config" || is_retired_config_alias(&normalized)
}

pub(crate) fn retired_config_alias_error() -> RedDBError {
    RedDBError::query("collection name `red_config` is reserved (retired); configuration lives in red.config, read and written through SHOW CONFIG / SET CONFIG or the /config API")
}

pub(crate) fn reject_red_config_kv(collection: &str) -> RedDBResult<()> {
    crate::bail_if!(is_red_config_name(collection), RedDBError::query("permission denied: red.config is not a KV collection; use SET CONFIG, SHOW CONFIG or the /config API"));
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

    fn store(&self) -> Arc<UnifiedStore> {
        self.runtime.db().store()
    }

    fn vault_lock_key(&self, key: &str) -> String {
        format!("vault/{}/{}", self.tenant.as_deref().unwrap_or(""), key)
    }

    fn vault_row_in_scope(&self, row: &RowData) -> bool {
        let tenant = row.get_field("_vault_tenant").and_then(|v| match v {
            Value::Text(t) => Some(t.as_ref()),
            _ => None,
        });
        tenant == self.tenant.as_deref()
    }

    pub fn set(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        value: Value,
        ttl: Option<u64>,
        nx: bool,
    ) -> RedDBResult<(bool, EntityId)> {
        self.set_inner(model, col, key, value, ttl, &[], nx, vec![])
    }

    pub fn set_with_tags(
        &self,
        col: &str,
        key: &str,
        value: Value,
        ttl: Option<u64>,
        tags: &[String],
        nx: bool,
    ) -> RedDBResult<(bool, EntityId)> {
        self.set_inner(CollectionModel::KV, col, key, value, ttl, tags, nx, vec![])
    }

    pub fn set_with_tags_and_metadata(
        &self,
        col: &str,
        key: &str,
        value: Value,
        ttl: Option<u64>,
        tags: &[String],
        nx: bool,
        meta: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, EntityId)> {
        self.set_inner(CollectionModel::KV, col, key, value, ttl, tags, nx, meta)
    }

    fn with_kv_txn_wal_capture<T>(&self, f: impl FnOnce() -> RedDBResult<T>) -> RedDBResult<T> {
        if self.runtime.current_xid().is_some()
            && !UnifiedStore::deferred_store_wal_capture_active()
        {
            self.runtime.with_deferred_store_wal_if_transaction(f)
        } else {
            f()
        }
    }

    fn write_or_commit_xid(&self, collection: &str) -> Xid {
        self.runtime.write_xid(collection).unwrap_or_else(|| {
            let mgr = self.runtime.snapshot_manager();
            let xid = mgr.begin();
            mgr.commit(xid);
            xid
        })
    }

    fn with_kv_rmw_lock<T>(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        f: impl FnOnce(&UnifiedStore, bool, bool) -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(col),
        )?;
        let locks = self.runtime.locks_before_keys(col);
        let _held = locks.lock();
        let rmw_lock = self.runtime.inner.rmw_locks.lock_for(col, key);
        let _rmw_guard = rmw_lock.lock();
        let _latest = self.read_latest()?;
        let store = self.store();
        let versioned = self.is_versioned_collection(model, col)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _pub = (versioned || in_txn).then(|| store.vault_publication_lock.lock());
        f(&store, versioned, in_txn)
    }

    fn with_vault_write_lock<T>(
        &self,
        col: &str,
        key: &str,
        f: impl FnOnce(&UnifiedStore) -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let lock = self
            .runtime
            .inner
            .rmw_locks
            .lock_for(col, &self.vault_lock_key(key));
        let _guard = lock.lock();
        let store = self.store();
        let _vault_guard = store.vault_publication_lock.lock();
        let _snap = CurrentSnapshotGuard::install(self.runtime.vault_write_snapshot()?);
        self.ensure_declared_model(CollectionModel::VAULT, col)?;
        f(&store)
    }

    #[allow(clippy::too_many_arguments)]
    fn set_inner(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        value: Value,
        ttl: Option<u64>,
        tags: &[String],
        nx: bool,
        meta: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, EntityId)> {
        reject_red_config_kv(col)?;
        self.runtime.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(col),
        )?;
        let vault = model == CollectionModel::VAULT;
        let value = if vault {
            value
        } else {
            self.runtime.resolve_crypto_sentinel(value)?
        };
        if vault {
            self.runtime
                .check_vault_capability("vault:write", col, key)
                .map_err(RedDBError::Query)?;
        }
        let lk = if vault {
            self.vault_lock_key(key)
        } else {
            key.to_string()
        };
        let locks = self.runtime.locks_before_keys(col);
        let _held = locks.lock();
        let rmw = self.runtime.inner.rmw_locks.lock_for(col, &lk);
        let _rmw_guard = rmw.lock();
        self.set_holding_key(model, col, key, value, ttl, tags, nx, meta)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn set_holding_key(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        value: Value,
        ttl: Option<u64>,
        tags: &[String],
        nx: bool,
        meta: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, EntityId)> {
        let vault = model == CollectionModel::VAULT;
        let _latest = (!vault).then(|| self.read_latest()).transpose()?.flatten();
        let store = self.store();
        let ver = self.is_versioned_collection(model, col)?;
        let in_txn = self.runtime.current_xid().is_some();
        let _pub = (vault || ver || in_txn).then(|| store.vault_publication_lock.lock());
        let _snap = vault
            .then(|| {
                self.runtime
                    .vault_write_snapshot()
                    .map(CurrentSnapshotGuard::install)
            })
            .transpose()?;
        let run = || self.set_unlocked(model, col, key, value, ttl, tags, nx, meta);
        if vault {
            run()
        } else {
            self.with_kv_txn_wal_capture(run)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn set_unlocked(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        value: Value,
        ttl: Option<u64>,
        tags: &[String],
        nx: bool,
        mut meta: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<(bool, EntityId)> {
        let rt = self.runtime;
        if model == CollectionModel::KV {
            kv_write::check_may_write_keys(rt, col, !nx)?;
        }
        let versioned = self.is_versioned_collection(model, col)?;
        self.ensure_keyed_collection(model, col)?;

        if model == CollectionModel::VAULT {
            let latest = self.get_vault_entry(col, key)?;
            let was_present = latest.as_ref().is_some_and(|e| !e.tombstone);
            if nx && was_present {
                return Ok((false, latest.expect("checked present").id));
            }
            let entry = self.append_vault_version_unlocked(col, key, value, "put", false, tags)?;
            let op = if latest.is_some() {
                ChangeOperation::Update
            } else {
                ChangeOperation::Insert
            };
            rt.record_vault_watch(op, col, key, &entry, latest.as_ref());
            return Ok((!was_present, entry.id));
        }

        self.check_key_write(model, col, key, !nx)?;
        let action = if nx {
            PolicyAction::Select
        } else {
            PolicyAction::Update
        };
        let mut rows = self.rows_to_remove(model, col, key, action)?;
        let existing = rows
            .first()
            .and_then(|r| kv_value_from_entity(r).map(|v| (v, r.id)));
        let was_present = existing.is_some();
        if nx && was_present {
            rt.inner.kv_stats.incr_puts();
            return Ok((false, existing.unwrap().1));
        }

        let before = existing.as_ref().map(|(v, _)| Value::to_json(v));
        let op = if was_present {
            ChangeOperation::Update
        } else {
            ChangeOperation::Insert
        };
        let after = Some(Value::to_json(&value));
        let in_txn = rt.current_xid().is_some();
        let mvcc = versioned || in_txn;
        if in_txn {
            rt.record_pending_kv_keys(col, std::iter::once(key));
        }
        let atomic = kv_write::atomic_available(rt, col)?;
        if !mvcc && !atomic && !rows.is_empty() {
            self.delete_unlocked(model, col, key, PolicyAction::Update)?;
            rows.clear();
        }
        let older_rows = rows.split_off(rows.len().min(1));
        let prior = rows.pop();
        let previous = prior.as_ref().filter(|_| atomic).map(|r| r.id);
        let prior_ver = prior.filter(|_| mvcc);

        meta.extend(kv_write_metadata(ttl, tags));

        let input = CreateKvInput {
            collection: col.into(),
            key: key.into(),
            value,
            metadata: meta,
        };
        let (output_id, output_entity) = if mvcc {
            let out = kv_write::create(rt, input, previous)?;
            (out.id, out.entity)
        } else {
            (kv_write::create_returning_id(rt, input, previous)?, None)
        };
        if mvcc {
            let xid = self.write_or_commit_xid(col);
            if let Some(mut new_entity) = output_entity {
                if let Some(p) = &prior_ver {
                    new_entity.set_logical_id(p.logical_id());
                }
                self.restamp_xmin(col, new_entity, xid)?;
            }
            if let Some(p) = prior_ver {
                let epoch = rt.vcs_writer_epoch(col)?;
                let prev_xmax = epoch.map_or(p.xmax, |e| p.branch_xmax(e));
                let old_id = p.id;
                let replaced = ReplacedVersion::of(&p, epoch);
                self.tombstone_version(col, p, xid)?;
                if in_txn {
                    rt.record_pending_versioned_update(
                        current_connection_id(),
                        col,
                        old_id,
                        output_id,
                        xid,
                        prev_xmax,
                        replaced,
                    );
                    if !versioned {
                        rt.stage_kv_predecessor_delete_before_insert(col, old_id, output_id, xid)?;
                    }
                }
            }
        }
        if !older_rows.is_empty() {
            self.remove_rows(col, older_rows, mvcc)?;
        }
        if model == CollectionModel::KV {
            if !kv_tag_index_shed_for_backed(&self.store(), col) {
                rt.inner.kv_tag_index.replace(col, key, output_id, tags);
            }
            if let Some(prev) = previous {
                rt.record_kv_watch_event(
                    ChangeOperation::Delete,
                    col,
                    key,
                    prev.raw(),
                    before.clone(),
                    None,
                );
                rt.inner.kv_stats.incr_deletes();
            }
            rt.record_kv_watch_event(op, col, key, output_id.raw(), before, after);
            rt.inner.kv_stats.incr_puts();
        }
        Ok((!was_present, output_id))
    }

    pub fn get(
        &self,
        model: CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<Value>> {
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
        if model == CollectionModel::KV {
            self.runtime.inner.kv_stats.incr_gets();
        }
        Ok(result.map(|(v, _)| v))
    }

    pub fn delete(&self, model: CollectionModel, col: &str, key: &str) -> RedDBResult<bool> {
        let rt = self.runtime;
        reject_red_config_kv(col)?;
        rt.checkpoint_before_statement_for(super::memory_admission::WritePaceScope::Collection(
            col,
        ))?;
        let _row_policies = rt.prepare_entity_policies(col, &[PolicyAction::Delete])?;
        let locks = rt.locks_before_keys(col);
        let _held = locks.lock();
        let lock = (model != CollectionModel::VAULT).then(|| rt.inner.rmw_locks.lock_for(col, key));
        let _guard = lock.as_ref().map(|l| l.lock());
        let _latest = lock
            .is_some()
            .then(|| self.read_latest())
            .transpose()?
            .flatten();
        let store = self.store();
        let ver = self.is_versioned_collection(model, col)?;
        let in_txn = rt.current_xid().is_some();
        let _pub = (ver || in_txn).then(|| store.vault_publication_lock.lock());
        if model == CollectionModel::KV {
            rt.check_collection_privilege(PolicyAction::Delete, col)?;
            let Some(entity) = self.get_entity(model, col, key)? else {
                return Ok(false);
            };
            if !entity_passes_rls_action(rt, col, PolicyAction::Delete, &entity)? {
                return Ok(false);
            }
        }
        let run = || self.delete_unlocked(model, col, key, PolicyAction::Delete);
        if model == CollectionModel::VAULT {
            run()
        } else {
            self.with_kv_txn_wal_capture(run)
        }
    }

    fn delete_unlocked(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        action: PolicyAction,
    ) -> RedDBResult<bool> {
        let rt = self.runtime;
        self.ensure_declared_model(model, col)?;
        if model == CollectionModel::VAULT {
            rt.check_vault_capability("vault:write", col, key)
                .map_err(RedDBError::Query)?;
            let existed = self
                .get_vault_entry(col, key)?
                .is_some_and(|e| !e.tombstone);
            self.append_vault_version(col, key, Value::Null, "delete", true, &[])?;
            return Ok(existed);
        }
        let rows = self.rows_to_remove(model, col, key, action)?;
        let Some(newest) = rows.first() else {
            return Ok(false);
        };
        let (id, value) = (newest.id, kv_value_from_entity(newest));
        let ver = self.is_versioned_collection(model, col)? || rt.current_xid().is_some();
        rt.record_pending_kv_keys(col, std::iter::once(key));
        if !self.remove_rows(col, rows, ver)? {
            return Ok(false);
        }
        if model == CollectionModel::KV {
            rt.inner.kv_tag_index.remove(col, key);
            rt.record_kv_watch_event(
                ChangeOperation::Delete,
                col,
                key,
                id.raw(),
                value.as_ref().map(Value::to_json),
                None,
            );
            rt.inner.kv_stats.incr_deletes();
        }
        Ok(true)
    }

    fn remove_rows(&self, col: &str, rows: Vec<UnifiedEntity>, ver: bool) -> RedDBResult<bool> {
        let rt = self.runtime;
        if !ver {
            let ids: Vec<_> = rows.iter().map(|r| r.id).collect();
            let deleted = rt.delete_kv_entities_autocommit_atomic(col, &ids)?;
            let store = self.store();
            for id in &deleted {
                store.context_index().remove_entity(*id);
            }
            return Ok(!deleted.is_empty());
        }
        let in_txn = rt.current_xid().is_some();
        let xid = self.write_or_commit_xid(col);
        let epoch = rt.vcs_writer_epoch(col)?;
        for entity in rows {
            let id = entity.id;
            let prev_xmax = epoch.map_or(entity.xmax, |e| entity.branch_xmax(e));
            if !in_txn
                && rt.primary_replication().is_some()
                && !UnifiedStore::deferred_store_wal_capture_active()
            {
                rt.tombstone_kv_entity_autocommit_atomic(col, id, xid, prev_xmax, epoch)?;
            } else {
                let replaced = ReplacedVersion::of(&entity, epoch);
                self.tombstone_version(col, entity, xid)?;
                if in_txn {
                    rt.record_pending_tombstone(
                        current_connection_id(),
                        col,
                        id,
                        xid,
                        prev_xmax,
                        epoch,
                        replaced,
                    );
                }
            }
        }
        Ok(true)
    }

    fn delete_existing_for_replace_unlocked(&self, col: &str, id: EntityId) -> RedDBResult<()> {
        let store = self.store();
        if !self
            .runtime
            .delete_kv_entities_autocommit_atomic(col, &[id])?
            .is_empty()
        {
            store.context_index().remove_entity(id);
        }
        Ok(())
    }

    fn persist_updated_entity(
        store: &UnifiedStore,
        manager: &crate::storage::SegmentManager,
        col: &str,
        entity: UnifiedEntity,
    ) -> RedDBResult<()> {
        manager
            .update(entity.clone())
            .map_err(|err| crate::err!(Internal, "{err:?}"))?;
        store
            .persist_entities_to_pager(col, std::slice::from_ref(&entity))
            .map_err(RedDBError::internal)
    }

    fn tombstone_version(&self, col: &str, entity: UnifiedEntity, xid: Xid) -> RedDBResult<()> {
        let store = self.store();
        let _pub = store.vault_publication_lock.lock();
        let Some(manager) = store.get_collection(col) else {
            return Ok(());
        };
        let id = entity.id;
        let mut entity = manager
            .try_get(id, usize::MAX)?
            .ok_or_else(|| RedDBError::NotFound(id.to_string()))?;
        if let Some(epoch) = self.runtime.vcs_writer_epoch(col)? {
            entity.set_branch_xmax(epoch, xid);
        } else {
            entity.set_xmax(xid);
        }
        Self::persist_updated_entity(&store, &manager, col, entity)?;
        store.context_index().remove_entity(id);
        Ok(())
    }

    fn restamp_xmin(&self, col: &str, mut entity: UnifiedEntity, xid: Xid) -> RedDBResult<()> {
        let store = self.store();
        let Some(manager) = store.get_collection(col) else {
            return Ok(());
        };
        entity.set_xmin(xid);
        Self::persist_updated_entity(&store, &manager, col, entity)
    }

    fn existing_ttl_ms(&self, col: &str, key: &str) -> RedDBResult<Option<u64>> {
        let Some(entity) = self.get_entity(CollectionModel::KV, col, key)? else {
            return Ok(None);
        };
        Ok(self
            .store()
            .try_get_metadata(col, entity.id, usize::MAX)?
            .as_ref()
            .and_then(kv_stored_ttl_ms))
    }

    fn resolve_ttl(&self, col: &str, key: &str, ttl: Option<u64>) -> RedDBResult<Option<u64>> {
        match ttl {
            Some(ms) => Ok(Some(ms)),
            None => self.existing_ttl_ms(col, key),
        }
    }

    fn resident_counter_metadata(
        &self,
        col: &str,
        key: &str,
        id: EntityId,
        requested_ttl: Option<u64>,
    ) -> RedDBResult<(Vec<String>, Option<u64>)> {
        let tags = self.runtime.inner.kv_tag_index.tags_for_key(col, key);
        let ttl = match requested_ttl {
            Some(ms) => Some(ms),
            None => self
                .store()
                .try_get_metadata(col, id, usize::MAX)?
                .as_ref()
                .and_then(kv_stored_ttl_ms),
        };
        Ok((tags, ttl))
    }

    fn replace_kv_rmw_unlocked(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        value: Value,
        existing: Option<(&Value, EntityId)>,
        ttl: Option<u64>,
        tags: &[String],
        ver: bool,
        in_txn: bool,
        store: &UnifiedStore,
    ) -> RedDBResult<()> {
        if ver || in_txn {
            self.with_kv_txn_wal_capture(|| {
                self.set_unlocked(model, col, key, value, ttl, tags, false, Vec::new())
            })?;
            return Ok(());
        }
        let atomic = kv_write::atomic_available(self.runtime, col)?;
        let existing_id = existing.map(|(_, id)| id);
        let previous = atomic.then_some(existing_id).flatten();
        if !atomic {
            if let Some(id) = existing_id {
                self.delete_existing_for_replace_unlocked(col, id)?;
            }
        }
        let after = Some(Value::to_json(&value));
        let input = CreateKvInput {
            collection: col.into(),
            key: key.into(),
            value,
            metadata: kv_write_metadata(ttl, tags),
        };
        let id = kv_write::create_returning_id(self.runtime, input, previous)?;
        if !kv_tag_index_shed_for_backed(store, col) {
            self.runtime.inner.kv_tag_index.replace(col, key, id, tags);
        }
        let op = if existing.is_some() {
            ChangeOperation::Update
        } else {
            ChangeOperation::Insert
        };
        let before = existing.map(|(v, _)| Value::to_json(v));
        self.runtime
            .record_kv_watch_event(op, col, key, id.raw(), before, after);
        Ok(())
    }

    pub fn incr(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        by: i64,
        ttl: Option<u64>,
    ) -> RedDBResult<i64> {
        let rt = self.runtime;
        reject_red_config_kv(col)?;
        crate::bail_if!(
            model == CollectionModel::VAULT,
            RedDBError::invalid_op("VAULT INCR is not supported for sealed secrets")
        );
        kv_write::check_may_write_keys(rt, col, true)?;
        rt.checkpoint_before_statement_for(super::memory_admission::WritePaceScope::Collection(
            col,
        ))?;
        let locks = rt.locks_before_keys(col);
        let _held = locks.lock();
        let rmw_lock = rt.inner.rmw_locks.lock_for(col, key);
        if model == CollectionModel::KV
            && rt.primary_replication().is_some()
            && !self
                .store()
                .vault_publication_lock
                .is_owned_by_current_thread()
            && kv_write::atomic_available(rt, col)?
        {
            return super::kv_counter_queue::replicated_increment(rt, &rmw_lock, || {
                self.incr_locked(model, col, key, by, ttl)
            });
        }
        if let Some(_guard) = rmw_lock.try_lock() {
            return self.incr_locked(model, col, key, by, ttl);
        }
        #[cfg(test)]
        rt.index_store_ref()
            .mutation_test_hook(col, crate::runtime::MutationTestPhase::CounterKeyContended);
        if model == CollectionModel::KV {
            if let Some(res) = super::kv_counter_queue::increment(rt, &rmw_lock, col, key, by, ttl)?
            {
                return Ok(res);
            }
        }
        let _guard = rmw_lock.lock();
        self.incr_locked(model, col, key, by, ttl)
    }

    pub(super) fn incr_locked(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        by: i64,
        ttl: Option<u64>,
    ) -> RedDBResult<i64> {
        let rt = self.runtime;
        let _latest = self.read_latest()?;
        let store = self.store();
        let ver = self.is_versioned_collection(model, col)?;
        let in_txn = rt.current_xid().is_some();
        let _pub = (ver || in_txn).then(|| store.vault_publication_lock.lock());
        self.ensure_kv_collection(col)?;
        self.check_key_write(model, col, key, true)?;
        let existing = rt.get_kv(col, key)?;
        let overflow = || crate::err!(Internal, "INCR overflow in '{col}'");
        let cur: i64 = match existing.as_ref() {
            None => 0,
            Some((Value::Integer(n), _)) => *n,
            Some((Value::Float(f), _)) => {
                reddb_types::types::f64_to_i64(*f).ok_or_else(overflow)?
            }
            Some((other, _)) => {
                crate::bail!(
                    Internal,
                    "INCR on non-integer value of type {}",
                    other.data_type()
                );
            }
        };
        let next = cur.checked_add(by).ok_or_else(overflow)?;
        let resident_id = existing.as_ref().map(|(_, id)| *id).filter(|_| {
            !rt.db().options().mode.is_persistent()
                && !ver
                && !in_txn
                && !super::rls_injection::rls_is_enabled(rt, col)
                && !store.get_collection(col).is_some_and(|m| m.has_backing())
        });
        let (tags, ttl) = match resident_id {
            Some(id) => self.resident_counter_metadata(col, key, id, ttl)?,
            None => (
                self.try_tags_for_key(col, key)?,
                self.resolve_ttl(col, key, ttl)?,
            ),
        };
        self.replace_kv_rmw_unlocked(
            model,
            col,
            key,
            Value::Integer(next),
            existing.as_ref().map(|(v, id)| (v, *id)),
            ttl,
            &tags,
            ver,
            in_txn,
            &store,
        )?;
        rt.inner.kv_stats.incr_incrs();
        Ok(next)
    }

    pub(super) fn try_increment_group(
        &self,
        col: &str,
        key: &str,
        ttl: Option<u64>,
        deltas: &[i64],
    ) -> RedDBResult<Option<Vec<i64>>> {
        if deltas.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let rt = self.runtime;
        let _latest = self.read_latest()?;
        let db = rt.db();
        let store = db.store();
        let topology = rt.index_store_ref().collection_topology_lock(col);
        let _topology = topology.read();
        if !kv_write::atomic_available(rt, col)?
            || rt.primary_replication().is_some()
            || rt.has_cluster_coordinator()
            || rt.is_rls_enabled(col)
            || rt.tenant_column(col).is_some()
            || !rt.index_store_ref().list_indices(col).is_empty()
            || !db
                .collection_contract_arc(col)
                .is_some_and(|c| c.subscriptions.is_empty() && c.ai_policy.is_none())
        {
            return Ok(None);
        }
        let existing = rt.get_kv(col, key)?;
        let mut running = match &existing {
            None => 0,
            Some((Value::Integer(n), _)) => *n,
            _ => return Ok(None),
        };
        rt.check_write(WriteKind::Dml)?;
        rt.check_collection_privilege(PolicyAction::Insert, col)?;
        let mut values = Vec::with_capacity(deltas.len());
        for &delta in deltas {
            let Some(next) = running.checked_add(delta) else {
                return Ok(None);
            };
            running = next;
            values.push(next);
        }
        let tags = self.try_tags_for_key(col, key)?;
        let eff_ttl = self.resolve_ttl(col, key, ttl)?;
        if eff_ttl.is_some_and(|ms| ms < 1000) {
            return Ok(None);
        }
        let meta = Metadata::with_fields(kv_write_metadata(eff_ttl, &tags).into_iter().collect());
        let meta_opt = (!meta.fields.is_empty()).then_some(&meta);
        let fields = |v| {
            vec![
                ("key".into(), Value::text(key)),
                ("value".into(), Value::Integer(v)),
            ]
        };
        let bytes = super::memory_admission::estimate_row_growth(&fields(running))
            .saturating_mul(deltas.len() as u64);
        rt.check_memory_line(col, bytes)?;
        let Ok(_res) = rt.admit_non_evictable_growth(MemoryPool::SegmentArena, col, bytes) else {
            return Ok(None);
        };
        let (mut entities, mut ids) = (
            Vec::with_capacity(deltas.len()),
            Vec::with_capacity(deltas.len()),
        );
        for &v in &values {
            let mut entity = super::mutation::build_table_entity(&store, col, fields(v), &[], &[]);
            entity.set_xmin(rt.snapshot_manager().allocate_committed_xid());
            rt.stamp_vcs_creation(col, &mut entity)?;
            ids.push(entity.id);
            entities.push(entity);
        }
        let prev = existing.as_ref().map(|(_, id)| *id);
        let pub_guard = rt.index_store_ref().begin_indexed_mutation(col);
        if !store
            .publish_keyed_chain(col, key, entities, meta_opt, prev)
            .map_err(|e| crate::err!(Internal, "{e:?}"))?
        {
            return Ok(None);
        }
        drop(pub_guard);
        drop(_topology);
        if !kv_tag_index_shed_for_backed(&store, col) {
            rt.inner
                .kv_tag_index
                .replace(col, key, *ids.last().expect("nonempty group"), &tags);
        }
        let mut before = existing.map(|(v, _)| v.to_json());
        for (&v, id) in values.iter().zip(ids) {
            rt.cdc_emit(ChangeOperation::Insert, col, id.raw(), "kv")?;
            let op = if before.is_some() {
                ChangeOperation::Update
            } else {
                ChangeOperation::Insert
            };
            let after = Value::Integer(v).to_json();
            rt.record_kv_watch_event(op, col, key, id.raw(), before, Some(after.clone()));
            rt.inner.kv_stats.incr_incrs();
            before = Some(after);
        }
        Ok(Some(values))
    }

    pub fn cas(
        &self,
        model: CollectionModel,
        col: &str,
        key: &str,
        expected: Option<&Value>,
        new_value: Value,
        ttl_ms: Option<u64>,
    ) -> RedDBResult<(bool, Option<Value>)> {
        reject_red_config_kv(col)?;
        crate::bail_if!(
            model == CollectionModel::VAULT,
            RedDBError::invalid_op("VAULT CAS is not supported for sealed secrets")
        );
        kv_write::check_may_write_keys(self.runtime, col, true)?;
        let new_value = self.runtime.resolve_crypto_sentinel(new_value)?;
        self.with_kv_rmw_lock(model, col, key, |store, ver, in_txn| {
            self.ensure_kv_collection(col)?;
            let existing = self.runtime.get_kv(col, key)?;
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
            self.check_key_write(model, col, key, true)?;
            let tags = self.try_tags_for_key(col, key)?;
            let ttl = self.resolve_ttl(col, key, ttl_ms)?;
            let prev = existing.as_ref().map(|(v, id)| (v, *id));
            self.replace_kv_rmw_unlocked(
                model, col, key, new_value, prev, ttl, &tags, ver, in_txn, store,
            )?;
            self.runtime.inner.kv_stats.incr_cas_success();
            Ok((true, current))
        })
    }

    pub(crate) fn change<E>(
        &self,
        col: &str,
        key: &str,
        change: impl FnOnce(&Value) -> Result<Value, E>,
    ) -> RedDBResult<Option<Result<EntityId, E>>> {
        let model = CollectionModel::KV;
        reject_red_config_kv(col)?;
        kv_write::check_may_write_keys(self.runtime, col, true)?;
        self.with_kv_rmw_lock(model, col, key, |store, _, _| {
            let Some((value, id)) = self.runtime.get_kv(col, key)? else {
                return Ok(None);
            };
            let value = match change(&value) {
                Ok(v) => v,
                Err(e) => return Ok(Some(Err(e))),
            };
            let tags = self.try_tags_for_key(col, key)?;
            let mut meta = store
                .try_get_metadata(col, id, usize::MAX)?
                .unwrap_or_default();
            if let Some(end) = store.get(col, id).and_then(|row| {
                reddb_engine::storage::manager::metadata_expiry_deadline_ms(&row, &meta)
            }) {
                meta.set("_expires_at", MetadataValue::Timestamp(end));
            }
            meta.remove("_kv_tags");
            let fields = meta.fields.into_iter().collect();
            let (_, id) = self.with_kv_txn_wal_capture(|| {
                self.set_unlocked(model, col, key, value, None, &tags, false, fields)
            })?;
            Ok(Some(Ok(id)))
        })
    }

    pub fn invalidate_tags(&self, col: &str, tags: &[String]) -> RedDBResult<usize> {
        let rt = self.runtime;
        reject_red_config_kv(col)?;
        rt.check_write(WriteKind::Dml)?;
        rt.check_kv_invalidate_policy(col)?;
        rt.authorize_statement(&QueryExpr::KvCommand(KvCommand::InvalidateTags {
            collection: col.into(),
            tags: tags.to_vec(),
        }))?;
        self.ensure_kv_collection(col)?;
        if tags.is_empty() {
            return Ok(0);
        }
        let store = self.store();
        let ver = self.is_versioned_collection(CollectionModel::KV, col)?;
        let entries =
            if let Some(mgr) = store.get_collection(col).filter(|m| ver || m.has_backing()) {
                let mut keys = BTreeSet::new();
                super::function_budget::try_scan(
                    |visit| mgr.try_for_each_entity(usize::MAX, visit),
                    |e| {
                        if let Some(k) = kv_row_key(e, None) {
                            keys.insert(k.to_string());
                        }
                        true
                    },
                )?;
                let resolver = KvReadResolver::for_keyed_model(rt, CollectionModel::KV, col)?;
                let mut out = Vec::new();
                for key in keys {
                    if self
                        .try_tags_for_key(col, &key)?
                        .iter()
                        .any(|t| tags.contains(t))
                    {
                        if let Some(id) = resolver.identity(&key)? {
                            out.push((key, id));
                        }
                    }
                }
                out
            } else {
                rt.inner.kv_tag_index.entries_for_tags(col, tags)
            };
        if entries.is_empty() {
            return Ok(0);
        }
        let mut removed = 0usize;
        if ver || rt.current_xid().is_some() {
            let mut seen = HashSet::with_capacity(entries.len());
            for (key, _) in entries {
                if seen.insert(key.clone()) && self.delete(CollectionModel::KV, col, &key)? {
                    removed += 1;
                }
            }
            if removed > 0 {
                rt.inner.kv_stats.incr_deletes();
            }
            return Ok(removed);
        }
        let mut seen_ids = HashSet::with_capacity(entries.len());
        let mut eligible = Vec::with_capacity(entries.len());
        for (key, id) in entries {
            if !seen_ids.insert(id) {
                continue;
            }
            let Some(entity) = store
                .try_get(col, id, usize::MAX)
                .map_err(RedDBError::internal)?
            else {
                continue;
            };
            if !(entity_passes_rls_action(rt, col, PolicyAction::Select, &entity)?
                && entity_passes_rls_action(rt, col, PolicyAction::Delete, &entity)?)
            {
                continue;
            }
            eligible.push((key, id, kv_value_from_entity(&entity)));
        }
        if eligible.is_empty() {
            return Ok(0);
        }
        let ids: Vec<_> = eligible.iter().map(|(_, id, _)| *id).collect();
        let deleted: HashSet<_> = rt
            .delete_kv_entities_autocommit_atomic(col, &ids)?
            .into_iter()
            .collect();
        for (key, id, before) in eligible {
            if deleted.contains(&id) {
                store.context_index().remove_entity(id);
                rt.inner.kv_tag_index.remove(col, &key);
                rt.record_kv_watch_event(
                    ChangeOperation::Delete,
                    col,
                    &key,
                    id.raw(),
                    before.as_ref().map(Value::to_json),
                    None,
                );
                removed += 1;
            }
        }
        if removed > 0 {
            rt.inner.kv_stats.incr_deletes();
        }
        Ok(removed)
    }

    pub fn tags_for_key(&self, col: &str, key: &str) -> Vec<String> {
        self.try_tags_for_key(col, key).unwrap_or_default()
    }

    pub fn try_tags_for_key(&self, col: &str, key: &str) -> RedDBResult<Vec<String>> {
        let rt = self.runtime;
        reject_red_config_kv(col)?;
        let store = self.store();
        if !super::rls_injection::rls_is_enabled(rt, col)
            && !self.is_versioned_collection(CollectionModel::KV, col)?
            && rt.current_xid().is_none()
            && !rt.inner.transaction_state.has_active_transactions()
            && !store.get_collection(col).is_some_and(|m| m.has_backing())
        {
            return Ok(rt.inner.kv_tag_index.tags_for_key(col, key));
        }
        let _pub = store.vault_publication_lock.lock();
        let Some(id) =
            KvReadResolver::for_keyed_model(rt, CollectionModel::KV, col)?.identity(key)?
        else {
            return Ok(Vec::new());
        };
        Ok(store
            .try_get_metadata(col, id, usize::MAX)?
            .as_ref()
            .map(|m| metadata_string_array(m, "_kv_tags"))
            .unwrap_or_default())
    }

    fn ensure_kv_collection(&self, col: &str) -> RedDBResult<()> {
        self.ensure_keyed_collection(CollectionModel::KV, col)
    }

    fn ensure_keyed_collection(&self, model: CollectionModel, col: &str) -> RedDBResult<()> {
        let store = self.store();
        if store.get_collection(col).is_some() {
            return self.ensure_declared_model(model, col);
        }
        crate::bail_if!(
            model != CollectionModel::KV,
            NotFound,
            "{} collection '{col}' does not exist",
            keyed_model_name(model)
        );
        crate::bail_if!(
            !self.runtime.config_bool("kv.default_collection", true),
            NotFound,
            "kv collection '{col}' does not exist and auto-create is disabled \
                 (kv.default_collection = false)"
        );
        self.runtime
            .check_collection_privilege(PolicyAction::Insert, col)?;
        let _creating = store.vault_publication_lock.lock();
        let db = self.runtime.db();
        if !super::ddl::polymorphic_resolver::create_if_missing(&db, col, model)? {
            return self.ensure_declared_model(model, col);
        }
        self.runtime
            .db()
            .save_collection_contract(kv_collection_contract(col))
            .map(|_| ())
            .map_err(RedDBError::internal)
    }

    fn get_entry(
        &self,
        model: CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<(Value, EntityId)>> {
        let resolver = KvReadResolver::for_keyed_model(self.runtime, model, collection)?;
        Ok(resolver
            .record(key)?
            .and_then(|r| r.value.map(|v| (v, r.id))))
    }

    pub(super) fn read_latest(&self) -> RedDBResult<Option<CurrentSnapshotGuard>> {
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
        Ok(Some(CurrentSnapshotGuard::install(view)))
    }

    fn is_versioned_collection(
        &self,
        model: CollectionModel,
        collection: &str,
    ) -> RedDBResult<bool> {
        super::kv_read::is_versioned(self.runtime, model, collection)
    }

    fn check_key_write(
        &self,
        model: CollectionModel,
        collection: &str,
        key: &str,
        replaces: bool,
    ) -> RedDBResult<()> {
        KvReadResolver::for_keyed_model(self.runtime, model, collection)?.check_write(key, replaces)
    }

    fn rows_to_remove(
        &self,
        model: CollectionModel,
        collection: &str,
        key: &str,
        action: PolicyAction,
    ) -> RedDBResult<Vec<UnifiedEntity>> {
        KvReadResolver::for_keyed_model(self.runtime, model, collection)?
            .rows_to_remove(key, action)
    }

    fn get_entity(
        &self,
        model: CollectionModel,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<UnifiedEntity>> {
        KvReadResolver::for_keyed_model(self.runtime, model, collection)?.owned_entity(key)
    }

    fn latest_kv_entries(
        &self,
        col: &str,
        prefix: Option<&str>,
        entries_max: usize,
    ) -> RedDBResult<Vec<(String, UnifiedEntity)>> {
        self.ensure_declared_model(CollectionModel::KV, col)?;
        let _row_policies = self
            .runtime
            .prepare_entity_policies(col, &[PolicyAction::Select])?;
        let visible = |e: &UnifiedEntity| {
            super::rls_injection::admitted(entity_passes_rls_action(
                self.runtime,
                col,
                PolicyAction::Select,
                e,
            ))
        };
        let store = self.store();
        let Some(manager) = store.get_collection(col) else {
            return Ok(Vec::new());
        };
        let _pub = manager
            .has_backing()
            .then(|| store.vault_publication_lock.lock());
        let _ver = self.is_versioned_collection(CollectionModel::KV, col)?;
        let (snapshot, _retention) =
            if let Some(snap) = super::impl_core::capture_current_snapshot() {
                (snap, None)
            } else {
                let (snap, ret) = self.runtime.native_read_snapshot()?;
                (snap, Some(ret))
            };
        let has_scheduled_expiry = !manager.metadata_expiry_projection_ready()
            || manager.has_any_metadata_expiry_versions();
        let now_ms = current_unix_ms_u64();
        let budget_active = super::function_budget::active();
        if budget_active {
            super::function_budget::charge(0)?;
        }

        if !has_scheduled_expiry {
            let mut entries: BTreeMap<String, UnifiedEntity> = BTreeMap::new();
            super::function_budget::try_scan(
                |visit| manager.try_scan_for_each(Some(&snapshot), usize::MAX, visit),
                |entity| {
                    let Some(key) = kv_row_key(entity, prefix) else {
                        return true;
                    };
                    if beyond_window(&entries, entries_max, key) {
                        return true;
                    }
                    if entries
                        .get(key)
                        .is_none_or(|e| is_newer_kv_entity(entity, e))
                        && visible(entity)
                    {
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

        let mut live_results = Vec::new();
        let mut lower_bound: Option<String> = None;
        let mut pass = 0usize;
        loop {
            let remaining = entries_max.saturating_sub(live_results.len());
            let window_cap = match (entries_max, pass) {
                (0, _) => 0,
                (usize::MAX, _) => usize::MAX,
                (_, 0) => remaining,
                _ => remaining.max(32),
            };
            pass = pass.saturating_add(1);
            let mut candidates: BTreeMap<String, (UnifiedEntity, bool)> = BTreeMap::new();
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
                    let Some(key) = kv_row_key(entity, prefix) else {
                        return true;
                    };
                    if lower_bound.as_deref().is_some_and(|b| key <= b) {
                        return true;
                    }
                    if beyond_window(&candidates, window_cap, key) {
                        if window_cap > 0 {
                            saw_more_keys = true;
                        }
                        return true;
                    }
                    if candidates
                        .get(key)
                        .is_none_or(|(e, _)| is_newer_kv_entity(entity, e))
                        && visible(entity)
                    {
                        let expired = metadata
                            .as_ref()
                            .and_then(|m| {
                                reddb_engine::storage::manager::metadata_expiry_deadline_ms(
                                    entity, m,
                                )
                            })
                            .is_some_and(|d| d <= now_ms);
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

    fn decode_vault_entry(
        &self,
        entity: UnifiedEntity,
        metadata: Option<Metadata>,
    ) -> Option<VaultEntry> {
        let EntityData::Row(row) = entity.data else {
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

    fn get_vault_entry(&self, collection: &str, key: &str) -> RedDBResult<Option<VaultEntry>> {
        self.record_vault_read(collection, Some(key))?;
        let mut pending = None;
        self.visit_pending_vault_entries(collection, Some(key), |entry| pending = Some(entry));
        if pending.is_some() {
            return Ok(pending);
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

    fn visit_stored_vault(
        &self,
        col: &str,
        key_hint: Option<&str>,
        creation_only: bool,
        pred: impl Fn(&RowData) -> bool + Sync,
        mut visit: impl FnMut(VaultEntry),
    ) -> RedDBResult<()> {
        self.record_vault_read(col, key_hint)?;
        self.ensure_declared_model(CollectionModel::VAULT, col)?;
        let snapshot = self.runtime.vault_read_snapshot()?;
        let store = self.store();
        let Some(manager) = store.get_collection(col) else {
            return Ok(());
        };
        let _pub = manager
            .has_backing()
            .then(|| store.vault_publication_lock.lock());
        let records = super::keyed_spine::records_with_metadata(
            &manager,
            (!creation_only).then(|| snapshot.clone()),
            key_hint,
            |entity| {
                if creation_only {
                    let mut creation = entity.clone();
                    creation.set_xmax(0);
                    let epoch = creation.branch_version().map_or(0, |v| v.origin);
                    creation.set_branch_origin(epoch);
                    if !super::execution_context::entity_visible_with_context(
                        Some(&snapshot),
                        &creation,
                    ) {
                        return false;
                    }
                }
                entity
                    .data
                    .as_row()
                    .is_some_and(|row| self.vault_row_in_scope(row) && pred(row))
            },
        )?;
        for record in records {
            let (entity, metadata) = record?;
            if let Some(entry) = self.decode_vault_entry(entity, metadata) {
                visit(entry);
            }
        }
        Ok(())
    }

    fn visit_vault_versions(
        &self,
        col: &str,
        key: &str,
        include_superseded: bool,
        mut visit: impl FnMut(VaultEntry),
    ) -> RedDBResult<()> {
        let creation_only = include_superseded && self.runtime.vcs_is_versioned(col)?;
        let mut found = false;
        self.visit_stored_vault(
            col,
            Some(key),
            creation_only,
            |row| matches!(row.get_field("key"), Some(Value::Text(s)) if s.as_ref() == key),
            |entry| {
                if entry.key == key {
                    found = true;
                    visit(entry);
                }
            },
        )?;
        if !found {
            if let Some(entry) = self.legacy_vault_entry(col, key)? {
                visit(entry);
            }
        }
        self.visit_pending_vault_entries(col, Some(key), visit);
        Ok(())
    }

    fn latest_vault_entries(
        &self,
        col: &str,
        prefix: Option<&str>,
    ) -> RedDBResult<Vec<VaultEntry>> {
        let mut latest = BTreeMap::new();
        self.visit_stored_vault(
            col,
            None,
            false,
            |row| {
                prefix.is_none_or(
                    |p| matches!(row.get_field("key"), Some(Value::Text(k)) if k.starts_with(p)),
                )
            },
            |entry| super::keyed_spine::retain_latest_version(&mut latest, entry),
        )?;
        if col == "red.vault" && self.tenant.is_none() {
            if let Some(auth) = self.runtime.inner.auth_store.read().clone() {
                for key in auth.vault_kv_keys() {
                    if prefix.is_none_or(|p| key.starts_with(p)) && !latest.contains_key(&key) {
                        if let Some(entry) = self.legacy_vault_entry(col, &key)? {
                            super::keyed_spine::retain_latest_version(&mut latest, entry);
                        }
                    }
                }
            }
        }
        let mut pending_keys = HashSet::new();
        self.visit_pending_vault_entries(col, None, |entry| {
            if prefix.is_some_and(|p| !entry.key.starts_with(p)) {
                return;
            }
            if pending_keys.insert(entry.key.clone()) {
                latest.remove(&entry.key);
            }
            super::keyed_spine::retain_latest_version(&mut latest, entry);
        });
        Ok(latest
            .into_values()
            .filter(|e| prefix.is_none_or(|p| e.key.starts_with(p)))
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
            id: EntityId::new(0),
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
        col: &str,
        key: &str,
        value: Value,
        op: &str,
        tombstone: bool,
        tags: &[String],
    ) -> RedDBResult<VaultEntry> {
        self.with_vault_write_lock(col, key, |_| {
            self.append_vault_version_unlocked(col, key, value, op, tombstone, tags)
        })
    }

    fn append_vault_version_unlocked(
        &self,
        col: &str,
        key: &str,
        value: Value,
        op: &str,
        tombstone: bool,
        tags: &[String],
    ) -> RedDBResult<VaultEntry> {
        self.ensure_declared_model(CollectionModel::VAULT, col)?;
        let previous = self.get_vault_entry(col, key)?;
        let version = previous
            .as_ref()
            .map_or(0, |e| e.version)
            .checked_add(1)
            .ok_or_else(|| RedDBError::query("vault version overflow"))?;
        let stored_value = if tombstone {
            Value::Null
        } else {
            self.runtime
                .seal_vault_value_for_tenant(col, value, self.tenant.as_deref())?
        };
        let mut fields = vec![
            ("key".into(), Value::text(key)),
            ("value".into(), stored_value),
            ("version".into(), Value::Integer(version)),
            ("tombstone".into(), Value::Boolean(tombstone)),
            ("op".into(), Value::text(op)),
            (
                "created_at_ms".into(),
                Value::Integer(current_unix_ms() as i64),
            ),
        ];
        if let Some(tenant) = &self.tenant {
            fields.push(("_vault_tenant".into(), Value::text(tenant.clone())));
        }
        let mut row = RowData::new(Vec::new());
        row.named = Some(Box::new(fields.into_iter().collect()));
        let entity = UnifiedEntity::new(
            self.store().next_entity_id(),
            EntityKind::TableRow {
                table: Arc::from(col),
                row_id: 0,
            },
            EntityData::Row(row),
        );
        let meta = Metadata::with_fields(vault_tags_metadata(tags));
        let stored =
            self.stage_or_store_vault_version(col, key, entity, meta, previous.map(|e| e.id));
        super::execution_context::forget_current_secrets();
        stored
    }

    fn purge_vault_versions(&self, col: &str, key: &str) -> RedDBResult<usize> {
        crate::bail_if!(
            self.runtime.vcs_is_versioned(col)?,
            RedDBError::invalid_op("cannot purge vault versions retained by VCS")
        );
        self.runtime.reject_vault_transaction()?;
        self.with_vault_write_lock(col, key, |store| {
            let ids: Vec<_> = self
                .vault_versions(col, key)?
                .iter()
                .map(|e| e.id)
                .collect();
            let deleted = self.runtime.delete_vault_versions(col, &ids)?;
            super::execution_context::forget_current_secrets();
            for id in &deleted {
                store.context_index().remove_entity(*id);
            }
            let mut purged = deleted.len();
            if col == "red.vault" && self.tenant.is_none() && show_secrets_allows_key(key) {
                if let Some(auth) = self.runtime.inner.auth_store.read().clone() {
                    if auth.vault_kv_try_delete(key).map_err(RedDBError::query)? {
                        purged += 1;
                    }
                }
            }
            Ok(purged)
        })
    }

    fn ensure_declared_model(&self, model: CollectionModel, collection: &str) -> RedDBResult<()> {
        KvReadResolver::for_keyed_model(self.runtime, model, collection).map(|_| ())
    }
}

impl RedDBRuntime {
    pub fn export_vault_collection_records(&self, col: &str) -> RedDBResult<Vec<String>> {
        let db = self.db();
        let store = db.store();
        let _vault_guard = store.vault_publication_lock.lock();
        let contract = db
            .collection_contract(col)
            .ok_or_else(|| RedDBError::NotFound(col.into()))?;
        crate::bail_if!(
            contract.declared_model != CollectionModel::VAULT,
            RedDBError::query("native vault export requires a vault collection")
        );
        let manager = store
            .get_collection(col)
            .ok_or_else(|| RedDBError::NotFound(col.into()))?;
        let mut records = Vec::new();
        for record in super::keyed_spine::records_with_metadata(&manager, None, None, |_| true)? {
            let (entity, metadata) = record?;
            let encoded = hex::encode(UnifiedStore::serialize_entity_record(
                &entity,
                metadata.as_ref(),
                store.format_version(),
            ));
            records.push((entity.id, encoded));
        }
        records.sort_unstable_by_key(|(id, _)| id.raw());
        Ok(records.into_iter().map(|(_, encoded)| encoded).collect())
    }

    fn save_vault_collection_contract(&self, col: &str) -> RedDBResult<()> {
        let mut contract = kv_collection_contract(col);
        contract.declared_model = CollectionModel::VAULT;
        let db = self.db();
        db.save_collection_contract(contract)
            .map_err(RedDBError::internal)?;
        db.persist_metadata().map_err(RedDBError::internal)
    }

    pub fn import_vault_collection_records(
        &self,
        col: &str,
        records: &[String],
        format_version: u32,
    ) -> RedDBResult<usize> {
        self.reject_vault_transaction()?;
        let db = self.db();
        let store = db.store();
        let _vault_guard = store.vault_publication_lock.lock();
        crate::bail_if!(
            col.is_empty() || (col.starts_with("red.") && col != "red.vault"),
            RedDBError::query("invalid vault import collection")
        );
        crate::bail_if!(
            db.collection_contract(col)
                .is_some_and(|c| c.declared_model != CollectionModel::VAULT),
            RedDBError::query("cannot restore vault records into another collection model")
        );
        crate::bail_if!(
            store.get_collection(col).is_some_and(|m| m.count() != 0),
            RedDBError::query("vault restore requires an empty collection")
        );
        crate::bail_if!(
            !self
                .inner
                .auth_store
                .read()
                .as_ref()
                .is_some_and(|a| a.is_vault_backed() && a.vault_secret_key().is_some()),
            RedDBError::query("vault restore requires imported vault keys")
        );
        crate::bail_if!(
            format_version > store.format_version(),
            RedDBError::query("vault dump uses a newer storage format")
        );
        let mut decoded = Vec::with_capacity(records.len());
        for record in records {
            let bytes = hex::decode(record)
                .map_err(|_| RedDBError::query("invalid native vault dump record"))?;
            let (mut entity, metadata) =
                UnifiedStore::deserialize_vault_entity_record(&bytes, format_version)
                    .map_err(RedDBError::query)?;
            let EntityData::Row(row) = &entity.data else {
                return Err(RedDBError::query("vault dump requires rows"));
            };
            let Some(version) =
                super::keyed_spine::row_version(entity.id, row, entity.sequence_id as i64)
            else {
                return Err(RedDBError::query("invalid vault version record"));
            };
            if !version.tombstone {
                let tenant = row.get_field("_vault_tenant").and_then(|v| match v {
                    Value::Text(t) => Some(t.as_ref()),
                    _ => None,
                });
                self.unseal_vault_value_for_tenant(col, &version.value, tenant)?;
            }
            entity.id = EntityId::new(0);
            entity.set_xmin(0);
            entity.set_xmax(0);
            entity.kind = EntityKind::TableRow {
                table: Arc::from(col),
                row_id: 0,
            };
            decoded.push((entity, metadata));
        }
        if store.get_collection(col).is_none() {
            store.create_collection(col).map_err(RedDBError::internal)?;
        }
        self.save_vault_collection_contract(col)?;
        let count = decoded.len();
        for (entity, metadata) in decoded {
            let id = store.insert(col, entity).map_err(RedDBError::internal)?;
            if let Some(metadata) = metadata {
                store
                    .set_metadata(col, id, metadata)
                    .map_err(RedDBError::internal)?;
            }
        }
        self.invalidate_result_cache();
        Ok(count)
    }

    pub(crate) fn reject_vault_transaction(&self) -> RedDBResult<()> {
        crate::bail_if!(
            self.inner.transaction_state.in_transaction(current_connection_id()),
            RedDBError::query("vault administration cannot run inside a transaction; execute after COMMIT or ROLLBACK")
        );
        Ok(())
    }

    fn ensure_default_vault(&self) -> RedDBResult<()> {
        self.provision_default_vault_key()?;
        let lock = self.inner.rmw_locks.lock_for("red.vault", "initialize");
        let _guard = lock.lock();
        let store = self.db().store();
        if store.get_collection("red.vault").is_none() {
            store
                .create_collection("red.vault")
                .map_err(RedDBError::internal)?;
            self.save_vault_collection_contract("red.vault")?;
        }
        Ok(())
    }

    fn provision_default_vault_key(&self) -> RedDBResult<()> {
        let auth = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::query("secret storage requires an enabled, unsealed vault")
        })?;
        crate::bail_if!(
            !auth.is_vault_backed(),
            RedDBError::query("secret storage requires an enabled, unsealed vault")
        );
        auth.ensure_vault_secret_key_result()
            .map_err(RedDBError::query)
    }

    pub(crate) fn set_user_secret(&self, key: &str, value: Option<String>) -> RedDBResult<()> {
        self.check_vault_capability("vault:write", "red.vault", key)
            .map_err(RedDBError::Query)?;
        self.ensure_default_vault()?;
        let command = match value {
            Some(value) => KvCommand::Put {
                model: CollectionModel::VAULT,
                collection: "red.vault".into(),
                key: key.into(),
                value: Value::text(value),
                ttl_ms: None,
                tags: Vec::new(),
                if_not_exists: false,
            },
            None => KvCommand::Delete {
                model: CollectionModel::VAULT,
                collection: "red.vault".into(),
                key: key.into(),
            },
        };
        self.execute_kv_command("", &command)?;
        self.invalidate_result_cache();
        Ok(())
    }

    pub(crate) fn query_secret_value(&self, path: &str) -> RedDBResult<Option<Value>> {
        let (collection, key) = path.split_once('/').unwrap_or(("red.vault", path));
        let (collection, key, owner_tenant) = if collection == "platform" {
            let (collection, key) = key.split_once('.').ok_or_else(|| {
                RedDBError::query("platform secret expects platform.<vault>.<path>")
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
            self.record_vault_op(
                VaultOp::Use,
                collection,
                key,
                false,
                &reason,
                None,
                Vec::new(),
            )?;
            return Ok(None);
        }
        let entry = ops.get_vault_entry(collection, key)?;
        let value = match entry.as_ref() {
            Some(entry) if entry.tombstone => None,
            Some(_)
                if !self
                    .inner
                    .auth_store
                    .read()
                    .as_ref()
                    .is_some_and(|a| a.is_vault_backed()) =>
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
        self.record_vault_op(
            VaultOp::Use,
            collection,
            key,
            true,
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
        let mut push_secret = |collection: &str, key: &str, display_key: String| {
            if !show_secrets_allows_key(key)
                || prefix.is_some_and(|p| !display_key.starts_with(p))
                || self
                    .check_vault_capability("vault:read_metadata", collection, key)
                    .is_err()
            {
                return;
            }
            result.push(record_from([
                ("collection", Value::text(collection.to_string())),
                ("key", Value::text(display_key)),
                ("value", Value::text("***")),
                ("status", Value::text("active")),
            ]));
        };
        let mut default_keys = HashSet::new();
        let db = self.db();
        for col in db.store().list_collections() {
            if !db
                .collection_contract(&col)
                .is_some_and(|c| c.declared_model == CollectionModel::VAULT)
            {
                continue;
            }
            for entry in ops.latest_vault_entries(&col, None)? {
                if col == "red.vault" {
                    default_keys.insert(entry.key.clone());
                }
                if entry.tombstone {
                    continue;
                }
                let display = if col == "red.vault" {
                    entry.key.clone()
                } else {
                    format!("{col}.{}", entry.key)
                };
                push_secret(&col, &entry.key, display);
            }
        }
        if current_tenant().is_none() {
            if let Some(auth) = self.inner.auth_store.read().clone() {
                for key in auth.vault_kv_keys() {
                    if !default_keys.contains(&key) {
                        push_secret("red.vault", &key, key.clone());
                    }
                }
            }
        }
        result
            .records
            .sort_by_key(|r| r.get("key").map(Value::display_string));
        Ok(result)
    }

    pub(crate) fn seal_vault_value(&self, collection: &str, value: Value) -> RedDBResult<Value> {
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
        Ok(Value::Secret(payload))
    }

    fn vault_key_available(&self, collection: &str) -> bool {
        self.vault_encryption_key(collection).is_ok()
    }

    fn vault_encryption_key(&self, collection: &str) -> RedDBResult<[u8; 32]> {
        let auth_store = self.inner.auth_store.read().clone().ok_or_else(|| {
            RedDBError::query("vault sealed_unavailable: no key provider is configured")
        })?;
        crate::bail_if!(
            !auth_store.is_vault_backed(),
            RedDBError::query("vault sealed_unavailable: key provider is sealed")
        );
        if let Some(hex_key) = auth_store.vault_kv_get(&vault_master_key_ref(collection)) {
            return decode_vault_key(&hex_key);
        }
        auth_store.vault_secret_key().ok_or_else(|| {
            RedDBError::query("vault sealed_unavailable: cluster vault key is missing")
        })
    }

    fn unseal_vault_value(&self, collection: &str, sealed: &Value) -> RedDBResult<Value> {
        self.unseal_vault_value_for_tenant(collection, sealed, current_tenant().as_deref())
    }

    fn unseal_vault_value_for_tenant(
        &self,
        collection: &str,
        sealed: &Value,
        tenant: Option<&str>,
    ) -> RedDBResult<Value> {
        let Value::Secret(payload) = sealed else {
            return Err(RedDBError::query(
                "vault unseal failed: stored value is not sealed",
            ));
        };
        crate::bail_if!(
            payload.len() < 12,
            RedDBError::query("vault unseal failed: sealed payload is truncated")
        );
        let engine_limit =
            usize::try_from(self.memory_accounting().budget().resolved_bytes).unwrap_or(usize::MAX);
        let limit_bytes = self
            .db()
            .store()
            .get_collection(collection)
            .and_then(|m| m.backing_read_bytes_max())
            .map_or(engine_limit, |limit| limit.min(engine_limit));
        let limit_error = |required_bytes| {
            RedDBError::from(crate::storage::unified::StoreError::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            })
        };
        let cipher_bytes = payload.len().saturating_mul(2);
        let crypto_bytes = cipher_bytes.saturating_add(payload.len());
        crate::bail_if!(crypto_bytes > limit_bytes, limit_error(crypto_bytes));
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
            .map_err(|_| RedDBError::query("vault unseal failed: decryption failed"))?,
        );
        let (value, consumed) = Value::from_bytes_with_limit(
            &plaintext,
            limit_bytes - cipher_bytes,
        )
        .map_err(|error| match error {
            reddb_types::ValueError::ReadLimitExceeded { required_bytes, .. } => {
                limit_error(required_bytes.saturating_add(cipher_bytes))
            }
            other => crate::err!(Query, "vault unseal failed: bad plaintext value: {other}"),
        })?;
        crate::bail_if!(
            consumed != plaintext.len(),
            RedDBError::query("vault unseal failed: trailing plaintext bytes")
        );
        Ok(value)
    }

    pub(crate) fn peek_vault_unsealed(
        &self,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<Value>> {
        let Some(entry) = KvAtomicOps::new(self).get_vault_entry(collection, key)? else {
            return Ok(None);
        };
        if entry.tombstone {
            return Ok(None);
        }
        Ok(self.unseal_vault_value(collection, &entry.value).ok())
    }

    fn vault_target_resource(collection: &str, key: &str) -> String {
        if collection == "red.vault" {
            format!("red.vault/{}", key.to_ascii_lowercase())
        } else {
            format!("{collection}.{key}")
        }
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
            crate::bail_if!(
                super::execution_context::anonymous_request_active(),
                "a request without a login cannot use the vault; log in first".into()
            );
            if !auth_store.iam_authorization_enabled() {
                return Ok(());
            }
            return Err("IAM authorization is enabled; vault capability check requires an authenticated principal".into());
        };
        let tenant = current_tenant();
        let principal_id = caller_account(&principal);
        let resource_of = |key: &str| {
            let mut resource =
                ResourceRef::new("vault", Self::vault_target_resource(collection, key));
            if let Some(owner_tenant) = owner_tenant {
                resource = resource.with_tenant(owner_tenant.to_string());
            } else if tenant.is_some() {
                resource.name = format!("tenant/platform/{}", resource.name);
            }
            resource
        };
        let resource = resource_of(key);
        let others = super::rule_columns::other_key_names(key);
        let ctx = runtime_iam_context(role, &principal_id, tenant.as_deref());
        let denied = !others.is_empty() && {
            use crate::auth::policies::{evaluate, Decision, Policy};
            let policies = auth_store.effective_policies(&principal_id);
            let policies: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
            others.iter().any(|other| {
                matches!(
                    evaluate(&policies, action, &resource_of(other), &ctx),
                    Decision::Deny { .. }
                )
            })
        };
        let allowed = !denied
            && if owner_tenant != tenant.as_deref() {
                auth_store.check_policy_authz(&principal_id, action, &resource, &ctx)
            } else {
                auth_store.check_policy_authz_with_role(
                    &principal_id,
                    action,
                    &resource,
                    &ctx,
                    role,
                )
            };
        if allowed {
            Ok(())
        } else {
            Err(format!(
                "principal=`{principal}` action=`{action}` resource=`vault:{}` denied by IAM policy",
                Self::vault_target_resource(collection, key)
            ))
        }
    }

    fn audit_vault(
        &self,
        operation: &str,
        col: &str,
        key: &str,
        outcome: AuditOutcome,
        reason: &str,
        entry: Option<&VaultEntry>,
        include_version: bool,
    ) {
        use AuditFieldEscaper as Afe;
        let actor = Self::current_vault_actor();
        let req_id = Self::vault_request_id();
        let target = Self::vault_target_resource(col, key);
        let mut b = AuditEvent::builder(format!("vault/{operation}"))
            .principal(actor.clone())
            .source(AuditAuthSource::Password)
            .resource(format!("vault:{target}"))
            .outcome(outcome)
            .correlation_id(req_id.clone())
            .fields([
                Afe::field("actor", actor),
                Afe::field("collection", col),
                Afe::field("key", key),
                Afe::field("target", target),
                Afe::field("reason", reason),
                Afe::field("request_id", req_id),
                Afe::field("connection_id", current_connection_id()),
            ]);
        if let Some(tenant) = current_tenant() {
            b = b.tenant(tenant);
        }
        if let Some(e) = entry {
            b = if include_version {
                b.fields([
                    Afe::field("entity_id", e.id.raw()),
                    Afe::field("version", e.version),
                    Afe::field("sequence_id", e.sequence_id),
                ])
            } else {
                b.fields([
                    Afe::field("entity_id", e.id.raw()),
                    Afe::field("sequence_id", e.sequence_id),
                ])
            };
        }
        self.audit_log().record_event(b.build());
    }

    fn record_vault_watch(
        &self,
        op: ChangeOperation,
        col: &str,
        key: &str,
        entry: &VaultEntry,
        prev: Option<&VaultEntry>,
    ) {
        self.record_kv_watch_event(
            op,
            col,
            key,
            entry.id.raw(),
            prev.map(vault_entry_metadata_json),
            Some(vault_entry_metadata_json(entry)),
        );
    }

    fn emit_vault_meta(
        &self,
        col: &str,
        key: &str,
        allowed: bool,
        reason: &str,
        entry: Option<&VaultEntry>,
    ) -> RedDBResult<()> {
        let co = if allowed {
            ControlOutcome::Allowed
        } else {
            ControlOutcome::Denied
        };
        self.emit_vault_control_event(
            EventKind::VaultMetadataRead,
            co,
            "vault:read_metadata",
            col,
            key,
            reason,
            entry,
            vec![],
        )
    }

    fn check_vault_meta(
        &self,
        col: &str,
        key: &str,
        entry: Option<&VaultEntry>,
    ) -> RedDBResult<()> {
        if let Err(reason) = self.check_vault_capability("vault:read_metadata", col, key) {
            self.emit_vault_meta(col, key, false, &reason, entry)?;
            return Err(RedDBError::Query(reason));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_vault_op(
        &self,
        op: VaultOp,
        col: &str,
        key: &str,
        allowed: bool,
        reason: &str,
        entry: Option<&VaultEntry>,
        extra: Vec<(String, Sensitivity)>,
    ) -> RedDBResult<()> {
        let (name, kind, action) = op.meta();
        let (ao, co) = if allowed {
            (AuditOutcome::Success, ControlOutcome::Allowed)
        } else {
            (AuditOutcome::Denied, ControlOutcome::Denied)
        };
        self.audit_vault(name, col, key, ao, reason, entry, true);
        self.emit_vault_control_event(kind, co, action, col, key, reason, entry, extra)
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_vault_control_event(
        &self,
        kind: EventKind,
        outcome: ControlOutcome,
        action: &'static str,
        col: &str,
        key: &str,
        reason: &str,
        entry: Option<&VaultEntry>,
        extra: Vec<(String, Sensitivity)>,
    ) -> RedDBResult<()> {
        use std::borrow::Cow;
        let tenant = current_tenant();
        let actor_user = current_auth_identity().map(|(p, _)| caller_account(&p));
        let req_id = Self::vault_request_id();
        let ctx = ControlEventCtx {
            actor: actor_user
                .as_ref()
                .map(ActorRef::User)
                .unwrap_or(ActorRef::Anonymous),
            scope: tenant.as_ref().map(|s| Cow::Borrowed(s.as_str())),
            request_id: Some(Cow::Borrowed(req_id.as_str())),
            trace_id: None,
        };
        let target = Self::vault_target_resource(col, key);
        let mut fields: HashMap<String, Sensitivity> = [
            ("path", target.clone()),
            ("collection", col.to_string()),
            ("key", key.to_string()),
            ("connection_id", current_connection_id().to_string()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), Sensitivity::raw(v)))
        .collect();
        if let Some(e) = entry {
            fields.extend(
                [
                    ("entity_id", e.id.raw().to_string()),
                    ("sequence_id", e.sequence_id.to_string()),
                    ("version", e.version.to_string()),
                    ("op", e.op.clone()),
                    ("tombstone", e.tombstone.to_string()),
                    ("tags", format!("{:?}", vault_tags_value(&e.metadata))),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), Sensitivity::raw(v))),
            );
            if !e.tombstone {
                fields.insert(
                    "fingerprint".to_string(),
                    Sensitivity::raw(vault_fingerprint(&e.value)),
                );
            }
        }
        fields.extend(extra);

        let event = ControlEvent {
            kind,
            outcome,
            action: Cow::Borrowed(action),
            resource: Some(format!("vault:{target}")),
            reason: Some(reason.to_string()),
            matched_policy_id: None,
            fields,
        };
        match self.inner.control_event_ledger.read().emit(&ctx, event) {
            Ok(_) => Ok(()),
            Err(err) if self.inner.control_event_config.require_persistence() => {
                Err(RedDBError::Internal(err.to_string()))
            }
            Err(_) => Ok(()),
        }
    }

    fn unseal_vault_entry_audited(
        &self,
        col: &str,
        key: &str,
        action: &'static str,
        entry: Option<VaultEntry>,
    ) -> RedDBResult<Value> {
        use {AuditOutcome as Ao, ControlOutcome as Co};
        let audit = |ao, co, reason: &str, e: Option<&VaultEntry>| -> RedDBResult<()> {
            self.audit_vault("reveal", col, key, ao, reason, e, false);
            self.emit_vault_control_event(
                EventKind::VaultReveal,
                co,
                action,
                col,
                key,
                reason,
                e,
                vec![],
            )
        };
        if let Err(reason) = self.check_vault_capability(action, col, key) {
            audit(Ao::Denied, Co::Denied, &reason, entry.as_ref())?;
            return Err(RedDBError::Query(reason));
        }
        let Some(entry) = entry else {
            audit(Ao::Denied, Co::Denied, "not_found", None)?;
            crate::bail!(NotFound, "vault secret '{col}.{key}' not found");
        };
        if entry.tombstone {
            audit(Ao::Denied, Co::Denied, "deleted", Some(&entry))?;
            crate::bail!(NotFound, "vault secret '{col}.{key}' is deleted");
        }
        match self.unseal_vault_value(col, &entry.value) {
            Ok(value) => {
                audit(Ao::Success, Co::Allowed, "ok", Some(&entry))?;
                Ok(value)
            }
            Err(err) => {
                audit(Ao::Error, Co::Error, &err.to_string(), Some(&entry))?;
                Err(err)
            }
        }
    }

    pub(crate) fn resolve_vault_secret_value(&self, col: &str, key: &str) -> RedDBResult<Value> {
        let entry = KvAtomicOps::new(self).get_vault_entry(col, key)?;
        self.unseal_vault_entry_audited(col, key, "vault:reveal", entry)
    }
}

#[derive(Clone, Copy)]
enum VaultOp {
    Use,
    Rotate,
    Purge,
}

impl VaultOp {
    fn meta(self) -> (&'static str, EventKind, &'static str) {
        match self {
            Self::Use => ("use", EventKind::VaultUse, "vault:use"),
            Self::Rotate => ("rotate", EventKind::VaultRotate, "vault:rotate"),
            Self::Purge => ("purge", EventKind::VaultPurge, "vault:purge"),
        }
    }
}

struct TypedKvCollectionHandle {
    runtime_id: u64,
    ddl_epoch: u64,
    collection: String,
    manager: Option<Arc<crate::storage::SegmentManager>>,
}

impl RedDBRuntime {
    fn validate_typed_kv_collection(&self, collection: &str) -> RedDBResult<()> {
        let trimmed = collection.trim();
        crate::bail_if!(
            trimmed.is_empty() || trimmed != collection,
            RedDBError::invalid_op(
                "KV collection name must be non-empty without surrounding whitespace"
            )
        );
        reject_red_config_kv(collection)?;
        let lower = collection.to_ascii_lowercase();
        crate::bail_if!(
            lower == "red"
                || lower.starts_with("red.")
                || lower.starts_with("red_vault")
                || lower.starts_with("information_schema.")
                || lower.starts_with("pg_"),
            InvalidOperation,
            "collection '{collection}' is reserved or system-scoped and excluded from typed KV operations"
        );
        crate::bail_if!(
            self.inner.views.read().contains_key(collection)
                || self.inner.foreign_tables.is_foreign_table(collection),
            InvalidOperation,
            "collection '{collection}' is not a KV collection"
        );
        if let Some(contract) = self.db().collection_contract_arc(collection) {
            crate::bail_if!(
                contract.declared_model == CollectionModel::VAULT,
                InvalidOperation,
                "vault collection '{collection}' is excluded from typed KV operations; use VAULT commands"
            );
            crate::bail_if!(
                contract.declared_model != CollectionModel::KV,
                InvalidOperation,
                "collection '{collection}' is declared as '{}' and does not allow 'kv' operations",
                keyed_model_name(contract.declared_model)
            );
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
                .is_some_and(|a| a.iam_authorization_enabled())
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

    fn check_typed_kv_access<'a>(
        &self,
        collection: &str,
        token: Option<&'a (dyn std::any::Any + Send + Sync)>,
        key: &str,
    ) -> RedDBResult<Option<&'a TypedKvCollectionHandle>> {
        crate::bail_if!(
            key.is_empty(),
            RedDBError::invalid_op("KV key must not be empty")
        );
        crate::bail_if!(
            crate::runtime::query_budget::request_cancelled(),
            RedDBError::quota("duration:query_cancelled:request_deadline")
        );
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
        Ok(cached)
    }

    fn exec_typed_kv_bool(&self, cmd: KvCommand, field: &str) -> RedDBResult<bool> {
        let res = self.execute_prepared_query("", QueryExpr::KvCommand(cmd))?;
        Ok(res
            .result
            .records
            .first()
            .and_then(|r| r.get(field))
            .is_some_and(|v| matches!(v, Value::Boolean(true))))
    }

    pub fn resolve_typed_kv_collection(
        &self,
        col: &str,
    ) -> RedDBResult<(u64, bool, Arc<dyn std::any::Any + Send + Sync>)> {
        self.validate_typed_kv_collection(col)?;
        let ddl_epoch = self.ddl_epoch();
        let manager = self.db().store().get_collection(col);
        let has_manager = manager.is_some();
        let token: Arc<dyn std::any::Any + Send + Sync> = Arc::new(TypedKvCollectionHandle {
            runtime_id: self.inner.runtime_cache_id,
            ddl_epoch,
            collection: col.to_string(),
            manager,
        });
        Ok((ddl_epoch, has_manager, token))
    }

    pub fn execute_typed_kv_get(
        &self,
        col: &str,
        token: Option<&(dyn std::any::Any + Send + Sync)>,
        key: &str,
    ) -> RedDBResult<Option<Value>> {
        let cached = self.check_typed_kv_access(col, token, key)?;
        if !self.typed_kv_direct_context_eligible(col) {
            let cmd = KvCommand::Get {
                model: CollectionModel::KV,
                collection: col.into(),
                key: key.into(),
            };
            let res = self.execute_prepared_query("", QueryExpr::KvCommand(cmd))?;
            let Some(rec) = res.result.records.first() else {
                return Ok(None);
            };
            return Ok(rec
                .get("rid")
                .is_some_and(|v| !v.is_null())
                .then(|| rec.get("value").cloned().unwrap_or(Value::Null)));
        }
        if let Some(handle) = cached {
            let ver = self.vcs_is_versioned(col)?;
            let val = if let Some(m) = handle.manager.as_ref() {
                KvReadResolver::value_with_manager(self, col, ver, m, key)?
            } else if let Some(m) = self.db().store().get_collection(col) {
                KvReadResolver::value_with_manager(self, col, ver, &m, key)?
            } else {
                None
            };
            self.inner.kv_stats.incr_gets();
            return Ok(val);
        }
        let entry = KvReadResolver::for_keyed_model(self, CollectionModel::KV, col)?.record(key)?;
        self.inner.kv_stats.incr_gets();
        Ok(entry.map(|e| e.value.unwrap_or(Value::Null)))
    }

    pub fn execute_typed_kv_put(
        &self,
        col: &str,
        token: Option<&(dyn std::any::Any + Send + Sync)>,
        key: &str,
        value: Value,
        ttl_ms: Option<u64>,
        if_not_exists: bool,
    ) -> RedDBResult<bool> {
        let _ = self.check_typed_kv_access(col, token, key)?;
        if !self.typed_kv_direct_context_eligible(col) {
            return self.exec_typed_kv_bool(
                KvCommand::Put {
                    model: CollectionModel::KV,
                    collection: col.into(),
                    key: key.into(),
                    value,
                    ttl_ms,
                    tags: Vec::new(),
                    if_not_exists,
                },
                "created",
            );
        }
        self.check_transaction_write()?;
        self.check_write(WriteKind::Dml)?;
        let (created, _) = KvAtomicOps::new(self).set(
            CollectionModel::KV,
            col,
            key,
            value,
            ttl_ms,
            if_not_exists,
        )?;
        self.invalidate_result_cache();
        Ok(created)
    }

    pub fn execute_typed_kv_delete(
        &self,
        col: &str,
        token: Option<&(dyn std::any::Any + Send + Sync)>,
        key: &str,
    ) -> RedDBResult<bool> {
        let _ = self.check_typed_kv_access(col, token, key)?;
        if !self.typed_kv_direct_context_eligible(col) {
            return self.exec_typed_kv_bool(
                KvCommand::Delete {
                    model: CollectionModel::KV,
                    collection: col.into(),
                    key: key.into(),
                },
                "deleted",
            );
        }
        self.check_transaction_write()?;
        self.check_write(WriteKind::Delete)?;
        let deleted = KvAtomicOps::new(self).delete(CollectionModel::KV, col, key)?;
        self.invalidate_result_cache();
        Ok(deleted)
    }

    pub fn execute_kv_command(
        &self,
        raw_query: &str,
        cmd: &KvCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        use {KvCommand as Kc, Value as V};
        let collection = match cmd {
            Kc::Put { collection, .. }
            | Kc::InvalidateTags { collection, .. }
            | Kc::Get { collection, .. }
            | Kc::Reveal { collection, .. }
            | Kc::Rotate { collection, .. }
            | Kc::History { collection, .. }
            | Kc::List { collection, .. }
            | Kc::Purge { collection, .. }
            | Kc::Watch { collection, .. }
            | Kc::Delete { collection, .. }
            | Kc::Incr { collection, .. }
            | Kc::Cas { collection, .. } => collection,
        };
        reject_red_config_kv(collection)?;
        let ops = KvAtomicOps::new(self);
        let ok = |stmt, eng, res, n, ty| -> RedDBResult<RuntimeQueryResult> {
            Ok(RuntimeQueryResult::new(
                raw_query.into(),
                QueryMode::Sql,
                stmt,
                eng,
                res,
                n,
                ty,
            ))
        };
        let sel = |stmt, eng, res| -> RedDBResult<RuntimeQueryResult> {
            Ok(RuntimeQueryResult::select(
                raw_query.into(),
                QueryMode::Sql,
                stmt,
                eng,
                res,
            ))
        };
        let ok_row = |b, c: &str, k: &str, f, v| {
            single_row_result([
                ("ok", V::Boolean(b)),
                ("collection", V::text(c)),
                ("key", V::text(k)),
                (f, v),
            ])
        };

        match cmd {
            Kc::Put {
                model,
                collection: col,
                key,
                value,
                ttl_ms,
                tags,
                if_not_exists,
            } => {
                let vault = *model == CollectionModel::VAULT;
                if vault {
                    self.check_vault_capability("vault:write", col, key)
                        .map_err(RedDBError::Query)?;
                }
                self.check_write(WriteKind::Dml)?;
                let (created, id) = ops.set_inner(
                    *model,
                    col,
                    key,
                    value.clone(),
                    *ttl_ms,
                    tags,
                    *if_not_exists,
                    vec![],
                )?;
                let res = single_row_result([
                    ("ok", V::Boolean(true)),
                    ("collection", V::text(col.as_str())),
                    ("key", V::text(key.as_str())),
                    ("id", V::Integer(id.raw() as i64)),
                    ("created", V::Boolean(created)),
                    ("tags", kv_tags_value(tags)),
                ]);
                let (stmt, eng) = if vault {
                    ("vault_put", "vault")
                } else {
                    ("kv_put", "kv")
                };
                ok(stmt, eng, res, 1, if created { "insert" } else { "update" })
            }
            Kc::InvalidateTags {
                collection: col,
                tags,
            } => {
                let n = ops.invalidate_tags(col, tags)?;
                let res = single_row_result([
                    ("ok", V::Boolean(true)),
                    ("collection", V::text(col.as_str())),
                    ("invalidated", V::Integer(n as i64)),
                    ("tags", kv_tags_value(tags)),
                ]);
                ok("kv_invalidate_tags", "kv", res, n as u64, "delete")
            }
            Kc::Rotate {
                collection: col,
                key,
                value,
                tags,
            } => {
                self.check_vault_capability("vault:write", col, key)
                    .map_err(RedDBError::Query)?;
                self.check_write(WriteKind::Dml)?;
                let e = ops.append_vault_version(col, key, value.clone(), "rotate", false, tags)?;
                self.record_vault_watch(ChangeOperation::Update, col, key, &e, None);
                self.record_vault_op(VaultOp::Rotate, col, key, true, "ok", Some(&e), vec![])?;
                Ok(vault_write_result(
                    raw_query,
                    "vault_rotate",
                    "update",
                    col,
                    key,
                    &e,
                    1,
                ))
            }
            Kc::List {
                model,
                collection: col,
                prefix,
                limit,
                offset,
                as_json,
            } => {
                let lim = limit.unwrap_or(usize::MAX);
                if *model == CollectionModel::VAULT {
                    crate::bail_if!(
                        *as_json,
                        RedDBError::query(
                            "LIST VAULT AS JSON is not supported; vault list only exposes metadata"
                        )
                    );
                    let mut entries = ops.latest_vault_entries(col, prefix.as_deref())?;
                    entries.sort_by(|a, b| a.key.cmp(&b.key));
                    let mut res = vault_metadata_columns_result();
                    let mut visible = Vec::new();
                    for e in entries {
                        match self.check_vault_capability("vault:read_metadata", col, &e.key) {
                            Ok(()) => {
                                self.emit_vault_meta(col, &e.key, true, "ok", Some(&e))?;
                                visible.push(e);
                            }
                            Err(reason) => {
                                self.emit_vault_meta(col, &e.key, false, &reason, Some(&e))?
                            }
                        }
                    }
                    for e in visible.into_iter().skip(*offset).take(lim) {
                        push_vault_metadata_record(&mut res, col, &e.key, &e);
                    }
                    return sel("vault_list", "vault", res);
                }
                let max = match limit {
                    Some(0) => 0,
                    Some(l) => offset.saturating_add(*l),
                    None => usize::MAX,
                };
                let page = ops
                    .latest_kv_entries(col, prefix.as_deref(), max)?
                    .into_iter()
                    .skip(*offset)
                    .take(lim);
                if *as_json {
                    let mut tree = crate::json::Value::Object(crate::json::Map::new());
                    for (key, entity) in page {
                        let Some(val) = kv_value_from_entity(&entity) else {
                            continue;
                        };
                        let rel = match prefix {
                            Some(p) if key == *p => "",
                            Some(p) => key
                                .strip_prefix(p.as_str())
                                .map(|t| t.strip_prefix('.').unwrap_or(t))
                                .unwrap_or(key.as_str()),
                            None => key.as_str(),
                        };
                        insert_kv_json_path(&mut tree, rel, V::to_json(&val));
                    }
                    return Ok(kv_list_json_result(raw_query, col, prefix, tree));
                }
                let mut res = UnifiedResult::with_columns(
                    KV_RECORD_COLUMNS.iter().map(|c| (*c).into()).collect(),
                );
                for (key, entity) in page {
                    let tags = ops.try_tags_for_key(col, &key)?;
                    let val = kv_value_from_entity(&entity).unwrap_or(V::Null);
                    res.push(record_from(kv_record_fields(
                        col,
                        "kv",
                        &key,
                        Some((entity.id.raw(), entity.created_at, entity.updated_at)),
                        val,
                        &tags,
                    )));
                }
                sel("kv_list", "kv", res)
            }
            Kc::History {
                collection: col,
                key,
            } => {
                let latest = ops.get_vault_entry(col, key)?;
                self.check_vault_meta(col, key, latest.as_ref())?;
                let mut res = vault_metadata_columns_result();
                for e in &super::keyed_spine::history_versions(ops.vault_versions(col, key)?) {
                    push_vault_metadata_record(&mut res, col, key, e);
                }
                self.emit_vault_meta(col, key, true, "ok", latest.as_ref())?;
                sel("vault_history", "vault", res)
            }
            Kc::Purge {
                collection: col,
                key,
            } => {
                let entry = ops.get_vault_entry(col, key)?;
                if let Err(reason) = self.check_vault_capability("vault:purge", col, key) {
                    self.record_vault_op(
                        VaultOp::Purge,
                        col,
                        key,
                        false,
                        &reason,
                        entry.as_ref(),
                        vec![],
                    )?;
                    return Err(RedDBError::Query(reason));
                }
                self.check_write(WriteKind::Dml)?;
                let purged = ops.purge_vault_versions(col, key)?;
                let extra = vec![("purged".into(), Sensitivity::raw(purged.to_string()))];
                self.record_vault_op(VaultOp::Purge, col, key, true, "ok", entry.as_ref(), extra)?;
                let res = ok_row(true, col, key, "purged", V::Integer(purged as i64));
                ok("vault_purge", "vault", res, purged as u64, "delete")
            }
            Kc::Get {
                model,
                collection: col,
                key,
            } => {
                if *model == CollectionModel::VAULT {
                    let entry = ops.get_vault_entry(col, key)?;
                    self.check_vault_meta(col, key, entry.as_ref())?;
                    let res = vault_metadata_result(
                        col,
                        key,
                        entry.as_ref(),
                        self.vault_key_available(col),
                    );
                    self.emit_vault_meta(col, key, true, "ok", entry.as_ref())?;
                    return sel("vault_get", "vault", res);
                }
                let entry = KvReadResolver::for_keyed_model(self, *model, col)?.record(key)?;
                if *model == CollectionModel::KV {
                    self.inner.kv_stats.incr_gets();
                }
                let tags = if entry.is_none() {
                    Vec::new()
                } else if *model == CollectionModel::KV {
                    ops.try_tags_for_key(col, key)?
                } else {
                    ops.tags_for_key(col, key)
                };
                let meta = entry
                    .as_ref()
                    .map(|e| (e.id.raw(), e.created_at, e.updated_at));
                let val = entry.and_then(|e| e.value).unwrap_or(V::Null);
                let res = single_row_result(kv_record_fields(
                    col,
                    keyed_model_name(*model),
                    key,
                    meta,
                    val,
                    &tags,
                ));
                sel("kv_get", "kv", res)
            }
            Kc::Watch {
                model,
                collection: col,
                key,
                prefix,
                from_lsn,
            } => {
                let wk = if *prefix {
                    format!("{key}.*")
                } else {
                    key.clone()
                };
                let mn = keyed_model_name(*model);
                let url = match from_lsn {
                    Some(lsn) => format!("/collections/{col}/{mn}/{wk}/watch?since_lsn={lsn}"),
                    None => format!("/collections/{col}/{mn}/{wk}/watch"),
                };
                let res = single_row_result([
                    ("collection", V::text(col.as_str())),
                    ("key", V::text(wk)),
                    ("prefix", V::Boolean(*prefix)),
                    (
                        "from_lsn",
                        from_lsn.map(V::UnsignedInteger).unwrap_or(V::Null),
                    ),
                    ("watch_url", V::text(url)),
                    ("streaming", V::Boolean(true)),
                ]);
                ok("kv_watch", mn, res, 0, "stream")
            }
            Kc::Reveal {
                collection: col,
                key,
                version,
            } => {
                let latest = ops.get_vault_entry(col, key)?;
                let entry = match version {
                    Some(v) => ops.get_vault_entry_version(col, key, *v)?,
                    None => latest.clone(),
                };
                let action = match (version, latest.as_ref()) {
                    (Some(req), Some(l)) if *req == l.version => "vault:reveal",
                    (Some(_), _) => "vault:reveal_history",
                    _ => "vault:reveal",
                };
                let val = self.unseal_vault_entry_audited(col, key, action, entry)?;
                let res = single_row_result([
                    ("collection", V::text(col.as_str())),
                    ("key", V::text(key.as_str())),
                    ("value", val),
                ]);
                sel("vault_reveal", "vault", res)
            }
            Kc::Incr {
                model,
                collection: col,
                key,
                by,
                ttl_ms,
            } => {
                self.check_write(WriteKind::Dml)?;
                let val = ops.incr(*model, col, key, *by, *ttl_ms)?;
                ok(
                    "kv_incr",
                    "kv",
                    ok_row(true, col, key, "value", V::Integer(val)),
                    1,
                    "update",
                )
            }
            Kc::Cas {
                model,
                collection: col,
                key,
                expected,
                new_value,
                ttl_ms,
            } => {
                self.check_write(WriteKind::Dml)?;
                let (swapped, cur) = ops.cas(
                    *model,
                    col,
                    key,
                    expected.as_ref(),
                    new_value.clone(),
                    *ttl_ms,
                )?;
                let res = ok_row(swapped, col, key, "current", cur.unwrap_or(V::Null));
                ok("kv_cas", "kv", res, u64::from(swapped), "update")
            }
            Kc::Delete {
                model,
                collection: col,
                key,
            } => {
                if *model == CollectionModel::VAULT {
                    self.check_vault_capability("vault:write", col, key)
                        .map_err(RedDBError::Query)?;
                    self.check_write(WriteKind::Dml)?;
                    let e = ops.append_vault_version(col, key, V::Null, "delete", true, &[])?;
                    self.record_vault_watch(ChangeOperation::Delete, col, key, &e, None);
                    self.audit_vault(
                        "delete",
                        col,
                        key,
                        AuditOutcome::Success,
                        "ok",
                        Some(&e),
                        true,
                    );
                    return Ok(vault_write_result(
                        raw_query,
                        "vault_delete",
                        "delete",
                        col,
                        key,
                        &e,
                        1,
                    ));
                }
                self.check_write(WriteKind::Dml)?;
                let deleted = ops.delete(*model, col, key)?;
                let res = ok_row(true, col, key, "deleted", V::Boolean(deleted));
                ok("kv_delete", "kv", res, u64::from(deleted), "delete")
            }
        }
    }

    fn filter_vault_watch_events(
        &self,
        events: RedDBResult<Vec<KvWatchEvent>>,
    ) -> Vec<KvWatchEvent> {
        super::rls_injection::admitted(events)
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

    pub fn vault_watch_events_since(
        &self,
        collection: &str,
        key: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<KvWatchEvent> {
        self.filter_vault_watch_events(
            self.kv_watch_events_since(collection, key, since_lsn, max_count),
        )
    }

    pub fn vault_watch_events_since_prefix(
        &self,
        collection: &str,
        prefix: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<KvWatchEvent> {
        self.filter_vault_watch_events(
            self.kv_watch_events_since_prefix(collection, prefix, since_lsn, max_count),
        )
    }

    fn check_kv_invalidate_policy(&self, collection: &str) -> RedDBResult<()> {
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        crate::bail_if!(
            role < crate::auth::Role::Write,
            Query,
            "principal=`{username}` role=`{role:?}` cannot invalidate KV tags"
        );
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let mut resource = ResourceRef::new("kv".to_string(), collection.to_string());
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
            Err(crate::err!(Query, "principal=`{username}` action=`kv:invalidate` resource=`kv:{collection}` denied by IAM policy"))
        }
    }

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
            let resolver =
                KvReadResolver::for_keyed_model(self, CollectionModel::KV, &contract.name)?;
            for entity in manager.scan(None, |_| true) {
                let Some(key) = kv_row_key(&entity, None) else {
                    continue;
                };
                let Some(metadata) = manager.get_metadata(entity.id) else {
                    continue;
                };
                if !matches!(
                    metadata.fields.get("_kv_tags"),
                    Some(MetadataValue::Array(_))
                ) || resolver.record(key)?.is_none_or(|r| r.id != entity.id)
                {
                    continue;
                }
                let tags = metadata_string_array(&metadata, "_kv_tags");
                self.inner
                    .kv_tag_index
                    .replace(&contract.name, key, entity.id, &tags);
            }
        }
        Ok(())
    }
}

const KV_RECORD_COLUMNS: [&str; 9] = [
    "rid",
    "collection",
    "kind",
    "tenant",
    "created_at",
    "updated_at",
    "key",
    "value",
    "tags",
];

const VAULT_METADATA_COLUMNS: [&str; 10] = [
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
];

fn kv_record_fields(
    col: &str,
    kind: &str,
    key: &str,
    meta: Option<(u64, u64, u64)>,
    val: Value,
    tags: &[String],
) -> [(&'static str, Value); 9] {
    let (rid, c_at, u_at) = match meta {
        Some((id, c, u)) => (
            Value::UnsignedInteger(id),
            Value::UnsignedInteger(c),
            Value::UnsignedInteger(u),
        ),
        None => (Value::Null, Value::Null, Value::Null),
    };
    [
        ("rid", rid),
        ("collection", Value::text(col)),
        ("kind", Value::text(kind)),
        ("tenant", Value::Null),
        ("created_at", c_at),
        ("updated_at", u_at),
        ("key", Value::text(key)),
        ("value", val),
        ("tags", kv_tags_value(tags)),
    ]
}

fn record_from<const N: usize>(fields: [(&str, Value); N]) -> UnifiedRecord {
    let mut record = UnifiedRecord::new();
    for (k, v) in fields {
        record.set(k, v);
    }
    record
}

fn single_row_result<const N: usize>(fields: [(&str, Value); N]) -> UnifiedResult {
    let mut result = UnifiedResult::with_columns(fields.iter().map(|(k, _)| (*k).into()).collect());
    result.push(record_from(fields));
    result
}

fn vault_metadata_columns_result() -> UnifiedResult {
    UnifiedResult::with_columns(VAULT_METADATA_COLUMNS.iter().map(|c| (*c).into()).collect())
}

#[inline]
fn kv_row_key<'a>(entity: &'a UnifiedEntity, prefix: Option<&str>) -> Option<&'a str> {
    let Value::Text(key) = entity.data.as_row()?.get_field("key")? else {
        return None;
    };
    prefix
        .is_none_or(|p| key.starts_with(p))
        .then_some(key.as_ref())
}

#[inline]
fn beyond_window<V>(map: &BTreeMap<String, V>, cap: usize, key: &str) -> bool {
    cap == 0
        || (cap < usize::MAX
            && map.len() >= cap
            && map
                .last_key_value()
                .is_some_and(|(last, _)| key > last.as_str()))
}

#[inline]
fn is_newer_kv_entity(candidate: &UnifiedEntity, existing: &UnifiedEntity) -> bool {
    (candidate.xmin, candidate.id.raw()) >= (existing.xmin, existing.id.raw())
}

fn metadata_string_array(metadata: &Metadata, field: &str) -> Vec<String> {
    match metadata.get(field) {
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

fn kv_write_metadata(ttl_ms: Option<u64>, tags: &[String]) -> Vec<(String, MetadataValue)> {
    let mut meta = Vec::new();
    if let Some(ms) = ttl_ms {
        let ttl_val = if ms <= i64::MAX as u64 {
            MetadataValue::Int(ms as i64)
        } else {
            MetadataValue::Timestamp(ms)
        };
        meta.push(("_ttl_ms".into(), ttl_val));
        meta.push((
            "_expires_at".into(),
            MetadataValue::Timestamp(current_unix_ms_u64().saturating_add(ms)),
        ));
    }
    if !tags.is_empty() {
        meta.push(("_kv_tags".into(), metadata_str_array(tags)));
    }
    meta
}

#[inline]
fn current_unix_ms_u64() -> u64 {
    current_unix_ms().min(u128::from(u64::MAX)) as u64
}

fn vault_fingerprint_value(entry: &VaultEntry) -> Value {
    if entry.tombstone {
        Value::Null
    } else {
        Value::text(vault_fingerprint(&entry.value))
    }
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
    let result = single_row_result([
        ("ok", Value::Boolean(true)),
        ("collection", Value::text(collection.to_string())),
        ("key", Value::text(key.to_string())),
        ("version", Value::Integer(entry.version)),
        ("fingerprint", vault_fingerprint_value(entry)),
        ("tombstone", Value::Boolean(entry.tombstone)),
        ("op", Value::text(entry.op.clone())),
        ("id", Value::Integer(entry.id.raw() as i64)),
    ]);
    RuntimeQueryResult::new(
        raw_query.to_string(),
        QueryMode::Sql,
        statement,
        "vault",
        result,
        affected_rows,
        statement_type,
    )
}

fn push_vault_metadata_record(
    result: &mut UnifiedResult,
    col: &str,
    key: &str,
    entry: &VaultEntry,
) {
    result.push(record_from([
        ("collection", Value::text(col)),
        ("key", Value::text(key)),
        ("version", Value::Integer(entry.version)),
        ("fingerprint", vault_fingerprint_value(entry)),
        ("tags", vault_tags_value(&entry.metadata)),
        ("created_at", Value::TimestampMs(entry.created_at as i64)),
        ("updated_at", Value::TimestampMs(entry.updated_at as i64)),
        (
            "status",
            Value::text(if entry.tombstone { "deleted" } else { "sealed" }),
        ),
        ("tombstone", Value::Boolean(entry.tombstone)),
        ("op", Value::text(entry.op.clone())),
    ]));
}

fn vault_metadata_result(
    col: &str,
    key: &str,
    entry: Option<&VaultEntry>,
    key_available: bool,
) -> UnifiedResult {
    let (ver, fp, tags, c_at, u_at, val, status, tomb, op) = match entry {
        Some(e) => (
            Value::Integer(e.version),
            vault_fingerprint_value(e),
            vault_tags_value(&e.metadata),
            Value::TimestampMs(e.created_at as i64),
            Value::TimestampMs(e.updated_at as i64),
            Value::text("***"),
            Value::text(if e.tombstone {
                "deleted"
            } else if key_available {
                "sealed"
            } else {
                "sealed_unavailable"
            }),
            Value::Boolean(e.tombstone),
            Value::text(e.op.clone()),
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
    single_row_result([
        ("collection", Value::text(col)),
        ("key", Value::text(key)),
        ("version", ver),
        ("fingerprint", fp),
        ("tags", tags),
        ("created_at", c_at),
        ("updated_at", u_at),
        ("value", val),
        ("status", status),
        ("tombstone", tomb),
        ("op", op),
    ])
}

fn vault_fingerprint(value: &Value) -> String {
    let bytes = match value {
        Value::Secret(payload) => payload.as_slice(),
        other => return crate::utils::to_hex(&crate::crypto::sha256::sha256(&other.to_bytes())),
    };
    crate::utils::to_hex(&crate::crypto::sha256::sha256(bytes))
}

fn vault_entry_metadata_json(entry: &VaultEntry) -> crate::json::Value {
    crate::json!({
        "key": entry.key.clone(),
        "version": entry.version as f64,
        "fingerprint": if entry.tombstone {
            crate::json::Value::Null
        } else {
            crate::json::Value::String(vault_fingerprint(&entry.value))
        },
        "tenant": entry.tenant.as_ref()
            .map(|t| crate::json::Value::String(t.clone()))
            .unwrap_or(crate::json::Value::Null),
        "tags": vault_tags_json(&entry.metadata),
        "actor": RedDBRuntime::current_vault_actor(),
        "sequence_id": entry.sequence_id as f64,
        "tombstone": entry.tombstone,
        "op": entry.op.clone(),
    })
}

fn vault_tags_strings(metadata: &Metadata) -> Vec<String> {
    match metadata.get("tags") {
        Some(MetadataValue::Array(_)) => metadata_string_array(metadata, "tags"),
        Some(MetadataValue::String(tag)) if !tag.is_empty() => vec![tag.clone()],
        _ => Vec::new(),
    }
}

fn vault_tags_json(metadata: &Metadata) -> crate::json::Value {
    crate::json::Value::Array(
        vault_tags_strings(metadata)
            .into_iter()
            .map(crate::json::Value::String)
            .collect(),
    )
}

fn metadata_str_array(tags: &[String]) -> MetadataValue {
    MetadataValue::Array(
        tags.iter()
            .map(|t| MetadataValue::String(t.clone()))
            .collect(),
    )
}

fn vault_tags_metadata(tags: &[String]) -> HashMap<String, MetadataValue> {
    HashMap::from([("tags".into(), metadata_str_array(tags))])
}

fn vault_filter_watch_event(mut event: KvWatchEvent) -> KvWatchEvent {
    event.before = event.before.and_then(vault_metadata_json_only);
    event.after = event.after.and_then(vault_metadata_json_only);
    event
}

fn vault_metadata_json_only(value: crate::json::Value) -> Option<crate::json::Value> {
    let obj = value.as_object()?;
    let mut out = crate::json::Map::new();
    for f in [
        "key",
        "version",
        "fingerprint",
        "tags",
        "actor",
        "sequence_id",
        "tombstone",
        "op",
    ] {
        if let Some(v) = obj.get(f) {
            out.insert(f.into(), v.clone());
        }
    }
    Some(crate::json::Value::Object(out))
}

fn vault_tags_value(metadata: &Metadata) -> Value {
    Value::Array(
        vault_tags_strings(metadata)
            .into_iter()
            .map(Value::text)
            .collect(),
    )
}

fn decode_vault_key(hex_key: &str) -> RedDBResult<[u8; 32]> {
    let bytes = hex::decode(hex_key)
        .map_err(|_| RedDBError::query("vault sealed_unavailable: bad key material"))?;
    bytes
        .try_into()
        .map_err(|_| RedDBError::query("vault sealed_unavailable: bad key material length"))
}

fn kv_stored_ttl_ms(metadata: &Metadata) -> Option<u64> {
    match metadata.get("_ttl_ms") {
        Some(MetadataValue::Int(ms)) if *ms >= 0 => Some(*ms as u64),
        Some(MetadataValue::Timestamp(ms)) => Some(*ms),
        _ => None,
    }
}

fn kv_tags_value(tags: &[String]) -> Value {
    let arr = crate::json::Value::Array(
        tags.iter()
            .map(|t| crate::json::Value::String(t.clone()))
            .collect(),
    );
    Value::Json(crate::json::to_vec(&arr).unwrap_or_default())
}

pub(super) fn kv_value_from_entity(entity: &UnifiedEntity) -> Option<Value> {
    entity
        .data
        .as_row()
        .and_then(|r| r.get_field("value").cloned())
}

fn insert_kv_json_path(mut cur: &mut crate::json::Value, path: &str, value: crate::json::Value) {
    let mut segs = path.split('.').filter(|s| !s.is_empty()).peekable();
    while let Some(seg) = segs.next() {
        if !matches!(cur, crate::json::Value::Object(_)) {
            *cur = crate::json::Value::Object(crate::json::Map::new());
        }
        let crate::json::Value::Object(map) = cur else {
            return;
        };
        if segs.peek().is_none() {
            map.insert(seg.into(), value);
            return;
        }
        cur = map
            .entry(seg.into())
            .or_insert_with(|| crate::json::Value::Object(crate::json::Map::new()));
    }
    *cur = value;
}

fn kv_list_json_result(
    raw_query: &str,
    col: &str,
    prefix: &Option<String>,
    value: crate::json::Value,
) -> RuntimeQueryResult {
    let result = single_row_result([
        ("collection", Value::text(col)),
        (
            "prefix",
            prefix.as_deref().map(Value::text).unwrap_or(Value::Null),
        ),
        ("value", Value::Json(value.to_string_compact().into_bytes())),
    ]);
    RuntimeQueryResult::select(
        raw_query.into(),
        QueryMode::Sql,
        "kv_list_json",
        "kv",
        result,
    )
}

fn kv_collection_contract(name: &str) -> CollectionContract {
    let now = current_unix_ms();
    CollectionContract {
        name: name.to_string(),
        declared_model: CollectionModel::KV,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        ..Default::default()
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
    use super::KvAtomicOps;
    use crate::api::{DurabilityMode, RedDBOptions};
    use crate::application::ports::RuntimeEntityPort;
    use crate::auth::Role;
    use crate::catalog::CollectionModel;
    use crate::replication::cdc::ChangeOperation;
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_types::Value;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};

    fn rt() -> RedDBRuntime {
        RedDBRuntime::mem()
    }

    fn txt(s: impl Into<Arc<str>>) -> Value {
        Value::text(s)
    }

    fn int(n: i64) -> Value {
        Value::Integer(n)
    }

    fn bv(v: bool) -> Value {
        Value::Boolean(v)
    }

    fn run_sql(r: &RedDBRuntime, script: &str) {
        for s in script.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            r.exec(s);
        }
    }

    fn field(r: &RedDBRuntime, sql: &str, col: &str) -> Option<Value> {
        r.exec(sql).result.records[0].get(col).cloned()
    }

    fn open(opts: &RedDBOptions) -> RedDBRuntime {
        RedDBRuntime::with_options(opts.clone()).unwrap()
    }

    struct Kv<'a>(&'a RedDBRuntime, &'a str);

    impl<'a> Kv<'a> {
        fn ops(&self) -> KvAtomicOps<'a> {
            KvAtomicOps::new(self.0)
        }
        fn set(&self, k: &str, v: Value) -> (bool, EntityId) {
            self.ops()
                .set(CollectionModel::KV, self.1, k, v, None, false)
                .unwrap()
        }
        fn set_nx(&self, k: &str, v: Value) -> bool {
            self.ops()
                .set(CollectionModel::KV, self.1, k, v, None, true)
                .unwrap()
                .0
        }
        fn set_tags(&self, k: &str, v: Value, ttl: Option<u64>, tags: &[&str]) -> (bool, EntityId) {
            let tags: Vec<String> = tags.iter().map(|t| (*t).into()).collect();
            self.ops()
                .set_with_tags(self.1, k, v, ttl, &tags, false)
                .unwrap()
        }
        fn get(&self, k: &str) -> Option<Value> {
            self.ops().get(CollectionModel::KV, self.1, k).unwrap()
        }
        fn del(&self, k: &str) -> bool {
            self.ops().delete(CollectionModel::KV, self.1, k).unwrap()
        }
        fn incr(&self, k: &str, by: i64) -> i64 {
            self.incr_ttl(k, by, None)
        }
        fn incr_ttl(&self, k: &str, by: i64, ttl: Option<u64>) -> i64 {
            self.ops()
                .incr(CollectionModel::KV, self.1, k, by, ttl)
                .unwrap()
        }
        fn cas(&self, k: &str, exp: Option<&Value>, new: Value) -> (bool, Option<Value>) {
            self.ops()
                .cas(CollectionModel::KV, self.1, k, exp, new, None)
                .unwrap()
        }
        fn ttl(&self, k: &str) -> Option<u64> {
            self.ops().existing_ttl_ms(self.1, k).unwrap()
        }
        fn tags(&self, k: &str) -> Vec<String> {
            self.ops().try_tags_for_key(self.1, k).unwrap()
        }
        fn inv(&self, tags: &[&str]) -> usize {
            let tags: Vec<String> = tags.iter().map(|t| (*t).into()).collect();
            self.ops().invalidate_tags(self.1, &tags).unwrap()
        }
        fn backed(&self) -> bool {
            self.0
                .db()
                .store()
                .get_collection(self.1)
                .unwrap()
                .has_backing()
        }
    }

    fn def(r: &RedDBRuntime) -> Kv<'_> {
        Kv(r, "kv_default")
    }

    fn run_concurrent(threads: usize, f: impl Fn(usize, &Barrier) + Sync) {
        let barrier = Barrier::new(threads);
        std::thread::scope(|s| {
            let hs: Vec<_> = (0..threads)
                .map(|i| {
                    let (b, f) = (&barrier, &f);
                    s.spawn(move || f(i, b))
                })
                .collect();
            for h in hs {
                h.join().unwrap();
            }
        });
    }

    fn b46_opts(path: &Path, budget: u64) -> RedDBOptions {
        let mut opts = RedDBOptions::persistent(path)
            .with_memory_budget(budget)
            .with_durability_mode(DurabilityMode::WalDurableGrouped);
        opts.group_commit.window_us_override = Some(0);
        opts
    }

    fn assert_ttl_and_daily_tag(r: &RedDBRuntime, key: &str) {
        assert_eq!(
            r.inner.kv_tag_index.tags_for_key("kv_default", key),
            vec!["daily".to_string()]
        );
        let entity = KvAtomicOps::new(r)
            .get_entity(CollectionModel::KV, "kv_default", key)
            .unwrap()
            .unwrap();
        let meta = r
            .db()
            .store()
            .get_metadata("kv_default", entity.id)
            .unwrap();
        assert!(meta.get("_ttl_ms").is_some());
    }

    #[test]
    fn limited_kv_lists_match_full_version_selection_across_segments() {
        let r = rt();
        r.exec("CREATE KV bounded_keys");
        let mgr = r.db().store().get_collection("bounded_keys").unwrap();
        for (i, key) in ["z", "app.z", "a", "m", "a", "c", "app.a", "b"]
            .iter()
            .enumerate()
        {
            let mut e = UnifiedEntity::table_row(
                EntityId::new(1_000_000 + i as u64),
                "bounded_keys",
                i as u64,
                vec![],
            );
            e.data = EntityData::Row(RowData::with_names(
                vec![txt(*key), int(i as i64)],
                vec!["key".into(), "value".into()],
            ));
            mgr.insert(e).unwrap();
            if i == 3 {
                mgr.force_seal().unwrap();
            }
        }
        let ids = |v: Vec<(String, UnifiedEntity)>| {
            v.into_iter().map(|(k, e)| (k, e.id)).collect::<Vec<_>>()
        };
        for versioned in [false, true] {
            r.vcs_set_versioned("bounded_keys", versioned).unwrap();
            let ops = KvAtomicOps::new(&r);
            for pfx in [None, Some("app."), Some("missing")] {
                let expected = ids(ops
                    .latest_kv_entries("bounded_keys", pfx, usize::MAX)
                    .unwrap());
                for count in [0, 1, 3, 100] {
                    let actual = ids(ops.latest_kv_entries("bounded_keys", pfx, count).unwrap());
                    assert_eq!(
                        actual,
                        expected.iter().take(count).cloned().collect::<Vec<_>>()
                    );
                }
            }
        }
        let keys = |sql| {
            r.rows(sql)
                .iter()
                .map(|row| row.get("key").cloned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            keys("KV LIST bounded_keys LIMIT 2 OFFSET 1"),
            keys("KV LIST bounded_keys")[1..3]
        );
    }

    #[test]
    fn limited_kv_lists_do_not_copy_payloads_beyond_the_key_window() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        let r = rt();
        r.exec("CREATE KV payload_keys");
        let mgr = r.db().store().get_collection("payload_keys").unwrap();
        for id in 0..128 {
            let mut e =
                UnifiedEntity::table_row(EntityId::new(1_000_000 + id), "payload_keys", id, vec![]);
            e.data = EntityData::Row(RowData {
                named: Some(Box::new(std::collections::HashMap::from([
                    ("key".into(), txt(format!("key{id:04}"))),
                    ("value".into(), Value::Blob(vec![7; 32 * 1024])),
                ]))),
                ..Default::default()
            });
            mgr.insert(e).unwrap();
        }
        let ops = KvAtomicOps::new(&r);
        let (full, all) = measure_allocations(|| {
            ops.latest_kv_entries("payload_keys", None, usize::MAX)
                .unwrap()
        });
        let (bounded, part) =
            measure_allocations(|| ops.latest_kv_entries("payload_keys", None, 3).unwrap());
        assert_eq!(
            bounded.iter().map(|(k, e)| (k, e.id)).collect::<Vec<_>>(),
            full.iter()
                .take(3)
                .map(|(k, e)| (k, e.id))
                .collect::<Vec<_>>()
        );
        assert!(part.peak_live_bytes < all.peak_live_bytes / 8);
        eprintln!(
            "KV list temporary peak bytes, full/3 keys: {} / {}",
            all.peak_live_bytes, part.peak_live_bytes
        );
    }

    #[cfg(unix)]
    #[test]
    fn paged_replacements_batch_value_ttl_and_tags_across_cold_boots() {
        use crate::storage::profile::StorageDeployPreset;
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let dir = tempfile::tempdir().unwrap();
            let opts = RedDBOptions::persistent(dir.path().join("keys.rdb"))
                .with_durability_mode(mode)
                .with_memory_budget(64 * 1024 * 1024)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .unwrap();
            let batches = || {
                let path = reddb_file::unified_wal_path(opts.data_path.as_ref().unwrap());
                crate::storage::wal::WalReader::open(path)
                    .unwrap()
                    .iter()
                    .filter(|r| {
                        matches!(
                            &r.as_ref().unwrap().1,
                            crate::storage::wal::WalRecord::TxCommitBatch { .. }
                        )
                    })
                    .count()
            };
            for step in 0..3 {
                let r = open(&opts);
                let kv = Kv(&r, "keys");
                if step > 0 {
                    assert_eq!(kv.get("item"), Some(int(step - 1)));
                    assert_eq!(kv.ttl("item"), Some(600_000));
                    assert_eq!(
                        r.inner.kv_tag_index.tags_for_key("keys", "item"),
                        vec!["daily"]
                    );
                }
                let before = batches();
                kv.set_tags("item", int(step), Some(600_000), &["daily"]);
                if step > 0 {
                    assert_eq!(batches() - before, 1);
                }
                assert!(r.db().store().pager().is_some());
                assert!(super::super::kv_write::atomic_available(&r, "keys").unwrap());
                assert_eq!(kv.get("item"), Some(int(step)));
                r.checkpoint().unwrap();
            }
        }
    }

    #[test]
    fn keyed_overwrite_and_metadata_share_one_durable_publication() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atomic.rdb");
        {
            let opts = RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::Strict);
            let r = open(&opts);
            let kv = Kv(&r, "keys");
            kv.set("item", int(1));
            let before_fsyncs = r.db().store().wal_fsync_count();
            let before = crate::storage::EmbeddedRdbArtifact::try_open(&path).unwrap();
            let before_payloads =
                crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&before).unwrap();
            kv.set_tags("item", int(2), Some(600_000), &["daily"]);
            let after_fsyncs = r.db().store().wal_fsync_count();
            let after = crate::storage::EmbeddedRdbArtifact::try_open(&path).unwrap();
            let after_payloads =
                crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&after).unwrap();
            assert_eq!(after_fsyncs, before_fsyncs + 1);
            assert_eq!(after_payloads.len(), before_payloads.len() + 1);
            let env = after_payloads.last().unwrap();
            assert!(reddb_file::is_store_wal_tx_batch_envelope(env));
            assert_eq!(
                reddb_file::decode_store_wal_tx_batch_slices(env)
                    .unwrap()
                    .len(),
                3
            );
            assert_eq!(
                after.selected_superblock.generation,
                before.selected_superblock.generation
            );
            assert_eq!(r.db().store().get_collection("keys").unwrap().count(), 1);
        }
        let r = open(&RedDBOptions::persistent(&path).with_bounded_disk_residency(false));
        let kv = Kv(&r, "keys");
        assert_eq!(kv.get("item"), Some(int(2)));
        assert_eq!(kv.ttl("item"), Some(600_000));
        assert_eq!(
            r.inner.kv_tag_index.tags_for_key("keys", "item"),
            vec!["daily".to_string()]
        );
    }

    #[test]
    fn kv_get_projection_preserves_metadata_tags_and_missing_envelope() {
        let r = rt();
        let value = Value::Array(vec![int(7)]);
        let (_, id) = Kv(&r, "projected").set_tags("item", value.clone(), None, &["daily"]);
        let mgr = r.db().store().get_collection("projected").unwrap();
        let entity = mgr.get(id).unwrap();
        mgr.force_seal().unwrap();
        let record = &r.exec("KV GET projected.item").result.records[0];
        assert_eq!(record.iter_fields().count(), 9);
        for (f, expected) in [
            ("rid", Value::UnsignedInteger(id.raw())),
            ("created_at", Value::UnsignedInteger(entity.created_at)),
            ("updated_at", Value::UnsignedInteger(entity.updated_at)),
            ("collection", txt("projected")),
            ("kind", txt("kv")),
            ("tenant", Value::Null),
            ("key", txt("item")),
            ("value", value),
            ("tags", super::kv_tags_value(&["daily".into()])),
        ] {
            assert_eq!(record.get(f), Some(&expected));
        }
        let missing = &r.exec("KV GET projected.absent").result.records[0];
        for f in ["rid", "created_at", "updated_at", "value", "tenant"] {
            assert_eq!(missing.get(f), Some(&Value::Null));
        }
        assert_eq!(missing.get("tags"), Some(&super::kv_tags_value(&[])));
    }

    #[test]
    fn kv_key_lookup_rebuilds_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("keys.rdb"));
        run_sql(
            &open(&opts),
            "KV PUT indexed.alpha = 'first'; KV PUT indexed.beta = 'second'; \
             KV PUT indexed.alpha = 'updated'; KV DELETE indexed.beta; \
             KV PUT indexed.gamma = 'third'",
        );
        let r = open(&opts);
        let kv = Kv(&r, "indexed");
        for (k, exp) in [
            ("alpha", Some("updated")),
            ("beta", None),
            ("gamma", Some("third")),
            ("absent", None),
        ] {
            assert_eq!(kv.get(k), exp.map(txt));
        }
        kv.set("beta", txt("reused"));
        assert_eq!(kv.get("beta"), Some(txt("reused")));
    }

    #[test]
    fn concurrent_put_if_not_exists_has_exactly_one_winner() {
        let r = rt();
        let winners = AtomicUsize::new(0);
        run_concurrent(8, |i, barrier| {
            barrier.wait();
            if def(&r).set_nx("once", int(i as i64)) {
                winners.fetch_add(1, Ordering::Relaxed);
            }
        });
        assert_eq!(winners.load(Ordering::Relaxed), 1);
    }

    fn run_as(
        r: &RedDBRuntime,
        conn: u64,
        sql: &str,
    ) -> crate::RedDBResult<crate::runtime::RuntimeQueryResult> {
        crate::runtime::mvcc::set_current_connection_id(conn);
        let result = r.execute_query(sql);
        crate::runtime::mvcc::clear_current_connection_id();
        result
    }

    fn run_as_sql(r: &RedDBRuntime, conn: u64, script: &str) {
        for s in script.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            run_as(r, conn, s).expect(s);
        }
    }

    fn assert_kv_row<'a>(
        res: &'a crate::runtime::RuntimeQueryResult,
        col: &str,
        key: &str,
    ) -> &'a crate::storage::query::unified::UnifiedRecord {
        assert_eq!(res.affected_rows, 1);
        assert_eq!(res.result.records.len(), 1);
        let row = &res.result.records[0];
        assert_eq!(row.get("ok"), Some(&bv(true)));
        assert_eq!(row.get("collection"), Some(&txt(col)));
        assert_eq!(row.get("key"), Some(&txt(key)));
        row
    }

    fn counter(r: &RedDBRuntime) -> Option<Value> {
        Kv(r, "counts").get("hits")
    }

    fn with_deleted_counter(dir: &Path) -> RedDBRuntime {
        let r = open(&RedDBOptions::persistent(dir.join("data.rdb")));
        run_as_sql(
            &r,
            1,
            "CREATE KV counts; KV PUT counts.hits = 10; KV PUT counts.gone = 42",
        );
        run_as(&r, 2, "BEGIN").unwrap();
        for key in ["hits", "gone"] {
            let res = run_as(&r, 2, &format!("KV DELETE counts.{key}")).unwrap();
            assert_eq!(
                assert_kv_row(&res, "counts", key).get("deleted"),
                Some(&bv(true))
            );
        }
        assert_eq!(counter(&r), Some(int(10)));
        r
    }

    fn check_counter(r: &RedDBRuntime, committed: bool) {
        let value = int(if committed { 1 } else { 11 });
        let mut expected = Vec::new();
        if !committed {
            expected.push(("gone".to_owned(), int(42)));
        }
        expected.push(("hits".to_owned(), value.clone()));
        assert_eq!(counter(r), Some(value));
        assert_eq!(b83_kv_list_pairs(r, "counts"), expected);
        assert_eq!(b83_sql_select_pairs(r, "counts"), expected);
    }

    fn reopen_counter(test: &str, committed: bool, write: impl FnOnce(&RedDBRuntime) -> Value) {
        const CHILD: &str = "REDDB_TEST_COUNTER_COMMIT_DIR";
        if let Some(dir) = std::env::var_os(CHILD) {
            let r = with_deleted_counter(Path::new(&dir));
            let ack = write(&r);
            assert_eq!(counter(&r), Some(ack));
            check_counter(&r, committed);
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
        assert_eq!(status.code(), Some(72));
        let r = open(&RedDBOptions::persistent(dir.path().join("data.rdb")));
        check_counter(&r, committed);
        eprintln!(
            "\nreopen-ok {test} child={} rows={}",
            status.code().unwrap(),
            if committed { 1 } else { 2 }
        );
    }

    fn increment_hits(r: &RedDBRuntime) -> Value {
        let res = run_as(r, 3, "KV INCR counts.hits").unwrap();
        assert_kv_row(&res, "counts", "hits")
            .get("value")
            .unwrap()
            .clone()
    }

    #[test]
    fn a_counter_does_not_go_on_from_a_value_that_a_commit_deletes() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        const LONG: Duration = Duration::from_secs(30);
        reopen_counter(
            "a_counter_does_not_go_on_from_a_value_that_a_commit_deletes",
            true,
            |r| {
                let ((logged, in_log), (contended, blocked), (go_on, wait)) =
                    (channel(), channel(), channel::<()>());
                let hook = parking_lot::Mutex::new(Some(wait));
                r.index_store_ref()
                    .set_mutation_test_hook(Some(Arc::new(move |col, phase| {
                        use crate::runtime::MutationTestPhase;
                        if phase == MutationTestPhase::TransactionWalCommitted {
                            let wait = hook.lock().take().unwrap();
                            logged.send(()).unwrap();
                            wait.recv_timeout(LONG).unwrap();
                        } else if col == "counts" && phase == MutationTestPhase::CounterKeyContended
                        {
                            contended.send(()).unwrap();
                        }
                    })));
                let value = std::thread::scope(|s| {
                    let commit = s.spawn(|| run_as(r, 2, "COMMIT"));
                    in_log.recv_timeout(LONG).unwrap();
                    let inc = s.spawn(|| increment_hits(r));
                    let collision = blocked.recv_timeout(Duration::from_secs(10));
                    go_on.send(()).unwrap();
                    collision.unwrap();
                    commit.join().unwrap().unwrap();
                    inc.join().unwrap()
                });
                r.index_store_ref().set_mutation_test_hook(None);
                value
            },
        );
    }

    #[test]
    fn a_commit_does_not_delete_a_counter_that_somebody_changed_meanwhile() {
        reopen_counter(
            "a_commit_does_not_delete_a_counter_that_somebody_changed_meanwhile",
            false,
            |r| {
                let (before, id) = r.get_kv("counts", "hits").unwrap().unwrap();
                assert_eq!(before, int(10));
                let ack = increment_hits(r);
                let error = run_as(r, 2, "COMMIT").expect_err("both changed the key");
                let crate::RedDBError::Query(reason) = &error else {
                    panic!("{error:?}");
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
                        || reason == &format!("{row} was removed by another client")
                );
                eprintln!("\nrefused counts.hits: {reason}");
                ack
            },
        );
    }

    #[test]
    fn rolling_back_a_delete_releases_its_key_but_keeps_earlier_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("savepoint.rdb"));
        let r = open(&opts);
        run_as_sql(
            &r,
            1,
            "CREATE KV counts; KV PUT counts.hits = 10; KV PUT counts.gone = 42",
        );
        run_as_sql(
            &r,
            2,
            "BEGIN; KV DELETE counts.gone; SAVEPOINT keep_hits; KV DELETE counts.hits; \
             ROLLBACK TO SAVEPOINT keep_hits",
        );
        assert_eq!(increment_hits(&r), int(11));
        run_as(&r, 2, "COMMIT").unwrap();
        let expected = vec![("hits".to_owned(), int(11))];
        assert_eq!(b83_kv_list_pairs(&r, "counts"), expected);
        drop(r);
        assert_eq!(b83_sql_select_pairs(&open(&opts), "counts"), expected);
    }

    #[test]
    fn incr_missing_key_initialises_at_by() {
        assert_eq!(def(&rt()).incr("missing", 5), 5);
    }

    #[test]
    fn kv_runtime_stats_count_public_ops() {
        let r = rt();
        let kv = def(&r);
        kv.set("profile", txt("alice"));
        kv.get("profile");
        kv.del("profile");
        kv.incr("hits", 1);
        kv.cas("profile", None, txt("created"));
        kv.cas("profile", Some(&txt("different")), txt("ignored"));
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
        r.exec("KV PUT sessions.blob = 'payload' TAGS [user:42, org:7]");
        assert_eq!(
            r.exec("INVALIDATE TAGS [org:99] FROM sessions")
                .affected_rows,
            0
        );
        assert!(
            matches!(r.rows("KV GET sessions.blob")[0].get("value"), Some(Value::Text(v)) if &**v == "payload")
        );
        assert_eq!(
            r.exec("INVALIDATE TAGS [user:42] FROM sessions")
                .affected_rows,
            1
        );
        assert!(matches!(
            r.rows("KV GET sessions.blob")[0].get("value"),
            Some(Value::Null)
        ));
    }

    #[test]
    fn authenticated_kv_watch_and_deletes_apply_row_level_security() {
        let r = rt();
        let kv = Kv(&r, "guarded_cache");
        for key in ["visible", "hidden"] {
            kv.set_tags(key, txt(key), None, &["shared"]);
        }
        run_sql(
            &r,
            "CREATE POLICY watch_visible ON guarded_cache FOR SELECT USING (key='visible'); \
             CREATE POLICY delete_visible ON guarded_cache FOR DELETE USING (key='visible'); \
             ALTER TABLE guarded_cache ENABLE ROW LEVEL SECURITY",
        );
        let bundle = SnapshotBundle {
            auth: Some(("alice".into(), Role::Write)),
            auth_principal: Some(crate::auth::UserId::platform("alice")),
            ..Default::default()
        };
        with_snapshot_bundle(&bundle, || {
            let events = r
                .kv_watch_events_since_prefix("guarded_cache", "", 0, 100)
                .unwrap();
            assert!(!events.is_empty() && events.iter().all(|e| e.key == "visible"));
            assert!(!r.delete_kv("guarded_cache", "hidden").unwrap());
            assert_eq!(kv.inv(&["shared"]), 1);
        });
        assert_eq!(kv.get("visible"), None);
        assert_eq!(kv.get("hidden"), Some(txt("hidden")));
    }

    #[test]
    fn kv_runtime_stats_count_watch_streams_and_events() {
        let r = rt();
        assert_eq!(r.stats().kv.watch_streams_active, 0);
        {
            let mut stream = r.kv_watch_subscribe("kv_default", "watched", None);
            assert_eq!(r.stats().kv.watch_streams_active, 1);
            def(&r).set("watched", int(1));
            assert_eq!(stream.poll_next().unwrap().key, "watched");
            assert_eq!(r.stats().kv.watch_events_emitted, 1);
            stream.record_drop_count(3);
            assert_eq!(r.stats().kv.watch_drops, 3);
        }
        assert_eq!(r.stats().kv.watch_streams_active, 0);
    }

    #[test]
    fn counter_carries_metadata_without_resolving_the_key_again() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        let r = RedDBRuntime::memory_only().unwrap();
        let ops = KvAtomicOps::new(&r);
        let (_, id) = Kv(&r, "rate").set_tags("user:minute", int(1), Some(60_000), &["daily"]);
        let (expected, repeated) = measure_allocations(|| {
            (
                ops.try_tags_for_key("rate", "user:minute").unwrap(),
                ops.existing_ttl_ms("rate", "user:minute").unwrap(),
            )
        });
        let (actual, reused) = measure_allocations(|| {
            ops.resident_counter_metadata("rate", "user:minute", id, None)
                .unwrap()
        });
        assert_eq!(expected, actual);
        assert!(reused.allocs < repeated.allocs);
        eprintln!("counter metadata, repeated key lookup {repeated:?}, selected RID {reused:?}");
    }

    #[test]
    fn counter_reads_tags_and_expiry_from_the_selected_version() {
        let r = rt();
        let kv = Kv(&r, "inventory");
        r.exec("CREATE KV inventory");
        r.vcs_set_versioned("inventory", true).unwrap();
        for (value, tag) in [(12, "old"), (7, "current")] {
            kv.set_tags("stock", int(value), Some(60_000), &[tag]);
        }
        r.inner.kv_tag_index.remove("inventory", "stock");
        assert_eq!(kv.incr("stock", -2), 5);
        assert_eq!(kv.ttl("stock"), Some(60_000));
        assert_eq!(kv.tags("stock"), ["current"]);
        assert_eq!(kv.incr_ttl("stock", 3, Some(120_000)), 8);
        assert_eq!(kv.ttl("stock"), Some(120_000));
        assert_eq!(kv.tags("stock"), ["current"]);
    }

    #[test]
    fn incr_preserves_ttl_and_tags_it_was_not_asked_to_change() {
        let r = rt();
        def(&r).set_tags("hits", int(1), Some(60_000), &["daily"]);
        def(&r).incr("hits", 1);
        assert_ttl_and_daily_tag(&r, "hits");
    }

    #[test]
    fn cas_preserves_ttl_and_tags_it_was_not_asked_to_change() {
        let r = rt();
        let kv = def(&r);
        kv.set_tags("flag", int(1), Some(60_000), &["daily"]);
        assert!(kv.cas("flag", Some(&int(1)), int(2)).0);
        assert_ttl_and_daily_tag(&r, "flag");
    }

    #[test]
    fn incr_existing_integer_accumulates() {
        let r = rt();
        let kv = def(&r);
        kv.incr("ctr", 1);
        kv.incr("ctr", 1);
        assert_eq!(kv.incr("ctr", 1), 3);
    }

    #[test]
    fn decr_via_negative_by() {
        let r = rt();
        let kv = def(&r);
        kv.incr("stock", 10);
        assert_eq!(kv.incr("stock", -3), 7);
    }

    #[test]
    fn concurrent_incr_single_key_is_atomic() {
        let r = rt();
        run_concurrent(8, |_, barrier| {
            barrier.wait();
            for _ in 0..1000 {
                def(&r).incr("counter", 1);
            }
        });
        assert_eq!(def(&r).get("counter"), Some(int(8 * 1000)));
    }

    #[test]
    fn incr_on_string_value_returns_error() {
        let r = rt();
        let (ops, kv) = (KvAtomicOps::new(&r), def(&r));
        kv.set("name", txt("alice"));
        let err = ops
            .incr(CollectionModel::KV, "kv_default", "name", 1, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("non-integer") && !err.contains("alice"));
        let large = i64::MAX - 5;
        for value in [int(large), Value::Float(4e300)] {
            kv.set("large", value);
            let err = ops
                .incr(CollectionModel::KV, "kv_default", "large", 10, None)
                .unwrap_err()
                .to_string();
            assert!(err.contains("INCR overflow in 'kv_default'"));
            assert!(!err.contains(&large.to_string()) && !err.contains("4000"));
        }
    }

    #[test]
    fn cas_matching_value_succeeds() {
        let r = rt();
        let kv = def(&r);
        kv.set("lock", txt("free"));
        assert_eq!(
            kv.cas("lock", Some(&txt("free")), txt("held")),
            (true, Some(txt("free")))
        );
        assert_eq!(kv.get("lock"), Some(txt("held")));
    }

    #[test]
    fn concurrent_cas_allows_one_success_per_round() {
        const ROUNDS: usize = 100;
        let r = rt();
        def(&r).set("cas_counter", int(0));
        let finish = Barrier::new(8);
        let successes = AtomicUsize::new(0);
        run_concurrent(8, |_, start| {
            let kv = def(&r);
            for round in 0..ROUNDS {
                start.wait();
                if kv
                    .cas(
                        "cas_counter",
                        Some(&int(round as i64)),
                        int((round + 1) as i64),
                    )
                    .0
                {
                    successes.fetch_add(1, Ordering::SeqCst);
                }
                finish.wait();
            }
        });
        assert_eq!(successes.load(Ordering::SeqCst), ROUNDS);
        assert_eq!(def(&r).get("cas_counter"), Some(int(ROUNDS as i64)));
    }

    #[test]
    fn cas_mismatching_value_fails() {
        let r = rt();
        let kv = def(&r);
        kv.set("lock", txt("free"));
        assert_eq!(
            kv.cas("lock", Some(&txt("held")), txt("worker-7")),
            (false, Some(txt("free")))
        );
        assert_eq!(kv.get("lock"), Some(txt("free")));
    }

    #[test]
    fn cas_expect_null_on_missing_key_creates() {
        let r = rt();
        let kv = def(&r);
        assert_eq!(kv.cas("new_key", None, txt("created")), (true, None));
        assert_eq!(kv.get("new_key"), Some(txt("created")));
    }

    #[test]
    fn cas_expect_null_on_existing_key_fails() {
        let r = rt();
        let kv = def(&r);
        kv.set("taken", txt("worker-1"));
        assert_eq!(
            kv.cas("taken", None, txt("worker-2")),
            (false, Some(txt("worker-1")))
        );
    }

    #[test]
    fn cas_via_sql_roundtrip() {
        let r = rt();
        r.exec("KV PUT lock = 'free'");
        assert_eq!(
            field(&r, "KV CAS lock EXPECT 'free' SET 'held'", "ok"),
            Some(bv(true))
        );
        assert_eq!(
            field(&r, "KV CAS lock EXPECT 'free' SET 'held'", "ok"),
            Some(bv(false))
        );
    }

    #[test]
    fn cas_expect_null_via_sql() {
        let r = rt();
        assert_eq!(
            field(&r, "KV CAS singleton EXPECT NULL SET 'first'", "ok"),
            Some(bv(true))
        );
        assert_eq!(
            field(&r, "KV CAS singleton EXPECT NULL SET 'second'", "ok"),
            Some(bv(false))
        );
    }

    #[test]
    fn incr_via_sql_roundtrip() {
        let r = rt();
        assert_eq!(field(&r, "KV INCR hits", "value"), Some(int(1)));
        assert_eq!(field(&r, "KV INCR hits BY 4", "value"), Some(int(5)));
    }

    #[test]
    fn concurrent_self_referential_update_is_atomic() {
        let r = rt();
        run_sql(
            &r,
            "CREATE TABLE counters (id INT, n INT); INSERT INTO counters (id, n) VALUES (1, 0)",
        );
        run_concurrent(8, |_, barrier| {
            barrier.wait();
            for _ in 0..100 {
                r.exec("UPDATE counters SET n = n + 1 WHERE id = 1");
            }
        });
        assert_eq!(
            field(&r, "SELECT n FROM counters WHERE id = 1", "n"),
            Some(int(8 * 100))
        );
    }

    #[test]
    fn watch_stream_delivers_key_events_in_lsn_order() {
        let r = rt();
        let kv = def(&r);
        let mut stream = r.kv_watch_subscribe("kv_default", "seq", None);
        kv.set("seq", int(1));
        kv.incr("seq", 1);
        kv.del("seq");
        kv.set("seq", int(9));
        let events: Vec<_> = std::iter::from_fn(|| stream.poll_next()).take(4).collect();
        assert_eq!(events.len(), 4);
        assert_eq!(
            events.iter().map(|e| e.op).collect::<Vec<_>>(),
            [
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
        let kv = def(&r);
        let mut stream = r.kv_watch_subscribe_prefix("kv_default", "acct:", None);
        kv.set("acct:1", int(1));
        kv.set("session:1", int(2));
        kv.set("acct:2", int(3));
        assert_eq!(stream.poll_next().unwrap().key, "acct:1");
        assert_eq!(stream.poll_next().unwrap().key, "acct:2");
        assert!(stream.poll_next().is_none());
    }

    #[test]
    fn watch_stream_resume_from_lsn_delivers_missed_events_without_duplicates() {
        let r = rt();
        let kv = def(&r);
        let mut stream = r.kv_watch_subscribe("kv_default", "resume", None);
        let mut last_lsn = 0;
        for v in 0..5 {
            kv.set("resume", int(v));
            last_lsn = stream.poll_next().unwrap().lsn;
        }
        drop(stream);
        for v in 5..55 {
            kv.set("resume", int(v));
        }
        let expected: Vec<u64> = r
            .kv_watch_events_since("kv_default", "resume", last_lsn, 200)
            .unwrap()
            .into_iter()
            .map(|e| e.lsn)
            .collect();
        assert!(!expected.is_empty());
        let mut resumed = r.kv_watch_subscribe("kv_default", "resume", Some(last_lsn));
        let lsns: Vec<u64> = std::iter::from_fn(|| resumed.poll_next())
            .take(expected.len())
            .map(|e| e.lsn)
            .collect();
        assert_eq!(lsns, expected);
        assert!(lsns.iter().all(|l| *l > last_lsn));
        assert!(lsns.windows(2).all(|p| p[0] < p[1]));
        assert!(resumed.poll_next().is_none());
    }

    #[test]
    fn watch_stream_slow_consumer_drops_oldest_buffered_events() {
        let r = rt();
        let mut stream = r.kv_watch_subscribe("kv_default", "slow", None);
        for v in 0..1_200 {
            def(&r).set("slow", int(v));
        }
        let e = stream.poll_next().unwrap();
        assert!(e.lsn > 1 && e.dropped_event_count > 0);
        assert_eq!(stream.dropped_event_count(), e.dropped_event_count);
        assert_eq!(r.stats().kv.watch_drops, e.dropped_event_count);
    }

    #[test]
    fn watch_stream_idle_timeout_closes_subscription() {
        let r = rt();
        r.exec("SET CONFIG kv.watch.idle_timeout_ms = 1");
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
        run_sql(&r, "BEGIN; KV PUT rollback_key = 'dirty'; ROLLBACK");
        assert!(stream.poll_next().is_none());
    }

    #[test]
    fn b46_kv_gt_ram_bounded_disk_residency_overwrites_and_cold_reopen() {
        use crate::storage::unified::store::take_republished_collections as take_repub;
        let dir = tempfile::tempdir().unwrap();
        let budget = 32 * 1024 * 1024u64;
        let opts = b46_opts(&dir.path().join("kv_gt_ram.rdb"), budget);
        let (v1, v2, total) = ("v".repeat(4096), "w".repeat(4096), 10_000usize);
        let check = |r: &RedDBRuntime| {
            let kv = Kv(r, "bench_kv");
            assert_eq!(kv.get("k000042"), Some(txt(v2.clone())));
            assert_eq!(kv.get("k003123"), None);
            assert_eq!(kv.get("k009999"), Some(txt(v1.clone())));
            assert_eq!(kv.get("counter"), Some(int(42)));
        };
        {
            let r = open(&opts);
            let store = r.db().store();
            assert!(store.is_paged());
            let resident_max = store.config().resident_memory_bytes_max.unwrap();
            let cdc_cap = r.cdc_kv_payload_budget_bytes();
            assert_eq!(cdc_cap, 512 * 1024);

            let _ = take_repub();
            for i in 0..total {
                r.exec(&format!("KV PUT bench_kv.k{i:06} = '{v1}'"));
            }
            let _ = take_repub();
            for i in 0..3_000usize {
                r.exec(&format!("KV PUT bench_kv.k{i:06} = '{v2}'"));
            }
            for i in 3_000..3_500usize {
                r.exec(&format!("KV DELETE bench_kv.k{i:06}"));
            }
            run_sql(
                &r,
                "KV PUT bench_kv.counter = 10; KV INCR bench_kv.counter BY 5",
            );
            assert_eq!(
                field(&r, "KV CAS bench_kv.counter EXPECT 15 SET 42", "ok"),
                Some(bv(true))
            );
            assert!(take_repub().iter().all(|e| !e.starts_with("bench_kv:")));

            r.refresh_memory_accounting();
            let acc = r.memory_accounting();
            let mgr = store.get_collection("bench_kv").unwrap();
            assert!(mgr.has_backing() && mgr.count() == total - 500 + 1);
            assert!(acc.used_bytes(super::MemoryPool::SegmentArena) <= resident_max);
            assert!(acc.total_used_bytes() <= budget && r.inner.cdc.kv_payload_bytes() <= cdc_cap);
            assert_eq!(r.inner.query_cache.read().stats().size, 0);
            check(&r);
            r.checkpoint().unwrap();
        }
        let reopened = open(&opts);
        assert!(Kv(&reopened, "bench_kv").backed());
        check(&reopened);
    }

    #[test]
    fn b46_kv_gt_ram_json_and_tags_bound_plan_cache_cdc_and_tag_index() {
        let dir = tempfile::tempdir().unwrap();
        let opts = b46_opts(&dir.path().join("kv_gt_ram_tags.rdb"), 32 * 1024 * 1024);
        let payload = "x".repeat(4096);
        let expected = txt(format!("{{\"p\":\"{payload}\"}}"));
        {
            let r = open(&opts);
            let kv = Kv(&r, "tagged_kv");
            for i in 0..3_200usize {
                r.exec(&format!(
                    "KV PUT tagged_kv.k{i:06} = '{{\"p\":\"{payload}\"}}' EXPIRE 10m TAGS [env:prod, shard:s{}]",
                    i % 16
                ));
            }
            assert!(kv.backed() && r.inner.kv_tag_index.is_empty());
            assert_eq!(r.inner.query_cache.read().stats().size, 0);
            assert!(r.inner.cdc.kv_payload_bytes() <= r.cdc_kv_payload_budget_bytes());
            let mut tags = kv.tags("k000005");
            tags.sort();
            assert_eq!(tags, vec!["env:prod", "shard:s5"]);
            assert_eq!(kv.get("k000005"), Some(expected.clone()));
            assert_eq!(kv.inv(&["shard:s5"]), 3_200 / 16);
            assert_eq!(kv.get("k000005"), None);
            assert_eq!(kv.get("k000006"), Some(expected.clone()));
            r.checkpoint().unwrap();
        }
        let reopened = open(&opts);
        let kv = Kv(&reopened, "tagged_kv");
        assert_eq!(kv.get("k000005"), None);
        assert_eq!(kv.get("k000006"), Some(expected));
        let mut tags = kv.tags("k000006");
        tags.sort();
        assert_eq!(tags, vec!["env:prod", "shard:s6"]);
    }

    #[test]
    fn b46b_kv_gt_ram_txn_batch_insert_pages_under_memory_cap() {
        use crate::storage::memory_pools::MemoryPool;
        fn hex_8k(seed: usize) -> String {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut x = (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
            let mut out = String::with_capacity(8192);
            for _ in 0..512 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                for shift in (0..64).step_by(4) {
                    out.push(HEX[((x >> shift) & 0xF) as usize] as char);
                }
            }
            out
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kv_gt_ram_txn.rdb");
        let budget = 64 * 1024 * 1024u64;
        let opts = b46_opts(&path, budget);
        let mut r = open(&opts);
        r.stop_background_tasks_for_test();
        let store = r.db().store();
        assert!(store.is_paged());
        let resident_max = store.config().resident_memory_bytes_max.unwrap();
        run_sql(
            &r,
            "SET CONFIG runtime.result_cache.enabled = false; CREATE KV IF NOT EXISTS bench_kv",
        );

        let (batches, batch_size) = (128usize, 64usize);
        let (mut peak_seg, mut peak_live_seg, mut peak_total, mut plan_cache0) =
            (0u64, 0u64, 0u64, 0usize);
        let mut sql = String::with_capacity(batch_size * 8300 + 128);
        for batch in 0..batches {
            r.exec("BEGIN");
            sql.clear();
            sql.push_str("INSERT INTO bench_kv KV (key, value) VALUES ");
            for j in 0..batch_size {
                if j > 0 {
                    sql.push(',');
                }
                let id = batch * batch_size + j + 1;
                use std::fmt::Write as _;
                let _ = write!(&mut sql, "('g_{id:06}','{}')", hex_8k(id));
            }
            r.execute_query(&sql)
                .unwrap_or_else(|e| panic!("{batch} {e}"));
            r.exec("COMMIT");
            if batch == 0 {
                plan_cache0 = r.inner.query_cache.read().stats().size;
            }
            let live_seg = store.segment_memory_bytes();
            let acc = r.memory_accounting();
            let (seg, page, total) = (
                acc.used_bytes(MemoryPool::SegmentArena),
                acc.used_bytes(MemoryPool::PageCache),
                acc.total_used_bytes(),
            );
            peak_seg = peak_seg.max(seg);
            peak_live_seg = peak_live_seg.max(live_seg);
            peak_total = peak_total.max(total);
            if (batch + 1) % 32 == 0 || batch + 1 == batches {
                let backed = store
                    .get_collection("bench_kv")
                    .is_some_and(|m| m.has_backing());
                let mib = |b| b as f64 / (1024.0 * 1024.0);
                eprintln!(
                    "b46b batch={} keys={} backed={} live_seg_mib={:.2} seg_mib={:.2} page_mib={:.2} total_mib={:.2} resident_max_mib={:.2} plan_cache={}",
                    batch + 1, (batch + 1) * batch_size, backed, mib(live_seg), mib(seg), mib(page),
                    mib(total), mib(resident_max), r.inner.query_cache.read().stats().size,
                );
            }
        }
        let check_samples = |r: &RedDBRuntime| {
            for id in [1usize, 1024, 4096, batches * batch_size] {
                assert_eq!(
                    r.get_kv("bench_kv", &format!("g_{id:06}"))
                        .unwrap()
                        .unwrap()
                        .0,
                    txt(hex_8k(id))
                );
            }
        };
        assert!(Kv(&r, "bench_kv").backed());
        assert!(peak_live_seg <= resident_max && peak_seg <= resident_max && peak_total <= budget);
        let plan_final = r.inner.query_cache.read().stats().size;
        assert!(plan_final <= 4 && plan_final == plan_cache0);
        check_samples(&r);

        drop(store);
        r.checkpoint().unwrap();
        r.graceful_shutdown(true).unwrap();
        drop(r);

        let scrub = crate::storage::compact::scrub_paged(&path).unwrap();
        assert!(
            scrub.trees.findings.is_empty()
                && scrub.assets_verified
                && scrub.unclassified_pages == 0
        );

        let reopened = open(&opts);
        check_samples(&reopened);
        reopened.graceful_shutdown(true).unwrap();
    }

    #[test]
    fn b67_kv_expire_1s_anchors_exact_ms_and_never_expires_early() {
        use super::current_unix_ms_u64;
        let mut r = RedDBRuntime::mem();
        r.stop_background_tasks_for_test();
        r.exec("CREATE KV exact_ttl");
        let before = current_unix_ms_u64();
        r.exec("KV PUT exact_ttl.k1 = 'live_val' EXPIRE 1s");
        let after = current_unix_ms_u64();

        let mgr = r.db().store().get_collection("exact_ttl").unwrap();
        let entries = mgr.metadata_expiry_entries();
        assert_eq!(entries.len(), 1);
        let (deadline, id) = entries[0];
        assert!(
            deadline >= before.saturating_add(1_000) && deadline <= after.saturating_add(1_000)
        );
        let entity = mgr.get(id).unwrap();
        let expired = |at| {
            r.db()
                .try_entity_expired_at("exact_ttl", &entity, at)
                .unwrap()
        };
        assert!(!expired(before.saturating_add(58)));
        assert!(!expired(before.saturating_add(500)));
        assert!(expired(after.saturating_add(1_000)));
        assert_eq!(
            r.get_kv("exact_ttl", "k1").unwrap().map(|(v, _)| v),
            Some(txt("live_val"))
        );
        assert_eq!(r.rows("KV LIST exact_ttl").len(), 1);
        let sql_rows = r.rows("SELECT key, value FROM exact_ttl");
        assert_eq!(sql_rows.len(), 1);
        assert_eq!(sql_rows[0].get("key"), Some(&txt("k1")));
    }

    #[test]
    fn b67_kv_list_limit_1_as_json_and_sql_select_exclude_expired_without_sweeper() {
        use super::{current_unix_ms_u64, Metadata, MetadataValue};
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;

        let dir = tempfile::tempdir().unwrap();
        let mut r = open(&b83_opts(dir.path(), "b67_list.rdb"));
        r.stop_background_tasks_for_test();
        r.exec("CREATE KV bench_kv");

        let expired_ms = current_unix_ms_u64().saturating_sub(2_000);
        let store = r.db().store();
        for i in 0..80usize {
            let key = format!("ttl_{i:03}");
            r.exec(&format!("KV PUT bench_kv.{key} = 'gone_{i}'"));
            let (_, id) = r.get_kv("bench_kv", &key).unwrap().unwrap();
            let mut meta = Metadata::new();
            meta.set("_ttl_ms", MetadataValue::Int(1_000));
            meta.set("_expires_at", MetadataValue::Timestamp(expired_ms));
            store.set_metadata("bench_kv", id, meta).unwrap();
        }
        r.exec("KV PUT bench_kv.ttl_z = 'keep'");

        let check = |r: &RedDBRuntime| {
            assert_eq!(r.get_kv("bench_kv", "ttl_000").unwrap(), None);
            assert_eq!(
                r.get_kv("bench_kv", "ttl_z").unwrap().map(|(v, _)| v),
                Some(txt("keep"))
            );
            for stmt in [
                "KV LIST bench_kv PREFIX ttl_",
                "KV LIST bench_kv PREFIX ttl_ LIMIT 1",
            ] {
                let rows = r.rows(stmt);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get("key"), Some(&txt("ttl_z")));
            }
            let list_json = r.rows("KV LIST bench_kv PREFIX ttl_ AS JSON");
            assert_eq!(list_json.len(), 1);
            let json = list_json[0]
                .get("json")
                .or_else(|| list_json[0].get("value"))
                .unwrap()
                .to_json();
            let obj = json.as_object().unwrap();
            assert_eq!(obj.len(), 1);
            assert_eq!(obj.get("z").and_then(|v| v.as_str()), Some("keep"));

            let sql_rows = r.rows("SELECT key, value FROM bench_kv ORDER BY key");
            assert_eq!(sql_rows.len(), 1);
            assert_eq!(sql_rows[0].get("key"), Some(&txt("ttl_z")));
            assert_eq!(sql_rows[0].get("value"), Some(&txt("keep")));
        };
        check(&r);
        store.persist().unwrap();
        let mgr = store.get_collection("bench_kv").unwrap();
        let root = store.collection_root_page("bench_kv").unwrap();
        let base = PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().unwrap()),
            root,
        )));
        mgr.install_backing(
            Arc::new(base),
            root,
            store.format_version(),
            128 * 1024,
            mgr.count() as u64,
        );
        check(&r);
        r.exec("KV PUT bench_kv.ttl_000 = 'reborn'");
        assert_eq!(
            r.get_kv("bench_kv", "ttl_000").unwrap().map(|(v, _)| v),
            Some(txt("reborn"))
        );
        let rows = r.rows("KV LIST bench_kv PREFIX ttl_ LIMIT 1");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("key"), Some(&txt("ttl_000")));
        assert_eq!(rows[0].get("value"), Some(&txt("reborn")));
    }

    #[test]
    fn b67_kv_legacy_relative_ttl_and_explicit_renewal_preserved() {
        use super::{kv_stored_ttl_ms, Metadata, MetadataValue};
        let mut r = RedDBRuntime::mem();
        r.stop_background_tasks_for_test();
        run_sql(&r, "CREATE KV renew_kv; KV PUT renew_kv.ctr = 1 EXPIRE 2s");
        let store = r.db().store();
        let read_meta = |id| {
            let meta = store
                .try_get_metadata("renew_kv", id, usize::MAX)
                .unwrap()
                .unwrap();
            let exp = match meta.get("_expires_at") {
                Some(MetadataValue::Timestamp(ms)) => *ms,
                other => panic!("{other:?}"),
            };
            (meta, exp)
        };
        let (meta1, exp1) = read_meta(r.get_kv("renew_kv", "ctr").unwrap().unwrap().1);
        assert_eq!(kv_stored_ttl_ms(&meta1), Some(2_000));
        std::thread::sleep(std::time::Duration::from_millis(25));
        r.exec("KV INCR renew_kv.ctr BY 1");
        let (val2, id2) = r.get_kv("renew_kv", "ctr").unwrap().unwrap();
        assert_eq!(val2, int(2));
        let (meta2, exp2) = read_meta(id2);
        assert_eq!(kv_stored_ttl_ms(&meta2), Some(2_000));
        assert!(exp2 >= exp1.saturating_add(15));

        r.exec("KV PUT renew_kv.legacy = 'old'");
        let (_, legacy_id) = r.get_kv("renew_kv", "legacy").unwrap().unwrap();
        let mut meta = Metadata::new();
        meta.set("_ttl_ms", MetadataValue::Int(0));
        store.set_metadata("renew_kv", legacy_id, meta).unwrap();
        assert_eq!(r.get_kv("renew_kv", "legacy").unwrap(), None);
        assert!(r.rows("KV LIST renew_kv PREFIX legacy").is_empty());
    }

    fn b83_get(r: &RedDBRuntime, col: &str, key: &str) -> Value {
        field(r, &format!("KV GET {col}.{key}"), "value").unwrap_or(Value::Null)
    }

    fn b83_pairs(
        records: &[crate::storage::query::unified::UnifiedRecord],
        sort: bool,
    ) -> Vec<(String, Value)> {
        let mut pairs: Vec<_> = records
            .iter()
            .map(|r| {
                let Some(Value::Text(s)) = r.get("key") else {
                    panic!()
                };
                (
                    s.to_string(),
                    r.get("value").cloned().unwrap_or(Value::Null),
                )
            })
            .collect();
        if sort {
            pairs.sort_by(|a, b| a.0.cmp(&b.0));
        }
        pairs
    }

    fn b83_kv_list_pairs(r: &RedDBRuntime, col: &str) -> Vec<(String, Value)> {
        b83_pairs(&r.rows(&format!("KV LIST {col}")), true)
    }

    fn b83_sql_select_pairs(r: &RedDBRuntime, col: &str) -> Vec<(String, Value)> {
        b83_pairs(
            &r.rows(&format!("SELECT key, value FROM {col} ORDER BY key")),
            false,
        )
    }

    fn b83_exp(r: &RedDBRuntime, col: &str, key: &str) -> Option<u64> {
        let (_, id) = r.get_kv(col, key).unwrap()?;
        let meta = r
            .db()
            .store()
            .try_get_metadata(col, id, usize::MAX)
            .unwrap()?;
        match meta.get("_expires_at") {
            Some(crate::storage::unified::MetadataValue::Timestamp(ms)) => Some(*ms),
            _ => None,
        }
    }

    fn b83_check(r: &RedDBRuntime, col: &str, gets: &[(&str, Value)], list: &[(&str, Value)]) {
        for (k, v) in gets {
            assert_eq!(b83_get(r, col, k), *v);
        }
        let exp: Vec<_> = list
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        assert_eq!(b83_kv_list_pairs(r, col), exp);
        assert_eq!(b83_sql_select_pairs(r, col), exp);
    }

    fn b83_same(r: &RedDBRuntime, col: &str, pairs: &[(&str, Value)]) {
        b83_check(r, col, pairs, pairs);
    }

    fn b83_opts(dir: &Path, file: &str) -> RedDBOptions {
        RedDBOptions::persistent(dir.join(file)).with_memory_budget(128 * 1024 * 1024)
    }

    fn b83_reopen<T>(
        dir: &Path,
        file: &str,
        write: impl FnOnce(&RedDBRuntime) -> T,
        check: impl Fn(&RedDBRuntime, &T),
    ) {
        let opts = b83_opts(dir, file);
        let state = {
            let r = open(&opts);
            let s = write(&r);
            check(&r, &s);
            s
        };
        check(&open(&opts), &state);
    }

    #[test]
    fn b83_mixed_sql_and_kv_rollback_restores_old_key_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        b83_reopen(
            dir.path(),
            "b83_mixed.rdb",
            |r| {
                run_sql(
                    r,
                    "CREATE TABLE tx_control (id INT PRIMARY KEY); CREATE KV scratch; \
                     KV PUT scratch.old_key = 'before' EXPIRE 600 s TAGS ['orig']",
                );
                let exp = b83_exp(r, "scratch", "old_key").unwrap();
                assert_eq!(b83_get(r, "scratch", "old_key"), txt("before"));
                run_sql(
                    r,
                    "BEGIN; INSERT INTO tx_control (id) VALUES (101); \
                     KV PUT scratch.new_key = 'temp' TAGS ['temp_tag']; \
                     KV PUT scratch.old_key = 'changed' EXPIRE 3600 s TAGS ['mut_tag']",
                );
                assert_eq!(r.rows("SELECT id FROM tx_control WHERE id = 101").len(), 1);
                b83_same(
                    r,
                    "scratch",
                    &[("new_key", txt("temp")), ("old_key", txt("changed"))],
                );
                r.exec("ROLLBACK");
                assert_eq!(Kv(r, "scratch").tags("old_key"), vec!["orig".to_string()]);
                exp
            },
            |r, &exp| {
                assert_eq!(r.rows("SELECT id FROM tx_control WHERE id = 101").len(), 0);
                b83_check(
                    r,
                    "scratch",
                    &[("new_key", Value::Null), ("old_key", txt("before"))],
                    &[("old_key", txt("before"))],
                );
                assert_eq!(b83_exp(r, "scratch", "old_key"), Some(exp));
            },
        );
    }

    #[test]
    fn b83_kv_only_put_del_incr_cas_ttl_savepoint_and_batch_insert_rollback_reopen() {
        let dir = tempfile::tempdir().unwrap();
        for (label, stmt) in [
            ("put", "KV PUT scratch.old_key = 17"),
            ("del", "KV DELETE scratch.old_key"),
            ("incr", "KV INCR scratch.old_key BY 7"),
            ("cas", "KV CAS scratch.old_key EXPECT 10 SET 17"),
            ("ttl_overwrite", "KV PUT scratch.old_key = 17 EXPIRE 3600 s"),
        ] {
            b83_reopen(
                dir.path(),
                &format!("b83_{label}.rdb"),
                |r| {
                    run_sql(
                        r,
                        "CREATE KV scratch; KV PUT scratch.old_key = 10 EXPIRE 600 s",
                    );
                    let exp = b83_exp(r, "scratch", "old_key").unwrap();
                    r.exec("BEGIN");
                    r.execute_query(stmt).expect(label);
                    r.exec("ROLLBACK");
                    exp
                },
                |r, &exp| {
                    b83_same(r, "scratch", &[("old_key", int(10))]);
                    assert_eq!(b83_exp(r, "scratch", "old_key"), Some(exp));
                },
            );
        }

        b83_reopen(
            dir.path(),
            "b83_savepoint.rdb",
            |r| {
                run_sql(
                    r,
                    "CREATE KV scratch; KV PUT scratch.old_key = 10; KV PUT scratch.del_key = 55; \
                     BEGIN; KV PUT scratch.new_key = 33; SAVEPOINT here; \
                     KV PUT scratch.old_key = 17; KV DELETE scratch.del_key; \
                     KV PUT scratch.aborted_sp_key = 99; ROLLBACK TO SAVEPOINT here; COMMIT",
                );
            },
            |r, _| {
                b83_check(
                    r,
                    "scratch",
                    &[
                        ("old_key", int(10)),
                        ("del_key", int(55)),
                        ("new_key", int(33)),
                        ("aborted_sp_key", Value::Null),
                    ],
                    &[
                        ("del_key", int(55)),
                        ("new_key", int(33)),
                        ("old_key", int(10)),
                    ],
                );
            },
        );

        let after = [("old_key", int(10))];
        b83_reopen(
            dir.path(),
            "b83_batch.rdb",
            |r| {
                run_sql(
                    r,
                    "CREATE KV scratch; KV PUT scratch.old_key = 10; BEGIN; \
                     INSERT INTO scratch KV (key, value) VALUES ('old_key', 17), ('batch_new', 23)",
                );
                b83_same(
                    r,
                    "scratch",
                    &[("batch_new", int(23)), ("old_key", int(17))],
                );
                r.exec("ROLLBACK");
                b83_check(
                    r,
                    "scratch",
                    &[("old_key", int(10)), ("batch_new", Value::Null)],
                    &after,
                );
                run_sql(
                    r,
                    "BEGIN; INSERT INTO scratch KV (key, value) VALUES ('only_new', 99)",
                );
                assert_eq!(b83_get(r, "scratch", "only_new"), int(99));
                r.exec("ROLLBACK");
            },
            |r, _| {
                b83_check(
                    r,
                    "scratch",
                    &[
                        ("old_key", int(10)),
                        ("batch_new", Value::Null),
                        ("only_new", Value::Null),
                    ],
                    &after,
                );
            },
        );
    }

    #[test]
    fn b83_mixed_sql_and_kv_commit_and_autocommit_controls_persist_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        b83_reopen(
            dir.path(),
            "b83_commit.rdb",
            |r| {
                run_sql(
                    r,
                    "CREATE TABLE tx_control (id INT PRIMARY KEY); CREATE KV scratch; \
                     KV PUT scratch.old_key = 'before'; KV PUT scratch.ctr = 10; \
                     KV PUT scratch.gone = 'bye'; BEGIN; INSERT INTO tx_control (id) VALUES (101); \
                     KV PUT scratch.new_key = 'temp'; KV PUT scratch.old_key = 'changed'; \
                     KV INCR scratch.ctr BY 5; KV DELETE scratch.gone; COMMIT; \
                     KV PUT scratch.auto_key = 'auto_val'",
                );
            },
            |r, _| {
                assert_eq!(r.rows("SELECT id FROM tx_control WHERE id = 101").len(), 1);
                b83_check(
                    r,
                    "scratch",
                    &[("old_key", txt("changed")), ("gone", Value::Null)],
                    &[
                        ("auto_key", txt("auto_val")),
                        ("ctr", int(15)),
                        ("new_key", txt("temp")),
                        ("old_key", txt("changed")),
                    ],
                );
            },
        );
    }

    #[test]
    fn b83_concurrent_reader_isolation_during_uncommitted_kv_txn() {
        let r = rt();
        run_sql(
            &r,
            "SET CONFIG runtime.result_cache.enabled = false; CREATE KV scratch; \
             KV PUT scratch.old_key = 'before'",
        );
        let (writer_ready, reader_done) = (Barrier::new(2), Barrier::new(2));
        std::thread::scope(|s| {
            let writer = s.spawn(|| {
                crate::runtime::execution_context::set_current_connection_id(901);
                run_sql(
                    &r,
                    "BEGIN; KV PUT scratch.new_key = 'temp'; KV PUT scratch.old_key = 'changed'",
                );
                assert_eq!(b83_get(&r, "scratch", "old_key"), txt("changed"));
                assert_eq!(b83_get(&r, "scratch", "new_key"), txt("temp"));
                writer_ready.wait();
                reader_done.wait();
                r.exec("ROLLBACK");
                crate::runtime::execution_context::clear_current_connection_id();
            });
            let reader = s.spawn(|| {
                crate::runtime::execution_context::set_current_connection_id(902);
                writer_ready.wait();
                b83_check(
                    &r,
                    "scratch",
                    &[("old_key", txt("before")), ("new_key", Value::Null)],
                    &[("old_key", txt("before"))],
                );
                reader_done.wait();
                crate::runtime::execution_context::clear_current_connection_id();
            });
            writer.join().unwrap();
            reader.join().unwrap();
        });
        assert_eq!(b83_get(&r, "scratch", "old_key"), txt("before"));
        assert_eq!(b83_get(&r, "scratch", "new_key"), Value::Null);
    }

    #[test]
    fn b83_versioned_kv_rollback_parity_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        b83_reopen(
            dir.path(),
            "b83_versioned.rdb",
            |r| {
                run_sql(
                    r,
                    "CREATE KV vscratch; ALTER TABLE vscratch SET VERSIONED = true; \
                     KV PUT vscratch.old_key = 10; KV PUT vscratch.del_key = 50; BEGIN; \
                     KV PUT vscratch.new_key = 99; KV INCR vscratch.old_key BY 7; \
                     KV DELETE vscratch.del_key",
                );
                assert_eq!(b83_get(r, "vscratch", "old_key"), int(17));
                assert_eq!(b83_get(r, "vscratch", "del_key"), Value::Null);
                r.exec("ROLLBACK");
            },
            |r, _| {
                b83_check(
                    r,
                    "vscratch",
                    &[
                        ("old_key", int(10)),
                        ("del_key", int(50)),
                        ("new_key", Value::Null),
                    ],
                    &[("del_key", int(50)), ("old_key", int(10))],
                );
            },
        );
    }
}

pub(super) fn kv_tag_index_shed_for_backed(store: &UnifiedStore, collection: &str) -> bool {
    store.config().resident_memory_bytes_max.is_some()
        && store
            .get_collection(collection)
            .is_some_and(|m| m.has_backing())
}

pub(super) fn restore_kv_tag_index_for_entity(
    runtime: &RedDBRuntime,
    store: &UnifiedStore,
    collection: &str,
    entity: &UnifiedEntity,
) {
    if kv_tag_index_shed_for_backed(store, collection)
        || !runtime
            .db()
            .collection_contract_arc(collection)
            .is_some_and(|c| c.declared_model == CollectionModel::KV)
    {
        return;
    }
    let Some(key) = kv_row_key(entity, None) else {
        return;
    };
    let tags = store
        .try_get_metadata(collection, entity.id, usize::MAX)
        .ok()
        .flatten()
        .map(|m| metadata_string_array(&m, "_kv_tags"))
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

fn vault_watch_in_scope(event: &KvWatchEvent, tenant: Option<&str>) -> bool {
    let stored_tenant = event
        .after
        .as_ref()
        .or(event.before.as_ref())
        .and_then(|metadata| metadata.get("tenant"))
        .and_then(|value| value.as_str());
    stored_tenant == tenant
}
