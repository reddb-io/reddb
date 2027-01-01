use crate::application::entity::AppliedEntityMutation;
use crate::catalog::CollectionModel;
use crate::catalog::{SubscriptionDescriptor, SubscriptionOperation, SubscriptionTargetKind};
use crate::replication::cdc::ChangeOperation;
use crate::runtime::lock_order::{CollectionTopology, TopologyRead, TopologyWrite};
use crate::runtime::transactional_replication::{PendingPrimaryOutbox, StagedPrimaryOutbox};
use crate::storage::memory_pools::MemoryPool;
use crate::storage::unified::store::PendingResultCacheAppend;
use crate::storage::unified::store::{StoreWalAction, StoreWalCaptureGuard};
use crate::storage::unified::DeferredStoreWalActions;
use reddb_rql::ast::PolicyAction;
use reddb_types::encoding::hex;
use std::collections::HashMap;
use std::sync::Arc;

use crate::json::{Map as JsonMap, Value as JsonValue};
use crate::storage::unified::devx::refs::{NodeRef, VectorRef};
use crate::storage::unified::{
    entity::{CrossRef, EntityData, EntityId, EntityKind, RefType, RowData, UnifiedEntity},
    Metadata, MetadataValue, UnifiedStore,
};
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

pub(crate) fn entity_write_error(error: crate::storage::StoreError) -> RedDBError {
    match error {
        crate::storage::StoreError::TooLargeToReplicate { .. } => error.into(),
        other => crate::err!(Internal, "{other:?}"),
    }
}

pub(crate) struct MutationRow {
    pub fields: Vec<(String, Value)>,
    pub metadata: Vec<(String, MetadataValue)>,
    pub node_links: Vec<NodeRef>,
    pub vector_links: Vec<VectorRef>,
}

pub(crate) struct MutationResult {
    pub ids: Vec<EntityId>,
}

pub(crate) struct PendingSingleRowCommit {
    pub(crate) collection: String,
    pub(crate) id: EntityId,
    pub(crate) fields: Vec<(String, Value)>,
    pub(crate) cdc_item_kind: &'static str,
    pub(crate) suppress_events: bool,
    pub(crate) wal_pending: Option<PendingResultCacheAppend>,
    pub(crate) wal_actions: Vec<StoreWalAction>,
    pub(crate) primary_outbox: Option<PendingPrimaryOutbox>,
    pub(crate) already_durable_primary: Option<(u64, u64)>,
    pub(crate) keyed_previous: Option<EntityId>,
    pub(crate) keyed_rollback_before: Option<StoreWalAction>,
    pub(crate) keyed_previous_fields: Option<(EntityId, Vec<(String, Value)>)>,
}

impl MutationResult {
    fn empty() -> Self {
        Self { ids: Vec::new() }
    }
}

pub(crate) struct MutationEngine<'rt> {
    runtime: &'rt crate::RedDBRuntime,
    store: Arc<UnifiedStore>,
    suppress_events: bool,
    keyed_previous: Option<Option<EntityId>>,
    #[cfg(test)]
    after_admission: Option<&'rt (dyn Fn() + Sync)>,
}

pub(super) enum RowIndexTopologyGuard<'a> {
    Read(TopologyRead<'a>),
    Write(TopologyWrite<'a>),
}

impl<'a> RowIndexTopologyGuard<'a> {
    pub(super) fn for_insert(
        topology: &'a CollectionTopology,
        needs_id_index: impl Fn() -> bool,
    ) -> Self {
        let shared = topology.read();
        if !needs_id_index() {
            return Self::Read(shared);
        }
        drop(shared);
        if topology.shared_by_this_thread() {
            return Self::Read(topology.read());
        }
        Self::Write(topology.write())
    }
    fn is_exclusive(&self) -> bool {
        matches!(self, Self::Write(_))
    }
    fn into_read(self) -> TopologyRead<'a> {
        match self {
            Self::Read(guard) => guard,
            Self::Write(guard) => guard.downgrade(),
        }
    }
}

#[derive(Default)]
pub(crate) struct ColumnarApplyHints<'a> {
    pub(crate) skip_contract_unique: bool,
    pub(crate) skip_standalone_unique: bool,
    pub(crate) constraint_lock_held: bool,
    pub(crate) defer_wal_wait: bool,
    pub(crate) table_arc: Option<Arc<str>>,
    pub(crate) indexed_columns: Option<(&'a [String], &'a [usize])>,
    pub(crate) left_out: &'a [String],
}

pub(crate) fn places_in_shared_columns(
    shared: &[String],
    names: &[String],
    left_out: &[String],
) -> Option<Vec<Option<usize>>> {
    let place = |column: &String| match names.iter().position(|name| name == column) {
        None if !left_out.contains(column) => None,
        place => Some(place),
    };
    let places = shared.iter().map(place).collect::<Option<Vec<_>>>()?;
    (places.iter().flatten().count() == names.len()).then_some(places)
}

pub(crate) fn put_in_places(mut values: Vec<Value>, places: &[Option<usize>]) -> Vec<Value> {
    let take = |place: &Option<usize>| {
        place.map_or(Value::Null, |at| {
            std::mem::replace(&mut values[at], Value::Null)
        })
    };
    places.iter().map(take).collect()
}

impl<'rt> MutationEngine<'rt> {
    pub(crate) fn new(runtime: &'rt crate::RedDBRuntime) -> Self {
        let store = runtime.db().store();
        Self {
            runtime,
            store,
            suppress_events: false,
            keyed_previous: None,
            #[cfg(test)]
            after_admission: None,
        }
    }
    pub(crate) fn with_suppress_events(mut self) -> Self {
        self.suppress_events = true;
        self
    }
    pub(crate) fn for_keyed_write(mut self, previous: Option<EntityId>) -> Self {
        self.keyed_previous = Some(previous);
        self
    }
    pub(crate) fn apply(
        &self,
        collection: String,
        rows: Vec<MutationRow>,
    ) -> RedDBResult<MutationResult> {
        let (result, pending) = self.apply_inner(collection, rows, false)?;
        debug_assert!(pending.is_none());
        Ok(result)
    }
    pub(crate) fn apply_with_deferred_wal(
        &self,
        collection: String,
        rows: Vec<MutationRow>,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        self.apply_inner(collection, rows, true)
    }
    fn apply_inner(
        &self,
        collection: String,
        mut rows: Vec<MutationRow>,
        defer_wal_wait: bool,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        let needs_publication_fence = self.runtime.vcs_is_versioned(&collection)?
            || self.runtime.participates_in_foreign_key(&collection);
        self.runtime.admit_row_insert(&collection)?;
        self.enforce_tenant_scope(&collection, &mut rows)?;
        let _row_policies = self
            .runtime
            .prepare_entity_policies(&collection, &[PolicyAction::Insert])?;
        self.enforce_insert_rls(&collection, &rows)?;
        self.runtime
            .apply_sync_moderation_gate(&collection, &mut rows)?;
        let topology_lock = self
            .runtime
            .index_store_ref()
            .collection_topology_lock(&collection);
        loop {
            let constraint_lock =
                crate::application::collection_contract_enforcer::row_constraint_lock(
                    self.runtime,
                    &collection,
                );
            let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
            let topology_guard = RowIndexTopologyGuard::for_insert(&topology_lock, || {
                rows.first().is_some_and(|row| {
                    self.runtime.index_store_ref().needs_auto_id_index(
                        &collection,
                        &row.fields,
                        self.store.config().auto_index_id,
                    )
                })
            });
            if constraint_lock.is_none()
                && self.runtime.index_store_ref().has_unique_index(&collection)
            {
                drop(topology_guard);
                continue;
            }
            return self.apply_with_topology(
                collection,
                rows,
                needs_publication_fence,
                topology_guard,
                defer_wal_wait && !needs_publication_fence,
            );
        }
    }
    pub(crate) fn apply_columnar_after_contract_unique_deferred(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
        left_out: &[String],
        defer_wal_wait: bool,
        constraint_lock_held: bool,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        self.apply_columnar_inner(
            collection,
            schema,
            rows,
            ColumnarApplyHints {
                skip_contract_unique: true,
                constraint_lock_held,
                defer_wal_wait,
                left_out,
                ..Default::default()
            },
        )
    }
    pub(crate) fn apply_columnar_with_hints(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
        hints: ColumnarApplyHints<'_>,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        self.apply_columnar_inner(collection, schema, rows, hints)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_single_pk_columnar_row_fast(
        &self,
        plan: &crate::runtime::FastParamInsertPlan,
        manager: &Arc<crate::storage::unified::SegmentManager>,
        pk_hash_index: &Arc<crate::storage::unified::hash_index::ShardedHashIndex>,
        pk_col_name: &str,
        pk_key: &[u8],
        row: &mut Vec<Value>,
    ) -> RedDBResult<Option<(EntityId, Option<PendingSingleRowCommit>)>> {
        let collection = &plan.table;
        if self.runtime.participates_in_foreign_key(collection)
            || self.runtime.can_fuse_autocommit_primary_insert()
            || self.store.context_index().is_collection_enabled(collection)
            || self.runtime.db().hypertables().get(collection).is_some()
        {
            return Ok(None);
        }
        let Some(target_schema) = manager.column_schema() else {
            return Ok(None);
        };
        if target_schema.as_slice() != plan.column_names.as_slice() {
            return Ok(None);
        }
        self.runtime.admit_row_insert(collection)?;
        let idx_store = self.runtime.index_store_ref();
        let topology_lock = idx_store.collection_topology_lock(collection);
        let topology_guard = topology_lock.read();
        if self.runtime.ddl_epoch() != plan.ddl_epoch
            || idx_store.hash.topology_generation() != plan.pk_hash_index_gen
            || self.needs_auto_id_index(collection, &plan.column_names)
        {
            return Ok(None);
        }
        let row_slice = std::slice::from_ref(row);
        let growth_bytes = crate::runtime::memory_admission::estimate_columnar_rows_growth(
            &plan.column_names,
            row_slice,
        )
        .saturating_add(idx_store.estimate_columnar_insert_growth(
            collection,
            &plan.column_names,
            row_slice,
            self.store.config().auto_index_id,
        ));
        self.runtime.check_memory_line(collection, growth_bytes)?;
        let _reservation = self.runtime.admit_non_evictable_growth_lazy(
            MemoryPool::SegmentArena,
            || format!("insert into {collection}"),
            growth_bytes,
        )?;
        let current_xid = self
            .runtime
            .write_xid_closing(collection, None)
            .unwrap_or_else(|| self.runtime.snapshot_manager().allocate_committed_xid());
        let cdc_item_kind = self.collection_cdc_item_kind_for_fields(collection, None);
        let pk_val_for_rollback = row
            .get(
                plan.single_pk_stripe
                    .as_ref()
                    .expect("invariant: single pk plan")
                    .col_slot,
            )
            .cloned()
            .unwrap_or(Value::Null);
        let values = std::mem::take(row);
        let mut row_data = RowData::new(values);
        row_data.schema = Some(target_schema);
        let mut entity = UnifiedEntity::new_at_with_bloom(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::clone(&plan.table_arc),
                row_id: 0,
            },
            EntityData::Row(row_data),
            UnifiedEntity::now_unix_secs(),
            plan.schema_bloom,
        );
        entity.set_xmin(current_xid);
        let publication = idx_store.begin_insert_publication(collection, current_xid);
        let (id, deferred_wal) = self
            .store
            .insert_auto_enqueued_with_manager(collection, manager, entity)
            .map_err(entity_write_error)?;
        if let Err(err) = pk_hash_index
            .insert_single_direct(pk_key, id)
            .map_err(|e| RedDBError::Internal(e.to_string()))
        {
            let _pub_guard = self.store.vault_publication_lock.lock();
            let _ = self.store.apply_replayed_action(
                &StoreWalAction::DeleteEntityRecord {
                    collection: collection.clone(),
                    entity_id: id.raw(),
                },
                true,
            );
            return Err(err);
        }
        drop(publication);
        drop(topology_guard);
        if let Some((wal_pending, wal_actions, _unversioned_before)) = deferred_wal {
            return Ok(Some((
                id,
                Some(PendingSingleRowCommit {
                    collection: collection.clone(),
                    id,
                    fields: vec![(pk_col_name.to_string(), pk_val_for_rollback)],
                    cdc_item_kind,
                    suppress_events: self.suppress_events,
                    wal_pending: Some(wal_pending),
                    wal_actions,
                    primary_outbox: None,
                    already_durable_primary: None,
                    keyed_previous: None,
                    keyed_rollback_before: None,
                    keyed_previous_fields: None,
                }),
            )));
        }
        let lsn = self.runtime.cdc_emit_with_replaced_id(
            ChangeOperation::Insert,
            collection,
            id.raw(),
            cdc_item_kind,
            None,
        )?;
        if !self.suppress_events {
            self.runtime
                .emit_insert_events_for_collection(collection, &[id], &[lsn])?;
        }
        Ok(Some((id, None)))
    }
    fn apply_columnar_inner(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
        mut hints: ColumnarApplyHints<'_>,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        let n = rows.len();
        if n == 0 {
            return Ok((MutationResult { ids: Vec::new() }, None));
        }
        let has_fk = self.runtime.participates_in_foreign_key(&collection);
        self.runtime.admit_row_insert(&collection)?;
        let topology_lock = self
            .runtime
            .index_store_ref()
            .collection_topology_lock(&collection);
        hints.defer_wal_wait &= !has_fk;
        if hints.constraint_lock_held {
            let topology_guard = RowIndexTopologyGuard::for_insert(&topology_lock, || {
                self.needs_auto_id_index(&collection, &schema)
            });
            return self.apply_columnar_with_topology(
                collection,
                schema,
                rows,
                has_fk,
                topology_guard,
                hints,
            );
        }
        loop {
            let constraint_lock =
                crate::application::collection_contract_enforcer::row_constraint_lock(
                    self.runtime,
                    &collection,
                );
            let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
            let topology_guard = RowIndexTopologyGuard::for_insert(&topology_lock, || {
                self.needs_auto_id_index(&collection, &schema)
            });
            if constraint_lock.is_none()
                && self.runtime.index_store_ref().has_unique_index(&collection)
            {
                drop(topology_guard);
                continue;
            }
            return self.apply_columnar_with_topology(
                collection,
                schema,
                rows,
                has_fk,
                topology_guard,
                hints,
            );
        }
    }
    fn apply_columnar_with_topology(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
        has_fk: bool,
        topology_guard: RowIndexTopologyGuard<'_>,
        hints: ColumnarApplyHints<'_>,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        let n = rows.len();
        let _branch_publication = has_fk.then(|| self.store.vault_publication_lock.lock());
        if !hints.skip_standalone_unique {
            self.runtime.enforce_unique_columnar_rows_with_options(
                &collection,
                &schema,
                &rows,
                hints.skip_contract_unique,
            )?;
        }
        let growth_bytes =
            crate::runtime::memory_admission::estimate_columnar_rows_growth(&schema, &rows);
        let index_growth_bytes = self
            .runtime
            .index_store_ref()
            .estimate_columnar_insert_growth(
                &collection,
                &schema,
                &rows,
                self.store.config().auto_index_id,
            );
        let growth_bytes = growth_bytes.saturating_add(index_growth_bytes);
        self.runtime.check_memory_line(&collection, growth_bytes)?;
        let _reservation = self.runtime.admit_non_evictable_growth_lazy(
            MemoryPool::SegmentArena,
            || format!("insert into {collection}"),
            growth_bytes,
        )?;
        if topology_guard.is_exclusive() && self.needs_auto_id_index(&collection, &schema) {
            self.create_auto_id_index(&collection);
        }
        let topology_guard = topology_guard.into_read();
        let owned_indexed: Option<(Vec<String>, Vec<usize>)> = if hints.indexed_columns.is_some() {
            None
        } else {
            let indexed_cols = self
                .runtime
                .index_store_ref()
                .indexed_columns_set(&collection);
            if !indexed_cols.is_empty() {
                let mut s = Vec::with_capacity(indexed_cols.len());
                let mut slots = Vec::with_capacity(indexed_cols.len());
                for (idx, name) in schema.iter().enumerate() {
                    if indexed_cols.contains(name) {
                        s.push(name.clone());
                        slots.push(idx);
                    }
                }
                if s.len() < indexed_cols.len() {
                    Some((schema.as_ref().clone(), (0..schema.len()).collect()))
                } else {
                    Some((s, slots))
                }
            } else {
                Some((Vec::new(), Vec::new()))
            }
        };
        let (indexed_schema, indexed_slots): (&[String], &[usize]) =
            if let Some((s, slots)) = hints.indexed_columns {
                (s, slots)
            } else {
                let (s, slots) = owned_indexed.as_ref().expect("computed above");
                (s.as_slice(), slots.as_slice())
            };
        let has_secondary_indexes = !indexed_slots.is_empty();
        let (target_schema, places): (Arc<Vec<String>>, Option<Vec<Option<usize>>>) = {
            let manager_schema = self.store.get_collection(&collection).and_then(|mgr| {
                if mgr.column_schema().is_none() {
                    mgr.set_column_schema_if_empty(schema.as_ref().clone());
                }
                mgr.column_schema()
            });
            if let Some(existing) = manager_schema {
                if existing.as_slice() == schema.as_slice() {
                    (existing, None)
                } else {
                    match places_in_shared_columns(&existing, &schema, hints.left_out) {
                        Some(places) => (existing, Some(places)),
                        None => (Arc::clone(&schema), None),
                    }
                }
            } else {
                (Arc::clone(&schema), None)
            }
        };
        let current_xid = self
            .runtime
            .write_xid_closing(&collection, None)
            .unwrap_or_else(|| self.runtime.snapshot_manager().allocate_committed_xid());
        let ci_enabled = self
            .store
            .context_index()
            .is_collection_enabled(&collection);
        let cdc_item_kind = self.collection_cdc_item_kind_for_fields(&collection, None);
        let table_arc: Arc<str> = hints
            .table_arc
            .unwrap_or_else(|| Arc::from(collection.as_str()));
        let mut indexed_rows: Vec<Vec<Value>> = if has_secondary_indexes {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        let hypertable_ts_col_idx: Option<usize> = self
            .runtime
            .db()
            .hypertables()
            .get(&collection)
            .and_then(|spec| {
                schema
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&spec.time_column))
            });
        let mut hypertable_timestamps: Vec<u64> = if hypertable_ts_col_idx.is_some() {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        let mut entities: Vec<UnifiedEntity> = Vec::with_capacity(n);
        let batch_now = UnifiedEntity::now_unix_secs();
        let batch_bloom = UnifiedEntity::schema_field_bloom(&target_schema);
        for values in rows {
            if let Some(ts_idx) = hypertable_ts_col_idx {
                match values.get(ts_idx) {
                    Some(Value::Integer(v) | Value::BigInt(v) | Value::Timestamp(v)) if *v >= 0 => {
                        hypertable_timestamps.push(*v as u64);
                    }
                    Some(Value::UnsignedInteger(v)) => {
                        hypertable_timestamps.push(*v);
                    }
                    _ => {}
                }
            }
            if has_secondary_indexes {
                let mut snap = Vec::with_capacity(indexed_slots.len());
                for &slot in indexed_slots {
                    snap.push(values[slot].clone());
                }
                indexed_rows.push(snap);
            }
            let columns = match &places {
                Some(places) => put_in_places(values, places),
                None => values,
            };
            let mut row = RowData::new(columns);
            row.schema = Some(Arc::clone(&target_schema));
            let mut entity = UnifiedEntity::new_at_with_bloom(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: Arc::clone(&table_arc),
                    row_id: 0,
                },
                EntityData::Row(row),
                batch_now,
                batch_bloom,
            );
            entity.set_xmin(current_xid);
            entities.push(entity);
        }
        if has_fk {
            self.runtime.validate_foreign_key_changes(
                Some(&collection),
                &entities.iter().collect::<Vec<_>>(),
                &[],
            )?;
        }
        if hypertable_ts_col_idx.is_some() {
            crate::runtime::chunk_list::list_chunks_of_new_rows(
                &self.runtime.db(),
                &collection,
                &entities,
            );
        }
        let publication = self
            .runtime
            .index_store_ref()
            .begin_insert_publication(&collection, current_xid);
        if n == 1 && hints.defer_wal_wait {
            let entity = entities.remove(0);
            let (id, deferred_wal, staged_primary) =
                if self.runtime.can_fuse_autocommit_primary_insert() {
                    let _pub_guard = self.store.vault_publication_lock.lock();
                    let (id, row_action, entity_bytes) = self
                        .store
                        .insert_auto_staged(&collection, entity)
                        .map_err(entity_write_error)?;
                    match self.runtime.enqueue_autocommit_primary_outbox_with_actions(
                        &collection,
                        id,
                        cdc_item_kind,
                        entity_bytes,
                        row_action,
                    ) {
                        Ok(staged) => (id, None, Some(staged)),
                        Err(err) => {
                            let _ = self.store.apply_replayed_action(
                                &StoreWalAction::DeleteEntityRecord {
                                    collection: collection.clone(),
                                    entity_id: id.raw(),
                                },
                                true,
                            );
                            return Err(err);
                        }
                    }
                } else {
                    let (id, deferred_wal) = self
                        .store
                        .insert_auto_enqueued(&collection, entity)
                        .map_err(entity_write_error)?;
                    (id, deferred_wal, None)
                };
            if !hypertable_timestamps.is_empty() {
                let db_snap = self.runtime.db();
                let registry = db_snap.hypertables();
                for ts_ns in hypertable_timestamps {
                    let _ = registry.route(&collection, ts_ns);
                }
            }
            drop(_branch_publication);
            if has_secondary_indexes {
                if let Err(err) = self
                    .runtime
                    .index_store_ref()
                    .index_entity_insert_columnar_batch(
                        &collection,
                        &[id],
                        indexed_schema,
                        &indexed_rows,
                    )
                    .map_err(RedDBError::Internal)
                {
                    if let Some(StagedPrimaryOutbox::PendingFsync { outbox, .. }) = staged_primary {
                        let _ = self.runtime.finalize_staged_primary_outbox(
                            outbox,
                            Err(crate::storage::unified::StoreError::Io(
                                std::io::Error::other(err.to_string()),
                            )),
                        );
                    }
                    let _pub_guard = self.store.vault_publication_lock.lock();
                    let _ = self.store.apply_replayed_action(
                        &StoreWalAction::DeleteEntityRecord {
                            collection: collection.clone(),
                            entity_id: id.raw(),
                        },
                        true,
                    );
                    return Err(err);
                }
            }
            drop(publication);
            drop(topology_guard);
            if let Some(staged) = staged_primary {
                let rollback_fields: Vec<(String, Value)> = if has_secondary_indexes {
                    indexed_schema
                        .iter()
                        .cloned()
                        .zip(indexed_rows.pop().unwrap_or_default())
                        .collect()
                } else {
                    Vec::new()
                };
                let pending = match staged {
                    StagedPrimaryOutbox::PendingFsync {
                        wal_pending,
                        wal_actions,
                        outbox,
                    } => PendingSingleRowCommit {
                        collection,
                        id,
                        fields: rollback_fields,
                        cdc_item_kind,
                        suppress_events: self.suppress_events,
                        wal_pending: Some(wal_pending),
                        wal_actions,
                        primary_outbox: Some(outbox),
                        already_durable_primary: None,
                        keyed_previous: None,
                        keyed_rollback_before: None,
                        keyed_previous_fields: None,
                    },
                    StagedPrimaryOutbox::AlreadyDurable { cdc_lsn, last_lsn } => {
                        PendingSingleRowCommit {
                            collection,
                            id,
                            fields: rollback_fields,
                            cdc_item_kind,
                            suppress_events: self.suppress_events,
                            wal_pending: None,
                            wal_actions: Vec::new(),
                            primary_outbox: None,
                            already_durable_primary: Some((cdc_lsn, last_lsn)),
                            keyed_previous: None,
                            keyed_rollback_before: None,
                            keyed_previous_fields: None,
                        }
                    }
                };
                return Ok((MutationResult { ids: vec![id] }, Some(pending)));
            }
            if let Some((wal_pending, wal_actions, _unversioned_before)) = deferred_wal {
                let rollback_fields: Vec<(String, Value)> = if has_secondary_indexes {
                    indexed_schema
                        .iter()
                        .cloned()
                        .zip(indexed_rows.pop().unwrap_or_default())
                        .collect()
                } else {
                    Vec::new()
                };
                return Ok((
                    MutationResult { ids: vec![id] },
                    Some(PendingSingleRowCommit {
                        collection,
                        id,
                        fields: rollback_fields,
                        cdc_item_kind,
                        suppress_events: self.suppress_events,
                        wal_pending: Some(wal_pending),
                        wal_actions,
                        primary_outbox: None,
                        already_durable_primary: None,
                        keyed_previous: None,
                        keyed_rollback_before: None,
                        keyed_previous_fields: None,
                    }),
                ));
            }
            let lsn = self.runtime.cdc_emit_with_replaced_id(
                ChangeOperation::Insert,
                &collection,
                id.raw(),
                cdc_item_kind,
                None,
            )?;
            if !self.suppress_events {
                self.runtime
                    .emit_insert_events_for_collection(&collection, &[id], &[lsn])?;
            }
            return Ok((MutationResult { ids: vec![id] }, None));
        }
        let (ids, records) =
            self.runtime
                .add_rows(&collection, cdc_item_kind, n, false, None, || {
                    self.store_batch(&collection, entities)
                })?;
        if !hypertable_timestamps.is_empty() {
            let db_snap = self.runtime.db();
            let registry = db_snap.hypertables();
            for ts_ns in hypertable_timestamps {
                let _ = registry.route(&collection, ts_ns);
            }
        }
        if ci_enabled {
            for &id in &ids {
                if let Some(entity) = self.store.get(&collection, id) {
                    self.store
                        .context_index()
                        .index_entity(&collection, &entity);
                }
            }
        }
        drop(_branch_publication);
        if has_secondary_indexes {
            if let Err(err) = self
                .runtime
                .index_store_ref()
                .index_entity_insert_columnar_batch(
                    &collection,
                    &ids,
                    indexed_schema,
                    &indexed_rows,
                )
                .map_err(RedDBError::Internal)
            {
                for (&id, vals) in ids.iter().zip(&indexed_rows) {
                    let fields: Vec<_> = indexed_schema
                        .iter()
                        .cloned()
                        .zip(vals.iter().cloned())
                        .collect();
                    let _ = self.runtime.index_store_ref().index_entity_delete(
                        &collection,
                        id,
                        &fields,
                    );
                }
                if ci_enabled {
                    for &id in &ids {
                        self.store.context_index().remove_entity(id);
                    }
                }
                let _ = self.store.delete_batch(&collection, &ids);
                return Err(err);
            }
        }
        drop(publication);
        drop(topology_guard);
        self.runtime.invalidate_result_cache();
        let lsns = self
            .runtime
            .announce_new_rows(&collection, cdc_item_kind, &ids, records)?;
        if !self.suppress_events {
            self.runtime
                .emit_insert_events_for_collection(&collection, &ids, &lsns)?;
        }
        Ok((MutationResult { ids }, None))
    }
    fn enforce_tenant_scope(&self, collection: &str, rows: &mut [MutationRow]) -> RedDBResult<()> {
        if self.runtime.tenant_column(collection).is_none() {
            return Ok(());
        }
        for row in rows {
            enforce_tenant_fields(self.runtime, collection, &mut row.fields)?;
        }
        Ok(())
    }
    fn enforce_insert_rls(&self, collection: &str, rows: &[MutationRow]) -> RedDBResult<()> {
        if !crate::runtime::execution_context::row_policies_limit_caller()
            || !crate::runtime::rls_injection::rls_is_enabled(self.runtime, collection)
        {
            return Ok(());
        }
        for row in rows {
            self.check_insert_row_policy(collection, &row.fields)?;
        }
        Ok(())
    }
    pub(super) fn check_insert_row_policy(
        &self,
        collection: &str,
        fields: &[(String, Value)],
    ) -> RedDBResult<()> {
        crate::bail_if!(
            !self.proposed_row_passes_policy(collection, fields, PolicyAction::Insert,)?,
            Query,
            "insert into collection '{collection}' denied by row-level security"
        );
        Ok(())
    }
    pub(super) fn proposed_row_passes_policy(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        action: reddb_rql::ast::PolicyAction,
    ) -> RedDBResult<bool> {
        let mut data = RowData::new(Vec::new());
        data.named = Some(Box::new(fields.iter().cloned().collect()));
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::from(collection),
                row_id: 0,
            },
            EntityData::Row(data),
        );
        crate::runtime::rls_injection::entity_passes_rls_action(
            self.runtime,
            collection,
            action,
            &entity,
        )
    }
    fn apply_with_topology(
        &self,
        collection: String,
        mut rows: Vec<MutationRow>,
        needs_publication_fence: bool,
        topology_guard: RowIndexTopologyGuard<'_>,
        defer_wal_wait: bool,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        let _branch_publication =
            needs_publication_fence.then(|| self.store.vault_publication_lock.lock());
        if let Some(previous) = self.keyed_previous {
            assert_eq!(rows.len(), 1, "a keyed write replaces one row");
            if let Some(previous) = previous {
                self.runtime
                    .enforce_unique_updates(&collection, &[(previous, rows[0].fields.clone())])?;
            } else {
                self.runtime.enforce_unique_rows(&collection, &rows)?;
            }
        } else {
            self.runtime.enforce_unique_rows(&collection, &rows)?;
        }
        let growth_bytes = rows
            .iter()
            .map(|row| crate::runtime::memory_admission::estimate_row_growth(&row.fields))
            .fold(0, u64::saturating_add);
        let index_growth_bytes = self.runtime.index_store_ref().estimate_insert_growth(
            &collection,
            rows.iter().map(|row| row.fields.as_slice()),
            self.store.config().auto_index_id,
        );
        let growth_bytes = growth_bytes.saturating_add(index_growth_bytes);
        self.runtime.check_memory_line(&collection, growth_bytes)?;
        let _reservation = self.runtime.admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            &format!("insert into {collection}"),
            growth_bytes,
        )?;
        #[cfg(test)]
        if let Some(hook) = self.after_admission {
            hook();
        }
        if let Some(first) = rows.first().filter(|_| topology_guard.is_exclusive()) {
            self.maybe_auto_index_id(&collection, &first.fields);
        }
        let topology_guard = topology_guard.into_read();
        match rows.len() {
            0 => Ok((MutationResult::empty(), None)),
            1 => self.append_one(collection, rows.remove(0), topology_guard, defer_wal_wait),
            _ => self
                .append_batch(collection, rows, topology_guard)
                .map(|res| (res, None)),
        }
    }
    fn append_one(
        &self,
        collection: String,
        row: MutationRow,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
        defer_wal_wait: bool,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        let mut entity = build_table_entity_from_ref(
            self.store.as_ref(),
            &collection,
            Arc::from(collection.as_str()),
            &row.fields,
            &row.node_links,
            &row.vector_links,
        );
        let versioned = self.runtime.vcs_is_versioned(&collection)?;
        let mut branch_publication = versioned.then(|| self.store.vault_publication_lock.lock());
        let transaction_xid = if self.keyed_previous.is_some() {
            self.runtime.write_xid(&collection)
        } else {
            self.runtime.write_xid_closing(&collection, None)
        };
        let writer_xid = match transaction_xid {
            Some(xid) => xid,
            None if versioned => {
                let manager = self.runtime.snapshot_manager();
                let xid = manager.begin();
                manager.commit(xid);
                xid
            }
            None => self.runtime.snapshot_manager().allocate_committed_xid(),
        };
        entity.set_xmin(writer_xid);
        if versioned {
            self.runtime.stamp_vcs_creation(&collection, &mut entity)?;
        }
        if self.runtime.participates_in_foreign_key(&collection) {
            self.runtime.validate_foreign_key_changes(
                Some(&collection),
                &[&entity],
                self.keyed_previous.flatten().as_slice(),
            )?;
        }
        let previous_fields = self
            .keyed_previous
            .flatten()
            .filter(|_| {
                !self
                    .runtime
                    .index_store_ref()
                    .list_indices(&collection)
                    .is_empty()
            })
            .and_then(|previous| {
                self.store.get(&collection, previous).map(|entity| {
                    (
                        previous,
                        super::impl_lifecycle::table_row_index_fields(&entity),
                    )
                })
            });
        let index_store = self.runtime.index_store_ref();
        let publication = if self.keyed_previous.is_some() {
            index_store.begin_indexed_mutation(&collection)
        } else {
            crate::runtime::chunk_list::list_chunks_of_new_rows(
                &self.runtime.db(),
                &collection,
                [&entity],
            );
            index_store.begin_insert_publication(&collection, writer_xid)
        };
        let cdc_item_kind =
            self.collection_cdc_item_kind_for_fields(&collection, Some(row.fields.as_slice()));
        let can_defer_plain_wal = defer_wal_wait
            && self.keyed_previous.is_none()
            && row.metadata.is_empty()
            && !versioned;
        let can_defer_keyed_wal = defer_wal_wait
            && self.keyed_previous.is_some()
            && !versioned
            && (self.runtime.can_fuse_autocommit_primary_insert()
                || self.store.wal_lane_count() > 0
                || self.store.config().embedded_wal_path.is_some());
        let mut keyed_rollback_before: Option<StoreWalAction> = None;
        let mut records = None;
        let (id, deferred_wal, staged_primary) = if can_defer_plain_wal {
            if self.runtime.can_fuse_autocommit_primary_insert() {
                let _pub_guard = self.store.vault_publication_lock.lock();
                let (id, row_action, entity_bytes) = self
                    .store
                    .insert_auto_staged(&collection, entity)
                    .map_err(entity_write_error)?;
                match self.runtime.enqueue_autocommit_primary_outbox_with_actions(
                    &collection,
                    id,
                    cdc_item_kind,
                    entity_bytes,
                    row_action,
                ) {
                    Ok(staged) => (id, None, Some(staged)),
                    Err(err) => {
                        let _ = self.store.apply_replayed_action(
                            &StoreWalAction::DeleteEntityRecord {
                                collection: collection.clone(),
                                entity_id: id.raw(),
                            },
                            true,
                        );
                        return Err(err);
                    }
                }
            } else {
                let (id, pending) = self
                    .store
                    .insert_auto_enqueued(&collection, entity)
                    .map_err(entity_write_error)?;
                (id, pending, None)
            }
        } else if can_defer_keyed_wal {
            let previous = self.keyed_previous.flatten();
            let metadata = (!row.metadata.is_empty())
                .then(|| Metadata::with_fields(row.metadata.iter().cloned().collect()));
            let _pub_guard = self.store.vault_publication_lock.lock();
            if self.runtime.can_fuse_autocommit_primary_insert() {
                let staged = self
                    .store
                    .write_keyed_row_staged(&collection, entity, metadata, previous)
                    .map_err(entity_write_error)?;
                let id = staged.id;
                let rollback_before = staged.rollback_before;
                match self
                    .runtime
                    .enqueue_autocommit_primary_keyed_outbox_with_actions(
                        &collection,
                        id,
                        cdc_item_kind,
                        staged.entity_bytes,
                        staged.metadata_json,
                        previous,
                        staged.wal_actions,
                    ) {
                    Ok(outbox) => {
                        keyed_rollback_before = rollback_before;
                        (id, None, Some(outbox))
                    }
                    Err(err) => {
                        let _ = self.store.rollback_staged_keyed_row(
                            &collection,
                            id,
                            rollback_before.as_ref(),
                        );
                        return Err(err);
                    }
                }
            } else {
                let staged = self
                    .store
                    .write_keyed_row_staged(&collection, entity, metadata, previous)
                    .map_err(entity_write_error)?;
                let id = staged.id;
                let rollback_before = staged.rollback_before;
                let mut actions = DeferredStoreWalActions::default();
                for action in staged.wal_actions {
                    actions.push(action);
                }
                match self.store.enqueue_deferred_store_wal_actions(actions) {
                    Ok(Some((wal_pending, wal_actions))) => {
                        keyed_rollback_before = rollback_before;
                        (id, Some((wal_pending, wal_actions, None)), None)
                    }
                    Ok(None) => (id, None, None),
                    Err(err) => {
                        let _ = self.store.rollback_staged_keyed_row(
                            &collection,
                            id,
                            rollback_before.as_ref(),
                        );
                        crate::bail!(Internal, "{err:?}");
                    }
                }
            }
        } else if let Some(previous) = self.keyed_previous {
            let metadata = (!row.metadata.is_empty())
                .then(|| Metadata::with_fields(row.metadata.iter().cloned().collect()));
            let id = self
                .store
                .write_keyed_row(&collection, entity, metadata, previous)
                .map_err(entity_write_error)?;
            (id, None, None)
        } else {
            let metadata = (!row.metadata.is_empty())
                .then(|| Metadata::with_fields(row.metadata.iter().cloned().collect()));
            let (ids, logged) = self.runtime.add_rows(
                &collection,
                cdc_item_kind,
                1,
                metadata.is_some(),
                branch_publication.take(),
                || {
                    self.store
                        .insert_auto_with_metadata(&collection, entity, metadata)
                        .map(|id| vec![id])
                        .map_err(entity_write_error)
                },
            )?;
            records = logged;
            (ids[0], None, None)
        };
        #[cfg(test)]
        self.runtime.index_store_ref().mutation_test_hook(
            &collection,
            super::index_store::MutationTestPhase::StoragePublished,
        );
        drop(branch_publication);
        if let Some((previous, ref fields)) = previous_fields {
            self.runtime
                .index_store_ref()
                .index_entity_delete(&collection, previous, fields)
                .map_err(RedDBError::Internal)?;
        }
        if let Err(err) = self
            .runtime
            .index_store_ref()
            .index_entity_insert(&collection, id, &row.fields)
            .map_err(RedDBError::Internal)
        {
            if let Some((previous, ref fields)) = previous_fields {
                let _ = self.runtime.index_store_ref().index_entity_insert(
                    &collection,
                    previous,
                    fields,
                );
            }
            if let Some(StagedPrimaryOutbox::PendingFsync { outbox, .. }) = staged_primary {
                let _ = self.runtime.finalize_staged_primary_outbox(
                    outbox,
                    Err(crate::storage::unified::StoreError::Io(
                        std::io::Error::other(err.to_string()),
                    )),
                );
            }
            let _pub_guard = self.store.vault_publication_lock.lock();
            let _ = self.store.rollback_staged_keyed_row(
                &collection,
                id,
                keyed_rollback_before.as_ref(),
            );
            return Err(err);
        }
        drop(publication);
        drop(topology_guard);
        if let Some(staged) = staged_primary {
            let pending = match staged {
                StagedPrimaryOutbox::PendingFsync {
                    wal_pending,
                    wal_actions,
                    outbox,
                } => PendingSingleRowCommit {
                    collection,
                    id,
                    fields: row.fields,
                    cdc_item_kind,
                    suppress_events: self.suppress_events,
                    wal_pending: Some(wal_pending),
                    wal_actions,
                    primary_outbox: Some(outbox),
                    already_durable_primary: None,
                    keyed_previous: self.keyed_previous.flatten(),
                    keyed_rollback_before,
                    keyed_previous_fields: previous_fields,
                },
                StagedPrimaryOutbox::AlreadyDurable { cdc_lsn, last_lsn } => {
                    PendingSingleRowCommit {
                        collection,
                        id,
                        fields: row.fields,
                        cdc_item_kind,
                        suppress_events: self.suppress_events,
                        wal_pending: None,
                        wal_actions: Vec::new(),
                        primary_outbox: None,
                        already_durable_primary: Some((cdc_lsn, last_lsn)),
                        keyed_previous: self.keyed_previous.flatten(),
                        keyed_rollback_before: None,
                        keyed_previous_fields: None,
                    }
                }
            };
            return Ok((MutationResult { ids: vec![id] }, Some(pending)));
        }
        if let Some((wal_pending, wal_actions, _unversioned_before)) = deferred_wal {
            return Ok((
                MutationResult { ids: vec![id] },
                Some(PendingSingleRowCommit {
                    collection,
                    id,
                    fields: row.fields,
                    cdc_item_kind,
                    suppress_events: self.suppress_events,
                    wal_pending: Some(wal_pending),
                    wal_actions,
                    primary_outbox: None,
                    already_durable_primary: None,
                    keyed_previous: self.keyed_previous.flatten(),
                    keyed_rollback_before,
                    keyed_previous_fields: previous_fields,
                }),
            ));
        }
        let lsns = if records.is_some() {
            self.runtime.invalidate_result_cache();
            self.runtime
                .announce_new_rows(&collection, cdc_item_kind, &[id], records)?
        } else {
            vec![self.runtime.cdc_emit_with_replaced_id(
                ChangeOperation::Insert,
                &collection,
                id.raw(),
                cdc_item_kind,
                self.keyed_previous.flatten(),
            )?]
        };
        if !self.suppress_events {
            self.runtime
                .emit_insert_events_for_collection(&collection, &[id], &lsns)?;
        }
        Ok((MutationResult { ids: vec![id] }, None))
    }
    fn store_batch(
        &self,
        collection: &str,
        entities: Vec<UnifiedEntity>,
    ) -> RedDBResult<Vec<EntityId>> {
        let rows = entities.len();
        let ids = self
            .store
            .bulk_insert(collection, entities)
            .map_err(entity_write_error)?;
        crate::bail_if!(
            ids.len() != rows,
            Internal,
            "bulk_insert returned {} ids for {rows} rows",
            ids.len()
        );
        Ok(ids)
    }
    fn append_batch(
        &self,
        collection: String,
        rows: Vec<MutationRow>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<MutationResult> {
        let n = rows.len();
        let indexed_cols = self
            .runtime
            .index_store_ref()
            .indexed_columns_set(&collection);
        let has_secondary_indexes = !indexed_cols.is_empty();
        let filter_indexed_fields =
            has_secondary_indexes && !indexed_cols.iter().any(|col| col.contains('.'));
        let mut field_snapshots: Vec<Vec<(String, Value)>> = if has_secondary_indexes {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        let any_metadata = rows.iter().any(|r| !r.metadata.is_empty());
        let mut metadata_batch: Vec<Vec<(String, MetadataValue)>> = if any_metadata {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        let mut entities: Vec<UnifiedEntity> = Vec::with_capacity(n);
        let versioned = self.runtime.vcs_is_versioned(&collection)?;
        let branch_publication = versioned.then(|| self.store.vault_publication_lock.lock());
        let current_xid = match self.runtime.write_xid_closing(&collection, None) {
            Some(xid) => xid,
            None if versioned => {
                let manager = self.runtime.snapshot_manager();
                let xid = manager.begin();
                manager.commit(xid);
                xid
            }
            None => self.runtime.snapshot_manager().allocate_committed_xid(),
        };
        let ci_enabled = self
            .store
            .context_index()
            .is_collection_enabled(&collection);
        let any_xrefs = rows
            .iter()
            .any(|r| !r.node_links.is_empty() || !r.vector_links.is_empty());
        let needs_entity_fetch = ci_enabled || any_xrefs;
        let cdc_item_kind = self.collection_cdc_item_kind_for_fields(
            &collection,
            rows.first().map(|row| row.fields.as_slice()),
        );
        let table_arc: Arc<str> = Arc::from(collection.as_str());
        let shared_schema: Option<(Arc<Vec<String>>, Option<Vec<usize>>)> =
            rows.first().and_then(|first| {
                let mut names = Vec::with_capacity(first.fields.len());
                for (name, _) in &first.fields {
                    if names.iter().any(|existing: &String| existing == name) {
                        return None;
                    }
                    names.push(name.clone());
                }
                let uniform = rows.iter().skip(1).all(|row| {
                    row.fields.len() == names.len()
                        && row
                            .fields
                            .iter()
                            .zip(names.iter())
                            .all(|((k, _), expected)| k == expected)
                });
                if !uniform {
                    return None;
                }
                let manager_schema = self.store.get_collection(&collection).and_then(|mgr| {
                    if mgr.column_schema().is_none() {
                        mgr.set_column_schema_if_empty(names.clone());
                    }
                    mgr.column_schema()
                });
                if let Some(existing) = manager_schema {
                    if existing.as_slice() == names.as_slice() {
                        return Some((existing, None));
                    }
                    if existing.len() == names.len() {
                        let perm: Option<Vec<usize>> = existing
                            .iter()
                            .map(|col| names.iter().position(|n| n == col))
                            .collect();
                        if let Some(perm) = perm {
                            return Some((existing, Some(perm)));
                        }
                    }
                    return None;
                }
                Some((Arc::new(names), None))
            });
        for row in rows {
            if has_secondary_indexes {
                if filter_indexed_fields {
                    let mut snap = Vec::with_capacity(indexed_cols.len());
                    for (k, v) in &row.fields {
                        if indexed_cols.contains(k) {
                            snap.push((k.clone(), v.clone()));
                        }
                    }
                    field_snapshots.push(snap);
                } else {
                    field_snapshots.push(row.fields.clone());
                }
            }
            if any_metadata {
                metadata_batch.push(row.metadata);
            }
            let mut entity = if let Some((ref schema, ref perm)) = shared_schema {
                let columns = if let Some(perm) = perm {
                    let mut vals: Vec<Option<Value>> =
                        row.fields.into_iter().map(|(_, v)| Some(v)).collect();
                    perm.iter()
                        .map(|&idx| vals[idx].take().unwrap_or(Value::Null))
                        .collect()
                } else {
                    row.fields.into_iter().map(|(_, v)| v).collect()
                };
                build_table_entity_columnar(
                    self.store.as_ref(),
                    Arc::clone(&table_arc),
                    Arc::clone(schema),
                    columns,
                    &row.node_links,
                    &row.vector_links,
                )
            } else {
                build_table_entity_shared(
                    self.store.as_ref(),
                    Arc::clone(&table_arc),
                    row.fields,
                    &row.node_links,
                    &row.vector_links,
                )
            };
            entity.set_xmin(current_xid);
            if versioned {
                self.runtime.stamp_vcs_creation(&collection, &mut entity)?;
            }
            entities.push(entity);
        }
        if self.runtime.participates_in_foreign_key(&collection) {
            self.runtime.validate_foreign_key_changes(
                Some(&collection),
                &entities.iter().collect::<Vec<_>>(),
                &[],
            )?;
        }
        crate::runtime::chunk_list::list_chunks_of_new_rows(
            &self.runtime.db(),
            &collection,
            &entities,
        );
        let publication = self
            .runtime
            .index_store_ref()
            .begin_insert_publication(&collection, current_xid);
        let add = || {
            let metadata_wal_capture = if any_metadata
                && !self.store.is_read_only()
                && !crate::storage::UnifiedStore::deferred_store_wal_capture_active()
            {
                let pub_guard = self.store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                Some((pub_guard, capture))
            } else {
                None
            };
            let ids = self.store_batch(&collection, entities)?;
            for (&id, metadata) in ids.iter().zip(metadata_batch) {
                if !metadata.is_empty() {
                    let meta = Metadata::with_fields(metadata.into_iter().collect());
                    let _ = self.store.set_metadata(&collection, id, meta);
                }
            }
            if let Some((pub_guard, capture)) = metadata_wal_capture {
                let captured = capture.finish();
                let pending = self.store.enqueue_deferred_store_wal_actions(captured);
                drop(pub_guard);
                let stored = pending.and_then(|pending| match pending {
                    Some((mut wal_pending, fallback)) => self
                        .store
                        .complete_grouped_actions(&mut wal_pending, &fallback),
                    None => Ok(()),
                });
                if let Err(error) = stored {
                    self.store.remove_refused_rows(&collection, &ids);
                    return Err(RedDBError::Internal(error.to_string()));
                }
            }
            Ok(ids)
        };
        let (ids, records) = self.runtime.add_rows(
            &collection,
            cdc_item_kind,
            n,
            any_metadata,
            branch_publication,
            add,
        )?;
        if needs_entity_fetch {
            for &id in &ids {
                if let Some(entity) = self.store.get(&collection, id) {
                    if ci_enabled {
                        self.store
                            .context_index()
                            .index_entity(&collection, &entity);
                    }
                    if any_xrefs {
                        let _ = self.store.index_cross_refs(&entity, &collection);
                    }
                }
            }
        }
        if has_secondary_indexes {
            let index_rows: Vec<(EntityId, Vec<(String, Value)>)> = ids
                .iter()
                .zip(field_snapshots)
                .map(|(id, fields)| (*id, fields))
                .collect();
            self.runtime
                .index_store_ref()
                .index_entity_insert_batch(&collection, &index_rows)
                .map_err(RedDBError::Internal)?;
        }
        drop(publication);
        drop(topology_guard);
        self.runtime.invalidate_result_cache();
        let lsns = self
            .runtime
            .announce_new_rows(&collection, cdc_item_kind, &ids, records)?;
        if !self.suppress_events {
            self.runtime
                .emit_insert_events_for_collection(&collection, &ids, &lsns)?;
        }
        Ok(MutationResult { ids })
    }
    fn collection_cdc_item_kind_for_fields(
        &self,
        collection: &str,
        fields: Option<&[(String, Value)]>,
    ) -> &'static str {
        match self
            .runtime
            .db()
            .collection_contract_arc(collection)
            .map(|contract| contract.declared_model)
        {
            Some(CollectionModel::KV) | Some(CollectionModel::VAULT) => "kv",
            Some(CollectionModel::Document) => "document",
            _ if fields.is_some_and(Self::row_fields_are_kv) => "kv",
            _ => "row",
        }
    }
    fn row_fields_are_kv(fields: &[(String, Value)]) -> bool {
        fields.len() == 2
            && fields
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("key"))
            && fields
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("value"))
    }
    fn maybe_auto_index_id(&self, collection: &str, fields: &[(String, Value)]) {
        let index_store = self.runtime.index_store_ref();
        if !index_store.needs_auto_id_index(collection, fields, self.store.config().auto_index_id) {
            return;
        }
        self.create_auto_id_index(collection);
    }
    fn needs_auto_id_index(&self, collection: &str, schema: &[String]) -> bool {
        self.runtime
            .index_store_ref()
            .needs_auto_id_index_for_schema(collection, schema, self.store.config().auto_index_id)
    }
    fn create_auto_id_index(&self, collection: &str) {
        let index_store = self.runtime.index_store_ref();
        let columns = vec!["id".to_string()];
        if let Err(err) = index_store.create_index(
            "idx_id",
            collection,
            &columns,
            super::index_store::IndexMethodKind::Hash,
            false,
            &[],
        ) {
            tracing::debug!(
                target: "reddb::runtime::auto_index_id",
                collection = %collection,
                error = %err,
                "auto_index_id: failed to create implicit hash index on `id`"
            );
            return;
        }
        let descriptor = super::index_store::RegisteredIndex {
            name: "idx_id".into(),
            collection: collection.to_string(),
            columns,
            method: super::index_store::IndexMethodKind::Hash,
            unique: false,
            predicate: None,
        };
        if let Err(err) = self
            .runtime
            .persist_runtime_index_descriptor(descriptor.clone())
        {
            index_store.drop_index("idx_id", collection);
            tracing::debug!(
                target: "reddb::runtime::auto_index_id",
                collection = %collection,
                error = %err,
                "auto_index_id: failed to persist implicit hash index on `id`"
            );
            return;
        }
        index_store.register(descriptor);
        self.runtime.clear_cached_query_plans();
    }
}

pub(crate) fn enforce_tenant_fields(
    runtime: &crate::RedDBRuntime,
    collection: &str,
    fields: &mut Vec<(String, Value)>,
) -> RedDBResult<()> {
    let Some(tenant_column) = runtime.tenant_column(collection) else {
        return Ok(());
    };
    if runtime.importing_dump(collection) {
        return Ok(());
    }
    let active_tenant = crate::runtime::execution_context::current_tenant();
    if let Some((root, tail)) = tenant_column.split_once('.') {
        let existing = fields
            .iter_mut()
            .find(|(name, _)| name.eq_ignore_ascii_case(root));
        match existing {
            Some((_, value))
                if crate::runtime::impl_dml_support::dotted_tail_already_set(value, tail) =>
            {
                if let Some(active) = active_tenant.as_deref() {
                    let explicit =
                        crate::runtime::impl_dml_support::dotted_tenant_text(value, tail)?;
                    crate::bail_if!(explicit.as_deref() != Some(active), Query, "tenant discriminator '{tenant_column}' must match active tenant '{active}'");
                }
            }
            Some((_, value)) => {
                let Some(active) = active_tenant.as_deref() else {
                    crate::bail!(Query, "insert into tenant-scoped collection '{collection}' requires tenant discriminator '{tenant_column}'");
                };
                *value = crate::runtime::impl_dml_support::merge_dotted_tenant(
                    value.clone(),
                    tail,
                    active,
                )?;
            }
            None => {
                let Some(active) = active_tenant.as_deref() else {
                    crate::bail!(Query, "insert into tenant-scoped collection '{collection}' requires tenant discriminator '{tenant_column}'");
                };
                fields.push((
                    root.to_string(),
                    crate::runtime::impl_dml_support::merge_dotted_tenant(
                        Value::Null,
                        tail,
                        active,
                    )?,
                ));
            }
        }
        return Ok(());
    }
    match fields
        .iter()
        .position(|(name, _)| name.eq_ignore_ascii_case(&tenant_column))
    {
        Some(index) => {
            if let Some(active) = active_tenant.as_deref() {
                match &fields[index].1 {
                    Value::Text(value) if value.as_ref() == active => {}
                    _ => {
                        crate::bail!(Query, "tenant discriminator '{tenant_column}' must match active tenant '{active}'")
                    }
                }
            }
        }
        None => {
            let Some(active) = active_tenant.as_deref() else {
                crate::bail!(Query, "insert into tenant-scoped collection '{collection}' requires tenant discriminator '{tenant_column}'");
            };
            fields.push((tenant_column, Value::text(active)));
        }
    }
    Ok(())
}

impl crate::RedDBRuntime {
    pub(crate) fn complete_pending_keyed_commit(
        &self,
        mut pending: PendingSingleRowCommit,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        if let Some(mut wal_pending) = pending.wal_pending.take() {
            if let Err(error) =
                store.complete_grouped_actions(&mut wal_pending, &pending.wal_actions)
            {
                let constraint_lock =
                    crate::application::collection_contract_enforcer::row_constraint_lock(
                        self,
                        &pending.collection,
                    );
                let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
                let topology_lock = self
                    .index_store_ref()
                    .collection_topology_lock(&pending.collection);
                let _topology_guard = topology_lock.read();
                {
                    let _publication = store.vault_publication_lock.lock();
                    let _ = self.index_store_ref().index_entity_delete(
                        &pending.collection,
                        pending.id,
                        &pending.fields,
                    );
                    if let Some((prev_id, ref prev_fields)) = pending.keyed_previous_fields {
                        let _ = self.index_store_ref().index_entity_insert(
                            &pending.collection,
                            prev_id,
                            prev_fields,
                        );
                    }
                    let _ = store.rollback_staged_keyed_row(
                        &pending.collection,
                        pending.id,
                        pending.keyed_rollback_before.as_ref(),
                    );
                }
                drop(_topology_guard);
                drop(_constraint_guard);
                if let Some(outbox) = pending.primary_outbox.take() {
                    return self
                        .finalize_staged_primary_outbox(outbox, Err(error))
                        .map(|_| ());
                }
                return Err(RedDBError::Internal(error.to_string()));
            }
        }
        let lsn = if let Some(outbox) = pending.primary_outbox.take() {
            self.finalize_staged_primary_outbox(outbox, Ok(()))?
        } else if let Some((cdc_lsn, last_lsn)) = pending.already_durable_primary.take() {
            self.publish_staged_primary_outbox_already_durable(last_lsn)?;
            cdc_lsn
        } else {
            self.cdc_emit_with_replaced_id(
                ChangeOperation::Insert,
                &pending.collection,
                pending.id.raw(),
                pending.cdc_item_kind,
                pending.keyed_previous,
            )?
        };
        if !pending.suppress_events {
            self.emit_insert_events_for_collection(&pending.collection, &[pending.id], &[lsn])?;
        }
        Ok(())
    }
    pub(crate) fn emit_insert_events_for_collection(
        &self,
        collection: &str,
        ids: &[EntityId],
        lsns: &[u64],
    ) -> RedDBResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        crate::bail_if!(
            ids.len() != lsns.len(),
            Internal,
            "insert event emission expected {} LSNs, got {}",
            ids.len(),
            lsns.len()
        );
        let subscriptions = self.event_subscriptions(collection, SubscriptionOperation::Insert);
        if subscriptions.is_empty() {
            return Ok(());
        }
        let store = self.db().store();
        let stored = super::record_search::StoredRows::of(&self.db(), collection);
        for (&id, &lsn) in ids.iter().zip(lsns) {
            let Some(entity) = store.get(collection, id) else {
                continue;
            };
            let entity = stored.read_owned(entity);
            let mut after = table_row_after_json(&entity);
            let item_kind = event_item_kind_for_entity(self, collection, &entity);
            if item_kind == "document" {
                show_document_fields(&mut after);
            }
            for subscription in &subscriptions {
                if !subscription.accepts(self, collection, &entity) {
                    continue;
                }
                let payload = insert_event_payload(
                    collection,
                    entity.logical_id().raw(),
                    item_kind,
                    lsn,
                    &after,
                    subscription.descriptor.redact_fields.as_slice(),
                )?;
                let key = format!("{collection}:{}", entity.logical_id().raw());
                emit_subscription_event(
                    self,
                    &subscription.descriptor,
                    collection,
                    "insert",
                    Some(key),
                    Value::Json(payload),
                )?;
            }
        }
        Ok(())
    }
    pub(crate) fn collection_has_delete_subscriptions(&self, collection: &str) -> bool {
        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return false;
        };
        contract.subscriptions.iter().any(|s| {
            s.enabled
                && (s.ops_filter.is_empty()
                    || s.ops_filter.contains(&SubscriptionOperation::Delete))
        })
    }
    pub(crate) fn emit_update_events_for_collection(
        &self,
        collection: &str,
        applied: &[AppliedEntityMutation],
        lsns: &[u64],
    ) -> RedDBResult<()> {
        if applied.is_empty() {
            return Ok(());
        }
        let subscriptions = self.event_subscriptions(collection, SubscriptionOperation::Update);
        if subscriptions.is_empty() {
            return Ok(());
        }
        let stored = super::record_search::StoredRows::of(&self.db(), collection);
        for (mutation, &lsn) in applied.iter().zip(lsns) {
            let entity = stored.read(&mutation.entity);
            let before = build_update_before_json(mutation);
            let after = build_update_after_json(&mutation.modified_columns, &entity);
            let item_kind = event_item_kind_for_entity(self, collection, &mutation.entity);
            for subscription in &subscriptions {
                if !subscription.accepts(self, collection, &entity) {
                    continue;
                }
                let payload = update_event_payload(
                    collection,
                    mutation.entity.logical_id().raw(),
                    item_kind,
                    lsn,
                    &before,
                    &after,
                    subscription.descriptor.redact_fields.as_slice(),
                )?;
                let key = format!("{collection}:{}", mutation.entity.logical_id().raw());
                emit_subscription_event(
                    self,
                    &subscription.descriptor,
                    collection,
                    "update",
                    Some(key),
                    Value::Json(payload),
                )?;
            }
        }
        Ok(())
    }
    pub(crate) fn emit_delete_events_for_collection(
        &self,
        collection: &str,
        deleted_ids: &[EntityId],
        lsns: &[u64],
        pre_images: &HashMap<u64, UnifiedEntity>,
    ) -> RedDBResult<()> {
        if deleted_ids.is_empty() {
            return Ok(());
        }
        let subscriptions = self.event_subscriptions(collection, SubscriptionOperation::Delete);
        if subscriptions.is_empty() {
            return Ok(());
        }
        let kind = match self
            .db()
            .collection_contract_arc(collection)
            .map(|contract| contract.declared_model)
        {
            Some(CollectionModel::Document) => "document",
            Some(CollectionModel::KV | CollectionModel::VAULT) => "kv",
            _ => "row",
        };
        for (&id, &lsn) in deleted_ids.iter().zip(lsns) {
            let Some(deleted) = pre_images.get(&id.raw()) else {
                continue;
            };
            let before = table_row_after_json(deleted);
            for subscription in &subscriptions {
                if !subscription.accepts(self, collection, deleted) {
                    continue;
                }
                let payload = delete_event_payload(
                    collection,
                    id.raw(),
                    lsn,
                    kind,
                    &before,
                    subscription.descriptor.redact_fields.as_slice(),
                )?;
                let key = format!("{collection}:{}", id.raw());
                emit_subscription_event(
                    self,
                    &subscription.descriptor,
                    collection,
                    "delete",
                    Some(key),
                    Value::Json(payload),
                )?;
            }
        }
        Ok(())
    }
}

pub(crate) fn emit_subscription_event(
    runtime: &crate::RedDBRuntime,
    subscription: &SubscriptionDescriptor,
    source_collection: &str,
    op: &str,
    key: Option<String>,
    payload: Value,
) -> RedDBResult<()> {
    let target = effective_queue_name(subscription);
    match subscription.target_kind {
        SubscriptionTargetKind::Queue => {
            runtime.enqueue_event_payload(&target, payload).map(|_| ())
        }
        SubscriptionTargetKind::Stream => {
            let mut hdr = JsonMap::new();
            hdr.insert(
                "source".to_string(),
                JsonValue::String(source_collection.to_string()),
            );
            hdr.insert("op".to_string(), JsonValue::String(op.to_string()));
            if !subscription.name.is_empty() {
                hdr.insert(
                    "subscription".to_string(),
                    JsonValue::String(subscription.name.clone()),
                );
            }
            let headers = crate::json::to_vec(&JsonValue::Object(hdr))
                .map(Value::Json)
                .unwrap_or(Value::Null);
            runtime
                .append_cdc_event_to_stream(&target, key, headers, payload)
                .map(|_| ())
        }
    }
}

pub(crate) fn effective_queue_name(subscription: &SubscriptionDescriptor) -> String {
    if !subscription.all_tenants {
        if let Some(tenant) = crate::runtime::impl_core::current_tenant() {
            return format!("{tenant}__{}", subscription.target_queue);
        }
    }
    subscription.target_queue.clone()
}

pub(crate) fn backfill_event_id(collection: &str, id: &JsonValue, subscription_id: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(collection.as_bytes());
    hasher.update(&[0]);
    hasher.update(json_id_for_hash(id).as_bytes());
    hasher.update(&[0]);
    hasher.update(b"backfill");
    hasher.update(&[0]);
    hasher.update(subscription_id.as_bytes());
    hasher.finalize().to_hex().to_string()
}

pub(crate) fn backfill_event_payload(
    collection: &str,
    raw_entity_id: u64,
    kind: &str,
    after: &JsonValue,
    subscription_id: &str,
    redact_fields: &[String],
) -> RedDBResult<(String, Vec<u8>)> {
    let mut object = JsonMap::new();
    let subject_id = event_subject_id(after, redact_fields, raw_entity_id);
    let event_id = backfill_event_id(collection, &subject_id, subscription_id);
    object.insert("event_id".to_string(), JsonValue::String(event_id.clone()));
    object.insert("op".to_string(), JsonValue::String("insert".into()));
    object.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    insert_event_item_identity(&mut object, raw_entity_id, "row");
    object.insert("id".to_string(), subject_id);
    object.insert(
        "ts".to_string(),
        JsonValue::Number(current_unix_ms() as f64),
    );
    object.insert("lsn".to_string(), JsonValue::Number(0.0));
    object.insert(
        "tenant".to_string(),
        crate::runtime::impl_core::current_tenant()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    );
    object.insert("synthetic".to_string(), JsonValue::Bool(true));
    object.insert("before".to_string(), JsonValue::Null);
    object.insert(
        "after".to_string(),
        redact_json_object(after.clone(), redact_fields, kind),
    );
    let bytes = crate::json::to_vec(&JsonValue::Object(object))
        .map_err(|err| crate::err!(Internal, "encode backfill event payload: {err}"))?;
    Ok((event_id, bytes))
}

fn insert_event_payload(
    collection: &str,
    id: u64,
    kind: &str,
    lsn: u64,
    after: &JsonValue,
    redact_fields: &[String],
) -> RedDBResult<Vec<u8>> {
    let mut object = JsonMap::new();
    let subject_id = event_subject_id(after, redact_fields, id);
    let subject_id_for_hash = json_id_for_hash(&subject_id);
    object.insert(
        "event_id".to_string(),
        JsonValue::String(deterministic_event_id(
            collection,
            &subject_id_for_hash,
            lsn,
            "insert",
        )),
    );
    object.insert("op".to_string(), JsonValue::String("insert".into()));
    object.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    insert_event_item_identity(&mut object, id, kind);
    object.insert("id".to_string(), subject_id);
    object.insert(
        "ts".to_string(),
        JsonValue::Number(current_unix_ms() as f64),
    );
    object.insert("lsn".to_string(), JsonValue::Number(lsn as f64));
    object.insert(
        "tenant".to_string(),
        crate::runtime::impl_core::current_tenant()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    );
    object.insert("before".to_string(), JsonValue::Null);
    object.insert(
        "after".to_string(),
        redact_json_object(after.clone(), redact_fields, kind),
    );
    crate::json::to_vec(&JsonValue::Object(object))
        .map_err(|err| crate::err!(Internal, "encode insert event payload: {err}"))
}

fn deterministic_event_id(collection: &str, id: &str, lsn: u64, op: &str) -> String {
    let mut hasher = crate::crypto::sha256::Sha256::new();
    hasher.update(collection.as_bytes());
    hasher.update(&[0]);
    hasher.update(id.as_bytes());
    hasher.update(&[0]);
    hasher.update(&lsn.to_le_bytes());
    hasher.update(op.as_bytes());
    hex::encode(hasher.finalize())
}

fn insert_event_item_identity(object: &mut JsonMap<String, JsonValue>, rid: u64, kind: &str) {
    object.insert("rid".to_string(), JsonValue::Number(rid as f64));
    object.insert("kind".to_string(), JsonValue::String(kind.to_string()));
}

pub(crate) fn event_item_kind_for_entity(
    runtime: &crate::RedDBRuntime,
    collection: &str,
    entity: &UnifiedEntity,
) -> &'static str {
    match &entity.data {
        EntityData::Node(_) => return "node",
        EntityData::Edge(_) => return "edge",
        _ => {}
    }
    match runtime
        .db()
        .collection_contract(collection)
        .map(|contract| contract.declared_model)
    {
        Some(CollectionModel::Document) => "document",
        Some(CollectionModel::KV) | Some(CollectionModel::VAULT) => "kv",
        _ => "row",
    }
}

fn json_id_for_hash(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Integer(value) => value.to_string(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Decimal(value) => value.clone(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null => "null".to_string(),
        JsonValue::Array(_) | JsonValue::Object(_) => {
            crate::json::to_string(value).unwrap_or_else(|_| "structured".to_string())
        }
    }
}

fn table_row_after_json(entity: &UnifiedEntity) -> JsonValue {
    let mut object = JsonMap::new();
    if let EntityData::Row(row) = &entity.data {
        if let Some(named) = &row.named {
            for (key, value) in named.iter() {
                object.insert(key.to_string(), value.to_json());
            }
        } else if let Some(schema) = &row.schema {
            for (idx, column) in schema.iter().enumerate() {
                if let Some(value) = row.columns.get(idx) {
                    object.insert(column.clone(), value.to_json());
                }
            }
        }
    }
    JsonValue::Object(object)
}

fn show_document_fields(value: &mut JsonValue) {
    let JsonValue::Object(object) = value else {
        return;
    };
    if let Some(JsonValue::Object(body)) = object.get("body").cloned() {
        for (name, value) in body {
            object.entry(name).or_insert(value);
        }
    }
}

fn redact_json_object(mut value: JsonValue, redact_fields: &[String], kind: &str) -> JsonValue {
    for field in redact_fields {
        if kind != "document" {
            redact_path(&mut value, field);
            continue;
        }
        let path = match field.split_once('.') {
            Some((body, path)) if body.eq_ignore_ascii_case("body") => path,
            None if field.eq_ignore_ascii_case("body") => "*",
            _ => field,
        };
        redact_path(&mut value, path);
        let JsonValue::Object(object) = &mut value else {
            continue;
        };
        match object.get_mut("body") {
            Some(body) if matches!(body, JsonValue::Object(_)) => redact_path(body, path),
            Some(body) => *body = redacted_value(),
            None => {}
        }
    }
    value
}

fn redacted_value() -> JsonValue {
    JsonValue::String("[REDACTED]".into())
}

fn redact_path(value: &mut JsonValue, path: &str) {
    let (key, rest) = match path.split_once('.') {
        Some((key, rest)) => (key, Some(rest)),
        None => (path, None),
    };
    let any = key == "*";
    let redact_child = |child: &mut JsonValue| match rest {
        Some(rest) => redact_path(child, rest),
        None => *child = redacted_value(),
    };
    match value {
        JsonValue::Object(object) => {
            let mut found = any;
            for (name, child) in object.iter_mut() {
                if any || name.eq_ignore_ascii_case(key) {
                    found = true;
                    redact_child(child);
                }
            }
            if !found && rest.is_none() {
                object.insert(key.to_string(), redacted_value());
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                if any {
                    redact_child(item);
                }
                if matches!(item, JsonValue::Object(_) | JsonValue::Array(_)) {
                    redact_path(item, path);
                }
            }
        }
        _ => {}
    }
}

fn event_subject_id(after: &JsonValue, redact_fields: &[String], rid: u64) -> JsonValue {
    let redacted = redact_fields
        .iter()
        .any(|field| field == "*" || field.eq_ignore_ascii_case("id"));
    after
        .get("id")
        .filter(|_| !redacted)
        .cloned()
        .unwrap_or(JsonValue::Number(rid as f64))
}

fn current_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(super) fn build_table_entity(
    store: &UnifiedStore,
    collection: &str,
    fields: Vec<(String, Value)>,
    node_links: &[NodeRef],
    vector_links: &[VectorRef],
) -> UnifiedEntity {
    build_table_entity_shared(
        store,
        Arc::from(collection),
        fields,
        node_links,
        vector_links,
    )
}

fn build_table_entity_columnar(
    store: &UnifiedStore,
    table: Arc<str>,
    schema: Arc<Vec<String>>,
    columns: Vec<Value>,
    node_links: &[NodeRef],
    vector_links: &[VectorRef],
) -> UnifiedEntity {
    let id = store.next_entity_id();
    let kind = EntityKind::TableRow { table, row_id: 0 };
    let mut row = RowData::new(columns);
    row.schema = Some(schema);
    let mut entity = UnifiedEntity::new(id, kind, EntityData::Row(row));
    for node_ref in node_links {
        entity.add_cross_ref(CrossRef::new(
            id,
            node_ref.node_id,
            node_ref.collection.clone(),
            RefType::RowToNode,
        ));
    }
    for vector_ref in vector_links {
        entity.add_cross_ref(CrossRef::new(
            id,
            vector_ref.vector_id,
            vector_ref.collection.clone(),
            RefType::RowToVector,
        ));
    }
    entity
}

fn build_table_entity_from_ref(
    store: &UnifiedStore,
    collection: &str,
    table: Arc<str>,
    fields: &[(String, Value)],
    node_links: &[NodeRef],
    vector_links: &[VectorRef],
) -> UnifiedEntity {
    let unique_names = fields
        .iter()
        .enumerate()
        .all(|(idx, (name, _))| !fields[..idx].iter().any(|(prev, _)| prev == name));
    if unique_names {
        let manager_schema = store.get_collection(collection).and_then(|mgr| {
            if mgr.column_schema().is_none() && !fields.is_empty() {
                mgr.set_column_schema_if_empty(fields.iter().map(|(k, _)| k.clone()).collect());
            }
            mgr.column_schema()
        });
        if let Some(existing) = manager_schema {
            if existing.len() == fields.len() {
                if existing
                    .iter()
                    .zip(fields.iter())
                    .all(|(col, (name, _))| col == name)
                {
                    let columns = fields.iter().map(|(_, v)| v.clone()).collect();
                    return build_table_entity_columnar(
                        store,
                        table,
                        existing,
                        columns,
                        node_links,
                        vector_links,
                    );
                }
                let mut reordered = Vec::with_capacity(existing.len());
                let mut all_present = true;
                for col in existing.iter() {
                    if let Some((_, val)) = fields.iter().find(|(name, _)| name == col) {
                        reordered.push(val.clone());
                    } else {
                        all_present = false;
                        break;
                    }
                }
                if all_present {
                    return build_table_entity_columnar(
                        store,
                        table,
                        existing,
                        reordered,
                        node_links,
                        vector_links,
                    );
                }
            }
        } else if !fields.is_empty() {
            let names: Vec<String> = fields.iter().map(|(k, _)| k.clone()).collect();
            let columns: Vec<Value> = fields.iter().map(|(_, v)| v.clone()).collect();
            return build_table_entity_columnar(
                store,
                table,
                Arc::new(names),
                columns,
                node_links,
                vector_links,
            );
        }
    }
    build_table_entity_shared(store, table, fields.to_vec(), node_links, vector_links)
}

fn build_table_entity_shared(
    store: &UnifiedStore,
    table: Arc<str>,
    fields: Vec<(String, Value)>,
    node_links: &[NodeRef],
    vector_links: &[VectorRef],
) -> UnifiedEntity {
    let id = store.next_entity_id();
    let kind = EntityKind::TableRow { table, row_id: 0 };
    let mut row = RowData::new(Vec::new());
    row.named = Some(Box::new(fields.into_iter().collect()));
    let mut entity = UnifiedEntity::new(id, kind, EntityData::Row(row));
    for node_ref in node_links {
        entity.add_cross_ref(CrossRef::new(
            id,
            node_ref.node_id,
            node_ref.collection.clone(),
            RefType::RowToNode,
        ));
    }
    for vector_ref in vector_links {
        entity.add_cross_ref(CrossRef::new(
            id,
            vector_ref.vector_id,
            vector_ref.collection.clone(),
            RefType::RowToVector,
        ));
    }
    entity
}

pub(crate) fn entity_row_json(entity: &UnifiedEntity) -> JsonValue {
    table_row_after_json(entity)
}

fn build_update_before_json(mutation: &AppliedEntityMutation) -> JsonValue {
    if mutation.modified_columns.is_empty() {
        return JsonValue::Object(JsonMap::new());
    }
    let changed: std::collections::HashSet<&str> = mutation
        .modified_columns
        .iter()
        .map(String::as_str)
        .collect();
    let mut object = JsonMap::new();
    for (key, value) in &mutation.pre_mutation_fields {
        if changed.contains(key.as_str()) {
            object.insert(key.clone(), value.to_json());
        }
    }
    JsonValue::Object(object)
}

fn build_update_after_json(modified_columns: &[String], entity: &UnifiedEntity) -> JsonValue {
    if modified_columns.is_empty() {
        return JsonValue::Object(JsonMap::new());
    }
    let changed: std::collections::HashSet<&str> =
        modified_columns.iter().map(String::as_str).collect();
    let mut object = JsonMap::new();
    if let EntityData::Row(row) = &entity.data {
        if let Some(named) = &row.named {
            for (key, value) in named.iter() {
                if changed.contains(key.as_str()) {
                    object.insert(key.clone(), value.to_json());
                }
            }
            if changed.contains("body") {
                if let Some(Value::Json(bytes)) = named.get("body") {
                    if let Some(body_fields) = crate::document_body::body_fields(bytes) {
                        for (name, value) in body_fields {
                            object.entry(name).or_insert_with(|| value.to_json());
                        }
                    }
                }
            }
        } else if let Some(schema) = &row.schema {
            for (idx, column) in schema.iter().enumerate() {
                if changed.contains(column.as_str()) {
                    if let Some(value) = row.columns.get(idx) {
                        object.insert(column.clone(), value.to_json());
                    }
                }
            }
        }
    }
    JsonValue::Object(object)
}

fn update_event_payload(
    collection: &str,
    id: u64,
    kind: &str,
    lsn: u64,
    before: &JsonValue,
    after: &JsonValue,
    redact_fields: &[String],
) -> RedDBResult<Vec<u8>> {
    let mut object = JsonMap::new();
    let id_json = JsonValue::Number(id as f64);
    let subject_id_for_hash = json_id_for_hash(&id_json);
    object.insert(
        "event_id".to_string(),
        JsonValue::String(deterministic_event_id(
            collection,
            &subject_id_for_hash,
            lsn,
            "update",
        )),
    );
    object.insert("op".to_string(), JsonValue::String("update".into()));
    object.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    insert_event_item_identity(&mut object, id, kind);
    object.insert("id".to_string(), id_json);
    object.insert(
        "ts".to_string(),
        JsonValue::Number(current_unix_ms() as f64),
    );
    object.insert("lsn".to_string(), JsonValue::Number(lsn as f64));
    object.insert(
        "tenant".to_string(),
        crate::runtime::impl_core::current_tenant()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    );
    object.insert(
        "before".to_string(),
        redact_json_object(before.clone(), redact_fields, kind),
    );
    object.insert(
        "after".to_string(),
        redact_json_object(after.clone(), redact_fields, kind),
    );
    crate::json::to_vec(&JsonValue::Object(object))
        .map_err(|err| crate::err!(Internal, "encode update event payload: {err}"))
}

pub(crate) fn emit_truncate_event_for_collection(
    runtime: &crate::RedDBRuntime,
    collection: &str,
    entities_count: u64,
) -> crate::RedDBResult<()> {
    let Some(contract) = runtime.db().collection_contract_arc(collection) else {
        return Ok(());
    };
    let subscriptions: Vec<_> = contract
        .subscriptions
        .iter()
        .filter(|s| s.enabled)
        .cloned()
        .collect();
    if subscriptions.is_empty() {
        return Ok(());
    }
    let lsn = runtime.cdc_emit(ChangeOperation::Delete, collection, 0, "truncate")?;
    for subscription in &subscriptions {
        let payload = truncate_event_payload(collection, lsn, entities_count)?;
        emit_subscription_event(
            runtime,
            subscription,
            collection,
            "truncate",
            Some(collection.to_string()),
            Value::Json(payload),
        )?;
    }
    Ok(())
}

pub(crate) fn emit_collection_dropped_event_for_collection(
    runtime: &crate::RedDBRuntime,
    collection: &str,
    final_entities_count: u64,
) -> crate::RedDBResult<()> {
    let Some(contract) = runtime.db().collection_contract_arc(collection) else {
        return Ok(());
    };
    let subscriptions: Vec<_> = contract
        .subscriptions
        .iter()
        .filter(|s| s.enabled)
        .cloned()
        .collect();
    if subscriptions.is_empty() {
        return Ok(());
    }
    let lsn = runtime.cdc_emit(ChangeOperation::Delete, collection, 0, "collection_dropped")?;
    for subscription in &subscriptions {
        let payload = collection_dropped_event_payload(collection, lsn, final_entities_count)?;
        emit_subscription_event(
            runtime,
            subscription,
            collection,
            "collection_dropped",
            Some(collection.to_string()),
            Value::Json(payload),
        )?;
    }
    Ok(())
}

fn truncate_event_payload(collection: &str, lsn: u64, entities_count: u64) -> RedDBResult<Vec<u8>> {
    let mut object = JsonMap::new();
    object.insert(
        "event_id".to_string(),
        JsonValue::String(deterministic_event_id(
            collection, "truncate", lsn, "truncate",
        )),
    );
    object.insert("op".to_string(), JsonValue::String("truncate".into()));
    object.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    object.insert(
        "ts".to_string(),
        JsonValue::Number(current_unix_ms() as f64),
    );
    object.insert("lsn".to_string(), JsonValue::Number(lsn as f64));
    object.insert(
        "tenant".to_string(),
        crate::runtime::impl_core::current_tenant()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    );
    object.insert(
        "entities_count".to_string(),
        JsonValue::Number(entities_count as f64),
    );
    crate::json::to_vec(&JsonValue::Object(object))
        .map_err(|err| crate::err!(Internal, "encode truncate event payload: {err}"))
}

fn collection_dropped_event_payload(
    collection: &str,
    lsn: u64,
    final_entities_count: u64,
) -> RedDBResult<Vec<u8>> {
    let mut object = JsonMap::new();
    object.insert(
        "event_id".to_string(),
        JsonValue::String(deterministic_event_id(
            collection,
            "collection_dropped",
            lsn,
            "collection_dropped",
        )),
    );
    object.insert(
        "op".to_string(),
        JsonValue::String("collection_dropped".into()),
    );
    object.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    object.insert(
        "ts".to_string(),
        JsonValue::Number(current_unix_ms() as f64),
    );
    object.insert("lsn".to_string(), JsonValue::Number(lsn as f64));
    object.insert(
        "tenant".to_string(),
        crate::runtime::impl_core::current_tenant()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    );
    object.insert(
        "final_entities_count".to_string(),
        JsonValue::Number(final_entities_count as f64),
    );
    crate::json::to_vec(&JsonValue::Object(object))
        .map_err(|err| crate::err!(Internal, "encode collection_dropped event payload: {err}"))
}

fn delete_event_payload(
    collection: &str,
    id: u64,
    lsn: u64,
    kind: &str,
    before: &JsonValue,
    redact_fields: &[String],
) -> RedDBResult<Vec<u8>> {
    let mut object = JsonMap::new();
    let id_json = JsonValue::Number(id as f64);
    let subject_id_for_hash = json_id_for_hash(&id_json);
    object.insert(
        "event_id".to_string(),
        JsonValue::String(deterministic_event_id(
            collection,
            &subject_id_for_hash,
            lsn,
            "delete",
        )),
    );
    object.insert("op".to_string(), JsonValue::String("delete".into()));
    object.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    insert_event_item_identity(&mut object, id, kind);
    object.insert("id".to_string(), id_json);
    object.insert(
        "ts".to_string(),
        JsonValue::Number(current_unix_ms() as f64),
    );
    object.insert("lsn".to_string(), JsonValue::Number(lsn as f64));
    object.insert(
        "tenant".to_string(),
        crate::runtime::impl_core::current_tenant()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    );
    object.insert(
        "before".to_string(),
        redact_json_object(before.clone(), redact_fields, kind),
    );
    object.insert("after".to_string(), JsonValue::Null);
    crate::json::to_vec(&JsonValue::Object(object))
        .map_err(|err| crate::err!(Internal, "encode delete event payload: {err}"))
}

#[cfg(test)]
#[path = "mutation_topology_tests.rs"]
mod topology_tests;
