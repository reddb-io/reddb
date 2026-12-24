//! Unified row mutation engine.
//!
//! All frontends (SQL, HTTP, gRPC, stdio) converge here so that index
//! maintenance, CDC emission, and result-cache invalidation happen exactly
//! once per batch regardless of the call site.
//!
//! # Kernel selection
//!
//! The engine picks a physical write kernel by batch cardinality:
//!
//! * `append_one`        — single row; uses `insert_auto` (preprocessors run).
//! * `append_micro_batch`— 2–128 rows; uses `bulk_insert` (one segment lock).
//! * `append_bulk`       — >128 rows; same path, batched CDC.
//!
//! All kernels share the same semantic steps post-write:
//! context index → secondary indexes → CDC → one `invalidate_result_cache`.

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

/// An item too large to replicate is the client's to fix. Any other failure to
/// store it is internal.
pub(crate) fn entity_write_error(error: crate::storage::StoreError) -> RedDBError {
    match error {
        crate::storage::StoreError::TooLargeToReplicate { .. } => error.into(),
        other => RedDBError::Internal(format!("{other:?}")),
    }
}

/// One row queued for insertion, already schema-normalised and
/// validated by the application layer.
pub(crate) struct MutationRow {
    pub fields: Vec<(String, Value)>,
    pub metadata: Vec<(String, MetadataValue)>,
    pub node_links: Vec<NodeRef>,
    pub vector_links: Vec<VectorRef>,
}

/// Output of a `MutationEngine::apply` call.
pub(crate) struct MutationResult {
    pub ids: Vec<EntityId>,
}

/// Deferred single-row WAL durability handle returned by
/// [`MutationEngine::apply_with_deferred_wal`].
///
/// The entity and its secondary-index entries are already installed under
/// `row_constraint_lock`, `topology_lock`, and `vault_publication_lock`, and
/// the WAL batch is enqueued in the group-commit queue. Completing this handle
/// *after* dropping collection-wide locks lets concurrent single-row writers
/// (even on `PRIMARY KEY` / `UNIQUE` tables) coalesce into a single durable
/// `fsync` while preserving strict uniqueness and crash recovery.
pub(crate) struct PendingSingleRowCommit {
    pub(crate) collection: String,
    pub(crate) id: EntityId,
    pub(crate) fields: Vec<(String, Value)>,
    pub(crate) cdc_item_kind: &'static str,
    pub(crate) suppress_events: bool,
    pub(crate) wal_pending: Option<crate::storage::unified::store::PendingResultCacheAppend>,
    pub(crate) wal_actions: Vec<crate::storage::unified::store::StoreWalAction>,
    pub(crate) primary_outbox:
        Option<crate::runtime::transactional_replication::PendingPrimaryOutbox>,
    pub(crate) already_durable_primary: Option<(u64, u64)>,
    /// Present for deferred keyed replacements (`B-48`): replaced entity ID for
    /// CDC emission on Standalone/Cluster and preimage + index snapshot for
    /// lossless rollback if group-commit completion fails.
    pub(crate) keyed_previous: Option<EntityId>,
    pub(crate) keyed_rollback_before: Option<crate::storage::unified::store::StoreWalAction>,
    pub(crate) keyed_previous_fields: Option<(EntityId, Vec<(String, Value)>)>,
}

impl MutationResult {
    fn empty() -> Self {
        Self { ids: Vec::new() }
    }
}

/// Central row mutation engine.
///
/// Created per-call via `RedDBRuntime::mutation_engine()` and dropped
/// immediately after `apply` returns. It borrows the runtime rather
/// than cloning Arcs so there is no allocation overhead on construction.
pub(crate) struct MutationEngine<'rt> {
    runtime: &'rt crate::RedDBRuntime,
    store: Arc<UnifiedStore>,
    suppress_events: bool,
    keyed_previous: Option<Option<EntityId>>,
    #[cfg(test)]
    after_admission: Option<&'rt (dyn Fn() + Sync)>,
}

enum RowIndexTopologyGuard<'a> {
    Read(parking_lot::RwLockReadGuard<'a, ()>),
    Write(parking_lot::RwLockWriteGuard<'a, ()>),
}

impl<'a> RowIndexTopologyGuard<'a> {
    fn into_read(self) -> parking_lot::RwLockReadGuard<'a, ()> {
        match self {
            Self::Read(guard) => guard,
            Self::Write(guard) => parking_lot::RwLockWriteGuard::downgrade(guard),
        }
    }
}

/// Internal hints for [`MutationEngine::apply_columnar_with_hints`] allowing
/// callers that already hold the collection/PK-stripe constraint lock and
/// resolved DDL-epoch-pinned metadata to skip redundant allocations and locks.
#[derive(Default)]
pub(crate) struct ColumnarApplyHints<'a> {
    pub(crate) skip_contract_unique: bool,
    pub(crate) skip_standalone_unique: bool,
    pub(crate) constraint_lock_held: bool,
    pub(crate) defer_wal_wait: bool,
    pub(crate) table_arc: Option<Arc<str>>,
    pub(crate) indexed_columns: Option<(&'a [String], &'a [usize])>,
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

    /// Dispatch to the right kernel by batch size.
    pub(crate) fn apply(
        &self,
        collection: String,
        rows: Vec<MutationRow>,
    ) -> RedDBResult<MutationResult> {
        let (result, pending) = self.apply_inner(collection, rows, false)?;
        debug_assert!(pending.is_none());
        Ok(result)
    }

    /// Variant of [`Self::apply`] that returns a [`PendingSingleRowCommit`]
    /// when a single-row insert is eligible to release outer
    /// `row_constraint_lock` before awaiting the coalesced `WalDurableGrouped`
    /// `fsync`. Callers MUST drop their outer `row_constraint_lock` and then
    /// invoke [`crate::RedDBRuntime::complete_pending_single_row_commit`].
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
        // Public-mutation gate (PLAN.md W1). Every public path that
        // creates rows funnels through `apply`, so a single check here
        // covers SQL `INSERT`, gRPC `Insert`/`BulkInsert`, HTTP
        // `POST /collections/X`, and the native-wire equivalent. The
        // replica internal apply path uses `LogicalChangeApplier`,
        // which talks to the store directly and never enters this
        // method, so legitimate replica catch-up is unaffected.
        self.runtime.admit_row_insert(&collection)?;
        self.enforce_tenant_scope(&collection, &mut rows)?;
        let _row_policies = self
            .runtime
            .prepare_entity_policies(&collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        self.enforce_insert_rls(&collection, &rows)?;

        // Synchronous content-moderation gate (#1274, ADR 0057). For a
        // collection that declares a `MODERATE (... sync = true)` policy,
        // every declared text field of every row is screened BEFORE the
        // durable commit below. A reject refuses the whole write (no row
        // persists); a provider-down outcome either quarantines the row
        // (fail-open default — commit hidden, re-moderate async) or blocks
        // the write (fail-closed opt-in). The gate may inject the reserved
        // moderation marker field into a row's `fields`, so it runs before
        // the entity build in the kernels.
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
            let read_guard = topology_lock.read();
            let topology_guard = if rows.first().is_some_and(|row| {
                self.runtime.index_store_ref().needs_auto_id_index(
                    &collection,
                    &row.fields,
                    self.store.config().auto_index_id,
                )
            }) {
                // Never upgrade while retaining a shared guard: another first
                // writer or DDL may be waiting. Re-estimate under exclusivity.
                drop(read_guard);
                RowIndexTopologyGuard::Write(topology_lock.write())
            } else {
                RowIndexTopologyGuard::Read(read_guard)
            };
            if constraint_lock.is_none()
                && self.runtime.index_store_ref().has_unique_index(&collection)
            {
                // UNIQUE may have appeared while we waited for topology.
                // Retry in constraint -> topology order before validating keys.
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

    /// Direct columnar batch insert kernel for uniform pre-normalized table
    /// batches (PGWire `COPY ... FROM STDIN`). Avoids `Vec<(String, Value)>`
    /// materialization, full-row `field_snapshots` cloning, and per-row
    /// `EntityId` atomic increments while upholding all write-gate, privilege,
    /// lock-order, unique-index, memory-admission, FK, index, and CDC invariants.
    pub(crate) fn apply_columnar(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
    ) -> RedDBResult<MutationResult> {
        let (result, pending) =
            self.apply_columnar_inner(collection, schema, rows, ColumnarApplyHints::default())?;
        debug_assert!(pending.is_none());
        Ok(result)
    }

    /// Variant of [`Self::apply_columnar`] for callers that have already
    /// validated table-contract PK/UNIQUE rules under `constraint_lock` via
    /// `normalize_and_check_columnar_batch`, avoiding a duplicate hash-index
    /// probe pass while still enforcing standalone `CREATE UNIQUE INDEX` rules.
    pub(crate) fn apply_columnar_after_contract_unique(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
    ) -> RedDBResult<MutationResult> {
        let (result, pending) = self.apply_columnar_inner(
            collection,
            schema,
            rows,
            ColumnarApplyHints {
                skip_contract_unique: true,
                ..Default::default()
            },
        )?;
        debug_assert!(pending.is_none());
        Ok(result)
    }

    /// Deferred-WAL variant of [`Self::apply_columnar_after_contract_unique`].
    ///
    /// When `rows.len() == 1` and `defer_wal_wait` is true (and no FK fence is
    /// required), enqueues the row into `WalDurableGrouped` via
    /// `insert_auto_enqueued`, releases `vault_publication_lock`, populates
    /// secondary indexes, and returns [`PendingSingleRowCommit`] so the caller
    /// can drop `row_constraint_lock` before awaiting the coalesced `fsync`.
    pub(crate) fn apply_columnar_after_contract_unique_deferred(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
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
                ..Default::default()
            },
        )
    }

    /// Fast-path columnar insert with pre-resolved DDL-epoch-pinned metadata
    /// and caller-held constraint lock (exclusive or PK-striped).
    pub(crate) fn apply_columnar_with_hints(
        &self,
        collection: String,
        schema: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
        hints: ColumnarApplyHints<'_>,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        self.apply_columnar_inner(collection, schema, rows, hints)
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
            let read_guard = topology_lock.read();
            let topology_guard = if self
                .runtime
                .index_store_ref()
                .needs_auto_id_index_for_schema(
                    &collection,
                    &schema,
                    self.store.config().auto_index_id,
                ) {
                drop(read_guard);
                RowIndexTopologyGuard::Write(topology_lock.write())
            } else {
                RowIndexTopologyGuard::Read(read_guard)
            };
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
            let read_guard = topology_lock.read();
            let topology_guard = if self
                .runtime
                .index_store_ref()
                .needs_auto_id_index_for_schema(
                    &collection,
                    &schema,
                    self.store.config().auto_index_id,
                ) {
                drop(read_guard);
                RowIndexTopologyGuard::Write(topology_lock.write())
            } else {
                RowIndexTopologyGuard::Read(read_guard)
            };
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
        // Canonical lock order: constraint_lock -> topology_lock -> vault_publication_lock.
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
        let _reservation = self.runtime.admit_non_evictable_growth_lazy(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            || format!("insert into {collection}"),
            growth_bytes.saturating_add(index_growth_bytes),
        )?;

        self.maybe_auto_index_id_for_schema(&collection, &schema);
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
                // If an index references a dotted body path or missing column, fall
                // back to preserving all columns for the index batch.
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

        // Align with SegmentManager::column_schema() so every row shares ONE Arc.
        let (target_schema, perm): (Arc<Vec<String>>, Option<Vec<usize>>) = {
            let manager_schema = self.store.get_collection(&collection).and_then(|mgr| {
                if mgr.column_schema().is_none() {
                    mgr.set_column_schema_if_empty(schema.as_ref().clone());
                }
                mgr.column_schema()
            });
            if let Some(existing) = manager_schema {
                if existing.as_slice() == schema.as_slice() {
                    (existing, None)
                } else if existing.len() == schema.len() {
                    let p: Option<Vec<usize>> = existing
                        .iter()
                        .map(|col| schema.iter().position(|n| n == col))
                        .collect();
                    if let Some(p) = p {
                        (existing, Some(p))
                    } else {
                        (Arc::clone(&schema), None)
                    }
                } else {
                    (Arc::clone(&schema), None)
                }
            } else {
                (Arc::clone(&schema), None)
            }
        };

        let current_xid = self
            .runtime
            .current_xid()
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
            let columns = if let Some(ref p) = perm {
                let mut opts: Vec<Option<Value>> = values.into_iter().map(Some).collect();
                p.iter()
                    .map(|&idx| opts[idx].take().unwrap_or(Value::Null))
                    .collect()
            } else {
                values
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

        let _listed = hypertable_ts_col_idx.is_some().then(|| {
            crate::runtime::chunk_list::list_chunks_of_new_rows(
                &self.runtime.db(),
                &collection,
                &entities,
            )
        });

        let publication = self
            .runtime
            .index_store_ref()
            .begin_insert_publication(&collection, current_xid);
        if n == 1 && hints.defer_wal_wait {
            // Single-row fast path under `WalDurableGrouped`: enqueue the WAL
            // batch and drop `vault_publication_lock` immediately so concurrent
            // writers coalesce into a single fsync after releasing collection locks.
            // On a Primary server, fuse the user data row and its `RBO1`
            // replication outbox row into ONE atomic `TxCommitBatch` under an
            // unbroken `vault_publication_lock -> logical_publication` fence.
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
                            &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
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
                    if let Some(
                        crate::runtime::transactional_replication::StagedPrimaryOutbox::PendingFsync {
                            outbox,
                            ..
                        },
                    ) = staged_primary
                    {
                        let _ = self.runtime.finalize_staged_primary_outbox(
                            outbox,
                            Err(crate::storage::unified::StoreError::Io(
                                std::io::Error::other(err.to_string()),
                            )),
                        );
                    }
                    let _pub_guard = self.store.vault_publication_lock.lock();
                    let _ = self.store.apply_replayed_action(
                        &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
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
                    crate::runtime::transactional_replication::StagedPrimaryOutbox::PendingFsync {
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
                    crate::runtime::transactional_replication::StagedPrimaryOutbox::AlreadyDurable {
                        cdc_lsn,
                        last_lsn,
                    } => PendingSingleRowCommit {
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
                    },
                };
                return Ok((MutationResult { ids: vec![id] }, Some(pending)));
            }

            if let Some((wal_pending, wal_actions, _unversioned_before)) = deferred_wal {
                // Only indexed columns are needed for secondary-index rollback
                // if group-commit completion fails, avoiding wide payload clones.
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
                crate::replication::cdc::ChangeOperation::Insert,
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

        let ids = self
            .store
            .bulk_insert(&collection, entities)
            .map_err(entity_write_error)?;
        if ids.len() != n {
            return Err(RedDBError::Internal(format!(
                "bulk_insert returned {} ids for {} rows",
                ids.len(),
                n
            )));
        }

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
            self.runtime
                .index_store_ref()
                .index_entity_insert_columnar_batch(
                    &collection,
                    &ids,
                    indexed_schema,
                    &indexed_rows,
                )
                .map_err(RedDBError::Internal)?;
        }
        drop(publication);
        drop(topology_guard);

        self.runtime.invalidate_result_cache();
        let lsns = self.runtime.cdc_emit_insert_batch_no_cache_invalidate(
            &collection,
            &ids,
            cdc_item_kind,
        )?;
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
        if !self.proposed_row_passes_policy(
            collection,
            fields,
            reddb_rql::ast::PolicyAction::Insert,
        )? {
            return Err(RedDBError::Query(format!(
                "insert into collection '{collection}' denied by row-level security"
            )));
        }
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
        // Canonical lock order: constraint_lock -> topology_lock -> vault_publication_lock.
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
        // Reserve rows and every affected index together before either the
        // single-row or batch kernel can publish data or create idx_id.
        let _reservation = self.runtime.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            &format!("insert into {collection}"),
            growth_bytes.saturating_add(index_growth_bytes),
        )?;

        #[cfg(test)]
        if let Some(hook) = self.after_admission {
            hook();
        }

        // Only the exclusive branch can need an automatic index. Publish it
        // before either kernel writes, then allow ordinary writers to overlap.
        if let Some(first) = rows.first() {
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

    // ── Kernel: single row ────────────────────────────────────────────────

    fn append_one(
        &self,
        collection: String,
        row: MutationRow,
        topology_guard: parking_lot::RwLockReadGuard<'_, ()>,
        defer_wal_wait: bool,
    ) -> RedDBResult<(MutationResult, Option<PendingSingleRowCommit>)> {
        // Build entity directly in columnar layout when field names are unique
        // (always true for normalized SQL table rows), avoiding a per-row
        // HashMap allocation and preserving columnar storage for subsequent
        // point lookups and UPDATEs.
        let mut entity = build_table_entity_from_ref(
            self.store.as_ref(),
            &collection,
            Arc::from(collection.as_str()),
            &row.fields,
            &row.node_links,
            &row.vector_links,
        );

        // MVCC xmin stamping (#30).
        //
        // Inside a BEGIN-wrapped transaction the writer reuses its
        // tx xid; outside (autocommit) we draw a "born committed" xid
        // from the snapshot manager's pool. Pool xids skip the
        // active-set insert/remove pair entirely — a pool refill costs
        // one `fetch_add(BATCH)` per `AUTOCOMMIT_POOL_BATCH` writes
        // instead of two `state.write()` lock acquisitions per write.
        // Visibility is identical: the legacy `begin()/commit()` pair
        // also leaves the xid out of `active` and `aborted` by the
        // time `insert_auto` runs, so concurrent readers see the same
        // row state either way (see `SnapshotManager::allocate_committed_xid`).
        // xmin=0 is no longer emitted for freshly-written rows.
        let versioned = self.runtime.vcs_is_versioned(&collection)?;
        let branch_publication = versioned.then(|| self.store.vault_publication_lock.lock());
        let writer_xid = match self.runtime.current_xid() {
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

        // Write. `insert_auto` internally runs preprocessors, context index,
        // and cross-ref indexing — no need to repeat them here.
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
        // A plain insert only has to cover the window between its row and its
        // index entries. A keyed write replaces a row and its entries.
        let index_store = self.runtime.index_store_ref();
        let _listed = self.keyed_previous.is_none().then(|| {
            crate::runtime::chunk_list::list_chunks_of_new_rows(
                &self.runtime.db(),
                &collection,
                [&entity],
            )
        });
        let publication = if self.keyed_previous.is_some() {
            index_store.begin_indexed_mutation(&collection)
        } else {
            index_store.begin_insert_publication(&collection, writer_xid)
        };
        let cdc_item_kind =
            self.collection_cdc_item_kind_for_fields(&collection, Some(row.fields.as_slice()));
        let can_defer_plain_wal = defer_wal_wait
            && self.keyed_previous.is_none()
            && row.metadata.is_empty()
            && !versioned;
        // `write_keyed_row_staged` runs inside `StoreWalCaptureGuard` so zero
        // pager B-tree pages are dirtied (`dirty_page_count() == 0`). When a
        // WAL commit coordinator or embedded WAL is active, both
        // `WalDurableGrouped` and `Strict` modes commit atomically via
        // `enqueue_deferred_store_wal_actions` (avoiding `flush_paged_state()`
        // superblock/page-rewrite amplification on every KV op while still
        // strictly fsyncing the WAL batch in `Strict` mode — `B-48`).
        let can_defer_keyed_wal = defer_wal_wait
            && self.keyed_previous.is_some()
            && !versioned
            && (self.runtime.can_fuse_autocommit_primary_insert()
                || self.store.wal_lane_count() > 0
                || self.store.config().embedded_wal_path.is_some());
        let mut keyed_rollback_before: Option<crate::storage::unified::store::StoreWalAction> =
            None;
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
                            &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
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
                let mut actions = crate::storage::unified::DeferredStoreWalActions::default();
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
                        return Err(RedDBError::Internal(format!("{err:?}")));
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
            let id = self
                .store
                .insert_auto(&collection, entity)
                .map_err(entity_write_error)?;
            (id, None, None)
        };

        #[cfg(test)]
        self.runtime.index_store_ref().mutation_test_hook(
            &collection,
            super::index_store::MutationTestPhase::StoragePublished,
        );

        // Keyed writes include metadata in their durable batch.
        if self.keyed_previous.is_none() && !row.metadata.is_empty() {
            let _ = self.store.set_metadata(
                &collection,
                id,
                Metadata::with_fields(row.metadata.into_iter().collect()),
            );
        }

        drop(branch_publication);
        // Secondary indexes (not handled by insert_auto)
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
            if let Some(
                crate::runtime::transactional_replication::StagedPrimaryOutbox::PendingFsync {
                    outbox,
                    ..
                },
            ) = staged_primary
            {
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

        // Callbacks may write again, including to this collection.
        drop(topology_guard);

        if let Some(staged) = staged_primary {
            let pending = match staged {
                crate::runtime::transactional_replication::StagedPrimaryOutbox::PendingFsync {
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
                crate::runtime::transactional_replication::StagedPrimaryOutbox::AlreadyDurable {
                    cdc_lsn,
                    last_lsn,
                } => PendingSingleRowCommit {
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
                },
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

        // CDC + cache invalidation (once)
        let lsn = self.runtime.cdc_emit_with_replaced_id(
            crate::replication::cdc::ChangeOperation::Insert,
            &collection,
            id.raw(),
            cdc_item_kind,
            self.keyed_previous.flatten(),
        )?;
        if !self.suppress_events {
            self.runtime
                .emit_insert_events_for_collection(&collection, &[id], &[lsn])?;
        }

        Ok((MutationResult { ids: vec![id] }, None))
    }

    // ── Kernel: batch (micro and bulk share the same code path) ──────────

    fn append_batch(
        &self,
        collection: String,
        rows: Vec<MutationRow>,
        topology_guard: parking_lot::RwLockReadGuard<'_, ()>,
    ) -> RedDBResult<MutationResult> {
        let n = rows.len();

        let indexed_cols = self
            .runtime
            .index_store_ref()
            .indexed_columns_set(&collection);
        let has_secondary_indexes = !indexed_cols.is_empty();
        // Only copy the indexed columns per row (e.g. `id`/`org_id`) rather
        // than cloning wide unindexed payload strings for all N rows.
        let filter_indexed_fields =
            has_secondary_indexes && !indexed_cols.iter().any(|col| col.contains('.'));

        let mut field_snapshots: Vec<Vec<(String, Value)>> = if has_secondary_indexes {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        // Pre-scan: if no row has metadata, skip the per-row
        // `metadata_batch` vec (a Vec<(String, MetadataValue)> push +
        // index accounting for nothing). For OLTP bulk inserts the
        // common case is "rows without metadata" — the branch skips
        // 25K zero-length Vec pushes per bench typed_insert batch.
        let any_metadata = rows.iter().any(|r| !r.metadata.is_empty());
        let mut metadata_batch: Vec<Vec<(String, MetadataValue)>> = if any_metadata {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };
        let mut entities: Vec<UnifiedEntity> = Vec::with_capacity(n);

        // Resolve the writer xid once — every entity in this batch
        // shares it. Inside a tx we reuse the active xid; in
        // autocommit we draw a pool-backed pre-committed xid so every
        // row in the batch lands with a single coherent xmin (#30
        // single-statement single-xid invariant). Pool semantics match
        // the previous `begin()/commit()` pair — see `append_one`.
        let versioned = self.runtime.vcs_is_versioned(&collection)?;
        let branch_publication = versioned.then(|| self.store.vault_publication_lock.lock());
        let current_xid = match self.runtime.current_xid() {
            Some(xid) => xid,
            None if versioned => {
                let manager = self.runtime.snapshot_manager();
                let xid = manager.begin();
                manager.commit(xid);
                xid
            }
            None => self.runtime.snapshot_manager().allocate_committed_xid(),
        };

        // If this collection has no context index enabled AND no row
        // carries node/vector links, the per-row `store.get(id)` in the
        // post-write maintenance loop below is wasted work — both
        // downstream indexers would no-op on the entity. Hoisting this
        // check out of the loop lets us skip N lookups on the default
        // OLTP insert path.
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

        // Build the `Arc<str>` for the collection name once and clone
        // it cheaply per row. Before this the per-row path did
        // `Arc::from(collection: &str)` which allocates each time —
        // 25 000 heap allocations on a bench bulk.
        let table_arc: Arc<str> = Arc::from(collection.as_str());

        // When every row in the batch carries the same unique column order
        // (standard for multi-row INSERT and PGWire COPY FROM STDIN), align
        // with the collection's authoritative `SegmentManager::column_schema()`
        // (initializing it if empty) so every row shares ONE `Arc<Vec<String>>`
        // without allocating per-row HashMaps.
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
        let _listed = crate::runtime::chunk_list::list_chunks_of_new_rows(
            &self.runtime.db(),
            &collection,
            &entities,
        );
        let publication = self
            .runtime
            .index_store_ref()
            .begin_insert_publication(&collection, current_xid);
        // When any row carries metadata (e.g. `WITH TTL` / `WITH METADATA` on a
        // multi-row KV or table insert), capture `bulk_insert` and all per-row
        // `set_metadata` writes into ONE single WAL commit (`B-59`) instead of
        // issuing `1 + N` separate WAL `fdatasync`s.
        let metadata_wal_capture = if any_metadata
            && !self.store.is_read_only()
            && !crate::storage::UnifiedStore::deferred_store_wal_capture_active()
        {
            let pub_guard = self.store.vault_publication_lock.lock();
            let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
            Some((pub_guard, capture))
        } else {
            None
        };
        // Single lock acquisition for the entire batch.
        let ids = self
            .store
            .bulk_insert(&collection, entities)
            .map_err(entity_write_error)?;

        if ids.len() != n {
            return Err(RedDBError::Internal(format!(
                "bulk_insert returned {} ids for {} rows",
                ids.len(),
                n
            )));
        }

        // Post-write maintenance — per row but without extra lock round-trips.
        // When neither metadata nor entity-fetch applies (the
        // common OLTP bulk-insert shape with no TTLs, no links, no
        // context index) the whole loop disappears, taking the
        // `ids.iter()` iteration cost with it.
        if any_metadata || needs_entity_fetch {
            for (i, &id) in ids.iter().enumerate() {
                if any_metadata && !metadata_batch[i].is_empty() {
                    let meta = Metadata::with_fields(
                        std::mem::take(&mut metadata_batch[i]).into_iter().collect(),
                    );
                    let _ = self.store.set_metadata(&collection, id, meta);
                }

                if needs_entity_fetch {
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
        }

        if let Some((pub_guard, capture)) = metadata_wal_capture {
            let captured = capture.finish();
            let pending = self
                .store
                .enqueue_deferred_store_wal_actions(captured)
                .map_err(|e| RedDBError::Internal(format!("{e:?}")))?;
            drop(pub_guard);
            if let Some((mut wal_pending, fallback)) = pending {
                self.store
                    .complete_grouped_actions(&mut wal_pending, &fallback)
                    .map_err(|e| RedDBError::Internal(format!("{e:?}")))?;
            }
        }

        drop(branch_publication);
        // Secondary indexes: fused pass — one registry-lock acquisition
        // for the whole batch. When the collection has no registered
        // secondary indexes, we've already skipped the field_snapshots
        // clone loop above, so there's nothing to hand over.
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

        // CDC: emit once per entity but only ONE cache invalidation for the batch.
        // Previous code called cdc_emit() per row which triggered
        // invalidate_result_cache() N times — one write-lock acquisition per row.
        self.runtime.invalidate_result_cache();
        let lsns = self.runtime.cdc_emit_insert_batch_no_cache_invalidate(
            &collection,
            &ids,
            cdc_item_kind,
        )?;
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
            Some(crate::catalog::CollectionModel::KV)
            | Some(crate::catalog::CollectionModel::VAULT) => "kv",
            Some(crate::catalog::CollectionModel::Document) => "document",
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

    // ── Implicit primary-key index (#112) ────────────────────────────────
    //
    // When the first insert into a fresh collection carries a column
    // named `id`, register a HASH index on it transparently. PG and
    // Mongo both auto-index `id` (PG via `PRIMARY KEY`, Mongo via
    // `_id`); RedDB previously did not, so `WHERE id = N` fell through
    // to a full segment scan. Per the perf research in
    // `docs/perf/delete-sequential-2026-05-06.md`, this opens a 4× gap
    // on `delete_sequential` at 10k items.
    //
    // Match is **case-sensitive `id`** to start (conservative — does
    // not auto-index `Id`, `ID`, or `rid`). The hook is a
    // no-op once any index already covers the `id` column on the
    // collection (whether auto-created here, or via explicit
    // `CREATE INDEX ... USING HASH/BTREE`).
    //
    // Opt-out: set `UnifiedStoreConfig::auto_index_id = false`.
    //
    // Build cost is zero entities here — the hook fires before the
    // first row is indexed, so the standard
    // `index_entity_insert{,_batch}` call that follows populates it.
    fn maybe_auto_index_id(&self, collection: &str, fields: &[(String, Value)]) {
        let index_store = self.runtime.index_store_ref();
        if !index_store.needs_auto_id_index(collection, fields, self.store.config().auto_index_id) {
            return;
        }
        self.create_auto_id_index(collection);
    }

    fn maybe_auto_index_id_for_schema(&self, collection: &str, schema: &[String]) {
        let index_store = self.runtime.index_store_ref();
        if !index_store.needs_auto_id_index_for_schema(
            collection,
            schema,
            self.store.config().auto_index_id,
        ) {
            return;
        }
        self.create_auto_id_index(collection);
    }

    fn create_auto_id_index(&self, collection: &str) {
        let index_store = self.runtime.index_store_ref();
        let columns = vec!["id".to_string()];
        // Build with no entities — the caller's per-row index pass
        // (`index_entity_insert` for single, `index_entity_insert_batch`
        // for batch) is what populates the index. We cannot back-fill
        // here because the rows haven't reached the segment yet.
        if let Err(err) = index_store.create_index(
            "idx_id",
            collection,
            &columns,
            super::index_store::IndexMethodKind::Hash,
            /* unique */ false,
            &[],
        ) {
            // Surface the error in tracing but don't fail the insert —
            // the row still lands; subsequent reads merely fall back to
            // the scan path. Likely cause: the underlying hash index
            // already exists from a previous registration that wasn't
            // cleaned up.
            tracing::debug!(
                target: "reddb::runtime::auto_index_id",
                collection = %collection,
                error = %err,
                "auto_index_id: failed to create implicit hash index on `id`"
            );
            return;
        }
        let descriptor = super::index_store::RegisteredIndex {
            name: "idx_id".to_string(),
            collection: collection.to_string(),
            columns,
            method: super::index_store::IndexMethodKind::Hash,
            unique: false,
        };
        // Use the same durable registry as explicit CREATE INDEX. Without it
        // the implicit index disappears after reopen or physical restore.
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
        // An optional access path changes planning cost, but leaves prepared SQL valid.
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
    // A dumped row keeps what it had.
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
                    if explicit.as_deref() != Some(active) {
                        return Err(RedDBError::Query(format!(
                            "tenant discriminator '{tenant_column}' must match active tenant '{active}'"
                        )));
                    }
                }
            }
            Some((_, value)) => {
                let Some(active) = active_tenant.as_deref() else {
                    return Err(RedDBError::Query(format!(
                        "insert into tenant-scoped collection '{collection}' requires tenant discriminator '{tenant_column}'"
                    )));
                };
                *value = crate::runtime::impl_dml_support::merge_dotted_tenant(
                    value.clone(),
                    tail,
                    active,
                )?;
            }
            None => {
                let Some(active) = active_tenant.as_deref() else {
                    return Err(RedDBError::Query(format!(
                        "insert into tenant-scoped collection '{collection}' requires tenant discriminator '{tenant_column}'"
                    )));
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
                        return Err(RedDBError::Query(format!(
                            "tenant discriminator '{tenant_column}' must match active tenant '{active}'"
                        )))
                    }
                }
            }
        }
        None => {
            let Some(active) = active_tenant.as_deref() else {
                return Err(RedDBError::Query(format!(
                    "insert into tenant-scoped collection '{collection}' requires tenant discriminator '{tenant_column}'"
                )));
            };
            fields.push((tenant_column, Value::text(active)));
        }
    }
    Ok(())
}

impl crate::RedDBRuntime {
    /// Complete a deferred keyed write (`B-48`) after outer per-collection
    /// locks (`row_constraint_lock`, `topology_lock`, `vault_publication_lock`)
    /// have been dropped. Awaits the single coalesced `.rdb` WAL `fdatasync`,
    /// restoring any replaced row + metadata + secondary index entry on error,
    /// then publishes any fused Primary outbox or emits Standalone/Cluster CDC.
    pub(crate) fn complete_pending_keyed_commit(
        &self,
        mut pending: PendingSingleRowCommit,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        if let Some(mut wal_pending) = pending.wal_pending.take() {
            if let Err(error) =
                store.complete_grouped_actions(&mut wal_pending, &pending.wal_actions)
            {
                // Canonical lock order for rollback: constraint_lock ->
                // topology_lock -> vault_publication_lock. Keep `wal_pending`
                // alive across rollback so embedded checkpoint FIFO fencing
                // observes the failed ticket while staged rows are restored.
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
                crate::replication::cdc::ChangeOperation::Insert,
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
        if ids.len() != lsns.len() {
            return Err(RedDBError::Internal(format!(
                "insert event emission expected {} LSNs, got {}",
                ids.len(),
                lsns.len()
            )));
        }

        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return Ok(());
        };
        let subscriptions = contract
            .subscriptions
            .iter()
            .filter(|subscription| {
                subscription.enabled
                    && (subscription.ops_filter.is_empty()
                        || subscription
                            .ops_filter
                            .contains(&crate::catalog::SubscriptionOperation::Insert))
            })
            .cloned()
            .collect::<Vec<_>>();
        if subscriptions.is_empty() {
            return Ok(());
        }

        let store = self.db().store();
        for (&id, &lsn) in ids.iter().zip(lsns) {
            let Some(entity) = store.get(collection, id) else {
                continue;
            };
            let after = table_row_after_json(&entity);
            let item_kind = event_item_kind_for_entity(self, collection, &entity);
            for subscription in &subscriptions {
                if !entity_passes_where_filter(subscription, &entity, collection) {
                    continue;
                }
                let payload = insert_event_payload(
                    collection,
                    entity.logical_id().raw(),
                    item_kind,
                    lsn,
                    &after,
                    subscription.redact_fields.as_slice(),
                )?;
                self.enqueue_event_payload(
                    &effective_queue_name(subscription),
                    Value::Json(payload),
                )?;
            }
        }
        Ok(())
    }

    /// Returns true when `collection` has at least one enabled DELETE subscription.
    /// Used to decide whether pre-delete snapshots need to be captured.
    pub(crate) fn collection_has_delete_subscriptions(&self, collection: &str) -> bool {
        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return false;
        };
        contract.subscriptions.iter().any(|s| {
            s.enabled
                && (s.ops_filter.is_empty()
                    || s.ops_filter
                        .contains(&crate::catalog::SubscriptionOperation::Delete))
        })
    }

    /// Emit one UPDATE event per applied mutation into each matching subscription queue.
    /// `before` comes from `applied.pre_mutation_fields` and `after` from the updated entity.
    /// Only changed fields (`modified_columns`) appear in the payload.
    pub(crate) fn emit_update_events_for_collection(
        &self,
        collection: &str,
        applied: &[crate::application::entity::AppliedEntityMutation],
        lsns: &[u64],
    ) -> RedDBResult<()> {
        if applied.is_empty() {
            return Ok(());
        }

        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return Ok(());
        };
        let subscriptions = contract
            .subscriptions
            .iter()
            .filter(|s| {
                s.enabled
                    && (s.ops_filter.is_empty()
                        || s.ops_filter
                            .contains(&crate::catalog::SubscriptionOperation::Update))
            })
            .cloned()
            .collect::<Vec<_>>();
        if subscriptions.is_empty() {
            return Ok(());
        }

        for (mutation, &lsn) in applied.iter().zip(lsns) {
            let before = build_update_before_json(mutation);
            let after = build_update_after_json(mutation);
            let item_kind = event_item_kind_for_entity(self, collection, &mutation.entity);
            for subscription in &subscriptions {
                if !entity_passes_where_filter(subscription, &mutation.entity, collection) {
                    continue;
                }
                let payload = update_event_payload(
                    collection,
                    mutation.entity.logical_id().raw(),
                    item_kind,
                    lsn,
                    &before,
                    &after,
                    subscription.redact_fields.as_slice(),
                )?;
                self.enqueue_event_payload(
                    &effective_queue_name(subscription),
                    Value::Json(payload),
                )?;
            }
        }
        Ok(())
    }

    /// Emit one DELETE event per deleted entity into each matching subscription queue.
    /// `pre_images` maps entity_id → the row snapshot captured before deletion.
    pub(crate) fn emit_delete_events_for_collection(
        &self,
        collection: &str,
        deleted_ids: &[EntityId],
        lsns: &[u64],
        pre_images: &std::collections::HashMap<u64, crate::json::Value>,
    ) -> RedDBResult<()> {
        if deleted_ids.is_empty() {
            return Ok(());
        }

        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return Ok(());
        };
        let subscriptions = contract
            .subscriptions
            .iter()
            .filter(|s| {
                s.enabled
                    && (s.ops_filter.is_empty()
                        || s.ops_filter
                            .contains(&crate::catalog::SubscriptionOperation::Delete))
            })
            .cloned()
            .collect::<Vec<_>>();
        if subscriptions.is_empty() {
            return Ok(());
        }

        let kind = match contract.declared_model {
            crate::catalog::CollectionModel::Document => "document",
            crate::catalog::CollectionModel::KV | crate::catalog::CollectionModel::VAULT => "kv",
            _ => "row",
        };
        for (&id, &lsn) in deleted_ids.iter().zip(lsns) {
            let before = pre_images
                .get(&id.raw())
                .cloned()
                .unwrap_or(crate::json::Value::Null);
            for subscription in &subscriptions {
                if !json_passes_where_filter(subscription, &before) {
                    continue;
                }
                let payload = delete_event_payload(
                    collection,
                    id.raw(),
                    lsn,
                    kind,
                    &before,
                    subscription.redact_fields.as_slice(),
                )?;
                self.enqueue_event_payload(
                    &effective_queue_name(subscription),
                    Value::Json(payload),
                )?;
            }
        }
        Ok(())
    }
}

/// Returns the effective queue name for event routing.
/// Per-tenant subscriptions are namespaced as `{tenant}__{target_queue}` when a
/// tenant context is active; cluster-wide (`all_tenants`) subscriptions always
/// use the bare queue name.
pub(crate) fn effective_queue_name(
    subscription: &crate::catalog::SubscriptionDescriptor,
) -> String {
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
    object.insert("op".to_string(), JsonValue::String("insert".to_string()));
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
        .map_err(|err| RedDBError::Internal(format!("encode backfill event payload: {err}")))?;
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
    object.insert("op".to_string(), JsonValue::String("insert".to_string()));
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
        .map_err(|err| RedDBError::Internal(format!("encode insert event payload: {err}")))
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
        Some(crate::catalog::CollectionModel::Document) => "document",
        Some(crate::catalog::CollectionModel::KV)
        | Some(crate::catalog::CollectionModel::VAULT) => "kv",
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

/// Remove `redact_fields` from one side of an event. A document carries its
/// fields twice, on their own and inside the body, so a name covers both.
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
            // Nothing can be found in a body in any other form.
            Some(body) => *body = redacted_value(),
            None => {}
        }
    }
    value
}

fn redacted_value() -> JsonValue {
    JsonValue::String("[REDACTED]".to_string())
}

/// Names match in any case, `*` matches every name, and the elements of a list
/// are searched like the list itself.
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
            // The event says that the field is redacted even when it is absent.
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

/// The `id` field of the item, or its rid when it has none or redacts it.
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

// ── Helper ────────────────────────────────────────────────────────────────

/// Build a `UnifiedEntity` from validated fields, mirroring `BatchBuilder::add_row`.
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

/// Build a columnar `UnifiedEntity` sharing an already-built `Arc<Vec<String>>`
/// schema without allocating a per-row `HashMap`.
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

/// Build a single-row `UnifiedEntity` from borrowed `(name, value)` pairs.
/// Reuses the collection's authoritative `SegmentManager::column_schema()`
/// (initializing it if empty) so single-row INSERTs avoid allocating a per-row
/// `HashMap` or duplicate `Arc<Vec<String>>` while keeping `Arc::ptr_eq`
/// invariant across INSERT and UPDATE.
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

/// Variant that takes an already-built `Arc<str>` for the collection
/// name. Callers that batch-insert share ONE Arc across every row in
/// the batch rather than paying 25k `Arc::from(&str)` allocations.
fn build_table_entity_shared(
    store: &UnifiedStore,
    table: Arc<str>,
    fields: Vec<(String, Value)>,
    node_links: &[NodeRef],
    vector_links: &[VectorRef],
) -> UnifiedEntity {
    let id = store.next_entity_id();
    let kind = EntityKind::TableRow {
        table,
        row_id: 0, // assigned by SegmentManager::bulk_insert
    };

    // Only populate the `named` HashMap — `SegmentManager::bulk_insert`
    // converts named→columnar for the entire batch under a single
    // shared schema. The earlier path also cloned every value into
    // `columns` here, which was 15 Value clones per 15-col row =
    // 375 000 wasted clones on a 25k typed_insert bulk. Verified
    // with a follow-up bench that this dedup does NOT regress any
    // read scenario — the fake "9k select_point" was a stale-binary
    // illusion, not a real regression caused by this change.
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

// ── #293: UPDATE / DELETE event helpers ──────────────────────────────────────

/// Convert any entity's row data to a JSON object. Used for DELETE pre-images
/// and is public within the crate so `execute_delete_inner` can call it.
pub(crate) fn entity_row_json(entity: &UnifiedEntity) -> JsonValue {
    table_row_after_json(entity)
}

/// Build the `before` object for an UPDATE event: only columns listed in
/// `modified_columns` from the pre-mutation snapshot.
fn build_update_before_json(
    mutation: &crate::application::entity::AppliedEntityMutation,
) -> JsonValue {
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

/// Build the `after` object for an UPDATE event: only changed columns from
/// the post-mutation entity.
fn build_update_after_json(
    mutation: &crate::application::entity::AppliedEntityMutation,
) -> JsonValue {
    if mutation.modified_columns.is_empty() {
        return JsonValue::Object(JsonMap::new());
    }
    let changed: std::collections::HashSet<&str> = mutation
        .modified_columns
        .iter()
        .map(String::as_str)
        .collect();
    let mut object = JsonMap::new();
    if let EntityData::Row(row) = &mutation.entity.data {
        if let Some(named) = &row.named {
            for (key, value) in named.iter() {
                if changed.contains(key.as_str()) {
                    object.insert(key.clone(), value.to_json());
                }
            }
            // Post-cutover (PRD-1398) a document's canonical data lives only in
            // the binary `body` container, so a document UPDATE reports `body`
            // as the changed column. Surface the body's top-level fields into
            // the event `after` image — mirroring the GET presentation derive —
            // so subscribers see the document projections (e.g. `score`).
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
    object.insert("op".to_string(), JsonValue::String("update".to_string()));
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
        .map_err(|err| RedDBError::Internal(format!("encode update event payload: {err}")))
}

/// Emit exactly one `truncate` event per enabled subscription.
///
/// Called from `execute_truncate` before the rows are wiped so the count is
/// still accurate. Collections without any enabled subscription are a no-op.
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
    let lsn = runtime.cdc_emit(
        crate::replication::cdc::ChangeOperation::Delete,
        collection,
        0,
        "truncate",
    )?;
    for subscription in &subscriptions {
        let payload = truncate_event_payload(collection, lsn, entities_count)?;
        runtime.enqueue_event_payload(&effective_queue_name(subscription), Value::Json(payload))?;
    }
    Ok(())
}

/// Emit exactly one `collection_dropped` event per enabled subscription.
///
/// Called from the DROP path **before** the collection storage and contract
/// are removed. The subscription entries are then stripped from the contract
/// that will be persisted (they cease to be relevant once the source is
/// gone), but the target queue is preserved so consumers can drain.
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
    let lsn = runtime.cdc_emit(
        crate::replication::cdc::ChangeOperation::Delete,
        collection,
        0,
        "collection_dropped",
    )?;
    for subscription in &subscriptions {
        let payload = collection_dropped_event_payload(collection, lsn, final_entities_count)?;
        runtime.enqueue_event_payload(&effective_queue_name(subscription), Value::Json(payload))?;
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
    object.insert("op".to_string(), JsonValue::String("truncate".to_string()));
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
        .map_err(|err| RedDBError::Internal(format!("encode truncate event payload: {err}")))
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
        JsonValue::String("collection_dropped".to_string()),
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
    crate::json::to_vec(&JsonValue::Object(object)).map_err(|err| {
        RedDBError::Internal(format!("encode collection_dropped event payload: {err}"))
    })
}

// ── #297: WHERE filter evaluation ────────────────────────────────────────────

/// Parse a raw SQL WHERE predicate string into an AST `Filter`.
/// Returns `None` on parse error — callers treat that as "pass all rows".
fn parse_where_filter(sql: &str) -> Option<reddb_rql::ast::Filter> {
    reddb_rql::Parser::new(sql)
        .ok()
        .and_then(|mut p| p.parse_filter().ok())
}

/// `true` when `entity` satisfies the subscription's `where_filter`.
/// Always `true` when no filter is configured.
fn entity_passes_where_filter(
    sub: &crate::catalog::SubscriptionDescriptor,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    collection: &str,
) -> bool {
    let Some(sql) = &sub.where_filter else {
        return true;
    };
    let Some(filter) = parse_where_filter(sql) else {
        return true;
    };
    crate::runtime::query_exec::evaluate_entity_filter(entity, &filter, collection, collection)
}

/// `true` when the JSON pre-image satisfies the subscription's `where_filter`.
/// Used for DELETE events where we only have the serialised row snapshot.
/// Always `true` when no filter is configured.
fn json_passes_where_filter(
    sub: &crate::catalog::SubscriptionDescriptor,
    json: &JsonValue,
) -> bool {
    let Some(sql) = &sub.where_filter else {
        return true;
    };
    let Some(filter) = parse_where_filter(sql) else {
        return true;
    };
    eval_filter_against_json(json, &filter)
}

fn eval_filter_against_json(json: &JsonValue, filter: &reddb_rql::ast::Filter) -> bool {
    use reddb_rql::ast::Filter as F;
    match filter {
        F::Compare { field, op, value } => {
            let col = ast_field_col_name(field);
            let json_val = json_object_field(json, col);
            compare_json_to_store_value(json_val, value, *op)
        }
        F::And(a, b) => eval_filter_against_json(json, a) && eval_filter_against_json(json, b),
        F::Or(a, b) => eval_filter_against_json(json, a) || eval_filter_against_json(json, b),
        F::Not(f) => !eval_filter_against_json(json, f),
        F::IsNull(field) => json_object_field(json, ast_field_col_name(field))
            .is_none_or(|jv| matches!(jv, JsonValue::Null)),
        F::IsNotNull(field) => json_object_field(json, ast_field_col_name(field))
            .is_some_and(|jv| !matches!(jv, JsonValue::Null)),
        // CompareFields, CompareExpr, In, Between, Like, StartsWith, EndsWith,
        // Contains — permissive (let the row through).
        _ => true,
    }
}

fn ast_field_col_name(field: &reddb_rql::ast::FieldRef) -> &str {
    use reddb_rql::ast::FieldRef;
    match field {
        FieldRef::TableColumn { column, .. } => column.as_str(),
        FieldRef::NodeProperty { property, .. } => property.as_str(),
        FieldRef::EdgeProperty { property, .. } => property.as_str(),
        FieldRef::NodeId { alias } => alias.as_str(),
    }
}

fn json_object_field<'a>(json: &'a JsonValue, col: &str) -> Option<&'a JsonValue> {
    if let JsonValue::Object(map) = json {
        map.get(col)
    } else {
        None
    }
}

/// Compare a JSON field value against a storage `Value` using `op`.
/// `json` is `None` when the field is absent from the object (treated as Null).
fn compare_json_to_store_value(
    json: Option<&JsonValue>,
    rhs: &Value,
    op: reddb_rql::ast::CompareOp,
) -> bool {
    use reddb_rql::ast::CompareOp;
    use std::cmp::Ordering;

    let lhs: Value = match json {
        None | Some(JsonValue::Null) => Value::Null,
        Some(JsonValue::Bool(b)) => Value::Boolean(*b),
        Some(JsonValue::Integer(n)) => Value::Integer(*n),
        Some(JsonValue::Number(n)) => {
            let n = *n;
            if n.fract() == 0.0 && n >= i64::MIN as f64 && n <= i64::MAX as f64 {
                Value::Integer(n as i64)
            } else {
                Value::Float(n)
            }
        }
        Some(JsonValue::Decimal(n)) => Value::DecimalText(n.clone()),
        Some(JsonValue::String(s)) => Value::text(s.clone()),
        Some(JsonValue::Array(_) | JsonValue::Object(_)) => return false,
    };

    match op {
        CompareOp::Eq => lhs == *rhs,
        CompareOp::Ne => lhs != *rhs,
        _ => {
            fn val_to_f64(v: &Value) -> Option<f64> {
                match v {
                    Value::Integer(i) => Some(*i as f64),
                    Value::UnsignedInteger(u) => Some(*u as f64),
                    Value::Float(f) => Some(*f),
                    _ => None,
                }
            }
            let Some(lf) = val_to_f64(&lhs) else {
                return false;
            };
            let Some(rf) = val_to_f64(rhs) else {
                return false;
            };
            let ord = lf.partial_cmp(&rf).unwrap_or(Ordering::Equal);
            match op {
                CompareOp::Lt => ord == Ordering::Less,
                CompareOp::Le => ord != Ordering::Greater,
                CompareOp::Gt => ord == Ordering::Greater,
                CompareOp::Ge => ord != Ordering::Less,
                _ => false,
            }
        }
    }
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
    object.insert("op".to_string(), JsonValue::String("delete".to_string()));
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
        .map_err(|err| RedDBError::Internal(format!("encode delete event payload: {err}")))
}

#[cfg(test)]
#[path = "mutation_topology_tests.rs"]
mod topology_tests;
