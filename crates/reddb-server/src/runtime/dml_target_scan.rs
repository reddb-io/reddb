//! DML target scan: locate the entity ids a DML statement should
//! mutate.
//!
//! Lifts the "find the rows that match WHERE" loop out of the inline
//! DELETE path into a small testable module. The same Interface will
//! be reused by UPDATE in a follow-up; this commit covers DELETE only.
//!
//! Candidate discovery stays with each scan path. Segment scans apply
//! visibility through the snapshot API; point/index candidates use the
//! table-row resolver before reaching UPDATE or DELETE.

use super::{query_exec, RedDBRuntime};
use crate::api::{RedDBError, RedDBResult};
use crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver;
use crate::storage::unified::entity::EntityKind;
use crate::storage::unified::hash_index::{bounded_integer_range_size, HashCandidates};
use crate::storage::{EntityData, EntityId};
use reddb_rql::ast::{CompareOp, FieldRef, Filter, UpdateTarget};
use reddb_types::{DataType, Value};
use std::ops::RangeInclusive;

pub(super) struct DmlTargetScan<'a> {
    runtime: &'a RedDBRuntime,
    table: &'a str,
    filter: Option<&'a Filter>,
    limit: Option<usize>,
    target: Option<UpdateTarget>,
    delete_exists: Option<&'a super::having_exists::RowExists<'a>>,
    table_row_resolver: TableRowMvccReadResolver,
    live_table_rows: bool,
    declared_table: bool,
    side_values: super::side_values::SideValues,
    stored: super::record_search::StoredRows,
    changes: Option<TransactionChanges>,
}

/// What an open transaction changed itself, for an `UPDATE` that chooses its
/// rows from what is committed now.
///
/// The transaction can have changed or deleted a row as its snapshot shows it,
/// although another client had already stored a newer version. That one is
/// committed too, but for this transaction the row is what it made of it.
struct TransactionChanges {
    /// What the transaction sees without the refresh.
    context: super::impl_core::SnapshotContext,
    rows: std::collections::HashSet<EntityId>,
}

fn dml_filter_can_retry(filter: &Filter) -> bool {
    match filter {
        Filter::Compare { .. }
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_) => true,
        Filter::And(left, right) | Filter::Or(left, right) => {
            dml_filter_can_retry(left) && dml_filter_can_retry(right)
        }
        Filter::Not(inner) => dml_filter_can_retry(inner),
        _ => false,
    }
}

fn integer_range<'a>(filter: &'a Filter, table: &str) -> Option<(&'a str, RangeInclusive<i64>)> {
    fn bound(filter: &Filter) -> Option<(&FieldRef, CompareOp, i64)> {
        let Filter::Compare {
            field,
            op,
            value: Value::Integer(value),
        } = filter
        else {
            return None;
        };
        Some((field, *op, *value))
    }

    let (field, lower, upper) = match filter {
        Filter::Between {
            field,
            low: Value::Integer(lower),
            high: Value::Integer(upper),
        } => (field, *lower, *upper),
        Filter::And(left, right) => {
            let mut lower = bound(left)?;
            let mut upper = bound(right)?;
            if matches!(lower.1, CompareOp::Lt | CompareOp::Le) {
                std::mem::swap(&mut lower, &mut upper);
            }
            if lower.0 != upper.0 {
                return None;
            }
            let start = match lower.1 {
                CompareOp::Gt => lower.2.checked_add(1)?,
                CompareOp::Ge => lower.2,
                _ => return None,
            };
            let end = match upper.1 {
                CompareOp::Lt => upper.2.checked_sub(1)?,
                CompareOp::Le => upper.2,
                _ => return None,
            };
            (lower.0, start, end)
        }
        _ => return None,
    };
    match field {
        FieldRef::TableColumn {
            table: qualifier,
            column,
        } if qualifier.is_empty() || qualifier == table => Some((column, lower..=upper)),
        _ => None,
    }
}

/// The entries of the indexes of the declared table or of the document
/// collection `table` that can match `filter`, or `None` if no index helps.
pub(super) fn index_candidates(
    runtime: &RedDBRuntime,
    table: &str,
    documents: bool,
    filter: &Filter,
) -> RedDBResult<Option<HashCandidates>> {
    let target = if documents {
        UpdateTarget::Documents
    } else {
        UpdateTarget::Rows
    };
    DmlTargetScan::with_update_target(runtime, table, Some(filter), None, target)
        .lookup_index(filter)
}

impl<'a> DmlTargetScan<'a> {
    pub(super) fn new(
        runtime: &'a RedDBRuntime,
        table: &'a str,
        filter: Option<&'a Filter>,
        limit: Option<usize>,
    ) -> Self {
        Self {
            runtime,
            table,
            filter,
            limit,
            target: None,
            delete_exists: None,
            table_row_resolver: TableRowMvccReadResolver::current_statement(),
            live_table_rows: false,
            declared_table: false,
            side_values: Default::default(),
            stored: super::record_search::StoredRows::of(&runtime.db(), table),
            changes: None,
        }
    }

    pub(super) fn with_update_target(
        runtime: &'a RedDBRuntime,
        table: &'a str,
        filter: Option<&'a Filter>,
        limit: Option<usize>,
        target: UpdateTarget,
    ) -> Self {
        Self {
            runtime,
            table,
            filter,
            limit,
            target: Some(target),
            delete_exists: None,
            table_row_resolver: TableRowMvccReadResolver::current_statement(),
            live_table_rows: false,
            declared_table: runtime
                .db()
                .collection_contract_arc(table)
                .is_some_and(|contract| {
                    contract.declared_model == crate::catalog::CollectionModel::TABLE
                }),
            side_values: Default::default(),
            stored: super::record_search::StoredRows::of(&runtime.db(), table),
            changes: None,
        }
    }

    pub(super) fn with_delete_exists(
        mut self,
        plan: Option<&'a super::having_exists::RowExists<'a>>,
    ) -> Self {
        self.delete_exists = plan;
        self
    }

    pub(super) fn with_live_table_rows(mut self) -> Self {
        self.live_table_rows = crate::runtime::impl_core::capture_current_snapshot()
            .is_none_or(|context| context.branch.is_none());
        self
    }

    /// Read the undo journals before scanning. Savepoint rollback can hold a
    /// journal while waiting for the same backing store that a scan holds.
    pub(super) fn with_changes_of_transaction(
        mut self,
        context: super::impl_core::SnapshotContext,
    ) -> Self {
        let rows = self.runtime.rows_changed_by_transaction(
            crate::runtime::impl_core::current_connection_id(),
            self.table,
        );
        self.changes = (!rows.is_empty()).then_some(TransactionChanges { context, rows });
        self
    }

    /// Whether another client stored `entity`, and the open transaction has its
    /// own version of the row or deleted it.
    fn changed_by_transaction(&self, entity: &crate::storage::UnifiedEntity) -> bool {
        let Some(changes) = &self.changes else {
            return false;
        };
        if changes.context.own_xids.contains(&entity.xmin)
            || changes.context.snapshot.sees(entity.xmin, 0)
        {
            return false;
        }
        changes.rows.contains(&entity.logical_id())
    }

    /// Walk the source collection, apply the (compiled) WHERE clause,
    /// and yield the entity ids that match.
    ///
    /// Returns `Err(NotFound)` when the table does not exist —
    /// callers can treat this the same way the inline DELETE path
    /// did.
    pub(super) fn find_target_ids(&self) -> RedDBResult<Vec<EntityId>> {
        let ddl_epoch = self.runtime.ddl_epoch();
        let db = self.runtime.db();
        let store = db.store();
        let manager = store
            .get_collection(self.table)
            .ok_or_else(|| RedDBError::NotFound(self.table.to_string()))?;
        let compiled_filter = self.compiled_filter();
        // An index and the bounds of a segment know only what the point stores.
        let reads_tags = self.target.is_none()
            && self.filter.is_some_and(|filter| {
                super::side_values::SideValues::tags_read_by(self.runtime, self.table, filter)
            });
        // What an index can answer when a row policy asks who the caller is.
        // Every candidate is still tested with the complete filter.
        let session_lookup = self
            .filter
            .and_then(query_exec::before_session_tests)
            .filter(|_| self.delete_exists.is_none());
        let lookup = session_lookup.as_ref().or(self.filter);

        if let Some(ids) = super::retention_sweeper::take_delete_candidates() {
            return self.recheck_index_candidates(&ids, compiled_filter.as_ref());
        }

        // Fast path: WHERE rid = N / WHERE entity_id = N. The resolver maps
        // stable table-row identity to the version visible to this statement.
        // Skip for graph node/edge targets — the table-row resolver only
        // knows TableRow entities, so a graph node whose logical_id == N
        // would be lost and yield zero matches.
        // Never treat a document's user JSON `"id"` field as a physical
        // `EntityId` (B-87): `"id"` may hold a user key that differs from or
        // collides with another document's internal `rid`, or match multiple
        // documents. Document `WHERE id = ...` must go through the normal
        // indexed/scan target selection where body-promoted `"id"` wins over
        // the logical-id fallback (#1363).
        if !matches!(
            self.target,
            Some(UpdateTarget::Nodes) | Some(UpdateTarget::Edges)
        ) {
            if let Some(entity_id) =
                query_exec::extract_entity_id_from_filter(&self.filter.cloned())
            {
                let logical_id = EntityId::new(entity_id);
                let entity = if self.live_table_rows {
                    store.try_get_table_row_by_logical_id(self.table, logical_id)?
                } else {
                    self.table_row_resolver
                        .try_resolve_logical_id(&store, self.table, logical_id)?
                };
                if let Some(entity) = entity {
                    if !self.changed_by_transaction(&entity) {
                        return self.target_ids_from_entities([entity], compiled_filter.as_ref());
                    }
                    // The version of the transaction itself is another one.
                    return self.target_ids_from_versions(logical_id, compiled_filter.as_ref());
                }
                // Non-table-row entities (e.g. vectors) carry their
                // physical id as their identity and are invisible to the
                // table-row logical-id resolver above. Fall back to a
                // direct physical-id lookup so `DELETE FROM <vector>
                // WHERE rid = N` actually targets the vector instead of
                // silently matching nothing.
                if let Some(entity) = store.try_get(self.table, logical_id, usize::MAX)? {
                    if !matches!(entity.kind, EntityKind::TableRow { .. }) {
                        return self.target_ids_from_entities([entity], compiled_filter.as_ref());
                    }
                }
                return Ok(Vec::new());
            }
        }

        let snapshot = crate::runtime::impl_core::capture_current_snapshot();
        let index_store = self.runtime.index_store_ref();
        let generation = index_store.indexed_mutation_generation_for(self.table);
        #[cfg(test)]
        index_store.mutation_test_hook(
            self.table,
            super::index_store::MutationTestPhase::DmlTargetSelectionStarted,
        );
        // DML target discovery may run against a retained snapshot even for an
        // autocommit statement. Current index entries cannot recover old values.
        // Only retry a pure filter outside stored-function work limits if
        // publication raced the lookup. Query deadlines still cover both scans.
        let can_retry = lookup.is_some_and(dml_filter_can_retry)
            && (compiled_filter.is_some()
                || session_lookup
                    .as_ref()
                    .is_some_and(|lookup| self.compile(lookup).is_some())
                || matches!(self.target, Some(UpdateTarget::Documents)))
            && !super::function_budget::stored_function_active();
        let scan_required = reads_tags
            || self.target.is_none() && self.limit.is_some()
            || snapshot
                .as_ref()
                .is_some_and(|ctx| ctx.index_is_behind(self.table))
            || !can_retry
            || !query_exec::runtime_indexes_queryable(self.table, index_store)
            || index_store.indexed_mutation_active_for(self.table)
            || !index_store
                .await_insert_publications(self.table, snapshot.as_ref().map(|ctx| &ctx.snapshot))
            || snapshot
                .as_ref()
                .is_some_and(|ctx| ctx.writer_began_after(self.table));
        if scan_required {
            if self.target.is_none() && can_retry {
                if let (Some(ctx), Some(compiled)) = (snapshot.as_ref(), compiled_filter.as_ref()) {
                    if let Some(id) =
                        self.positive_delete_target(&manager, ctx, compiled, generation, ddl_epoch)?
                    {
                        return Ok(vec![id]);
                    }
                }
            }
        } else {
            if let Some(filter) = lookup {
                #[cfg(test)]
                index_store.mutation_test_hook(
                    self.table,
                    super::index_store::MutationTestPhase::DmlIndexLookupStarted,
                );
                // A table on disk keeps its BTREE indexes paged: a target by
                // such a column is found there before the resident sorted index.
                let candidates = self.lookup_index(filter)?;
                let candidates = match candidates {
                    None if manager.has_backing()
                        && snapshot
                            .as_ref()
                            .is_none_or(|context| context.branch.is_none()) =>
                    {
                        self.try_integer_primary_key_range(filter, manager.count())?
                    }
                    candidates => candidates,
                };
                let candidates = match candidates {
                    None if self.limit.is_none() => {
                        index_store.paged_btree_wide_lookup(self.table, filter)?
                    }
                    candidates => candidates,
                };
                // A miss does not rule out rows that equal a value of another
                // type.
                let candidates = candidates.filter(|ids| {
                    session_lookup.is_none()
                        || !ids.is_empty()
                        || query_exec::hash_miss_answers_filter(
                            &self.runtime.db(),
                            self.table,
                            filter,
                        )
                });
                if let Some(ids) = candidates {
                    let result = self.recheck_index_candidates(&ids, compiled_filter.as_ref());
                    if !index_store.indexed_mutation_active_for(self.table)
                        && generation == index_store.indexed_mutation_generation_for(self.table)
                        && snapshot
                            .as_ref()
                            .is_none_or(|ctx| !ctx.writer_began_after(self.table))
                    {
                        return result;
                    }
                }
            }
        }

        // The indexes alone cannot answer. Together with the versions that the
        // writers of this table closed they can.
        let model = self.listed_model();
        if can_retry
            && !reads_tags
            && self.limit.is_none()
            && !self.live_table_rows
            && model.is_some()
            && query_exec::runtime_indexes_queryable(self.table, index_store)
        {
            if let (Some(context), Some(filter)) = (snapshot.as_ref(), self.filter) {
                let rows = manager.count();
                let candidates =
                    super::closed_rows::candidates(index_store, context, self.table, rows, || {
                        self.lookup_index_for_model(
                            filter,
                            model == Some(crate::catalog::CollectionModel::Document),
                        )
                    });
                if let Some(ids) = candidates {
                    return self.recheck_index_candidates(&ids, compiled_filter.as_ref());
                }
            }
        }

        let mut ids = Vec::new();
        let mut predicate_failure = None;
        if let Some(filter) = self.filter {
            let mut owned_zone_preds = Vec::new();
            if !(reads_tags
                || matches!(self.target, Some(UpdateTarget::Documents))
                || self.target.is_none() && self.limit.is_some())
            {
                query_exec::extract_zone_predicates(filter, &mut owned_zone_preds);
            }
            let zone_preds: Vec<_> = owned_zone_preds
                .iter()
                .map(|(column, value, kind)| {
                    (
                        column.as_str(),
                        match kind {
                            crate::storage::unified::segment::ZoneColPredKind::Eq => {
                                crate::storage::unified::segment::ZoneColPred::Eq(value)
                            }
                            crate::storage::unified::segment::ZoneColPredKind::Gt => {
                                crate::storage::unified::segment::ZoneColPred::Gt(value)
                            }
                            crate::storage::unified::segment::ZoneColPredKind::Gte => {
                                crate::storage::unified::segment::ZoneColPred::Gte(value)
                            }
                            crate::storage::unified::segment::ZoneColPredKind::Lt => {
                                crate::storage::unified::segment::ZoneColPred::Lt(value)
                            }
                            crate::storage::unified::segment::ZoneColPredKind::Lte => {
                                crate::storage::unified::segment::ZoneColPred::Lte(value)
                            }
                        },
                    )
                })
                .collect();

            let mut visit = |entity: &crate::storage::UnifiedEntity| {
                #[cfg(test)]
                self.runtime.index_store_ref().mutation_test_hook(
                    self.table,
                    super::index_store::MutationTestPhase::DmlTargetScanCandidate,
                );
                if let Err(error) = super::query_budget::charge(1) {
                    predicate_failure = Some(error);
                    return false;
                }
                if self.candidate_visible(snapshot.as_ref(), entity)
                    && self.matches_update_target(entity)
                {
                    match self.matches_filter(entity, compiled_filter.as_ref()) {
                        Ok(true) => {
                            ids.push(entity.id);
                            if self.limit.map(|limit| ids.len() >= limit).unwrap_or(false) {
                                return false;
                            }
                        }
                        Ok(false) => {}
                        Err(error) => {
                            predicate_failure = Some(error);
                            return false;
                        }
                    }
                }
                true
            };
            if manager.has_backing() {
                manager.try_for_each_entity(usize::MAX, &mut visit)?;
            } else {
                manager.for_each_entity_zoned_with_stats(&zone_preds, visit);
            }
        } else {
            manager.try_for_each_entity(usize::MAX, |entity| {
                #[cfg(test)]
                self.runtime.index_store_ref().mutation_test_hook(
                    self.table,
                    super::index_store::MutationTestPhase::DmlTargetScanCandidate,
                );
                if let Err(error) = super::query_budget::charge(1) {
                    predicate_failure = Some(error);
                    return false;
                }
                if self.candidate_visible(snapshot.as_ref(), entity)
                    && self.matches_update_target(entity)
                {
                    ids.push(entity.id);
                    if self.limit.map(|limit| ids.len() >= limit).unwrap_or(false) {
                        return false;
                    }
                }
                true
            })?;
        }

        match predicate_failure {
            Some(error) => Err(error),
            None => Ok(ids),
        }
    }

    /// DELETE holds the collection topology read guard. While another writer
    /// publishes, the index can omit an old version, so it can never prove
    /// absence. A single original row, still live and visible to this exact
    /// statement, exhausts an equality on a declared unique primary key.
    fn positive_delete_target(
        &self,
        manager: &crate::storage::SegmentManager,
        ctx: &super::impl_core::SnapshotContext,
        compiled: &query_exec::CompiledEntityFilter,
        generation: u64,
        ddl_epoch: u64,
    ) -> RedDBResult<Option<EntityId>> {
        let Some(Filter::Compare {
            field: FieldRef::TableColumn { table, column },
            op: CompareOp::Eq,
            value: Value::Integer(key) | Value::BigInt(key),
        }) = self.filter
        else {
            return Ok(None);
        };
        if (!table.is_empty() && table != self.table)
            || self.limit.is_some()
            || self.delete_exists.is_some()
            || ctx.branch.is_some()
            || ctx.serializable_reader.is_some()
            || !ctx.own_xids.is_empty()
            || (ctx.requires_index_fallback && !ctx.hidden_writers_only)
            || self.runtime.current_xid().is_some()
        {
            return Ok(None);
        }
        let db = self.runtime.db();
        let Some(contract) = db.collection_contract_arc(self.table) else {
            return Ok(None);
        };
        if contract.origin != reddb_engine::catalog::ContractOrigin::Explicit
            || contract.version != 1
            || contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.default_ttl_ms.is_some()
            || !contract.table_def.as_ref().is_some_and(|def| {
                def.primary_key.as_slice() == [column.as_str()]
                    && def.columns.iter().any(|field| {
                        field.name == *column
                            && matches!(field.data_type, DataType::Integer | DataType::BigInt)
                    })
            })
            || db.collection_has_timed_visibility(self.table)
            || self.runtime.vcs_is_versioned(self.table)?
        {
            return Ok(None);
        }

        let indexes = self.runtime.index_store_ref();
        let topology = indexes.hash.topology_generation();
        let stable = || {
            indexes.indexed_mutation_generation_for(self.table) == generation
                && indexes.hash.topology_generation() == topology
                && self.runtime.ddl_epoch() == ddl_epoch
                && query_exec::runtime_indexes_queryable(self.table, indexes)
                && !indexes.has_pending_insert_publications(self.table)
        };
        let Some(index) = indexes.find_hash_index_for_column(self.table, column) else {
            return Ok(None);
        };
        if !index.unique
            || !index.is_hash()
            || index.name.strip_prefix("__pk_idx_") != Some(self.table)
            || !stable()
        {
            return Ok(None);
        }
        #[cfg(test)]
        indexes.mutation_test_hook(
            self.table,
            super::index_store::MutationTestPhase::DmlIndexLookupStarted,
        );
        let candidates = indexes
            .hash_lookup(self.table, &index.name, &key.to_le_bytes())
            .map_err(RedDBError::Internal)?;
        let [id] = &*candidates else {
            return Ok(None);
        };
        let Some(entity) = manager.try_get(*id, usize::MAX)? else {
            return Ok(None);
        };
        if !matches!(entity.kind, EntityKind::TableRow { .. })
            || !matches!(entity.data.as_row().and_then(|row| row.get_field(column)),
                Some(Value::Integer(actual) | Value::BigInt(actual)) if actual == key)
            || entity.logical_id() != *id
            || entity.xmax != 0
            || entity.branch_version().is_some()
            || !self.candidate_visible(Some(ctx), &entity)
            || !self.matches_filter(&entity, Some(compiled))?
            || !stable()
        {
            return Ok(None);
        }
        super::query_budget::charge(1)?;
        Ok(Some(*id))
    }

    /// Accept positive evidence for one row of a primary-key equality. A peer
    /// can be replacing index entries, so a miss is never an answer here.
    pub(super) fn indexed_point_update_target(&self) -> RedDBResult<Option<EntityId>> {
        let Some(filter) = self.filter else {
            return Ok(None);
        };
        if !query_exec::runtime_indexes_queryable(self.table, self.runtime.index_store_ref()) {
            return Ok(None);
        }
        let Some(candidates) = self.lookup_index(filter)? else {
            return Ok(None);
        };
        let ids = self.recheck_index_candidates(&candidates, self.compiled_filter().as_ref())?;
        Ok(match ids.as_slice() {
            [id] => Some(*id),
            _ => None,
        })
    }

    fn lookup_index(
        &self,
        filter: &Filter,
    ) -> RedDBResult<Option<crate::storage::unified::hash_index::HashCandidates>> {
        self.lookup_index_for_model(filter, matches!(self.target, Some(UpdateTarget::Documents)))
    }

    fn lookup_index_for_model(
        &self,
        filter: &Filter,
        documents: bool,
    ) -> RedDBResult<Option<HashCandidates>> {
        let index_store = self.runtime.index_store_ref();
        let db = self.runtime.db();
        if let Some(found) =
            query_exec::find_equality_index(&db, filter, self.table, index_store, documents)
        {
            // `(grp, day)` of a BTREE names a part of the rows of `grp`.
            if index_store.paged_btree_narrows(self.table, filter, &found.index.columns) {
                if let Some(ids) = index_store.paged_btree_lookup(self.table, filter)? {
                    return Ok(Some(ids));
                }
            }
            return found.rows(self.table, index_store).map(Some);
        }
        if matches!(filter, Filter::In { .. }) {
            if let Some(ids) = query_exec::try_hash_eq_lookup(&db, filter, self.table, index_store)?
            {
                return Ok(Some(ids));
            }
        }
        if documents {
            if let Some(ids) = index_store.paged_btree_lookup(self.table, filter)? {
                return Ok(Some(ids));
            }
            if let Some(ids) =
                query_exec::try_sorted_index_lookup(filter, self.table, index_store, None)?
            {
                return Ok(Some(ids));
            }
            // Documents in a collection that is not declared as one.
            if let Some(ids) = self.document_numeric_hash_eq_lookup(filter, index_store)? {
                return Ok(Some(ids));
            }
            return Ok(None);
        }
        if let Some(ids) = index_store.paged_btree_lookup(self.table, filter)? {
            return Ok(Some(ids));
        }
        if let Some(ids) = self.hash_in_lookup(filter, index_store)? {
            return Ok(Some(ids));
        }
        query_exec::try_sorted_index_lookup(filter, self.table, index_store, None)
    }

    /// `column IN (...)`, alone or as one of the conditions of an `AND`, through
    /// a HASH index on disk. Only when every value has the declared type of the
    /// column: then a key without an entry means that no row has it.
    fn hash_in_lookup(
        &self,
        filter: &Filter,
        index_store: &super::index_store::IndexStore,
    ) -> RedDBResult<Option<HashCandidates>> {
        let (column, values) = match filter {
            Filter::And(left, right) => {
                return match self.hash_in_lookup(left, index_store)? {
                    Some(ids) => Ok(Some(ids)),
                    None => self.hash_in_lookup(right, index_store),
                };
            }
            Filter::In {
                field: FieldRef::TableColumn { column, .. },
                values,
            } => (column, values),
            _ => return Ok(None),
        };
        let Some(index) = index_store.find_hash_index_for_column(self.table, column) else {
            return Ok(None);
        };
        let db = self.runtime.db();
        // The same bound as SELECT: with more keys the walk costs less.
        let keys_max = db
            .store()
            .get_collection(self.table)
            .map_or(0, |manager| manager.count() / 32)
            .max(128);
        if values.len() > keys_max
            || !query_exec::hash_in_miss_answers_filter(&db, self.table, filter)
        {
            return Ok(None);
        }
        let mut ids: Vec<EntityId> = query_exec::hash_in_lookup_by_key(
            self.table,
            &index.hash_lookup_name(),
            values,
            query_exec::ColumnHolds::ItsType,
            index_store,
        )?
        .to_vec();
        // A row whose key changed can be listed under both keys.
        ids.sort_unstable();
        ids.dedup();
        Ok(Some(ids.into()))
    }

    fn document_numeric_hash_eq_lookup(
        &self,
        filter: &Filter,
        index_store: &super::index_store::IndexStore,
    ) -> RedDBResult<Option<HashCandidates>> {
        if let Filter::And(left, right) = filter {
            return match self.document_numeric_hash_eq_lookup(left, index_store)? {
                Some(ids) => Ok(Some(ids)),
                None => self.document_numeric_hash_eq_lookup(right, index_store),
            };
        }
        let Some((column, value)) = extract_document_numeric_eq(filter) else {
            return Ok(None);
        };
        let Some(index) = index_store.find_hash_index_for_column(self.table, column) else {
            return Ok(None);
        };
        let holds = query_exec::ColumnHolds::in_document(column);
        if query_exec::EqualKeys::of(holds, value).is_none() {
            return Ok(None);
        }
        let mut ids = query_exec::hash_in_lookup_by_key(
            self.table,
            &index.hash_lookup_name(),
            std::slice::from_ref(value),
            holds,
            index_store,
        )?
        .to_vec();
        ids.sort_unstable();
        ids.dedup();
        Ok(Some(ids.into()))
    }

    /// The model of the collection if the target is all its rows or all its
    /// documents, and the writers list the versions of them that they close.
    fn listed_model(&self) -> Option<crate::catalog::CollectionModel> {
        use crate::catalog::CollectionModel;
        let model = if self.declared_table {
            CollectionModel::TABLE
        } else {
            let db = self.runtime.db();
            db.collection_contract_arc(self.table)?.declared_model
        };
        let whole = match self.target {
            None => true,
            Some(UpdateTarget::Rows) => model == CollectionModel::TABLE,
            Some(UpdateTarget::Documents) => model == CollectionModel::Document,
            Some(_) => false,
        };
        (whole && super::closed_rows::lists_versions_of(model)).then_some(model)
    }

    fn try_integer_primary_key_range(
        &self,
        filter: &Filter,
        row_count: usize,
    ) -> RedDBResult<Option<HashCandidates>> {
        if !matches!(self.target, Some(UpdateTarget::Rows))
            || !self.declared_table
            || self.limit.is_some()
            || self.runtime.current_xid().is_some()
        {
            return Ok(None);
        }
        let Some((column, keys)) = integer_range(filter, self.table) else {
            return Ok(None);
        };
        // Prefer the sequential walk for small tables and broad ranges.
        let Some(key_count) =
            bounded_integer_range_size(&keys).filter(|count| *count <= row_count / 32)
        else {
            return Ok(None);
        };
        let db = self.runtime.db();
        let Some(contract) = db.collection_contract_arc(self.table) else {
            return Ok(None);
        };
        // Declared columns are normalized to their types on writes. ALTER can
        // change the catalog without rewriting old rows.
        if contract.origin != reddb_engine::catalog::ContractOrigin::Explicit
            || contract.version != 1
            || !contract.table_def.as_ref().is_some_and(|table| {
                table.primary_key == [column]
                    && table
                        .columns
                        .iter()
                        .any(|field| field.name == column && field.data_type == DataType::Integer)
            })
        {
            return Ok(None);
        }
        let index_store = self.runtime.index_store_ref();
        let Some(index) = index_store.find_hash_index_for_column(self.table, column) else {
            return Ok(None);
        };
        let index_name = index.hash_lookup_name();
        if !index_store.hash.is_paged(self.table, &index_name) {
            return Ok(None);
        }
        super::query_budget::charge(key_count as u64)?;
        index_store
            .hash
            .lookup_paged_integer_range(self.table, &index_name, keys)
            .map_err(|error| RedDBError::Internal(error.to_string()))
    }

    pub(super) fn row_snapshots(
        &self,
        entity_ids: &[EntityId],
    ) -> RedDBResult<Vec<Vec<(String, Value)>>> {
        if entity_ids.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.runtime.db();
        let store = db.store();
        let Some(manager) = store.get_collection(self.table) else {
            return Ok(Vec::new());
        };
        Ok(manager
            .try_get_many(entity_ids, usize::MAX)?
            .into_iter()
            .flatten()
            .filter_map(|entity| entity_row_snapshot(&self.stored.read_owned(entity)))
            .collect())
    }

    fn compiled_filter(&self) -> Option<query_exec::CompiledEntityFilter> {
        self.compile(self.filter?)
    }

    /// `None` when a part of `filter` needs the general evaluator.
    fn compile(&self, filter: &Filter) -> Option<query_exec::CompiledEntityFilter> {
        let db = self.runtime.db();
        let store = db.store();
        let manager = store.get_collection(self.table)?;
        let compiled = match manager.column_schema() {
            Some(schema) => query_exec::CompiledEntityFilter::compile_with_schema(
                filter, self.table, self.table, &schema,
            ),
            None => query_exec::CompiledEntityFilter::compile(filter, self.table, self.table),
        };
        (!compiled.has_fallback()).then_some(compiled)
    }

    fn recheck_index_candidates(
        &self,
        entity_ids: &[EntityId],
        compiled_filter: Option<&query_exec::CompiledEntityFilter>,
    ) -> RedDBResult<Vec<EntityId>> {
        let db = self.runtime.db();
        let store = db.store();
        let Some(manager) = store.get_collection(self.table) else {
            return Ok(Vec::new());
        };
        let mut ids = Vec::with_capacity(entity_ids.len());
        let mut visit = |entity: crate::storage::UnifiedEntity| -> RedDBResult<bool> {
            super::query_budget::charge(1)?;
            if self.visible_candidate(&entity)
                && self.matches_update_target(&entity)
                && self.matches_filter(&entity, compiled_filter)?
            {
                ids.push(entity.id);
                if self.limit.is_some_and(|limit| ids.len() >= limit) {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        if manager.has_backing() {
            // Decode only the current candidate, including when LIMIT stops
            // before a later unreadable row. The callback owns no manager lock.
            for id in entity_ids {
                if let Some(entity) = manager.try_get(*id, usize::MAX)? {
                    if !visit(entity)? {
                        break;
                    }
                }
            }
        } else {
            // Retain the resident batched-fetch fast path, with a bounded
            // number of row copies at a time.
            'batches: for batch in entity_ids.chunks(1024) {
                for entity in manager.get_many(batch).into_iter().flatten() {
                    if !visit(entity)? {
                        break 'batches;
                    }
                }
            }
        }
        Ok(ids)
    }

    /// Like `target_ids_from_entities`, for every version of one row.
    fn target_ids_from_versions(
        &self,
        row: EntityId,
        compiled_filter: Option<&query_exec::CompiledEntityFilter>,
    ) -> RedDBResult<Vec<EntityId>> {
        let mut versions = Vec::new();
        self.runtime.db().store().try_for_each_version_of_rows(
            self.table,
            |other| other == row,
            |version| {
                versions.push(version.clone());
                true
            },
        )?;
        self.target_ids_from_entities(versions, compiled_filter)
    }

    fn target_ids_from_entities<I>(
        &self,
        entities: I,
        compiled_filter: Option<&query_exec::CompiledEntityFilter>,
    ) -> RedDBResult<Vec<EntityId>>
    where
        I: IntoIterator<Item = crate::storage::UnifiedEntity>,
    {
        let mut ids = Vec::new();
        for entity in entities {
            super::query_budget::charge(1)?;
            if self.visible_candidate(&entity)
                && self.matches_update_target(&entity)
                && self.matches_filter(&entity, compiled_filter)?
            {
                ids.push(entity.id);
            }
        }
        Ok(ids)
    }

    fn visible_candidate(&self, entity: &crate::storage::UnifiedEntity) -> bool {
        // Moderation visibility gate (#1274): quarantine-pending and
        // rejected-tombstone rows are excluded from DML targeting too, so
        // an UPDATE/DELETE without an explicit moderation override never
        // re-touches a hidden row. The resolver path below routes through
        // `entity_visible_under_current_snapshot`, which already applies
        // the same check; the `live_table_rows` fast path bypasses that
        // helper, so it must apply the marker check here.
        if crate::runtime::ai::moderation::entity_moderation_hidden(entity) {
            return false;
        }
        if self.changed_by_transaction(entity) {
            return false;
        }
        if matches!(entity.kind, EntityKind::TableRow { .. }) {
            if self.live_table_rows {
                return entity.xmax == 0;
            }
            return self.table_row_resolver.resolve_candidate(entity).is_some();
        }
        crate::runtime::impl_core::entity_visible_under_current_snapshot(entity)
    }

    /// DML-target visibility is kind-conditional, which the uniform
    /// `scan_*` API cannot express (issue #2137 review): under
    /// `live_table_rows` (the RMW UPDATE path) table rows are targeted at
    /// their tip version (`xmax == 0`, including rows whose inserting
    /// transaction has not committed — the lock wants the latest physical
    /// version), while every other entity kind keeps the full snapshot
    /// check. The moderation gate applies to all kinds (#1274).
    fn candidate_visible(
        &self,
        snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
        entity: &crate::storage::UnifiedEntity,
    ) -> bool {
        if crate::runtime::ai::moderation::entity_moderation_hidden(entity)
            || self.changed_by_transaction(entity)
        {
            return false;
        }
        if self.live_table_rows && matches!(entity.kind, EntityKind::TableRow { .. }) {
            return entity.xmax == 0;
        }
        match snapshot {
            Some(ctx) => crate::runtime::mvcc::entity_visible_with_context(Some(ctx), entity),
            None => entity.xmax == 0,
        }
    }

    fn matches_update_target(&self, entity: &crate::storage::UnifiedEntity) -> bool {
        let Some(target) = self.target else {
            return true;
        };
        match target {
            // A declared SQL table may contain JSON/BLOB columns or columns
            // named key/value. Their payload shape does not change its model.
            UpdateTarget::Rows if self.declared_table => {
                matches!(entity.kind, EntityKind::TableRow { .. })
            }
            UpdateTarget::Rows => matches!(row_item_kind(entity), Some(RowItemKind::Row)),
            UpdateTarget::Documents => matches!(row_item_kind(entity), Some(RowItemKind::Document)),
            UpdateTarget::Kv => matches!(row_item_kind(entity), Some(RowItemKind::Kv)),
            UpdateTarget::Nodes => {
                matches!(
                    (&entity.kind, &entity.data),
                    (
                        crate::storage::EntityKind::GraphNode(_),
                        crate::storage::EntityData::Node(_)
                    )
                )
            }
            UpdateTarget::Edges => {
                matches!(
                    (&entity.kind, &entity.data),
                    (
                        crate::storage::EntityKind::GraphEdge(_),
                        crate::storage::EntityData::Edge(_)
                    )
                )
            }
        }
    }

    /// Whether the condition of this scan holds for one row.
    pub(super) fn row_matches(&self, entity: &crate::storage::UnifiedEntity) -> RedDBResult<bool> {
        self.matches_filter(entity, self.compiled_filter().as_ref())
    }

    fn matches_filter(
        &self,
        entity: &crate::storage::UnifiedEntity,
        compiled_filter: Option<&query_exec::CompiledEntityFilter>,
    ) -> RedDBResult<bool> {
        let row = self.stored.read(entity);
        let entity = row.as_ref();
        if let (Some(filter), Some(plan)) = (self.filter, self.delete_exists) {
            return super::having_exists::DeletePredicate {
                filter,
                exists: Some(plan),
                side_values: &self.side_values,
            }
            .matches(self.runtime, self.table, entity);
        }
        let complete;
        let entity = match self.filter {
            Some(filter) => {
                complete =
                    self.side_values
                        .complete(self.runtime, self.table, filter, None, entity)?;
                complete.as_ref()
            }
            None => entity,
        };
        match (self.filter, compiled_filter) {
            (_, Some(compiled)) => compiled
                .try_evaluate(entity)?
                .try_resolve_with_fallback(|| {
                    query_exec::evaluate_entity_filter_result_with_db(
                        Some(self.runtime.db().as_ref()),
                        entity,
                        self.filter.expect("compiled target has a source filter"),
                        self.table,
                        self.table,
                    )
                }),
            (Some(filter), None) => query_exec::evaluate_entity_filter_result_with_db(
                Some(self.runtime.db().as_ref()),
                entity,
                filter,
                self.table,
                self.table,
            ),
            (None, None) => Ok(true),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowItemKind {
    Row,
    Document,
    Kv,
}

fn row_item_kind(entity: &crate::storage::UnifiedEntity) -> Option<RowItemKind> {
    let row = entity.data.as_row()?;
    if row.has_kv_shape() {
        return Some(RowItemKind::Kv);
    }
    let is_document = row
        .named
        .as_ref()
        .is_some_and(|named| named.values().any(row_value_is_documentish))
        || row.columns.iter().any(row_value_is_documentish);
    if is_document {
        Some(RowItemKind::Document)
    } else {
        Some(RowItemKind::Row)
    }
}

fn row_value_is_documentish(value: &Value) -> bool {
    matches!(value, Value::Json(_) | Value::Blob(_))
}

fn text_parses_finite_number(s: &str) -> bool {
    let trimmed = s.trim();
    !trimmed.is_empty() && trimmed.parse::<f64>().is_ok_and(f64::is_finite)
}

fn extract_document_numeric_eq(filter: &Filter) -> Option<(&str, &Value)> {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        } if matches!(
            value,
            Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_) | Value::Float(_)
        ) || matches!(value, Value::Text(s) if text_parses_finite_number(s)) =>
        {
            Some((column.as_str(), value))
        }
        Filter::And(left, right) => {
            extract_document_numeric_eq(left).or_else(|| extract_document_numeric_eq(right))
        }
        _ => None,
    }
}

fn entity_row_snapshot(entity: &crate::storage::UnifiedEntity) -> Option<Vec<(String, Value)>> {
    match &entity.data {
        EntityData::Row(row) => {
            let mut snapshot = crate::application::ports::entity_row_fields_snapshot(entity);
            if snapshot.is_empty() {
                return None;
            }
            // A column of that name keeps its own value.
            let tenant = match row.get_field("tenant") {
                Some(own) => own,
                None => row.get_field("tenant_id").unwrap_or(&Value::Null),
            }
            .clone();
            let kind = match row_item_kind(entity) {
                Some(RowItemKind::Kv) => "kv",
                Some(RowItemKind::Document) => "document",
                _ => "row",
            };
            snapshot.extend([
                (
                    "rid".to_string(),
                    Value::UnsignedInteger(entity.logical_id().raw()),
                ),
                (
                    "collection".to_string(),
                    Value::text(entity.kind.collection().to_string()),
                ),
                ("kind".to_string(), Value::text(kind.to_string())),
                ("tenant".to_string(), tenant),
                (
                    "created_at".to_string(),
                    Value::UnsignedInteger(entity.created_at),
                ),
                (
                    "updated_at".to_string(),
                    Value::UnsignedInteger(entity.updated_at),
                ),
            ]);
            Some(snapshot)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::runtime::index_store::MutationTestPhase;
    use crate::runtime::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn exec(rt: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
        rt.execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql} failed: {err:?}"))
    }

    fn u64_field(record: &crate::storage::query::unified::UnifiedRecord, field: &str) -> u64 {
        match record.get(field) {
            Some(Value::UnsignedInteger(v)) => *v,
            Some(Value::Integer(v)) => u64::try_from(*v).expect("non-negative i64"),
            other => panic!("expected u64 {field}, got {other:?} in {record:?}"),
        }
    }

    fn i64_field(record: &crate::storage::query::unified::UnifiedRecord, field: &str) -> i64 {
        match record.get(field) {
            Some(Value::Integer(v)) => *v,
            Some(Value::UnsignedInteger(v)) => i64::try_from(*v).expect("fits i64"),
            other => panic!("expected i64 {field}, got {other:?} in {record:?}"),
        }
    }

    fn count_target_visits(
        rt: &RedDBRuntime,
        collection: &'static str,
    ) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let probes = Arc::new(AtomicUsize::new(0));
        let visits = Arc::new(AtomicUsize::new(0));
        let (lookups, scans) = (probes.clone(), visits.clone());
        *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |table, phase| {
            if table == collection {
                match phase {
                    MutationTestPhase::DmlIndexLookupStarted => &lookups,
                    MutationTestPhase::DmlTargetScanCandidate => &scans,
                    _ => return,
                }
                .fetch_add(1, Ordering::Relaxed);
            }
        }));
        (probes, visits)
    }

    #[test]
    fn checking_a_row_does_not_wait_for_a_savepoint_undo_journal() {
        use crate::runtime::impl_core::{current_connection_id, SnapshotContext};
        use crate::runtime::mvcc_lifecycle::ReplacedVersion;
        use crate::storage::{EntityId, UnifiedEntity};
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let context = SnapshotContext {
            snapshot: rt.current_snapshot(),
            manager: rt.snapshot_manager(),
            branch: None,
            own_xids: Default::default(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        };
        let mut row = UnifiedEntity::table_row(EntityId::new(1), "items", 1, Vec::new());
        row.set_xmin(context.snapshot.xid + 1);
        rt.record_pending_versioned_update(
            current_connection_id(),
            "items",
            row.id,
            EntityId::new(2),
            row.xmin + 1,
            0,
            ReplacedVersion::of(&row, None),
        );
        let mut deleted = UnifiedEntity::table_row(EntityId::new(3), "items", 3, Vec::new());
        deleted.set_xmin(row.xmin);
        rt.record_pending_tombstone(
            current_connection_id(),
            "items",
            deleted.id,
            deleted.xmin + 1,
            0,
            None,
            ReplacedVersion::of(&deleted, None),
        );
        let mut untouched = UnifiedEntity::table_row(EntityId::new(4), "items", 4, Vec::new());
        untouched.set_xmin(row.xmin);
        let scan = super::DmlTargetScan::new(&rt, "items", None, None)
            .with_changes_of_transaction(context);
        std::thread::scope(|scope| {
            let (locked, ready) = channel();
            let (release, done) = channel();
            let runtime = &rt;
            let undo = scope.spawn(move || {
                let _updates = runtime
                    .inner
                    .pending_versioned_updates
                    .try_write()
                    .expect("scan released update journal");
                let _deletes = runtime
                    .inner
                    .pending_tombstones
                    .try_write()
                    .expect("scan released delete journal");
                locked.send(()).expect("scan waits for journals");
                done.recv_timeout(Duration::from_secs(5))
            });
            ready
                .recv_timeout(Duration::from_secs(5))
                .expect("undo holds both journals");
            let changed = [
                scan.changed_by_transaction(&row),
                scan.changed_by_transaction(&deleted),
                scan.changed_by_transaction(&untouched),
            ];
            let _ = release.send(());
            undo.join()
                .expect("undo")
                .expect("row check waited for undo");
            assert_eq!(changed, [true, true, false]);
        });
    }

    #[test]
    fn b125_disjoint_deletes_use_positive_pk_and_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("deletes.rdb"));
        {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            exec(&rt, "CREATE TABLE pk_probe (id INT PRIMARY KEY, v INT)");
            let rows = (1..=1792)
                .map(|i| format!("({i},{i})"))
                .collect::<Vec<_>>()
                .join(",");
            exec(&rt, &format!("INSERT INTO pk_probe (id,v) VALUES {rows}"));
            let (probes, visits) = count_target_visits(&rt, "pk_probe");
            // Pin the publication window without relying on scheduling. A
            // single stable hit inside this window used to decode every row.
            let peer = rt.index_store_ref().begin_indexed_mutation("pk_probe");
            assert_eq!(
                exec(&rt, "DELETE FROM pk_probe WHERE id = 1").affected_rows,
                1
            );
            assert_eq!(probes.load(Ordering::Relaxed), 1);
            assert_eq!(visits.load(Ordering::Relaxed), 0);
            let start = std::sync::Barrier::new(4);
            std::thread::scope(|scope| {
                for worker in 0..4 {
                    let (rt, start) = (&rt, &start);
                    scope.spawn(move || {
                        crate::runtime::execution_context::set_current_connection_id(10 + worker);
                        start.wait();
                        for id in (2 + worker..=17).step_by(4) {
                            let sql = format!("DELETE FROM pk_probe WHERE id = {id}");
                            assert_eq!(exec(rt, &sql).affected_rows, 1);
                        }
                    });
                }
            });
            drop(peer);
            *rt.index_store_ref().mutation_hook.lock() = None;
            rt.checkpoint().unwrap();
            rt.graceful_shutdown(true).unwrap();
        }
        let rt = RedDBRuntime::with_options(options).unwrap();
        let rows = exec(&rt, "SELECT id FROM pk_probe ORDER BY id")
            .result
            .records;
        assert_eq!(rows.len(), 1792 - 17);
        for (id, row) in (18..=1792).zip(rows.iter()) {
            assert_eq!(i64_field(row, "id"), id);
        }
        rt.graceful_shutdown(true).unwrap();
    }

    #[test]
    fn b125_miss_or_publication_change_scans_before_delete() {
        let rt = Arc::new(RedDBRuntime::in_memory().unwrap());
        exec(&rt, "CREATE TABLE pk_probe (id INT PRIMARY KEY, v INT)");
        exec(
            &rt,
            "INSERT INTO pk_probe (id,v) VALUES (1,10),(3,30),(5,50)",
        );
        let _peer = rt.index_store_ref().begin_indexed_mutation("pk_probe");
        let (probes, visits) = count_target_visits(&rt, "pk_probe");
        assert_eq!(
            exec(&rt, "DELETE FROM pk_probe WHERE id = 2").affected_rows,
            0
        );
        assert_eq!(probes.load(Ordering::Relaxed), 1);
        assert!(visits.load(Ordering::Relaxed) > 0);
        for (id, ddl) in [(1, false), (3, true)] {
            let weak = Arc::downgrade(&rt);
            let scans = visits.clone();
            let lookups = probes.clone();
            visits.store(0, Ordering::Relaxed);
            probes.store(0, Ordering::Relaxed);
            *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |table, phase| {
                if table != "pk_probe" {
                    return;
                }
                if phase == MutationTestPhase::DmlIndexLookupStarted {
                    lookups.fetch_add(1, Ordering::Relaxed);
                    let rt = weak.upgrade().unwrap();
                    if ddl {
                        rt.invalidate_plan_cache();
                    } else {
                        drop(rt.index_store_ref().begin_indexed_mutation(table));
                    }
                } else if phase == MutationTestPhase::DmlTargetScanCandidate {
                    scans.fetch_add(1, Ordering::Relaxed);
                }
            }));
            let result = exec(&rt, &format!("DELETE FROM pk_probe WHERE id = {id}"));
            assert_eq!(result.affected_rows, 1);
            assert_eq!(probes.load(Ordering::Relaxed), 1);
            assert!(visits.load(Ordering::Relaxed) > 0);
        }
    }

    #[test]
    fn b125_reused_key_and_invisible_insert_preserve_delete_snapshot() {
        use crate::runtime::statement_frame::{StatementExecutionFrame, StatementIdentity};
        let rt = RedDBRuntime::in_memory().unwrap();
        exec(&rt, "CREATE TABLE pk_probe (id INT PRIMARY KEY, v INT)");
        exec(&rt, "INSERT INTO pk_probe (id,v) VALUES (1,10),(3,30)");
        let sql = "DELETE FROM pk_probe WHERE id = 1";
        let reddb_rql::ast::QueryExpr::Delete(query) = reddb_rql::parse(sql).unwrap().query else {
            panic!("DELETE")
        };
        let filter = reddb_rql::sql_lowering::effective_delete_filter(&query).unwrap();
        let targets = || {
            let topology = rt.index_store_ref().collection_topology_lock("pk_probe");
            let _held = topology.read();
            super::DmlTargetScan::new(&rt, "pk_probe", Some(&filter), None)
                .find_target_ids()
                .unwrap()
        };
        let frame = StatementExecutionFrame::build(&rt, StatementIdentity::Text(sql)).unwrap();
        let original = {
            let _guards = frame.install(&rt);
            targets()
        };
        assert_eq!(original.len(), 1);
        exec(&rt, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        assert_eq!(
            i64_field(
                &exec(&rt, "SELECT v FROM pk_probe WHERE id = 1")
                    .result
                    .records[0],
                "v"
            ),
            10
        );
        std::thread::scope(|scope| {
            scope.spawn(|| {
                crate::runtime::execution_context::set_current_connection_id(22);
                assert_eq!(exec(&rt, sql).affected_rows, 1);
                exec(&rt, "INSERT INTO pk_probe (id,v) VALUES (1,100),(2,200)");
            });
        });
        let (probes, visits) = count_target_visits(&rt, "pk_probe");
        let listed = crate::runtime::closed_rows::LISTED_READS.get();
        let rr = StatementExecutionFrame::build(&rt, StatementIdentity::Text(sql)).unwrap();
        {
            let _guards = rr.install(&rt);
            assert_eq!(targets(), original);
        }
        assert_eq!(
            exec(&rt, "DELETE FROM pk_probe WHERE id = 2").affected_rows,
            0
        );
        assert_eq!(
            exec(&rt, "DELETE FROM pk_probe WHERE id = 3").affected_rows,
            1
        );
        // The index alone does not have the old row 1. With the list of closed
        // versions it does, and nobody reads the table.
        assert_eq!(probes.load(Ordering::Relaxed), 0);
        assert_eq!(visits.load(Ordering::Relaxed), 0);
        assert!(crate::runtime::closed_rows::LISTED_READS.get() >= listed + 3);
        exec(&rt, "ROLLBACK");
        // The older autocommit frame is eligible to probe, but the current
        // index cannot substitute a new incarnation for its old target.
        {
            let _peer = rt.index_store_ref().begin_indexed_mutation("pk_probe");
            let _guards = frame.install(&rt);
            visits.store(0, Ordering::Relaxed);
            assert_eq!(targets(), original);
            assert_eq!(probes.load(Ordering::Relaxed), 1);
            assert!(visits.load(Ordering::Relaxed) > 0);
        }
        let rows = exec(&rt, "SELECT v FROM pk_probe ORDER BY id")
            .result
            .records;
        assert_eq!(
            rows.iter()
                .map(|row| i64_field(row, "v"))
                .collect::<Vec<_>>(),
            [100, 200, 30]
        );
    }

    fn document_counters() -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        exec(&rt, "CREATE DOCUMENT counters");
        exec(&rt, "CREATE INDEX counters_id ON counters USING HASH (id)");
        exec(
            &rt,
            r#"INSERT INTO counters DOCUMENT VALUES
            ({"id":700,"slot":1,"n":10}), ({"id":700,"slot":2,"n":20}),
            ({"id":800,"slot":3,"n":30}), ({"id":900,"slot":4,"n":40})"#,
        );
        rt
    }

    fn document_values(rt: &RedDBRuntime) -> Vec<(i64, i64, i64)> {
        let rows = exec(rt, "SELECT slot, id, n FROM counters");
        let mut values: Vec<_> = rows
            .result
            .records
            .iter()
            .map(|r| (i64_field(r, "slot"), i64_field(r, "id"), i64_field(r, "n")))
            .collect();
        values.sort_unstable();
        values
    }

    #[test]
    fn savepoint_undo_restores_the_set_of_changed_documents() {
        use crate::runtime::impl_core::current_connection_id;

        let rt = document_counters();
        let changed = |table| rt.rows_changed_by_transaction(current_connection_id(), table);
        let update = "UPDATE counters SET n = n + 1 WHERE slot = 1";
        exec(&rt, "CREATE TABLE others (id INTEGER)");
        exec(&rt, "INSERT INTO others (id) VALUES (1)");
        exec(&rt, "BEGIN");
        assert_eq!(exec(&rt, "DELETE FROM others WHERE id = 1").affected_rows, 1);
        assert!(changed("counters").is_empty());
        assert_eq!(exec(&rt, update).affected_rows, 1);
        let before = changed("counters");
        assert_eq!(before.len(), 1);

        exec(&rt, "SAVEPOINT first_change");
        assert_eq!(exec(&rt, update).affected_rows, 1);
        assert_eq!(changed("counters"), before);
        exec(&rt, "SAVEPOINT nested_change");
        exec(&rt, "DELETE FROM counters WHERE slot <= 2");
        exec(&rt, "UPDATE counters SET n = n + 1 WHERE slot = 3");
        exec(&rt, "RELEASE SAVEPOINT nested_change");
        assert_eq!(changed("counters").len(), 3);
        assert_eq!(document_values(&rt), [(3, 800, 31), (4, 900, 40)]);

        exec(&rt, "ROLLBACK TO SAVEPOINT first_change");
        assert_eq!(changed("counters"), before);
        assert_eq!(changed("others").len(), 1);
        assert_eq!(
            document_values(&rt),
            [(1, 700, 11), (2, 700, 20), (3, 800, 30), (4, 900, 40)]
        );
        exec(&rt, "ROLLBACK");
        assert!(changed("counters").is_empty());
        assert!(changed("others").is_empty());

        exec(&rt, "BEGIN");
        assert_eq!(exec(&rt, update).affected_rows, 1);
        assert_eq!(changed("counters").len(), 1);
        exec(&rt, "COMMIT");
        assert!(changed("counters").is_empty());
        assert_eq!(
            document_values(&rt),
            [(1, 700, 11), (2, 700, 20), (3, 800, 30), (4, 900, 40)]
        );
    }

    /// With no explicit update target, DELETE still needs both the numeric and
    /// text keys, and the version the other connection removed from the index.
    #[test]
    fn document_delete_matches_a_full_scan_after_rollback_commit_and_reopen() {
        use crate::runtime::closed_rows::LISTED_READS;
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        type Row = (i64, Value, Value);
        const TABLES: [&str; 2] = ["plain", "items"];
        const MATCH: &str = "v = 5 AND org = 'x'";

        fn rows(answer: &crate::runtime::RuntimeQueryResult) -> Vec<Row> {
            let mut rows: Vec<_> = answer
                .result
                .records
                .iter()
                .map(|row| {
                    let v = match row.get("v") {
                        Some(Value::Text(text)) => Value::Text(text.clone()),
                        _ => Value::Integer(i64_field(row, "v")),
                    };
                    (i64_field(row, "id"), v, row.get("org").unwrap().clone())
                })
                .collect();
            rows.sort_by_key(|row| row.0);
            rows
        }

        // Compare each copy with the expected client-visible values, keeping duplicates.
        fn check(rt: &RedDBRuntime, all: &[Row], matching: &[Row]) {
            for table in TABLES {
                let sql = format!("SELECT id, v, org FROM {table}");
                assert_eq!(rows(&exec(rt, &sql)), all, "{sql}");
                let sql = format!("{sql} WHERE {MATCH}");
                assert_eq!(rows(&exec(rt, &sql)), matching, "{sql}");
            }
        }

        for (method, on_disk) in [("HASH", false), ("BTREE", true)] {
            let directory = tempfile::tempdir().unwrap();
            let options = RedDBOptions::persistent(directory.path().join("documents.rdb"))
                .with_bounded_disk_residency(on_disk);
            let open = || {
                let rt = RedDBRuntime::with_options(options.clone()).unwrap();
                exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
                rt
            };
            let rt = open();
            for table in TABLES {
                exec(&rt, &format!("CREATE DOCUMENT {table}"));
                if table == "items" {
                    let sql = format!("CREATE INDEX items_v ON items (v) USING {method}");
                    exec(&rt, &sql);
                }
                let sql = format!(
                    r#"INSERT INTO {table} DOCUMENT VALUES
                    ({{"id":1,"v":5,"org":"x"}}), ({{"id":2,"v":"5","org":"x"}}),
                    ({{"id":3,"v":5,"org":"y"}})"#
                );
                assert_eq!(exec(&rt, &sql).affected_rows, 3);
            }
            rt.checkpoint().unwrap();
            let mut expected = [
                (1, Value::Integer(5), Value::Text("x".into())),
                (2, Value::Text("5".into()), Value::Text("x".into())),
                (3, Value::Integer(5), Value::Text("y".into())),
            ];
            exec(&rt, "BEGIN");
            check(&rt, &expected, &expected[..2]);
            set_current_connection_id(121_402);
            for table in TABLES {
                let sql = format!("UPDATE {table} SET v = 6 WHERE id = 1");
                assert_eq!(exec(&rt, &sql).affected_rows, 1);
            }
            clear_current_connection_id();
            check(&rt, &expected, &expected[..2]);

            // RETURNING does a SELECT of its own. Measure the bare DELETE so
            // its preimage read cannot account for the listed index lookup.
            exec(&rt, "SAVEPOINT before_delete");
            for table in TABLES {
                let sql = format!("DELETE FROM {table} WHERE {MATCH}");
                let before = LISTED_READS.get();
                let deleted = exec(&rt, &sql);
                let listed = LISTED_READS.get() > before;
                assert_eq!(deleted.affected_rows, 2, "{method} {sql}");
                assert_eq!(listed, table == "items", "{method} {sql}");
            }
            check(&rt, &expected[2..], &[]);
            exec(&rt, "ROLLBACK TO SAVEPOINT before_delete");
            check(&rt, &expected, &expected[..2]);
            for table in TABLES {
                let sql = format!("DELETE FROM {table} WHERE {MATCH} RETURNING id, v, org");
                let deleted = exec(&rt, &sql);
                assert_eq!(deleted.affected_rows, 2, "{sql}");
                assert_eq!(rows(&deleted), &expected[..2], "{sql}");
            }
            check(&rt, &expected[2..], &[]);
            exec(&rt, "ROLLBACK");
            expected[0].1 = Value::Integer(6);
            check(&rt, &expected, &expected[1..2]);
            rt.graceful_shutdown(false).unwrap();
            drop(rt);

            let rt = open();
            check(&rt, &expected, &expected[1..2]);
            for table in TABLES {
                let sql = format!("SELECT id, v, org FROM {table} WHERE v = 6");
                assert_eq!(rows(&exec(&rt, &sql)), &expected[..1], "{sql}");
            }
            exec(&rt, "BEGIN");
            for table in TABLES {
                let sql = format!("UPDATE {table} SET v = v + 1 WHERE v = 6 AND org = 'x'");
                assert_eq!(exec(&rt, &sql).affected_rows, 1, "{sql}");
                let sql = format!("DELETE FROM {table} WHERE {MATCH} RETURNING id, v, org");
                let deleted = exec(&rt, &sql);
                assert_eq!(deleted.affected_rows, 1, "{sql}");
                assert_eq!(rows(&deleted), &expected[1..2], "{sql}");
            }
            exec(&rt, "COMMIT");
            let committed = [
                (1, Value::Integer(7), Value::Text("x".into())),
                expected[2].clone(),
            ];
            check(&rt, &committed, &[]);
            rt.graceful_shutdown(false).unwrap();
            drop(rt);
            let rt = open();
            check(&rt, &committed, &[]);
            for table in TABLES {
                let sql = format!("SELECT id, v, org FROM {table} WHERE v = 7");
                assert_eq!(rows(&exec(&rt, &sql)), &committed[..1], "{sql}");
            }
            rt.graceful_shutdown(false).unwrap();
        }
    }

    #[test]
    fn document_updates_match_full_scans_across_old_snapshots_and_reopen() {
        use crate::runtime::closed_rows::LISTED_READS;
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        const FIRST: u64 = 121_411;
        const MIDDLE: u64 = 121_412;
        const COLUMNS: &str = "slot, rid, id, \"k\", revision";

        #[derive(Clone, Debug, PartialEq)]
        struct Row {
            slot: i64,
            rid: u64,
            id: Value,
            key: Value,
            revision: i64,
        }

        fn rows(sql: &str, answer: &crate::runtime::RuntimeQueryResult) -> Vec<Row> {
            let mut rows: Vec<_> = answer
                .result
                .records
                .iter()
                .map(|row| {
                    let missing = |field: &str| -> ! {
                        let fields = row.column_names();
                        panic!("{sql} missing {field}, returned fields {fields:?}")
                    };
                    Row {
                        slot: i64_field(row, "slot"),
                        rid: u64_field(row, "rid"),
                        id: row.get("id").unwrap_or_else(|| missing("id")).clone(),
                        key: row.get("k").unwrap_or_else(|| missing("k")).clone(),
                        revision: i64_field(row, "revision"),
                    }
                })
                .collect();
            rows.sort_by_key(|row| row.slot);
            rows
        }

        fn check(rt: &RedDBRuntime, expected: &[Row], old_index: Option<bool>) {
            let select = format!("SELECT {COLUMNS} FROM items");
            assert_eq!(rows(&select, &exec(rt, &select)), expected, "{select}");
            for key in [5, 6, 7] {
                let sql = format!("{select} WHERE \"k\" = {key}");
                let before = LISTED_READS.get();
                let found = rows(&sql, &exec(rt, &sql));
                if let Some(indexed) = old_index {
                    assert_eq!(LISTED_READS.get() > before, indexed, "{sql}");
                }
                let matching: Vec<_> = expected
                    .iter()
                    .filter(|row| {
                        row.key == Value::Integer(key) || (key == 5 && row.key == Value::text("5"))
                    })
                    .cloned()
                    .collect();
                assert_eq!(found, matching, "{sql}");
            }
        }

        fn update(rt: &RedDBRuntime, change: &str, expected: &[Row], indexed: bool) {
            let sql = format!("UPDATE items SET {change} RETURNING {COLUMNS}");
            let (probes, visits) = count_target_visits(rt, "items");
            let before = LISTED_READS.get();
            let result = exec(rt, &sql);
            rt.index_store_ref().set_mutation_test_hook(None);
            assert_eq!(result.affected_rows, expected.len() as u64, "{sql}");
            assert_eq!(rows(&sql, &result), expected, "{sql}");
            let scanned = visits.load(Ordering::Relaxed) > 0;
            assert_eq!(scanned, !indexed, "{sql}");
            if indexed {
                assert!(probes.load(Ordering::Relaxed) > 0 || LISTED_READS.get() > before);
            }
        }

        for (method, on_disk) in [("HASH", false), ("BTREE", true)] {
            for indexed in [false, true] {
                eprintln!("method={method} on_disk={on_disk} indexed={indexed}");
                let directory = tempfile::tempdir().unwrap();
                let options = RedDBOptions::persistent(directory.path().join("versions.rdb"))
                    .with_bounded_disk_residency(on_disk);
                let open = || {
                    let rt = RedDBRuntime::with_options(options.clone()).unwrap();
                    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
                    rt
                };
                let rt = open();
                exec(&rt, "CREATE DOCUMENT items");
                if indexed {
                    let sql = format!("CREATE INDEX items_k ON items (\"k\") USING {method}");
                    exec(&rt, &sql);
                }
                let seed = |body: &str| {
                    let sql = format!("INSERT INTO items DOCUMENT VALUES ({body}) RETURNING rid");
                    let inserted = exec(&rt, &sql);
                    assert_eq!(inserted.affected_rows, 1);
                    assert_eq!(inserted.result.records.len(), 1);
                    u64_field(&inserted.result.records[0], "rid")
                };
                let initial = [
                    Row {
                        slot: 1,
                        rid: seed(r#"{"slot":1,"id":11,"k":5,"revision":10}"#),
                        id: Value::Integer(11),
                        key: Value::Integer(5),
                        revision: 10,
                    },
                    Row {
                        slot: 2,
                        rid: seed(r#"{"slot":2,"id":"11","k":"5","revision":20}"#),
                        id: Value::text("11"),
                        key: Value::text("5"),
                        revision: 20,
                    },
                    Row {
                        slot: 3,
                        rid: seed(r#"{"slot":3,"id":33,"k":5,"revision":30}"#),
                        id: Value::Integer(33),
                        key: Value::Integer(5),
                        revision: 30,
                    },
                ];
                let ids = initial.each_ref().map(|row| row.rid);
                assert_eq!(std::collections::HashSet::from(ids).len(), 3);
                rt.checkpoint().unwrap();
                set_current_connection_id(FIRST);
                exec(&rt, "BEGIN");
                check(&rt, &initial, None);
                clear_current_connection_id();

                let mut middle = initial.clone();
                middle[0].key = Value::Integer(6);
                middle[0].revision = 11;
                let change = "\"k\" = 6, revision = revision + 1 WHERE slot = 1";
                update(&rt, change, &middle[..1], false);
                set_current_connection_id(MIDDLE);
                exec(&rt, "BEGIN");
                check(&rt, &middle, None);
                clear_current_connection_id();

                let mut latest = middle.clone();
                latest[0].key = Value::Integer(7);
                latest[0].revision = 12;
                let change = "\"k\" = 7, revision = revision + 1 WHERE slot = 1";
                update(&rt, change, &latest[..1], false);
                check(&rt, &latest, None);
                set_current_connection_id(MIDDLE);
                check(&rt, &middle, Some(indexed));
                set_current_connection_id(FIRST);
                check(&rt, &initial, Some(indexed));

                let increment = "revision = revision + 1 WHERE \"k\" = 7 AND slot = 1";
                exec(&rt, "SAVEPOINT before_updates");
                let mut own = latest.clone();
                own[0].revision = 13;
                update(&rt, increment, &own[..1], indexed);
                check(&rt, &own, Some(indexed));
                let stale = "revision = revision + 1 WHERE \"k\" = 7 AND revision = 12";
                update(&rt, stale, &[], indexed);
                check(&rt, &own, Some(indexed));
                exec(&rt, "SAVEPOINT after_first");
                own[0].revision = 14;
                update(&rt, increment, &own[..1], indexed);
                check(&rt, &own, Some(indexed));
                clear_current_connection_id();
                check(&rt, &latest, None);
                set_current_connection_id(MIDDLE);
                check(&rt, &middle, Some(indexed));
                set_current_connection_id(FIRST);
                exec(&rt, "ROLLBACK TO SAVEPOINT after_first");
                own[0].revision = 13;
                check(&rt, &own, Some(indexed));
                exec(&rt, "ROLLBACK TO SAVEPOINT before_updates");
                check(&rt, &initial, Some(indexed));
                update(&rt, increment, &own[..1], indexed);
                let error = rt.execute_query("COMMIT").expect_err("write conflict");
                assert!(error.to_string().contains("conflict"), "{error}");
                if rt.current_xid().is_some() {
                    exec(&rt, "ROLLBACK");
                }
                check(&rt, &latest, None);
                set_current_connection_id(MIDDLE);
                check(&rt, &middle, Some(indexed));
                exec(&rt, "ROLLBACK");
                clear_current_connection_id();
                check(&rt, &latest, None);
                rt.graceful_shutdown(false).unwrap();
                drop(rt);

                let rt = open();
                check(&rt, &latest, None);
                exec(&rt, "BEGIN");
                latest[1].revision += 1;
                latest[2].revision += 1;
                let change = "revision = revision + 1 WHERE \"k\" = 5";
                update(&rt, change, &latest[1..], indexed);
                exec(&rt, "COMMIT");
                check(&rt, &latest, None);
                rt.graceful_shutdown(false).unwrap();
                drop(rt);
                let rt = open();
                check(&rt, &latest, None);
                rt.graceful_shutdown(false).unwrap();
            }
        }
    }

    // A peer commits between statement snapshot capture and the exclusive
    // lock. Count discovery only on the waiting connection.
    fn update_waiting_for_peer(rt: &RedDBRuntime, changes: &[&str]) -> (u64, usize, usize) {
        let sql = "UPDATE counters SET n = n + 1 WHERE id = 700";
        waiting_for_peer(rt, sql, changes)
    }

    fn waiting_for_peer(rt: &RedDBRuntime, waiting: &str, changes: &[&str]) -> (u64, usize, usize) {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        use std::sync::{mpsc, Mutex};
        use std::time::Duration;
        let (start, go) = mpsc::channel();
        let (done, committed) = mpsc::channel();
        let committed = Mutex::new(committed);
        let caller = std::thread::current().id();
        let explicit = rt.current_xid().is_some();
        let probes = Arc::new(AtomicUsize::new(0));
        let visits = Arc::new(AtomicUsize::new(0));
        let (lookups, scans) = (probes.clone(), visits.clone());
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                if table != "counters" || std::thread::current().id() != caller {
                    return;
                }
                match phase {
                    MutationTestPhase::BeforeUpdateTableLock => {
                        let ctx = crate::runtime::impl_core::capture_current_snapshot()
                            .expect("snapshot");
                        start.send(()).unwrap();
                        committed
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(15))
                            .expect("peer committed");
                        assert!(
                            ctx.manager.real_writer_of_began_after(&ctx.snapshot, table),
                            "peer must advance the collection past the waiting statement"
                        );
                    }
                    MutationTestPhase::DmlTargetSelectionStarted if explicit => {
                        let ctx = crate::runtime::impl_core::capture_current_snapshot()
                            .expect("explicit transaction snapshot");
                        assert!(
                            !ctx.manager.real_writer_of_began_after(&ctx.snapshot, table),
                            "the targets are chosen under the lock, from what is committed then"
                        );
                    }
                    MutationTestPhase::DmlIndexLookupStarted => {
                        lookups.fetch_add(1, Ordering::Relaxed);
                    }
                    MutationTestPhase::DmlTargetScanCandidate => {
                        scans.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }
            })));
        let affected = std::thread::scope(|scope| {
            scope.spawn(move || {
                set_current_connection_id(787_001);
                go.recv_timeout(Duration::from_secs(15))
                    .expect("waiting UPDATE");
                for sql in changes {
                    assert_eq!(exec(rt, sql).affected_rows, 1);
                }
                clear_current_connection_id();
                done.send(()).unwrap();
            });
            exec(rt, waiting).affected_rows
        });
        rt.index_store_ref().set_mutation_test_hook(None);
        (
            affected,
            probes.load(Ordering::Relaxed),
            visits.load(Ordering::Relaxed),
        )
    }

    /// The peer changes the first document of the order. The statement changes
    /// the documents that come first when it has the lock, and never more than
    /// its limit.
    #[test]
    fn waiting_document_update_keeps_order_and_limit() {
        for explicit in [false, true] {
            for (tail, change, limit, expected) in [
                (
                    "n ASC LIMIT 1",
                    "n = n + 100 WHERE slot = 1",
                    1,
                    [(1, 700, 110), (2, 700, 21), (3, 800, 30), (4, 900, 40)],
                ),
                (
                    "n ASC LIMIT 2",
                    "n = n + 100 WHERE slot = 1",
                    2,
                    [(1, 700, 110), (2, 700, 21), (3, 800, 31), (4, 900, 40)],
                ),
                (
                    "n DESC LIMIT 1",
                    "n = 5 WHERE slot = 4",
                    1,
                    [(1, 700, 10), (2, 700, 20), (3, 800, 31), (4, 900, 5)],
                ),
            ] {
                let rt = document_counters();
                if explicit {
                    exec(&rt, "BEGIN");
                }
                let sql = format!("UPDATE counters SET n = n + 1 WHERE n > 0 ORDER BY {tail}");
                let change = format!("UPDATE counters SET {change}");
                let (affected, ..) = waiting_for_peer(&rt, &sql, &[change.as_str()]);
                if explicit {
                    exec(&rt, "COMMIT");
                }
                let what = format!("inside of a transaction: {explicit}, {tail}");
                assert_eq!(affected, limit, "{what}");
                assert_eq!(document_values(&rt), expected, "{what}");
            }
        }
    }

    #[test]
    fn b787_waiting_document_update_uses_index_for_duplicate_ids() {
        let rt = document_counters();
        let (affected, probes, visits) =
            update_waiting_for_peer(&rt, &["UPDATE counters SET n = n + 10 WHERE id = 900"]);
        assert_eq!(affected, 2);
        assert_eq!(
            document_values(&rt),
            [(1, 700, 11), (2, 700, 21), (3, 800, 30), (4, 900, 50)]
        );
        eprintln!("waiting document UPDATE probes={probes} scan_visits={visits}");
        assert_eq!(
            (probes, visits),
            (1, 0),
            "waiting document UPDATE scanned the collection"
        );
    }

    #[test]
    fn b787_document_predicate_uses_committed_membership_under_the_lock() {
        let rt = document_counters();
        let (affected, probes, visits) = update_waiting_for_peer(
            &rt,
            &[
                "UPDATE counters SET id = 800 WHERE slot = 1",
                "UPDATE counters SET id = 700 WHERE slot = 3",
            ],
        );
        assert_eq!(affected, 2);
        assert_eq!(
            document_values(&rt),
            [(1, 800, 10), (2, 700, 21), (3, 700, 31), (4, 900, 40)]
        );
        assert_eq!((probes, visits), (1, 0));
    }

    #[test]
    fn b787_explicit_document_update_uses_the_index_and_rolls_back() {
        let rt = document_counters();
        exec(&rt, "BEGIN");
        let (affected, probes, visits) =
            update_waiting_for_peer(&rt, &["UPDATE counters SET n = n + 10 WHERE id = 900"]);
        assert_eq!(affected, 2);
        assert_eq!((probes, visits), (1, 0));
        exec(&rt, "ROLLBACK");
        assert_eq!(
            document_values(&rt),
            [(1, 700, 10), (2, 700, 20), (3, 800, 30), (4, 900, 50)]
        );
    }

    #[test]
    fn b787_active_document_writer_does_not_force_a_scan() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let rt = document_counters();
        set_current_connection_id(787_002);
        exec(&rt, "BEGIN");
        assert_eq!(
            exec(&rt, "UPDATE counters SET n = n + 10 WHERE id = 900").affected_rows,
            1
        );
        clear_current_connection_id();
        let visits = Arc::new(AtomicUsize::new(0));
        let scans = visits.clone();
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                if table == "counters" {
                    assert_ne!(phase, MutationTestPhase::DmlIndexLookupStarted);
                    if phase == MutationTestPhase::DmlTargetScanCandidate {
                        scans.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })));
        let affected = exec(&rt, "UPDATE counters SET n = n + 1 WHERE id = 700").affected_rows;
        rt.index_store_ref().set_mutation_test_hook(None);
        set_current_connection_id(787_002);
        exec(&rt, "ROLLBACK");
        clear_current_connection_id();
        assert_eq!(affected, 2);
        assert_eq!(visits.load(Ordering::Relaxed), 0);
        assert_eq!(
            document_values(&rt),
            [(1, 700, 11), (2, 700, 21), (3, 800, 30), (4, 900, 40)]
        );
    }

    #[test]
    fn b87_document_update_where_numeric_and_text_id_standalone_indexed_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b87_doc_update_id.rdb");

        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
                .expect("open persistent runtime");
            exec(&rt, "CREATE DOCUMENT docs_plain");
            exec(
                &rt,
                r#"INSERT INTO docs_plain DOCUMENT VALUES ({"id": 106, "doc_id": 101, "score": 10})"#,
            );
            exec(
                &rt,
                r#"INSERT INTO docs_plain DOCUMENT VALUES ({"id": "208", "doc_id": 102, "score": 20})"#,
            );
            exec(
                &rt,
                r#"INSERT INTO docs_plain DOCUMENT VALUES ({"id": 307, "doc_id": 103, "score": 30})"#,
            );

            // Standalone unindexed UPDATE by numeric JSON `id = 106`, then by numeric-text `'106'`.
            let upd_num = exec(&rt, "UPDATE docs_plain SET score = 99 WHERE id = 106");
            assert_eq!(upd_num.affected_rows, 1, "numeric id = 106 must update");
            let sel_num = exec(&rt, "SELECT score FROM docs_plain WHERE doc_id = 101");
            assert_eq!(sel_num.result.records.len(), 1);
            assert_eq!(i64_field(&sel_num.result.records[0], "score"), 99);

            let upd_num_as_txt = exec(&rt, "UPDATE docs_plain SET score = 109 WHERE id = '106'");
            assert_eq!(
                upd_num_as_txt.affected_rows, 1,
                "numeric-text predicate id = '106' must update numeric JSON id 106"
            );
            let sel_num2 = exec(&rt, "SELECT score FROM docs_plain WHERE doc_id = 101");
            assert_eq!(i64_field(&sel_num2.result.records[0], "score"), 109);

            // Standalone unindexed UPDATE on numeric-text JSON `"id": "208"`.
            let upd_txt = exec(&rt, "UPDATE docs_plain SET score = 88 WHERE id = '208'");
            assert_eq!(
                upd_txt.affected_rows, 1,
                "numeric-text id = '208' must update"
            );
            let sel_txt = exec(&rt, "SELECT score FROM docs_plain WHERE doc_id = 102");
            assert_eq!(sel_txt.result.records.len(), 1);
            assert_eq!(i64_field(&sel_txt.result.records[0], "score"), 88);

            // Indexed (`HASH (id)`) collection pre- and post-reopen, including cross-type
            // `WHERE id = '106'` on `{"id": 106}` and `WHERE id = 208` on `{"id": "208"}`.
            exec(&rt, "CREATE DOCUMENT docs_hash");
            exec(
                &rt,
                "CREATE INDEX idx_docs_hash_id ON docs_hash USING HASH (id)",
            );
            exec(
                &rt,
                r#"INSERT INTO docs_hash DOCUMENT VALUES ({"id": 106, "doc_id": 201, "score": 10})"#,
            );
            exec(
                &rt,
                r#"INSERT INTO docs_hash DOCUMENT VALUES ({"id": "208", "doc_id": 202, "score": 20})"#,
            );

            let upd_idx_num = exec(&rt, "UPDATE docs_hash SET score = 199 WHERE id = 106");
            assert_eq!(
                upd_idx_num.affected_rows, 1,
                "HASH-indexed numeric id = 106 must update"
            );
            let upd_idx_num_txt = exec(&rt, "UPDATE docs_hash SET score = 209 WHERE id = '106'");
            assert_eq!(
                upd_idx_num_txt.affected_rows, 1,
                "HASH-indexed numeric-text id = '106' must update numeric JSON id 106"
            );
            let upd_idx_txt = exec(&rt, "UPDATE docs_hash SET score = 188 WHERE id = '208'");
            assert_eq!(
                upd_idx_txt.affected_rows, 1,
                "HASH-indexed numeric-text id = '208' must update"
            );
            let upd_idx_txt_num = exec(&rt, "UPDATE docs_hash SET score = 198 WHERE id = 208");
            assert_eq!(
                upd_idx_txt_num.affected_rows, 1,
                "HASH-indexed numeric id = 208 must update numeric-text JSON id '208'"
            );

            rt.checkpoint().expect("checkpoint before reopen");
        }

        // Reopen and verify persisted values + post-reopen UPDATEs on both collections.
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
            .expect("reopen persistent runtime");
        let p1 = exec(&rt, "SELECT score FROM docs_plain WHERE id = 106");
        assert_eq!(p1.result.records.len(), 1);
        assert_eq!(i64_field(&p1.result.records[0], "score"), 109);
        let p2 = exec(&rt, "SELECT score FROM docs_plain WHERE id = '208'");
        assert_eq!(p2.result.records.len(), 1);
        assert_eq!(i64_field(&p2.result.records[0], "score"), 88);

        let h1 = exec(&rt, "UPDATE docs_hash SET score = 299 WHERE id = 106");
        assert_eq!(h1.affected_rows, 1, "post-reopen HASH numeric id update");
        let h2 = exec(&rt, "UPDATE docs_hash SET score = 288 WHERE id = '208'");
        assert_eq!(h2.affected_rows, 1, "post-reopen HASH text id update");

        let verify_h1 = exec(&rt, "SELECT score FROM docs_hash WHERE doc_id = 201");
        assert_eq!(i64_field(&verify_h1.result.records[0], "score"), 299);
        let verify_h2 = exec(&rt, "SELECT score FROM docs_hash WHERE doc_id = 202");
        assert_eq!(i64_field(&verify_h2.result.records[0], "score"), 288);
    }

    #[test]
    fn b87_document_update_duplicate_user_id_updates_all_matches() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory");

        for (coll, indexed) in [("dup_plain", false), ("dup_indexed", true)] {
            exec(&rt, &format!("CREATE DOCUMENT {coll}"));
            if indexed {
                exec(
                    &rt,
                    &format!("CREATE INDEX idx_{coll}_id ON {coll} USING HASH (id)"),
                );
            }
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": 106, "tag": "a", "score": 10}})"#
                ),
            );
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": 106, "tag": "b", "score": 20}})"#
                ),
            );
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": 106, "tag": "c", "score": 30}})"#
                ),
            );
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": 999, "tag": "other", "score": 40}})"#
                ),
            );

            let updated = exec(
                &rt,
                &format!("UPDATE {coll} SET score = 777 WHERE id = 106"),
            );
            assert_eq!(
                updated.affected_rows, 3,
                "{coll}: all 3 docs sharing user id=106 must update"
            );

            let matched = exec(&rt, &format!("SELECT score FROM {coll} WHERE id = 106"));
            assert_eq!(matched.result.records.len(), 3);
            for rec in &matched.result.records {
                assert_eq!(i64_field(rec, "score"), 777);
            }
            let untouched = exec(&rt, &format!("SELECT score FROM {coll} WHERE id = 999"));
            assert_eq!(untouched.result.records.len(), 1);
            assert_eq!(i64_field(&untouched.result.records[0], "score"), 40);
        }
    }

    #[test]
    fn b87_document_update_rid_collision_never_confuses_user_id_with_physical_rid() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory");

        for (coll, indexed) in [("col_plain", false), ("col_indexed", true)] {
            exec(&rt, &format!("CREATE DOCUMENT {coll}"));
            if indexed {
                exec(
                    &rt,
                    &format!("CREATE INDEX idx_{coll}_id ON {coll} USING HASH (id)"),
                );
            }
            // Doc 1 has real internal `rid = r1` and user JSON `{"id": 50, "score": 50}`.
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": 50, "name": "doc1", "score": 50}})"#
                ),
            );
            let doc1_sel = exec(&rt, &format!("SELECT rid FROM {coll} WHERE name = 'doc1'"));
            assert_eq!(doc1_sel.result.records.len(), 1);
            let r1 = u64_field(&doc1_sel.result.records[0], "rid");

            // Docs 2 and 3 have user JSON `{"id": r1}` colliding with Doc 1's physical `rid`.
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": {r1}, "name": "doc2", "score": 10}})"#
                ),
            );
            exec(
                &rt,
                &format!(
                    r#"INSERT INTO {coll} DOCUMENT VALUES ({{"id": {r1}, "name": "doc3", "score": 20}})"#
                ),
            );

            // `SELECT WHERE id = r1` returns Docs 2 & 3.
            let sel = exec(&rt, &format!("SELECT name FROM {coll} WHERE id = {r1}"));
            assert_eq!(
                sel.result.records.len(),
                2,
                "{coll}: SELECT must match Docs 2 & 3"
            );

            // `UPDATE WHERE id = r1` MUST update ONLY Docs 2 & 3 and leave Doc 1 untouched!
            let upd_by_user_id = exec(
                &rt,
                &format!("UPDATE {coll} SET score = 77 WHERE id = {r1}"),
            );
            assert_eq!(
                upd_by_user_id.affected_rows, 2,
                "{coll}: UPDATE WHERE id = {r1} must update both colliding Docs 2 & 3"
            );

            let d1 = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc1'"),
            );
            let d2 = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc2'"),
            );
            let d3 = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc3'"),
            );
            assert_eq!(
                i64_field(&d1.result.records[0], "score"),
                50,
                "{coll}: Doc 1 (rid={r1}, user id=50) must stay untouched"
            );
            assert_eq!(i64_field(&d2.result.records[0], "score"), 77);
            assert_eq!(i64_field(&d3.result.records[0], "score"), 77);

            // Positive control: `WHERE rid = r1` targets ONLY Doc 1 by physical identity!
            let upd_by_rid = exec(
                &rt,
                &format!("UPDATE {coll} SET score = 555 WHERE rid = {r1}"),
            );
            assert_eq!(
                upd_by_rid.affected_rows, 1,
                "{coll}: UPDATE WHERE rid = {r1} must update ONLY Doc 1"
            );
            let d1_after = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc1'"),
            );
            let d2_after = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc2'"),
            );
            let d3_after = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc3'"),
            );
            assert_eq!(i64_field(&d1_after.result.records[0], "score"), 555);
            assert_eq!(i64_field(&d2_after.result.records[0], "score"), 77);
            assert_eq!(i64_field(&d3_after.result.records[0], "score"), 77);

            // Positive control: `WHERE entity_id = r1` targets ONLY Doc 1 too.
            let upd_by_eid = exec(
                &rt,
                &format!("UPDATE {coll} SET score = 666 WHERE entity_id = {r1}"),
            );
            assert_eq!(upd_by_eid.affected_rows, 1);
            let d1_eid = exec(
                &rt,
                &format!("SELECT score FROM {coll} WHERE name = 'doc1'"),
            );
            assert_eq!(i64_field(&d1_eid.result.records[0], "score"), 666);
        }
    }

    #[test]
    fn b87_system_identity_controls_for_idless_documents_delete_and_vectors() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory");

        // 1. #1363/#1366 compatibility: documents WITHOUT a body `id` field still fall back
        //    to logical id for `UPDATE ... WHERE id = <rid>` and `DELETE ... WHERE id = <rid>`.
        exec(&rt, "CREATE DOCUMENT idless_docs");
        exec(
            &rt,
            r#"INSERT INTO idless_docs DOCUMENT VALUES ({"name": "alpha", "score": 10})"#,
        );
        exec(
            &rt,
            r#"INSERT INTO idless_docs DOCUMENT VALUES ({"name": "beta", "score": 100})"#,
        );
        let alpha_rid = u64_field(
            &exec(&rt, "SELECT rid FROM idless_docs WHERE name = 'alpha'")
                .result
                .records[0],
            "rid",
        );
        let upd = exec(
            &rt,
            &format!("UPDATE idless_docs SET score = 15 WHERE id = {alpha_rid}"),
        );
        assert_eq!(upd.affected_rows, 1);
        assert_eq!(
            i64_field(
                &exec(&rt, "SELECT score FROM idless_docs WHERE name = 'alpha'")
                    .result
                    .records[0],
                "score"
            ),
            15
        );
        let del = exec(
            &rt,
            &format!("DELETE FROM idless_docs WHERE id = {alpha_rid}"),
        );
        assert_eq!(del.affected_rows, 1);
        assert_eq!(
            exec(&rt, "SELECT name FROM idless_docs")
                .result
                .records
                .len(),
            1
        );

        // 2. Vector `DELETE ... WHERE rid = N` & `WHERE entity_id = N` stay intact.
        exec(&rt, "CREATE VECTOR vecs DIM 3 METRIC cosine");
        exec(
            &rt,
            "INSERT INTO vecs VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'v1')",
        );
        exec(
            &rt,
            "INSERT INTO vecs VECTOR (dense, content) VALUES ([0.0, 1.0, 0.0], 'v2')",
        );
        let vec_rows = exec(&rt, "SELECT rid FROM vecs");
        assert_eq!(vec_rows.result.records.len(), 2);
        let v1_rid = u64_field(&vec_rows.result.records[0], "rid");
        let v2_rid = u64_field(&vec_rows.result.records[1], "rid");

        let del_v1 = exec(&rt, &format!("DELETE FROM vecs WHERE rid = {v1_rid}"));
        assert_eq!(del_v1.affected_rows, 1);
        let del_v2 = exec(&rt, &format!("DELETE FROM vecs WHERE entity_id = {v2_rid}"));
        assert_eq!(del_v2.affected_rows, 1);
        assert_eq!(exec(&rt, "SELECT rid FROM vecs").result.records.len(), 0);
    }
}
