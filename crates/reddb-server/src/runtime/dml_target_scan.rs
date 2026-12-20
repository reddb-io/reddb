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
}

/// Whether the snapshot's index fallback applies to a read of `table`. A
/// fallback set only for hidden real writers does not when none of them
/// changes `table`.
pub(crate) fn snapshot_requires_index_fallback_for(
    snapshot: &crate::runtime::impl_core::SnapshotContext,
    table: &str,
) -> bool {
    snapshot.requires_index_fallback
        && (!snapshot.hidden_writers_only
            || snapshot
                .manager
                .snapshot_hides_real_writers_of(&snapshot.snapshot, table))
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

    /// Walk the source collection, apply the (compiled) WHERE clause,
    /// and yield the entity ids that match.
    ///
    /// Returns `Err(NotFound)` when the table does not exist —
    /// callers can treat this the same way the inline DELETE path
    /// did.
    pub(super) fn find_target_ids(&self) -> RedDBResult<Vec<EntityId>> {
        let db = self.runtime.db();
        let store = db.store();
        let manager = store
            .get_collection(self.table)
            .ok_or_else(|| RedDBError::NotFound(self.table.to_string()))?;
        let compiled_filter = self.compiled_filter();

        if let Some(ids) = super::retention_sweeper::take_delete_candidates() {
            return self.recheck_index_candidates(&ids, compiled_filter.as_ref());
        }

        // Fast path: WHERE _entity_id = N. The resolver maps stable
        // table-row identity to the version visible to this statement.
        // Skip for graph node/edge targets — the table-row resolver only
        // knows TableRow entities, so a graph node whose logical_id == N
        // would be lost and yield zero matches.
        if !matches!(
            self.target,
            Some(UpdateTarget::Nodes) | Some(UpdateTarget::Edges)
        ) {
            let entity_id = if matches!(self.target, Some(UpdateTarget::Documents)) {
                extract_document_entity_id_from_filter(self.filter)
            } else {
                query_exec::extract_entity_id_from_filter(&self.filter.cloned())
            };
            if let Some(entity_id) = entity_id {
                let logical_id = EntityId::new(entity_id);
                let entity = if self.live_table_rows {
                    store.try_get_table_row_by_logical_id(self.table, logical_id)?
                } else {
                    self.table_row_resolver
                        .try_resolve_logical_id(&store, self.table, logical_id)?
                };
                if let Some(entity) = entity {
                    return self.target_ids_from_entities([entity], compiled_filter.as_ref());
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
        let can_retry = self.filter.is_some_and(dml_filter_can_retry)
            && (compiled_filter.is_some() || matches!(self.target, Some(UpdateTarget::Documents)))
            && !super::function_budget::stored_function_active();
        let scan_required = self.target.is_none() && self.limit.is_some()
            || snapshot
                .as_ref()
                .is_some_and(|ctx| snapshot_requires_index_fallback_for(ctx, self.table))
            || !can_retry
            || !query_exec::runtime_indexes_queryable(self.table, index_store)
            || index_store.indexed_mutation_active_for(self.table)
            || !index_store
                .await_insert_publications(self.table, snapshot.as_ref().map(|ctx| &ctx.snapshot))
            || snapshot.as_ref().is_some_and(|ctx| {
                ctx.manager
                    .real_writer_of_began_after(&ctx.snapshot, self.table)
            });
        if !scan_required {
            if let Some(filter) = self.filter {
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
                if let Some(ids) = candidates {
                    let result = self.recheck_index_candidates(&ids, compiled_filter.as_ref());
                    if !index_store.indexed_mutation_active_for(self.table)
                        && generation == index_store.indexed_mutation_generation_for(self.table)
                        && snapshot.as_ref().is_none_or(|ctx| {
                            !ctx.manager
                                .real_writer_of_began_after(&ctx.snapshot, self.table)
                        })
                    {
                        return result;
                    }
                }
            }
        }

        let mut ids = Vec::new();
        let mut predicate_failure = None;
        if let Some(filter) = self.filter {
            let mut owned_zone_preds = Vec::new();
            if !(matches!(self.target, Some(UpdateTarget::Documents))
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
        let index_store = self.runtime.index_store_ref();
        if matches!(self.target, Some(UpdateTarget::Documents)) {
            if document_hash_key_is_exact(filter) {
                if let Some(ids) = query_exec::try_hash_eq_lookup(filter, self.table, index_store)?
                {
                    return Ok(Some(ids));
                }
            }
            if let Some(ids) = index_store.paged_btree_lookup(self.table, filter)? {
                return Ok(Some(ids));
            }
            if let Some(ids) =
                query_exec::try_sorted_index_lookup(filter, self.table, index_store, None)?
            {
                return Ok(Some(ids));
            }
            // HASH-only index on a schemaless JSON numeric field: probe both
            // exact integer and f64 encodings so `WHERE score = 10` matches
            // both `10` and `10.0` documents without a full scan (`B-41`).
            if let Some(ids) = self.document_numeric_hash_eq_lookup(filter, index_store)? {
                return Ok(Some(ids));
            }
            return Ok(None);
        }
        if let Some(ids) = query_exec::try_hash_eq_lookup(filter, self.table, index_store)? {
            return Ok(Some(ids));
        }
        if let Some(ids) = index_store.paged_btree_lookup(self.table, filter)? {
            return Ok(Some(ids));
        }
        query_exec::try_sorted_index_lookup(filter, self.table, index_store, None)
    }

    fn document_numeric_hash_eq_lookup(
        &self,
        filter: &Filter,
        index_store: &super::index_store::IndexStore,
    ) -> RedDBResult<Option<HashCandidates>> {
        let Some((column, value)) = extract_document_numeric_eq(filter) else {
            return Ok(None);
        };
        let Some(index) = index_store.find_hash_index_for_column(self.table, column) else {
            return Ok(None);
        };
        let lookup_name = index.hash_lookup_name();
        const MAX_EXACT_F64_INT: i64 = 1i64 << 53;
        let mut keys: Vec<[u8; 8]> = Vec::with_capacity(3);
        match *value {
            Value::Integer(n) | Value::BigInt(n) => {
                if n.unsigned_abs() > MAX_EXACT_F64_INT as u64 {
                    return Ok(None);
                }
                keys.push(n.to_le_bytes());
                let as_f64 = n as f64;
                keys.push(as_f64.to_le_bytes());
                if n == 0 {
                    keys.push((-0.0f64).to_le_bytes());
                }
            }
            Value::UnsignedInteger(u) => {
                if u > MAX_EXACT_F64_INT as u64 {
                    return Ok(None);
                }
                keys.push(u.to_le_bytes());
                keys.push((u as f64).to_le_bytes());
                if u == 0 {
                    keys.push((-0.0f64).to_le_bytes());
                }
            }
            Value::Float(f) if f.is_finite() => {
                keys.push(f.to_le_bytes());
                if f == 0.0 {
                    keys.push((-0.0f64).to_le_bytes());
                    keys.push(0i64.to_le_bytes());
                } else if f.fract() == 0.0 && f.abs() <= MAX_EXACT_F64_INT as f64 {
                    keys.push((f as i64).to_le_bytes());
                }
            }
            _ => return Ok(None),
        }
        keys.sort_unstable();
        keys.dedup();
        let mut combined: Vec<EntityId> = Vec::new();
        for key in &keys {
            let part = index_store
                .hash_lookup(self.table, lookup_name.as_ref(), key)
                .map_err(RedDBError::Internal)?;
            combined.extend_from_slice(&part);
        }
        if combined.len() > 1 {
            combined.sort_unstable();
            combined.dedup();
        }
        Ok(Some(combined.into()))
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
            .filter_map(|entity| entity_row_snapshot(&entity))
            .collect())
    }

    fn compiled_filter(&self) -> Option<query_exec::CompiledEntityFilter> {
        let filter = self.filter?;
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
            // Retain the resident batched-fetch fast path.
            for entity in manager.get_many(entity_ids).into_iter().flatten() {
                if !visit(entity)? {
                    break;
                }
            }
        }
        Ok(ids)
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
        if crate::runtime::ai::moderation::entity_moderation_hidden(entity) {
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

    fn matches_filter(
        &self,
        entity: &crate::storage::UnifiedEntity,
        compiled_filter: Option<&query_exec::CompiledEntityFilter>,
    ) -> RedDBResult<bool> {
        if let (Some(filter), Some(plan)) = (self.filter, self.delete_exists) {
            return super::having_exists::DeletePredicate {
                filter,
                exists: Some(plan),
            }
            .matches(self.runtime, self.table, entity);
        }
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

fn document_hash_key_is_exact(filter: &Filter) -> bool {
    match filter {
        Filter::Compare {
            op: CompareOp::Eq,
            value: Value::Text(_) | Value::Boolean(_),
            ..
        } => true,
        Filter::In { values, .. } => {
            !values.is_empty()
                && values
                    .iter()
                    .all(|v| matches!(v, Value::Text(_) | Value::Boolean(_)))
        }
        Filter::And(left, right) => {
            document_hash_key_is_exact(left) || document_hash_key_is_exact(right)
        }
        _ => false,
    }
}

fn extract_document_numeric_eq<'a>(filter: &'a Filter) -> Option<(&'a str, &'a Value)> {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        } if matches!(
            value,
            Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_) | Value::Float(_)
        ) =>
        {
            Some((column.as_str(), value))
        }
        Filter::And(left, right) => {
            extract_document_numeric_eq(left).or_else(|| extract_document_numeric_eq(right))
        }
        _ => None,
    }
}

fn extract_document_entity_id_from_filter(filter: Option<&Filter>) -> Option<u64> {
    use reddb_rql::ast::{CompareOp, FieldRef};

    let filter = filter?;
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let field_name = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if field_name != "id" && field_name != "rid" && field_name != "entity_id" {
                return None;
            }
            match value {
                Value::Integer(n) if *n >= 0 => Some(*n as u64),
                Value::UnsignedInteger(n) => Some(*n),
                Value::Text(s) => s.parse::<u64>().ok(),
                _ => None,
            }
        }
        Filter::And(left, right) => extract_document_entity_id_from_filter(Some(left))
            .or_else(|| extract_document_entity_id_from_filter(Some(right))),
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
            let tenant = row.get_field("tenant_id").cloned().unwrap_or(Value::Null);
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
