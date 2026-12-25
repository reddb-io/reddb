//! Use the published HASH join projection before reading any document bodies.
use super::*;
use crate::catalog::CollectionModel;
use crate::runtime::impl_core::capture_current_snapshot;
use crate::runtime::index_store::IndexMethodKind;
use crate::runtime::memory_admission::QueryBufferReservation;
use crate::runtime::paged_hash_index::{join_hash_key, PROBE_KEYS_MAX, PROBE_ROW_BYTES_MAX};
use crate::runtime::record_search::{
    runtime_table_record_from_entity_ref_with_schema, set_source_collection,
    JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS, SOURCE_IDENTITY_FIELDS,
};
use crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver;
use crate::storage::query::planner::CanonicalLogicalNode;
use crate::storage::unified::hash_index::JoinHashCandidates;
use crate::storage::StoreError;
use reddb_engine::query::records::runtime_document_record_from_entity_ref_projected;
use reddb_rql::ast::TableSource;
use reddb_rql::sql_lowering::effective_table_projections;
use std::time::{Duration, Instant};

type JoinInputs = (Vec<UnifiedRecord>, Vec<UnifiedRecord>);
type PagedJoinInputs = (JoinInputs, Option<QueryBufferReservation>);

// Preserve the previous outer workspace ceiling while charging small records
// by their retained size. Reserve scratch for one decoded/projected row.
const ROW_SCRATCH_BYTES: usize = PROBE_ROW_BYTES_MAX * 3;
const DOCUMENT_WORKSPACE_MAX: usize = 48 * 1024 * 1024;

pub(super) fn try_inputs(
    runtime: &RedDBRuntime,
    node: &CanonicalLogicalNode,
    query: &JoinQuery,
    join_type: &JoinType,
    fields: [&FieldRef; 2],
) -> RedDBResult<Option<PagedJoinInputs>> {
    let sources = [query.left.as_ref(), query.right.as_ref()];
    let [QueryExpr::Table(left), QueryExpr::Table(right)] = sources else {
        return Ok(None);
    };
    let tables = [left, right];
    if crate::runtime::execution_context::current_tenant().is_some()
        || crate::runtime::function_budget::stored_function_active()
        || tables.iter().zip(&node.children).any(|(table, child)| {
            !matches!(table.source, None | Some(TableSource::Name(_)))
                || table.as_of.is_some()
                || !child.children.is_empty()
                || !matches!(
                    child.operator.as_str(),
                    "table_scan" | "index_seek" | "index_skip_scan"
                )
                || runtime.is_rls_enabled(&table.table)
        })
    {
        return Ok(None);
    }
    let db = runtime.db();
    let models = tables.map(|table| {
        db.collection_contract_arc(&table.table)
            .map(|c| c.declared_model)
    });
    let document_side = match (models, join_type) {
        (
            [Some(CollectionModel::Document), Some(CollectionModel::TABLE)],
            JoinType::Inner | JoinType::RightOuter,
        ) => 0,
        (
            [Some(CollectionModel::TABLE), Some(CollectionModel::Document)],
            JoinType::Inner | JoinType::LeftOuter,
        ) => 1,
        _ => return Ok(None),
    };
    let probe_side = 1 - document_side;
    let document = tables[document_side];
    let FieldRef::TableColumn { table, column } = fields[document_side] else {
        return Ok(None);
    };
    if !table.is_empty() && table != &document.table && document.alias.as_ref() != Some(table) {
        return Ok(None);
    }
    let collection = document.table.as_str();
    let indexes = runtime.index_store_ref();
    let Some(index) = indexes.find_hash_index_for_column(collection, column) else {
        return Ok(None);
    };
    if index.method != IndexMethodKind::Hash
        || !indexes.hash.is_paged(collection, &index.name)
        || !super::super::runtime_indexes_queryable(collection, indexes)
    {
        return Ok(None);
    }
    let Some(snapshot) = capture_current_snapshot() else {
        return Ok(None);
    };
    if snapshot.branch.is_some()
        || snapshot.serializable_reader.is_some()
        || crate::runtime::dml_target_scan::snapshot_requires_index_fallback_for(
            &snapshot, collection,
        )
    {
        return Ok(None);
    }
    let generation = indexes.indexed_mutation_generation_for(collection);
    let current = || {
        !indexes.indexed_mutation_active_for(collection)
            && generation == indexes.indexed_mutation_generation_for(collection)
            && !snapshot
                .manager
                .real_writer_of_began_after(&snapshot.snapshot, collection)
    };
    if !current() || !indexes.await_insert_publications(collection, Some(&snapshot.snapshot)) {
        return Ok(None);
    }
    let probe = execute_runtime_canonical_expr_node(
        runtime,
        &node.children[probe_side],
        sources[probe_side],
    )?;
    let probe_table = tables[probe_side];
    let mut keys = Vec::new();
    let mut covered = probe.len() <= PROBE_KEYS_MAX;
    if covered {
        for row in &probe {
            match resolve_runtime_field(
                row,
                fields[probe_side],
                Some(&probe_table.table),
                probe_table.alias.as_deref(),
            ) {
                None | Some(Value::Null) => {}
                // The index of the document has the keys of numbers and text.
                Some(
                    Value::Decimal(_)
                    | Value::DecimalText(_)
                    | Value::Date(_)
                    | Value::TimestampMs(_)
                    | Value::Uuid(_),
                ) => {
                    covered = false;
                    break;
                }
                Some(value) => match join_hash_key(&value) {
                    Some(key) => keys.push(key),
                    None => {
                        covered = false;
                        break;
                    }
                },
            }
        }
    }
    keys.sort_unstable();
    keys.dedup();
    let candidates = if covered && current() {
        indexes
            .hash
            .lookup_join_batch(collection, &index.name, &keys)
            .map_err(|error| RedDBError::Internal(error.to_string()))?
    } else {
        None
    };
    let mut documents = None;
    if let Some(mut candidates) = candidates {
        // Match the physical scan order before the existing join loop.
        // A seal can move a segment between the growing and sealed scans.
        candidates
            .postings
            .sort_unstable_by_key(|(key, rid)| (*rid, *key));
        candidates.postings.dedup();
        let projected = required_document_fields(query, left, column)
            .filter(|_| probe.iter().all(has_numeric_identity));
        documents = load_documents(
            runtime,
            document,
            fields[document_side],
            &candidates,
            projected.as_deref(),
        )?;
    }
    let (documents, memory) = match documents {
        Some((records, memory)) if current() => (records, Some(memory)),
        stale => {
            drop(stale);
            let documents = execute_runtime_canonical_expr_node(
                runtime,
                &node.children[document_side],
                sources[document_side],
            )?;
            (documents, None)
        }
    };
    let inputs = if document_side == 0 {
        (documents, probe)
    } else {
        (probe, documents)
    };
    Ok(Some((inputs, memory)))
}

fn required_document_fields(
    query: &JoinQuery,
    left: &TableQuery,
    key: &str,
) -> Option<Vec<String>> {
    if query.filter.is_some()
        || !query.group_by.is_empty()
        || query.having.is_some()
        || effective_table_projections(left).as_slice() != [Projection::All]
    {
        return None;
    }
    let projections = effective_join_projections(query);
    if projections.is_empty() {
        return None;
    }
    // Both sides share the joined namespace. Keep requested names even when
    // they are qualified to the table, so collisions still resolve as before.
    let mut names = vec![key.to_owned()];
    for projection in &projections {
        let column = match projection {
            Projection::Column(column)
            | Projection::Alias(column, _)
            | Projection::Field(FieldRef::TableColumn { column, .. }, _) => column,
            _ => return None,
        };
        names.push(column.clone());
    }
    for order in &query.order_by {
        let (None, FieldRef::TableColumn { column, .. }) = (&order.expr, &order.field) else {
            return None;
        };
        names.push(column.clone());
    }
    if names.iter().any(|name| {
        name.is_empty() || name.contains(['.', '[', ']']) || name.eq_ignore_ascii_case("body")
    }) {
        return None;
    }
    names.extend(
        SOURCE_IDENTITY_FIELDS
            .into_iter()
            .chain([
                "rid",
                "entity_id",
                JOIN_LEFT_AGGREGATE_INPUTS,
                JOIN_RIGHT_AGGREGATE_INPUTS,
            ])
            .map(str::to_owned),
    );
    names.sort_unstable();
    names.dedup();
    Some(names)
}

fn has_numeric_identity(record: &UnifiedRecord) -> bool {
    // ORDER BY ties may fingerprint every field when no identity is available.
    let numeric = |value: &Value| matches!(value, Value::Integer(_) | Value::UnsignedInteger(_));
    record.get("rid").is_some_and(numeric) && record.get("entity_id").is_none_or(numeric)
}

fn load_documents(
    runtime: &RedDBRuntime,
    document: &TableQuery,
    field: &FieldRef,
    candidates: &JoinHashCandidates,
    projected: Option<&[String]>,
) -> RedDBResult<Option<(Vec<UnifiedRecord>, QueryBufferReservation)>> {
    let postings = &candidates.postings;
    let db = runtime.db();
    let collection = document.table.as_str();
    let Some(manager) = db.store().get_collection(collection) else {
        return Ok(None);
    };
    let id_bytes = postings.len() * std::mem::size_of::<EntityId>();
    let mut retained = postings.len() * std::mem::size_of::<UnifiedRecord>();
    let scratch = id_bytes + ROW_SCRATCH_BYTES;
    let Some(mut memory) = runtime.try_reserve_query_buffer(retained + scratch) else {
        return Ok(None);
    };
    let rids: Vec<_> = postings.iter().map(|(_, rid)| *rid).collect();
    let schema = manager.column_schema();
    let resolver = TableRowMvccReadResolver::current_statement();
    let stored = crate::runtime::record_search::StoredRows::of(&db, collection);
    let mut records = Vec::with_capacity(postings.len());
    let mut found = 0;
    let mut projected_records = 0;
    let measure = tracing::enabled!(tracing::Level::DEBUG);
    let load_started = measure.then(Instant::now);
    let mut materialization = Duration::ZERO;
    let result = manager.try_for_each_sorted_id(&rids, PROBE_ROW_BYTES_MAX, |position, entity| {
        if !matches!(entity.kind, EntityKind::TableRow { .. }) {
            return false;
        }
        if resolver.resolve_candidate(entity).is_none()
            || !db.entity_visible_at_read(collection, entity)
        {
            found += 1;
            return true;
        }
        let record_started = measure.then(Instant::now);
        let row = stored.read(entity);
        let entity = row.as_ref();
        let record = projected
            .and_then(|columns| runtime_document_record_from_entity_ref_projected(entity, columns))
            .filter(has_numeric_identity);
        projected_records += usize::from(record.is_some());
        let Some(mut record) = record
            .or_else(|| runtime_table_record_from_entity_ref_with_schema(entity, schema.as_ref()))
        else {
            return false;
        };
        set_source_collection(&mut record, collection);
        if let Some(started) = record_started {
            materialization += started.elapsed();
        }
        let actual =
            resolve_runtime_field(&record, field, Some(collection), document.alias.as_deref())
                .as_ref()
                .and_then(join_hash_key);
        if actual != Some(postings[position].0) {
            return false;
        }
        let bytes = record.retained_heap_bytes();
        let next = retained.saturating_add(bytes);
        if next.saturating_add(scratch) > DOCUMENT_WORKSPACE_MAX || !memory.try_grow(bytes) {
            return false;
        }
        retained = next;
        found += 1;
        records.push(record);
        true
    });
    let load = load_started.map_or(Duration::ZERO, |started| started.elapsed());
    match result {
        Ok(()) if found == postings.len() => {
            drop(rids);
            memory.shrink_to(retained);
            crate::runtime::function_budget::charge(found as u64)?;
            tracing::debug!(
                collection,
                candidates = found,
                resident_postings = candidates.resident_postings,
                resident_rows = candidates.resident_rows,
                retained_bytes = retained,
                projected_records,
                load_us = load.as_micros() as u64,
                materialization_us = materialization.as_micros() as u64,
                "paged HASH document join"
            );
            Ok(Some((records, memory)))
        }
        Ok(()) | Err(StoreError::ReadLimitExceeded { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
