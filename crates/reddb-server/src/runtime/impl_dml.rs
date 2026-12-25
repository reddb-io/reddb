//! DML execution: INSERT, UPDATE, DELETE via SQL AST
//!
//! Implements `execute_insert`, `execute_update`, and `execute_delete` on
//! `RedDBRuntime`.  Each method translates the parsed AST into entity-level
//! operations through the existing `RuntimeEntityPort` trait so that all
//! cross-cutting concerns (WAL, indexing, replication) are automatically
//! applied.

use crate::application::entity::{
    metadata_from_json, AppliedEntityMutation, CreateDocumentInput, CreateEdgeInput,
    CreateEntityOutput, CreateKvInput, CreateNodeInput, CreateRowInput, CreateRowsBatchInput,
    CreateVectorInput, DeleteEntityInput, PatchEntityOperation, PatchEntityOperationType,
    RowUpdateColumnRule, RowUpdateContractPlan,
};
use crate::application::ports::{
    build_row_update_contract_plan, entity_row_fields_snapshot,
    normalize_row_update_assignment_with_plan, normalize_row_update_value_for_rule,
    RuntimeEntityPort,
};
use crate::application::ttl_payload::has_internal_ttl_metadata;
use crate::runtime::mvcc::current_connection_id;
use crate::storage::query::unified::{
    sys_key_collection, sys_key_created_at, sys_key_kind, sys_key_rid, sys_key_tenant,
    sys_key_updated_at, UnifiedRecord, UnifiedResult,
};
use crate::storage::unified::MetadataValue;
use crate::storage::Metadata;
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, OnConflictAction, ReturningItem, UpdateQuery,
    UpdateTarget,
};
use reddb_rql::sql_lowering::{
    constant_value, effective_delete_filter, effective_insert_rows, effective_update_filter,
    failed_constant_cast, fold_expr_to_value,
};
use std::collections::HashMap;
use std::sync::Arc;

use super::impl_core_outer_scope::{written_table, OuterScope};
use super::insert_table_lock::{InsertTableLock, TableLockReason};
use super::record_search::StoredRows;
use super::text_comparison::refuse_filled;
use super::update_rows::PreparedRows;
use super::*;
// Insert-support and value-conversion helpers were extracted to
// `impl_dml_support` (issue #1632); import them so existing call sites keep
// using their bare names unchanged.
use super::impl_dml_support::*;
// RETURNING / update-analysis / update-target / claim helpers were extracted
// to sibling modules (issue #1633); import them so existing call sites keep
// using their bare names unchanged.
use super::impl_dml_claim::*;
use super::impl_dml_returning::*;
use super::impl_dml_update_analysis::*;
use super::impl_dml_update_target::*;
// Chain-integrity / tenant-injection / batch-flush / crypto method families
// were extracted to sibling modules (issue #1634). Their methods dispatch
// through `self`, so no glob import is needed here. The SQL TTL free functions
// are re-exported so both the execution paths below and
// `impl_dml_support`'s `use super::impl_dml::{...}` keep resolving unchanged.
pub(super) use super::impl_dml_ttl::{canonicalize_sql_ttl_metadata, resolve_sql_ttl_metadata_key};

pub(super) const UPDATE_APPLY_CHUNK_SIZE: usize = 2048;
pub(super) const TREE_CHILD_EDGE_LABEL: &str = "TREE_CHILD";
pub(super) const TREE_METADATA_PREFIX: &str = "red.tree.";

struct SqlIdentityRange {
    column: String,
    first: i64,
}

#[derive(Clone)]
pub(super) struct CompiledUpdateAssignment {
    column: String,
    expr: Expr,
    compound_op: Option<BinOp>,
    metadata_key: Option<&'static str>,
    row_rule: Option<RowUpdateColumnRule>,
}

pub(super) struct CompiledUpdatePlan {
    pub(super) static_field_assignments: Vec<(String, Value)>,
    pub(super) static_metadata_assignments: Vec<(String, MetadataValue)>,
    dynamic_assignments: Vec<CompiledUpdateAssignment>,
    post_image_policy: Option<Filter>,
    row_contract_plan: Option<RowUpdateContractPlan>,
    row_modified_columns: Vec<String>,
    row_touches_unique_columns: bool,
    /// The SET list names a column of a standalone UNIQUE index.
    touches_unique_index: bool,
}

#[derive(Default)]
pub(super) struct MaterializedUpdateAssignments {
    pub(super) dynamic_field_assignments: Vec<(String, Value)>,
    pub(super) dynamic_metadata_assignments: Vec<(String, MetadataValue)>,
}

fn resolve_excluded_assignment(
    expr: &Expr,
    excluded_fields: &[(String, Value)],
) -> RedDBResult<Expr> {
    let mut resolved = expr.clone();
    super::having_exists::rewrite_expr(&mut resolved, &mut |part| match part {
        Expr::Column {
            field: FieldRef::TableColumn { table, column },
            span,
        } if table.eq_ignore_ascii_case("excluded") => {
            let value = excluded_fields
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(column))
                .map(|(_, value)| value.clone())
                .ok_or_else(|| {
                    RedDBError::Query(format!(
                        "ON CONFLICT EXCLUDED references unknown insert column '{column}'"
                    ))
                })?;
            let span = *span;
            *part = Expr::Literal { value, span };
            Ok(true)
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => Ok(true),
        _ => Ok(false),
    })?;
    Ok(resolved)
}

fn conflict_columns_match(index_columns: &[String], target_columns: &[String]) -> bool {
    index_columns.len() == target_columns.len()
        && index_columns.iter().all(|index_column| {
            target_columns
                .iter()
                .any(|target_column| target_column.eq_ignore_ascii_case(index_column))
        })
}

fn conflict_index_key(fields: &[(String, Value)], columns: &[String]) -> Option<Vec<Value>> {
    columns
        .iter()
        .map(|column| {
            super::index_store::index_field_value(fields, column)
                .filter(|value| !matches!(value.as_ref(), Value::Null))
                .map(|value| value.into_owned())
        })
        .collect()
}

fn document_on_conflict_fields(
    stored_fields: &[(String, Value)],
    body: &crate::json::Value,
) -> RedDBResult<Vec<(String, Value)>> {
    let mut fields = stored_fields.to_vec();
    if let crate::json::Value::Object(object) = body {
        for (name, value) in object {
            fields.push((
                name.clone(),
                crate::application::entity::json_to_storage_value(value)?,
            ));
        }
    }
    Ok(fields)
}

impl RedDBRuntime {
    fn conflict_unique_indexes(
        &self,
        collection: &str,
        target: Option<&[String]>,
    ) -> RedDBResult<Vec<super::index_store::RegisteredIndex>> {
        let mut indexes = self
            .index_store_ref()
            .list_indices(collection)
            .into_iter()
            .filter(|index| index.unique)
            .collect::<Vec<_>>();
        if let Some(target) = target {
            indexes.retain(|index| conflict_columns_match(&index.columns, target));
            if indexes.is_empty() {
                return Err(RedDBError::Query(format!(
                    "no unique index on collection '{}' matches ON CONFLICT ({})",
                    collection,
                    target.join(", ")
                )));
            }
        }
        Ok(indexes)
    }

    /// The `rid` of the item that already has the unique key. It stays the
    /// same when an update stores a new version with its own ID.
    fn unique_index_conflict_id(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        target: Option<&[String]>,
    ) -> RedDBResult<Option<EntityId>> {
        let indexes = self.conflict_unique_indexes(collection, target)?;
        let Some(manager) = self.inner.db.snapshot().store().get_collection(collection) else {
            return Ok(None);
        };
        let stored = StoredRows::of(&self.db(), collection);
        let check_entity = |entity: UnifiedEntity,
                            columns: &[String],
                            proposed_key: &[Value]|
         -> RedDBResult<Option<EntityId>> {
            let Some(record) = runtime_any_record_from_entity_ref(&stored.read(&entity)) else {
                return Ok(None);
            };
            let existing_fields = record
                .iter_fields()
                .map(|(name, value)| (name.as_ref().to_string(), value.clone()))
                .collect::<Vec<_>>();
            if self.snapshot_manager().is_aborted(entity.xmin) {
                self.index_store_ref()
                    .index_entity_delete(collection, entity.id, &existing_fields)
                    .map_err(RedDBError::Internal)?;
                return Ok(None);
            }
            if conflict_index_key(&existing_fields, columns)
                .is_some_and(|existing_key| existing_key.as_slice() == proposed_key)
            {
                let conflicting_xid = entity.xmin;
                if self.snapshot_manager().is_active(conflicting_xid)
                    && !self.own_transaction_xids().contains(&conflicting_xid)
                {
                    return Err(crate::runtime::insert_wait::key_owned_by(conflicting_xid, format!(
                        "serialization conflict: ON CONFLICT key in '{collection}' is owned by active transaction {conflicting_xid}; retry the statement after that transaction resolves"
                    )));
                }
                return Ok(Some(entity.logical_id()));
            }
            Ok(None)
        };

        for index in indexes {
            let Some(proposed_key) = conflict_index_key(fields, &index.columns) else {
                continue;
            };
            // O(1) unique-index hash pocket lookup instead of scanning and
            // cloning every entity in the collection via `manager.query_all`.
            if let Some(key_bytes) = super::index_store::unique_index_key(&index.columns, fields) {
                let pocket = index.hash_lookup_name();
                if let Ok(candidates) = self
                    .index_store_ref()
                    .hash_lookup(collection, &pocket, &key_bytes)
                {
                    for candidate_id in candidates {
                        let Some(entity) = self
                            .inner
                            .db
                            .snapshot()
                            .store()
                            .get(collection, candidate_id)
                        else {
                            continue;
                        };
                        if let Some(hit) = check_entity(entity, &index.columns, &proposed_key)? {
                            return Ok(Some(hit));
                        }
                    }
                    continue;
                }
            }
            for entity in manager.query_all(|_| true) {
                if let Some(hit) = check_entity(entity, &index.columns, &proposed_key)? {
                    return Ok(Some(hit));
                }
            }
        }
        Ok(None)
    }

    fn on_conflict_unique_index_conflict_id(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        target: Option<&[String]>,
    ) -> RedDBResult<Option<EntityId>> {
        let selected = self.unique_index_conflict_id(collection, fields, target)?;
        if selected.is_some() || target.is_none() {
            return Ok(selected);
        }
        if self
            .unique_index_conflict_id(collection, fields, None)?
            .is_some()
        {
            return Err(RedDBError::Query(format!(
                "unique index conflict on collection '{collection}' is not covered by ON CONFLICT ({})",
                target.unwrap_or_default().join(", ")
            )));
        }
        Ok(None)
    }

    fn has_unique_index_conflict_with_fields(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        existing_fields: &[Vec<(String, Value)>],
        target: Option<&[String]>,
    ) -> RedDBResult<bool> {
        for index in self.conflict_unique_indexes(collection, target)? {
            let Some(proposed_key) = conflict_index_key(fields, &index.columns) else {
                continue;
            };
            if existing_fields.iter().any(|existing| {
                conflict_index_key(existing, &index.columns)
                    .is_some_and(|existing_key| existing_key == proposed_key)
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn has_on_conflict_unique_index_conflict_with_fields(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        existing_fields: &[Vec<(String, Value)>],
        target: Option<&[String]>,
    ) -> RedDBResult<bool> {
        let selected = self.has_unique_index_conflict_with_fields(
            collection,
            fields,
            existing_fields,
            target,
        )?;
        if selected || target.is_none() {
            return Ok(selected);
        }
        if self.has_unique_index_conflict_with_fields(collection, fields, existing_fields, None)? {
            return Err(RedDBError::Query(format!(
                "unique index conflict on collection '{collection}' is not covered by ON CONFLICT ({})",
                target.unwrap_or_default().join(", ")
            )));
        }
        Ok(false)
    }

    fn execute_unique_index_conflict_update(
        &self,
        raw_query: &str,
        insert: &InsertQuery,
        conflict_id: EntityId,
        target: UpdateTarget,
        excluded_fields: &[(String, Value)],
        assignments: &[(String, Expr)],
    ) -> RedDBResult<RuntimeQueryResult> {
        let assignment_exprs = assignments
            .iter()
            .map(|(column, expr)| {
                Ok((
                    column.clone(),
                    resolve_excluded_assignment(expr, excluded_fields)?,
                ))
            })
            .collect::<RedDBResult<Vec<_>>>()?;
        let literal_assignments = assignment_exprs
            .iter()
            .filter_map(|(column, expr)| constant_value(expr).map(|value| (column.clone(), value)))
            .collect();
        let update = UpdateQuery {
            table: insert.table.clone(),
            source: None,
            target,
            compound_assignment_ops: vec![None; assignment_exprs.len()],
            assignment_exprs,
            assignments: literal_assignments,
            where_expr: None,
            filter: Some(Filter::Compare {
                field: FieldRef::column("", "rid"),
                op: CompareOp::Eq,
                value: Value::UnsignedInteger(conflict_id.raw()),
            }),
            ttl_ms: None,
            expires_at_ms: None,
            with_metadata: Vec::new(),
            returning: insert.returning.clone(),
            keyword_names: Vec::new(),
            claim_limit: None,
            claim_exact: false,
            order_by: Vec::new(),
            limit: None,
            suppress_events: insert.suppress_events,
        };
        self.execute_update(raw_query, &update)
    }

    /// ADR 0067 (#1710): resolve the model of an unmarked bare-VALUES
    /// INSERT from the catalog, making the marker rule real — *a model
    /// marker exists only where it disambiguates what the catalog cannot
    /// know.*
    ///
    /// `INSERT INTO c VALUES ({…})` has no column list and no model marker,
    /// so the parser leaves `entity_type = Row` with an empty column list.
    /// Only that exact shape is a candidate for inference — every other
    /// INSERT (an explicit column list, or an explicit `DOCUMENT` / `NODE`
    /// / `VECTOR` / … marker) is returned untouched.
    ///
    /// * existing **document** collection → rewritten to a `DOCUMENT`
    ///   insert so the body routes through document creation, exactly the
    ///   path the explicit marker takes;
    /// * existing **non-document** collection → the bare form does not
    ///   apply; reported with a model-oriented error;
    /// * unknown collection → didactic error naming both recourses (the
    ///   `DOCUMENT` assertion form or `CREATE DOCUMENT` first).
    fn infer_unmarked_document_insert(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Option<InsertQuery>> {
        if !matches!(query.entity_type, InsertEntityType::Row) || !query.columns.is_empty() {
            return Ok(None);
        }
        match self
            .db()
            .collection_contract_arc(&query.table)
            .map(|contract| contract.declared_model)
        {
            Some(crate::catalog::CollectionModel::Document) => {
                let mut rewritten = query.clone();
                rewritten.entity_type = InsertEntityType::Document;
                rewritten.columns = vec!["body".to_string()];
                Ok(Some(rewritten))
            }
            Some(other) => Err(RedDBError::InvalidOperation(format!(
                "collection '{table}' is declared as '{model}'; the bare \
                 `INSERT INTO {table} VALUES (…)` form is the document body shorthand — \
                 write an explicit column list (`INSERT INTO {table} (col, …) VALUES (…)`) \
                 to insert into a {model} collection",
                table = query.table,
                model = crate::runtime::ddl::polymorphic_resolver::model_name(other),
            ))),
            None => Err(RedDBError::InvalidOperation(format!(
                "collection '{table}' does not exist and the INSERT carries no model marker; \
                 write `INSERT INTO {table} DOCUMENT VALUES ({{…}})` to create it as a document \
                 (idempotent), or run `CREATE DOCUMENT {table}` first",
                table = query.table,
            ))),
        }
    }

    /// Resolve the model of an unmarked UPDATE from the catalog (ADR 0067,
    /// #1711). The `DOCUMENTS` / `ROWS` / `KV` UPDATE markers were removed, so
    /// an unmarked UPDATE parses to the `Rows` target; the catalog is the
    /// single source of truth for the collection's model. An existing document
    /// collection is rewritten to the `Documents` target (the runtime routes
    /// body / patch semantics off the target the explicit marker used to set);
    /// a KV collection to `Kv` so the key-immutability guard still fires. Table
    /// and unknown collections keep the `Rows` default.
    ///
    /// Dotted assignment targets (`SET a.b.c = …`) parse for every target — the
    /// model is not a parse-time fact — but they are legal only on a document
    /// collection and rejected here with a clear model-oriented error off it.
    fn resolve_unmarked_update_target(
        &self,
        query: &UpdateQuery,
    ) -> RedDBResult<Option<UpdateQuery>> {
        // NODES / EDGES are explicit, user-declared graph targets — never
        // inferred. Dotted paths off a graph target are still off-model.
        if matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges) {
            ensure_update_dotted_targets_allowed(query, false)?;
            return Ok(None);
        }
        let declared_model = self
            .db()
            .collection_contract_arc(&query.table)
            .map(|contract| contract.declared_model);
        let is_document = matches!(
            declared_model,
            Some(crate::catalog::CollectionModel::Document)
        );
        ensure_update_dotted_targets_allowed(query, is_document)?;
        let inferred = match declared_model {
            Some(crate::catalog::CollectionModel::Document) => UpdateTarget::Documents,
            Some(crate::catalog::CollectionModel::KV) => UpdateTarget::Kv,
            _ => return Ok(None),
        };
        let mut rewritten = query.clone();
        rewritten.target = inferred;
        Ok(Some(rewritten))
    }

    /// Execute INSERT INTO table [entity_type] (cols) VALUES (vals), ...
    ///
    /// Each row in `query.values` is zipped with `query.columns` to produce a
    /// set of named fields, which is then dispatched based on entity_type.
    pub fn execute_insert(
        &self,
        raw_query: &str,
        query: &InsertQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        use reddb_rql::sql_lowering::is_insert_current_timestamp;
        let mut from_select;
        let query = if let Some(source) = &query.source {
            self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
            let result = self.execute_query_expr((**source).clone())?.result;
            let mut names = std::collections::HashSet::new();
            if result.columns.iter().any(|column| !names.insert(column)) {
                return Err(RedDBError::Query(
                    "INSERT SELECT needs distinct output names; assign aliases to repeated names"
                        .into(),
                ));
            }
            from_select = query.clone();
            if from_select.columns.is_empty() {
                let contract = self
                    .db()
                    .collection_contract_arc(&query.table)
                    .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;
                let table = contract.table_def.as_ref().ok_or_else(|| {
                    RedDBError::InvalidOperation(
                        "INSERT SELECT without a target column list requires a declared table"
                            .into(),
                    )
                })?;
                // PostgreSQL maps a shorter SELECT to the leading declared
                // columns. The regular INSERT path fills remaining defaults.
                from_select.columns = table
                    .columns
                    .iter()
                    .take(result.columns.len())
                    .map(|column| column.name.clone())
                    .collect();
            }
            if result.columns.len() != from_select.columns.len() {
                return Err(RedDBError::Query(format!(
                    "INSERT column count ({}) does not match SELECT column count ({})",
                    from_select.columns.len(),
                    result.columns.len()
                )));
            }
            from_select.source = None;
            from_select.values = result
                .records
                .iter()
                .map(|record| {
                    result
                        .columns
                        .iter()
                        .map(|column| record.get(column).cloned().unwrap_or(Value::Null))
                        .collect()
                })
                .collect();
            if from_select.values.len() > 1
                && matches!(
                    from_select
                        .on_conflict
                        .as_ref()
                        .map(|clause| &clause.action),
                    Some(OnConflictAction::DoUpdate { .. })
                )
            {
                return self.execute_insert_batch_transaction(raw_query, &from_select, true);
            }
            &from_select
        } else {
            query
        };
        let mut resolved;
        let query = if query
            .value_exprs
            .iter()
            .flatten()
            .any(is_insert_current_timestamp)
        {
            resolved = query.clone();
            let timestamp = Value::TimestampMs(super::sql_transaction_timestamp_ms());
            for expr in resolved
                .value_exprs
                .iter_mut()
                .flatten()
                .filter(|expr| is_insert_current_timestamp(expr))
            {
                *expr = reddb_rql::ast::Expr::Literal {
                    value: timestamp.clone(),
                    span: expr.span(),
                };
            }
            resolved.values = effective_insert_rows(&resolved).map_err(RedDBError::Query)?;
            &resolved
        } else {
            query
        };
        let vector_autocommit = Self::is_vector_batch(query) && self.current_xid().is_none();
        let _turbo_batch = if vector_autocommit {
            self.begin_turbo_batch(&query.table)?
        } else {
            None
        };
        // Primary replication stages its logical outbox against the connection
        // transaction. An autocommit insert XID alone would publish each change
        // before the local data batch commits.
        if (vector_autocommit || (self.is_document_batch(query) && self.current_xid().is_none()))
            && self.primary_replication().is_some()
        {
            return self.execute_insert_batch_transaction(raw_query, query, false);
        }
        let identity = self.allocate_sql_identity_ranges(query)?;
        self.insert_after_key_owner(query, || {
            self.with_graph_insert_for_dml(query, || {
                self.execute_insert_inner(raw_query, query, false, &identity)
            })
        })
    }

    fn allocate_sql_identity_ranges(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Vec<SqlIdentityRange>> {
        let Some(contract) = self.db().collection_contract_arc(&query.table) else {
            return Ok(Vec::new());
        };
        let Some(table) = &contract.table_def else {
            return Ok(Vec::new());
        };
        let mut generated = Vec::new();
        for column in &table.columns {
            let Some(generation) = column.metadata.get("identity_generation") else {
                continue;
            };
            if query.columns.contains(&column.name) {
                if generation == "ALWAYS" && !self.importing_dump(&query.table) {
                    return Err(RedDBError::Query(format!(
                        "cannot insert a non-default value into identity column '{}'",
                        column.name
                    )));
                }
            } else {
                generated.push(column);
            }
        }
        if generated.is_empty() {
            return Ok(Vec::new());
        }
        let row_count = if query.value_exprs.is_empty() {
            query.values.len()
        } else {
            query.value_exprs.len()
        };
        if row_count == 0 {
            return Ok(Vec::new());
        }
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_insert_column_policy(query)?;
        if UnifiedStore::deferred_store_wal_capture_active() {
            return Err(RedDBError::InvalidOperation(
                "cannot allocate a SQL identity inside an active store publication".into(),
            ));
        }
        let row_count = i64::try_from(row_count).map_err(|_| {
            RedDBError::Query("identity batch exceeds the sequence capacity".into())
        })?;
        let store = self.db().store();
        let _publication = store.vault_publication_lock.lock();
        let mut ranges = Vec::with_capacity(generated.len());
        for column in generated {
            let sequence = column.metadata.get("identity_sequence").ok_or_else(|| {
                RedDBError::Internal("identity column is missing its sequence metadata".into())
            })?;
            let key = format!("sql.identity.{sequence}");
            let previous = match store.try_get_storage_metadata(&key)? {
                None => 0,
                Some(Value::Text(value)) => value
                    .parse::<i64>()
                    .ok()
                    .filter(|&value| value > 0)
                    .ok_or_else(|| RedDBError::Internal("invalid SQL identity counter".into()))?,
                _ => return Err(RedDBError::Internal("invalid SQL identity counter".into())),
            };
            let maximum = match column.metadata.get("ddl_data_type").map(String::as_str) {
                Some("SMALLINT" | "INT2") => i64::from(i16::MAX),
                _ if column.data_type == reddb_types::DataType::BigInt => i64::MAX,
                _ => i64::from(i32::MAX),
            };
            let last = previous
                .checked_add(row_count)
                .filter(|&last| last <= maximum)
                .ok_or_else(|| {
                    RedDBError::Query(format!(
                        "identity sequence for '{}' is exhausted",
                        column.name
                    ))
                })?;
            store.publish_sql_identity_current(&key, last)?;
            ranges.push(SqlIdentityRange {
                column: column.name.clone(),
                first: previous + 1,
            });
        }
        Ok(ranges)
    }

    pub(super) fn has_multiple_insert_rows(query: &InsertQuery) -> bool {
        // Match effective_insert_rows, including INSERT SELECT after lowering.
        if query.value_exprs.is_empty() {
            query.values.len() > 1
        } else {
            query.value_exprs.len() > 1
        }
    }

    pub(super) fn is_vector_batch(query: &InsertQuery) -> bool {
        matches!(query.entity_type, InsertEntityType::Vector)
            && Self::has_multiple_insert_rows(query)
    }

    pub(super) fn is_document_batch(&self, query: &InsertQuery) -> bool {
        // The bare VALUES shorthand is resolved later by infer_unmarked_document_insert.
        Self::has_multiple_insert_rows(query)
            && (matches!(query.entity_type, InsertEntityType::Document)
                || (matches!(query.entity_type, InsertEntityType::Row)
                    && query.columns.is_empty()
                    && self
                        .db()
                        .collection_contract_arc(&query.table)
                        .is_some_and(|c| {
                            c.declared_model == crate::catalog::CollectionModel::Document
                        })))
    }

    fn execute_insert_batch_transaction(
        &self,
        raw_query: &str,
        query: &InsertQuery,
        batch_upsert: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let connection = current_connection_id();
        let autocommit = self.current_xid().is_none();
        // Savepoints keep a failed bulk upsert from leaving its prefix in a
        // surviving outer transaction. Autocommit publishes the batch once.
        let savepoint = format!(
            "reddb_upsert_{}",
            crate::crypto::uuid::Uuid::new_v4()
                .to_string()
                .replace("-", "")
        );
        if autocommit {
            self.execute_query_inner("BEGIN")?;
        } else {
            self.execute_query_inner(&format!("SAVEPOINT {savepoint}"))?;
        }
        let mutation = super::row_reservation::undone_on_error(|| {
            let identity = self.allocate_sql_identity_ranges(query)?;
            self.with_graph_insert_for_dml(query, || {
                self.execute_insert_inner(raw_query, query, batch_upsert, &identity)
            })
        });
        match mutation {
            Ok(result) => {
                if autocommit {
                    self.execute_query_inner("COMMIT")?;
                } else {
                    self.execute_query_inner(&format!("RELEASE SAVEPOINT {savepoint}"))?;
                }
                Ok(result)
            }
            Err(error) => {
                if autocommit {
                    self.rollback_connection(connection)?;
                } else {
                    self.execute_query_inner(&format!("ROLLBACK TO SAVEPOINT {savepoint}"))?;
                    self.execute_query_inner(&format!("RELEASE SAVEPOINT {savepoint}"))?;
                }
                Err(error)
            }
        }
    }

    /// Store one plain row under the lock of its key. A statement with a login
    /// or a tenant comes this way. The rest of `execute_insert_inner` locks the
    /// table, and then the row waits for every point `UPDATE` that waits for
    /// the disk. An outer error says why the statement needs the rest.
    fn insert_row_with_key_lock(
        &self,
        raw_query: &str,
        query: &InsertQuery,
    ) -> Result<RedDBResult<RuntimeQueryResult>, TableLockReason> {
        if self.current_xid().is_some() {
            return Err(TableLockReason::Transaction);
        }
        if super::execution_context::VisitorInsert::active() {
            return Err(TableLockReason::Other);
        }
        let plan = self.bound_row_insert_plan(query)?;
        // The order of these checks is the order of the errors below.
        if let Err(error) = crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &query.table,
            crate::runtime::collection_contract::MutationKind::Insert,
        )
        .and_then(|()| self.check_insert_column_policy(query))
        {
            return Ok(Err(error));
        }
        let mut rows = effective_insert_rows(query).map_err(|_| TableLockReason::Other)?;
        let row = rows
            .pop()
            .filter(|row| {
                rows.is_empty()
                    && row.len() == query.columns.len()
                    // `SECRET()` and `PASSWORD()` are resolved below.
                    && !row
                        .iter()
                        .any(crate::storage::unified::store::secret_guard::has_plaintext_marker)
            })
            .ok_or(TableLockReason::Other)?;
        let _sql_insert = super::execution_context::SqlInsertScope::enter(&query.table);
        let _table_lock = InsertTableLock::because(plan.table_lock);
        let returning = query.returning.as_deref();
        let given = || query.columns.iter().cloned().zip(row.iter().cloned());
        let given = vec![returning.map_or_else(Vec::new, |_| given().collect())];
        let stored = self.create_single_row_columnar_fast(&plan, row, returning.is_some());
        Ok(stored.map(|(inserted, output)| {
            if inserted > 0 {
                self.note_table_write(&query.table);
            }
            let mut result = RuntimeQueryResult::dml_result(
                raw_query.to_string(),
                inserted as u64,
                "insert",
                "runtime-dml",
            );
            if let (Some(items), Some(output)) = (returning, output) {
                let outputs = [output];
                let rows = row_insert_returning_snapshots(&outputs, given);
                result.result = build_returning_result(items, &rows, Some(&outputs));
            }
            result
        }))
    }

    fn execute_insert_inner(
        &self,
        raw_query: &str,
        query: &InsertQuery,
        batch_upsert: bool,
        identity: &[SqlIdentityRange],
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let _row_policies = self.prepare_insert_policies(query)?;
        let table_lock = if identity.is_empty() {
            match self.insert_row_with_key_lock(raw_query, query) {
                Ok(result) => return result,
                Err(reason) => reason,
            }
        } else {
            TableLockReason::Identity
        };
        let _table_lock = InsertTableLock::because(table_lock);
        // A plain INSERT adds rows and index entries and removes none, so it
        // leaves no index behind a concurrent reader. An upsert can update.
        let _indexed_mutation = query
            .on_conflict
            .is_some()
            .then(|| self.index_store_ref().begin_indexed_mutation(&query.table));
        let versioned = self.vcs_is_versioned(&query.table)?;
        // A key/value write takes the locks of its keys before these two.
        let keyed = query.entity_type == InsertEntityType::Kv;
        let branch_locks = (!keyed
            && (versioned || self.needs_constraint_publication(&query.table)))
        .then(|| self.locks_to_change(&query.table));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = (!keyed || query.on_conflict.is_some())
            .then(|| {
                crate::application::collection_contract_enforcer::row_constraint_lock(
                    self,
                    &query.table,
                )
            })
            .flatten();
        // One writer below checks and stores all rows of a plain INSERT. It locks
        // what it needs, and waits for the disk without a lock where it can. A
        // statement that reads rows before it writes keeps the table from here on.
        // `RETURNING` reads only the rows that the statement has stored.
        let keeps_table = !matches!(query.entity_type, InsertEntityType::Row)
            || query.on_conflict.is_some()
            || query.auto_embed.is_some()
            || _branch_publication.is_some()
            || crate::runtime::blockchain_kind::try_is_chain_for_db(
                &self.inner.db.snapshot(),
                &query.table,
            )?;
        let mut outer_constraint_guard = constraint_lock
            .as_ref()
            .filter(|_| keeps_table)
            .map(|lock| lock.lock());
        // CollectionContract gate (#49): single entry point for the
        // operator's collection-level write rules. Today this is a
        // no-op for INSERT (APPEND ONLY permits insert); routing
        // through the gate now means future contract bits — versioned,
        // vault-only writes — plug in once instead of per verb.
        crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &query.table,
            crate::runtime::collection_contract::MutationKind::Insert,
        )?;
        // ADR 0087: per-row TTL / EXPIRES AT is forbidden on Ledger tables
        // because deleting a middle block breaks the cryptographic hash chain.
        if (query.ttl_ms.is_some() || query.expires_at_ms.is_some())
            && self
                .db()
                .collection_contract_arc(&query.table)
                .is_some_and(|contract| contract.is_ledger())
        {
            return Err(RedDBError::InvalidOperation(format!(
                "ledger collection '{}' does not allow per-row TTL or EXPIRES AT because deleting a block breaks the hash chain",
                query.table
            )));
        }
        // ADR 0067 (#1710): catalog model inference for the unmarked
        // bare-VALUES INSERT. `INSERT INTO c VALUES ({…})` carries no
        // column list and no model marker (parsed as a Row insert with an
        // empty column list); resolve the model from the catalog so an
        // existing document collection routes to document creation and an
        // unknown collection surfaces a didactic error. Runs before tenant
        // injection so a rewritten document insert is tenant-scoped like
        // the explicit `DOCUMENT` marker path.
        let inferred_owned;
        let query = match self.infer_unmarked_document_insert(query)? {
            Some(rewritten) => {
                inferred_owned = rewritten;
                &inferred_owned
            }
            None => query,
        };
        // Phase 2.5.4 table-scoped tenancy: if the target table is
        // tenant-scoped and the user didn't name the tenant column,
        // auto-inject it with the thread-local `CURRENT_TENANT()`
        // value. Explicit values must match the active transport/session
        // tenant; an unbound platform caller may still write on behalf of a
        // tenant. An unbound tenant on an implicit-fill path errors up front
        // rather than producing a row the RLS policy would silently hide.
        let augmented_owned;
        let query = match self.maybe_inject_tenant_column(query)? {
            Some(new_q) => {
                augmented_owned = new_q;
                &augmented_owned
            }
            None => query,
        };
        if query.on_conflict.is_some()
            && !matches!(
                query.entity_type,
                InsertEntityType::Row
                    | InsertEntityType::Document
                    | InsertEntityType::Node
                    | InsertEntityType::Edge
            )
        {
            return Err(RedDBError::InvalidOperation(
                "ON CONFLICT is supported for table rows, documents, graph nodes, and graph edges"
                    .to_string(),
            ));
        }
        let select_conflict = query
            .on_conflict
            .as_ref()
            .filter(|clause| matches!(clause.action, OnConflictAction::DoSelect));
        let select_returning = select_conflict
            .map(|clause| self.validate_insert_conflict_select(query, clause))
            .transpose()?
            .map(|columns| {
                columns
                    .into_iter()
                    .map(ReturningItem::Column)
                    .collect::<Vec<_>>()
            });
        if query.entity_type != InsertEntityType::Row
            && matches!(
                query.on_conflict.as_ref().map(|clause| &clause.action),
                Some(OnConflictAction::DoUpdate {
                    predicate: Some(_),
                    ..
                })
            )
        {
            return Err(RedDBError::InvalidOperation(
                "ON CONFLICT DO UPDATE WHERE requires a table".into(),
            ));
        }
        let conflict_predicate = self.resolve_conflict_subqueries(query)?;
        self.check_insert_column_policy(query)?;
        let _sql_insert = super::execution_context::SqlInsertScope::enter(&query.table);
        let resolved_auto_embed = if let Some(ref embed_config) = query.auto_embed {
            // Empty provider → resolve via the embeddings task pointer
            // (ADR-0068 §5); an explicit `USING` overrides it. A modality-
            // incapable provider fails didactically here.
            let provider =
                crate::ai::resolve_embeddings_provider_from_runtime(self, &embed_config.provider)?;
            // S3 / #711: planner-level provider gate. Runs before the
            // local-model preflight and the API-key resolver so neither
            // side-effect fires when policy denies.
            crate::runtime::ai::provider_gate::enforce(self, &provider)?;
            if matches!(provider, crate::ai::AiProvider::Local) {
                crate::runtime::ai::local_embedding::ensure_local_embedding_available()?;
                // Issue #682 — pre-flight the local model registry before
                // any row write. Missing model, uninstalled artifacts,
                // wrong task, and disabled-feature failures surface as
                // deterministic errors that leave the target collection
                // untouched, satisfying the "no partial writes on
                // embedding failure" criterion for the failure modes
                // owned by the local provider.
                let model_name = embed_config.model.as_deref().map(str::trim).unwrap_or("");
                if model_name.is_empty() {
                    return Err(RedDBError::Query(
                        "AUTO EMBED with provider=local requires MODEL '<registered-model-name>'; \
                         the local provider does not have an implicit default model"
                            .to_string(),
                    ));
                }
                crate::runtime::ai::local_embedding::preflight_local_embedding(
                    &self.inner.db.snapshot(),
                    model_name,
                )?;
            }
            let connection = if matches!(provider, crate::ai::AiProvider::Local) {
                None
            } else {
                #[cfg(target_os = "wasi")]
                if std::env::var("REDDB_BROWSER_PROVIDER_REQUESTS").as_deref() != Ok("1") {
                    return Err(RedDBError::Query(
                        "browser provider requests are disabled".into(),
                    ));
                }
                Some(crate::ai::resolve_connection_from_runtime(
                    &provider, None, self,
                )?)
            };
            let model = crate::ai::resolve_embeddings_model_from_runtime(
                self,
                &provider,
                embed_config.model.as_deref(),
            );
            Some((provider, model, connection, &embed_config.fields))
        } else {
            None
        };

        let mut inserted_count: u64 = 0;
        let mut effective_rows =
            effective_insert_rows(query).map_err(|msg| RedDBError::Query(msg.to_string()))?;
        if select_conflict.is_some() && effective_rows.len() != 1 {
            return Err(RedDBError::InvalidOperation(
                "ON CONFLICT DO SELECT requires a single table row".into(),
            ));
        }
        if !batch_upsert
            && effective_rows.len() > 1
            && matches!(
                query.on_conflict.as_ref().map(|clause| &clause.action),
                Some(OnConflictAction::DoUpdate { .. })
            )
        {
            return Err(RedDBError::InvalidOperation(
                "multi-row ON CONFLICT DO UPDATE is not supported atomically; execute one proposed row per statement"
                    .to_string(),
            ));
        }

        // Every branch below writes these values, so no branch can store a
        // `SECRET()` or `PASSWORD()` literal in plain text.
        self.resolve_crypto_sentinels(effective_rows.iter_mut().flatten())?;

        // Ensure the collection exists (auto-create on first insert).
        let store = self.inner.db.snapshot().store();
        let _ = store.get_or_create_collection(&query.table);
        let contract = self.db().collection_contract_arc(&query.table);
        let declared_model = contract.as_ref().map(|contract| contract.declared_model);
        let secret_columns: Vec<bool> = query
            .columns
            .iter()
            .map(|column| {
                contract.as_ref().is_some_and(|contract| {
                    contract.declared_columns.iter().any(|declared| {
                        declared.name == *column
                            && declared.data_type.eq_ignore_ascii_case("secret")
                    })
                })
            })
            .collect();
        if query.on_conflict.is_some()
            && matches!(
                declared_model,
                Some(crate::catalog::CollectionModel::TIME_SERIES)
            )
        {
            return Err(RedDBError::InvalidOperation(
                "ON CONFLICT is not supported for time-series collections".to_string(),
            ));
        }

        // One collection-scoped acquisition per upsert statement. Conflict
        // discovery currently scans the collection, so the lock is not the
        // dominant cost; it closes the check-then-insert race for every model
        // until unique indexes become the atomic arbiter themselves.
        let topology = self
            .index_store_ref()
            .collection_topology_lock(&query.table);
        let lock_topology = || {
            super::mutation::RowIndexTopologyGuard::for_insert(&topology, || {
                (query.columns.iter().any(|column| column == "id")
                    || self.declares_column(&query.table, "id"))
                    && self.index_store_ref().needs_auto_id_index_for_schema(
                        &query.table,
                        &["id".to_string()],
                        store.config().auto_index_id,
                    )
            })
        };
        let _conflict_topology = query.on_conflict.is_some().then(lock_topology);
        let conflict_rmw_lock = query.on_conflict.as_ref().map(|_| {
            self.inner
                .rmw_locks
                .lock_for(&query.table, "__collection_on_conflict_insert__")
        });
        let _conflict_rmw_guard = conflict_rmw_lock.as_ref().map(|lock| lock.lock());
        // An autocommit writer can publish while this statement waits for
        // admission. Take the conflict snapshot after acquiring the lock.
        let (_conflict_snapshot, _conflict_retention) =
            if select_conflict.is_some() && self.current_xid().is_none() {
                let manager = self.snapshot_manager();
                let (snapshot, retention) = manager.fresh_retained_snapshot();
                let branch = if versioned {
                    self.vcs_branch_read_view(&snapshot, None)?
                } else {
                    None
                };
                let context = super::impl_core::SnapshotContext {
                    branch,
                    snapshot,
                    manager,
                    own_xids: self.own_transaction_xids(),
                    requires_index_fallback: true,
                    hidden_writers_only: false,
                    serializable_reader: None,
                };
                (
                    Some(super::impl_core::CurrentSnapshotGuard::install(context)),
                    Some(retention),
                )
            } else {
                (None, None)
            };

        let mut returning_snapshots: Option<Vec<Vec<(String, Value)>>> =
            if query.returning.is_some() {
                Some(Vec::with_capacity(effective_rows.len()))
            } else {
                None
            };
        let mut returning_result: Option<UnifiedResult> = None;
        let mut conflict_returning_records: Vec<UnifiedRecord> = Vec::new();
        let mut auto_embed_ids = Vec::new();

        if matches!(query.entity_type, InsertEntityType::Row)
            && !matches!(
                declared_model,
                Some(crate::catalog::CollectionModel::TIME_SERIES)
            )
        {
            // Issue #523 + #524: blockchain collections seal each row into the
            // chain. When the caller omits the reserved columns, the engine
            // auto-fills (#523). When the caller supplies any reserved column,
            // the values are validated against the current tip and a mismatch
            // surfaces a `BlockchainConflict:` error mapped to HTTP 409 (#524).
            //
            // The whole batch runs under a per-collection chain lock so two
            // concurrent submitters can't both bind to the same prev_hash —
            // the loser observes the advanced tip and gets 409 with the new
            // tip so it can retry.
            let chain_mode = crate::runtime::blockchain_kind::try_is_chain_for_db(
                &self.inner.db.snapshot(),
                &query.table,
            )?;
            let signed_mode =
                crate::runtime::signed_writes_kind::try_is_signed(&store, &query.table)?;
            let _chain_topology = chain_mode.then(lock_topology);
            let _chain_lock_arc: Option<Arc<super::RmwRowLock>> = if chain_mode {
                Some(self.inner.rmw_locks.lock_for(&query.table, "__chain__"))
            } else {
                None
            };
            let _chain_guard = _chain_lock_arc.as_ref().map(|m| m.lock());

            // Issue #525 — refuse new blocks if the chain has been marked
            // `integrity = broken` until an admin clears the flag.
            if chain_mode && self.is_chain_integrity_broken(&query.table)? {
                return Err(RedDBError::InvalidOperation(format!(
                    "ChainIntegrityBroken: collection '{}' is locked until \
                     POST /collections/{}/clear-integrity-flag is called by an admin",
                    query.table, query.table
                )));
            }

            // Pull the tip from the in-memory cache; fall back to a one-time
            // scan if the cache hasn't seen this collection yet (cold start
            // after restart). Cache is updated below as rows are sealed.
            let mut chain_tip_full: Option<crate::runtime::blockchain_kind::ChainTipFull> =
                if chain_mode {
                    let mut cache = self.inner.chain_tip_cache.lock();
                    if let Some(existing) = cache.get(&query.table) {
                        Some(existing.clone())
                    } else if let Some(scanned) =
                        crate::runtime::blockchain_kind::try_chain_tip_full(&store, &query.table)?
                    {
                        cache.insert(query.table.clone(), scanned.clone());
                        Some(scanned)
                    } else {
                        None
                    }
                } else {
                    None
                };

            let can_use_columnar_batch = effective_rows.len() > 1
                && declared_model == Some(crate::catalog::CollectionModel::TABLE)
                && !chain_mode
                && !signed_mode
                && query.on_conflict.is_none()
                && (query.returning.is_none()
                    || contract.as_ref().is_some_and(|contract| {
                        !super::virtual_columns::contract_has_virtual_generated_columns(contract)
                    }))
                && query.auto_embed.is_none()
                && query.ttl_ms.is_none()
                && query.expires_at_ms.is_none()
                && query.with_metadata.is_empty()
                && identity.is_empty()
                && !secret_columns.iter().any(|&s| s)
                && !super::execution_context::VisitorInsert::active()
                && !query.columns.is_empty()
                && query
                    .columns
                    .iter()
                    .all(|col| resolve_sql_ttl_metadata_key(col).is_none());

            if can_use_columnar_batch {
                for row_values in &effective_rows {
                    if row_values.len() != query.columns.len() {
                        return Err(RedDBError::Query(format!(
                            "INSERT column count ({}) does not match value count ({})",
                            query.columns.len(),
                            row_values.len()
                        )));
                    }
                }
                let given = |row: &Vec<Value>| {
                    let columns = query.columns.iter().cloned();
                    columns.zip(row.iter().cloned()).collect::<Vec<_>>()
                };
                let given = query
                    .returning
                    .as_ref()
                    .map(|_| effective_rows.iter().map(given).collect::<Vec<_>>());
                let mut outputs = Vec::new();
                let ids = self.create_rows_batch_columnar_ids(
                    query.table.clone(),
                    Arc::new(query.columns.clone()),
                    effective_rows,
                    query.suppress_events,
                    given.is_some().then_some(&mut outputs),
                )?;
                inserted_count += ids.len() as u64;
                if let (Some(items), Some(given)) = (query.returning.as_deref(), given) {
                    let rows = row_insert_returning_snapshots(&outputs, given);
                    returning_result = Some(build_returning_result(items, &rows, Some(&outputs)));
                }
            } else {
                let mut rows = Vec::with_capacity(effective_rows.len());
                let mut accepted_row_fields: Vec<Vec<(String, Value)>> = Vec::new();
                let mut updated_conflicts = std::collections::HashSet::new();
                for (position, row_values) in effective_rows.iter().enumerate() {
                    if row_values.len() != query.columns.len() {
                        return Err(RedDBError::Query(format!(
                            "INSERT column count ({}) does not match value count ({})",
                            query.columns.len(),
                            row_values.len()
                        )));
                    }
                    let (mut fields, mut metadata) = split_insert_metadata(
                        self,
                        &query.table,
                        &secret_columns,
                        &query.columns,
                        row_values,
                    )?;
                    fields.extend(identity.iter().map(|range| {
                        (
                            range.column.clone(),
                            Value::Integer(range.first + position as i64),
                        )
                    }));
                    let visitor = super::execution_context::VisitorInsert::active();
                    // Probe uniqueness with the same declared types used by storage
                    // (e.g. a BIGINT key arriving as a pgwire int64 parameter).
                    if visitor || query.on_conflict.is_some() {
                        fields = crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(
                        self,
                        &self.db(),
                        &query.table,
                    )
                    .normalize_insert_fields(fields)?;
                    }
                    // A duplicate also needs to pass the policy. DO NOTHING skips
                    // the mutation kernel entirely when it finds an existing key.
                    if visitor {
                        self.check_collection_privilege(
                            reddb_rql::ast::PolicyAction::Insert,
                            &query.table,
                        )?;
                        self.mutation_engine()
                            .check_insert_row_policy(&query.table, &fields)?;
                    }
                    if let Some(clause) = &query.on_conflict {
                        if select_conflict.is_some() {
                            self.authorize_insert_conflict_row(query, &mut fields)?;
                        }
                        let conflict_id = crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(
                        self,
                        &self.db(),
                        &query.table,
                    )
                    .row_uniqueness_conflict_id(&fields, clause.target.as_deref())?;
                        if let (Some(conflict_id), Some(returning)) =
                            (conflict_id, select_returning.as_deref())
                        {
                            return self.return_insert_conflict(
                                raw_query,
                                query,
                                conflict_id,
                                returning,
                            );
                        }
                        let conflict_id = conflict_id.filter(|conflict_id| {
                            store.get(&query.table, *conflict_id).is_some_and(|entity| {
                                !self.snapshot_manager().is_aborted(entity.xmin)
                            })
                        });
                        if let Some(conflict_id) = conflict_id {
                            if let Some(conflicting) = store.get(&query.table, conflict_id) {
                                let conflicting_xid = conflicting.xmin;
                                if self.snapshot_manager().is_active(conflicting_xid)
                                    && !self.own_transaction_xids().contains(&conflicting_xid)
                                {
                                    return Err(crate::runtime::insert_wait::key_owned_by(conflicting_xid, format!(
                                    "serialization conflict: ON CONFLICT key in '{}' is owned by active transaction {conflicting_xid}; retry the statement after that transaction resolves",
                                    query.table
                                )));
                                }
                                #[cfg(not(target_family = "wasm"))]
                                if matches!(clause.action, OnConflictAction::DoNothing) {
                                    crate::cluster::live_coordinator::record_skipped_row(
                                        query,
                                        conflicting.logical_id(),
                                    );
                                }
                            }
                            match &clause.action {
                                OnConflictAction::DoNothing => continue,
                                OnConflictAction::DoSelect => {
                                    unreachable!("DO SELECT was handled above")
                                }
                                OnConflictAction::DoUpdate {
                                    assignments,
                                    predicate,
                                } => {
                                    let logical_id = store
                                        .get(&query.table, conflict_id)
                                        .map_or(conflict_id, |entity| entity.logical_id());
                                    if batch_upsert && updated_conflicts.contains(&logical_id) {
                                        return Err(RedDBError::Query(
                                            "ON CONFLICT DO UPDATE cannot affect a row twice"
                                                .into(),
                                        ));
                                    }
                                    let assignment_exprs = assignments
                                        .iter()
                                        .map(|(column, expr)| {
                                            Ok((
                                                column.clone(),
                                                resolve_excluded_assignment(expr, &fields)?,
                                            ))
                                        })
                                        .collect::<RedDBResult<Vec<_>>>()?;
                                    let literal_assignments = assignment_exprs
                                        .iter()
                                        .filter_map(|(column, expr)| {
                                            fold_expr_to_value(expr.clone())
                                                .ok()
                                                .map(|value| (column.clone(), value))
                                        })
                                        .collect();
                                    // Uniqueness identifies a physical version. The UPDATE
                                    // resolves the logical row and checks the predicate while
                                    // holding its write guard, including after a concurrent UPDATE.
                                    let identity = Filter::Compare {
                                        field: FieldRef::column("", "rid"),
                                        op: CompareOp::Eq,
                                        value: Value::UnsignedInteger(logical_id.raw()),
                                    };
                                    let filter = match conflict_predicate
                                        .as_ref()
                                        .or(predicate.as_ref())
                                    {
                                        Some(predicate) => Filter::And(
                                            Box::new(identity),
                                            Box::new(reddb_rql::sql_lowering::expr_to_filter(
                                                &resolve_excluded_assignment(predicate, &fields)?,
                                            )),
                                        ),
                                        None => identity,
                                    };
                                    let update = UpdateQuery {
                                        table: query.table.clone(),
                                        source: None,
                                        target: UpdateTarget::Rows,
                                        compound_assignment_ops: vec![None; assignment_exprs.len()],
                                        assignment_exprs,
                                        assignments: literal_assignments,
                                        where_expr: None,
                                        filter: Some(filter),
                                        ttl_ms: None,
                                        expires_at_ms: None,
                                        with_metadata: Vec::new(),
                                        returning: query.returning.clone(),
                                        keyword_names: Vec::new(),
                                        claim_limit: None,
                                        claim_exact: false,
                                        order_by: Vec::new(),
                                        limit: None,
                                        suppress_events: query.suppress_events,
                                    };
                                    let updated = self.execute_update(raw_query, &update)?;
                                    if batch_upsert && updated.affected_rows != 0 {
                                        updated_conflicts.insert(logical_id);
                                    }
                                    inserted_count += updated.affected_rows;
                                    conflict_returning_records.extend(updated.result.records);
                                    continue;
                                }
                            }
                        }
                        if (batch_upsert || matches!(&clause.action, OnConflictAction::DoNothing))
                        && crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(
                            self,
                            &self.db(),
                            &query.table,
                        )
                        .has_row_uniqueness_conflict_with_rows(
                            &fields,
                            &accepted_row_fields,
                            clause.target.as_deref(),
                        )?
                    {
                        if batch_upsert {
                            return Err(RedDBError::Query("ON CONFLICT DO UPDATE cannot affect a row twice".into()));
                        }
                        continue;
                    }
                    }
                    if chain_mode {
                        use crate::runtime::blockchain_kind::{
                            chain_conflict_error, COL_BLOCK_HEIGHT, COL_HASH, COL_PREV_HASH,
                            COL_TIMESTAMP, RESERVED_COLUMNS,
                        };
                        let supplied_height = fields
                            .iter()
                            .find(|(k, _)| k == COL_BLOCK_HEIGHT)
                            .map(|(_, v)| v.clone());
                        let supplied_prev = fields
                            .iter()
                            .find(|(k, _)| k == COL_PREV_HASH)
                            .map(|(_, v)| v.clone());
                        let supplied_ts = fields
                            .iter()
                            .find(|(k, _)| k == COL_TIMESTAMP)
                            .map(|(_, v)| v.clone());
                        let supplied_hash = fields.iter().any(|(k, _)| k == COL_HASH);
                        let user_supplied_any = supplied_height.is_some()
                            || supplied_prev.is_some()
                            || supplied_ts.is_some()
                            || supplied_hash;

                        fields.retain(|(k, _)| !RESERVED_COLUMNS.contains(&k.as_str()));
                        let payload = crate::runtime::blockchain_kind::canonical_payload(&fields);

                        let (tip_prev_hash, tip_next_height) = match &chain_tip_full {
                            Some(t) => (t.hash, t.height + 1),
                            None => (crate::storage::blockchain::GENESIS_PREV_HASH, 0u64),
                        };
                        let server_now = crate::runtime::blockchain_kind::now_ms();

                        let (use_prev, use_height, use_ts) = if user_supplied_any {
                            // Caller is participating in the chain protocol —
                            // every field must be supplied AND match the tip.
                            if supplied_hash {
                                return Err(chain_conflict_error(
                                    tip_next_height.saturating_sub(1),
                                    tip_prev_hash,
                                    chain_tip_full.as_ref().map(|t| t.timestamp_ms).unwrap_or(0),
                                    server_now,
                                    "hash column is engine-computed and cannot be supplied",
                                ));
                            }
                            let caller_prev = match &supplied_prev {
                                Some(Value::Blob(b)) if b.len() == 32 => {
                                    let mut a = [0u8; 32];
                                    a.copy_from_slice(b);
                                    a
                                }
                                Some(Value::Text(s)) if s.len() == 64 => {
                                    // Accept hex-encoded prev_hash so JSON / SQL
                                    // callers without literal-blob syntax can
                                    // still participate in the chain protocol.
                                    let mut a = [0u8; 32];
                                    let mut ok = true;
                                    for (i, slot) in a.iter_mut().enumerate() {
                                        let pair = &s.as_ref()[i * 2..i * 2 + 2];
                                        match u8::from_str_radix(pair, 16) {
                                            Ok(byte) => *slot = byte,
                                            Err(_) => {
                                                ok = false;
                                                break;
                                            }
                                        }
                                    }
                                    if !ok {
                                        return Err(chain_conflict_error(
                                            tip_next_height.saturating_sub(1),
                                            tip_prev_hash,
                                            chain_tip_full
                                                .as_ref()
                                                .map(|t| t.timestamp_ms)
                                                .unwrap_or(0),
                                            server_now,
                                            "prev_hash is not valid hex",
                                        ));
                                    }
                                    a
                                }
                                _ => {
                                    return Err(chain_conflict_error(
                                        tip_next_height.saturating_sub(1),
                                        tip_prev_hash,
                                        chain_tip_full
                                            .as_ref()
                                            .map(|t| t.timestamp_ms)
                                            .unwrap_or(0),
                                        server_now,
                                        "prev_hash missing or not a 32-byte Blob",
                                    ));
                                }
                            };
                            if caller_prev != tip_prev_hash {
                                return Err(chain_conflict_error(
                                    tip_next_height.saturating_sub(1),
                                    tip_prev_hash,
                                    chain_tip_full.as_ref().map(|t| t.timestamp_ms).unwrap_or(0),
                                    server_now,
                                    "prev_hash does not match current tip",
                                ));
                            }
                            let caller_height = match &supplied_height {
                                Some(Value::UnsignedInteger(v)) => *v,
                                Some(Value::Integer(v)) if *v >= 0 => *v as u64,
                                _ => {
                                    return Err(chain_conflict_error(
                                        tip_next_height.saturating_sub(1),
                                        tip_prev_hash,
                                        chain_tip_full
                                            .as_ref()
                                            .map(|t| t.timestamp_ms)
                                            .unwrap_or(0),
                                        server_now,
                                        "block_height missing or not an unsigned integer",
                                    ));
                                }
                            };
                            if caller_height != tip_next_height {
                                return Err(chain_conflict_error(
                                    tip_next_height.saturating_sub(1),
                                    tip_prev_hash,
                                    chain_tip_full.as_ref().map(|t| t.timestamp_ms).unwrap_or(0),
                                    server_now,
                                    "block_height does not match tip+1",
                                ));
                            }
                            let caller_ts = match &supplied_ts {
                                Some(Value::UnsignedInteger(v)) => *v,
                                Some(Value::Integer(v)) if *v >= 0 => *v as u64,
                                _ => {
                                    return Err(chain_conflict_error(
                                        tip_next_height.saturating_sub(1),
                                        tip_prev_hash,
                                        chain_tip_full
                                            .as_ref()
                                            .map(|t| t.timestamp_ms)
                                            .unwrap_or(0),
                                        server_now,
                                        "timestamp missing or not an unsigned integer",
                                    ));
                                }
                            };
                            let drift = (caller_ts as i128) - (server_now as i128);
                            if drift.abs() > 60_000 {
                                return Err(chain_conflict_error(
                                    tip_next_height.saturating_sub(1),
                                    tip_prev_hash,
                                    chain_tip_full.as_ref().map(|t| t.timestamp_ms).unwrap_or(0),
                                    server_now,
                                    "timestamp outside ±60s of server_time",
                                ));
                            }
                            (caller_prev, caller_height, caller_ts)
                        } else {
                            (tip_prev_hash, tip_next_height, server_now)
                        };

                        let (reserved, new_hash) =
                            crate::runtime::blockchain_kind::make_block_reserved_fields(
                                use_prev, use_height, use_ts, &payload,
                            );
                        fields.extend(reserved);
                        chain_tip_full = Some(crate::runtime::blockchain_kind::ChainTipFull {
                            height: use_height,
                            hash: new_hash,
                            timestamp_ms: use_ts,
                        });
                    }
                    // Issue #522 — signed-writes verification. On collections
                    // created with `SIGNED_BY (...)` the row must carry valid
                    // `signer_pubkey` + `signature` reserved columns. Runs
                    // after chain_mode so canonical payload covers user-supplied
                    // fields only (blockchain reserved columns are filtered by
                    // `canonical_payload`; the two signed-writes reserved
                    // columns are split out before payload computation, then
                    // re-attached for storage). The blockchain + SIGNED_BY
                    // composition is owned by issue #526; we keep #522 to the
                    // non-chain path and let chain_mode collections punt to that
                    // slice rather than half-wire it here.
                    if signed_mode {
                        let (pk_col, sig_col, residual) =
                            crate::runtime::signed_writes_kind::split_signature_fields(fields);
                        let payload = crate::runtime::blockchain_kind::canonical_payload(&residual);
                        let reg =
                            crate::runtime::signed_writes_kind::try_registry(&store, &query.table)?;
                        crate::runtime::signed_writes_kind::verify_row(
                            &reg,
                            pk_col.as_ref().map(|c| c.bytes.as_slice()),
                            sig_col.as_ref().map(|c| c.bytes.as_slice()),
                            &payload,
                        )
                        .map_err(crate::runtime::signed_writes_kind::map_error)?;
                        fields = residual;
                        // Round-trip the reserved columns with the value
                        // type the caller supplied (Text/hex on the SQL path,
                        // Blob on the binary path). Keeps SELECT and WHERE
                        // predicates symmetric with the INSERT shape.
                        if let Some(col) = pk_col {
                            fields.push((
                                crate::storage::signed_writes::RESERVED_SIGNER_PUBKEY_COL
                                    .to_string(),
                                col.raw_value,
                            ));
                        }
                        if let Some(col) = sig_col {
                            fields.push((
                                crate::storage::signed_writes::RESERVED_SIGNATURE_COL.to_string(),
                                col.raw_value,
                            ));
                        }
                    }
                    merge_with_clauses(
                        &mut metadata,
                        query.ttl_ms,
                        query.expires_at_ms,
                        &query.with_metadata,
                    );
                    if has_internal_ttl_metadata(&metadata)
                        && self
                            .db()
                            .collection_contract_arc(&query.table)
                            .is_some_and(|contract| contract.is_ledger())
                    {
                        return Err(RedDBError::InvalidOperation(format!(
                        "ledger collection '{}' does not allow per-row TTL metadata because deleting a block breaks the hash chain",
                        query.table
                    )));
                    }
                    if let Some(snaps) = returning_snapshots.as_mut() {
                        snaps.push(fields.clone());
                    }
                    if query.on_conflict.is_some() {
                        accepted_row_fields.push(fields.clone());
                    }
                    rows.push(CreateRowInput {
                        collection: query.table.clone(),
                        fields,
                        metadata,
                        node_links: Vec::new(),
                        vector_links: Vec::new(),
                    });
                }
                if select_conflict.is_some() {
                    // The proposed row was already normalized for the arbiter.
                    // Check every uniqueness rule before passing it to the writer.
                    let db = self.db();
                    let contract = crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(
                    self, &db, &query.table,
                );
                    for row in &rows {
                        contract.enforce_row_uniqueness(&row.fields, None)?;
                    }
                }
                let returning = select_returning.as_deref().or(query.returning.as_deref());
                let batch = CreateRowsBatchInput {
                    collection: query.table.clone(),
                    rows,
                    suppress_events: query.suppress_events,
                };
                #[cfg(not(target_family = "wasm"))]
                let capture_ids = query.on_conflict.is_some()
                    && crate::cluster::live_coordinator::capture_insert_ids(query);
                #[cfg(target_family = "wasm")]
                let capture_ids = false;
                let needs_outputs =
                    returning.is_some() || query.auto_embed.is_some() || capture_ids;
                let outputs = if select_conflict.is_some()
                    || query
                        .on_conflict
                        .as_ref()
                        .is_some_and(|clause| clause.target.is_none())
                {
                    let out = self.create_rows_batch_prevalidated_with_outputs(batch)?;
                    inserted_count += out.len() as u64;
                    Some(out)
                } else if needs_outputs {
                    let out = self.create_rows_batch(batch)?;
                    inserted_count += out.len() as u64;
                    Some(out)
                } else if !chain_mode
                    && !signed_mode
                    && query.on_conflict.is_none()
                    && _branch_publication.is_none()
                    && batch.rows.len() == 1
                {
                    let (cnt, pending_wal) = self.create_rows_batch_count_deferred(batch)?;
                    inserted_count += cnt as u64;
                    // Release the outer collection-wide `row_constraint_lock` before
                    // awaiting the coalesced `WalDurableGrouped` fsync!
                    drop(outer_constraint_guard.take());
                    if let Some(pending) = pending_wal {
                        self.complete_pending_single_row_commit(pending)?;
                    }
                    None
                } else {
                    inserted_count += self.create_rows_batch_count(batch)? as u64;
                    None
                };
                #[cfg(not(target_family = "wasm"))]
                if capture_ids {
                    if let Some(outputs) = &outputs {
                        crate::cluster::live_coordinator::record_insert_ids(
                            outputs.iter().map(|o| o.id),
                        );
                    }
                }
                if query.auto_embed.is_some() {
                    if let Some(ref outputs) = outputs {
                        auto_embed_ids.extend(outputs.iter().map(|output| output.id));
                    }
                }

                // Chain mode: commit the new tip to the in-memory cache only after
                // the batch persisted successfully. If the batch threw mid-way the
                // cache stays on the previous tip and the chain lock releases.
                if chain_mode {
                    if let Some(new_tip) = chain_tip_full.as_ref() {
                        self.inner
                            .chain_tip_cache
                            .lock()
                            .insert(query.table.clone(), new_tip.clone());
                    }
                }

                // Hypertable chunk routing: if this table was declared via
                // CREATE HYPERTABLE, register each row's time-column value
                // with the registry so chunk metadata (bounds, row counts,
                // TTL eligibility) stays current. This is what lets
                // HYPERTABLE_PRUNE_CHUNKS answer real questions + lets the
                // retention daemon sweep expired chunks without scanning
                // every row.
                if let Some(spec) = self.inner.db.snapshot().hypertables().get(&query.table) {
                    let time_col = &spec.time_column;
                    // Find the column's index in the INSERT column list.
                    if let Some(idx) = query.columns.iter().position(|c| c == time_col) {
                        for row in &effective_rows {
                            if let Some(Value::Integer(n) | Value::BigInt(n)) = row.get(idx) {
                                if *n >= 0 {
                                    let _ = self
                                        .inner
                                        .db
                                        .snapshot()
                                        .hypertables()
                                        .route(&query.table, *n as u64);
                                }
                            } else if let Some(Value::UnsignedInteger(n)) = row.get(idx) {
                                let _ = self
                                    .inner
                                    .db
                                    .snapshot()
                                    .hypertables()
                                    .route(&query.table, *n);
                            }
                        }
                    }
                }

                if let (Some(items), Some(snaps), Some(outputs)) =
                    (returning, returning_snapshots.take(), outputs.as_ref())
                {
                    let mut snaps = row_insert_returning_snapshots(outputs, snaps);
                    if let Some(contract) = contract.as_ref() {
                        if super::virtual_columns::contract_has_virtual_generated_columns(contract)
                        {
                            for snap in &mut snaps {
                                let virtuals = reddb_engine::catalog::enforcement::evaluate_virtual_generated_columns(
                                    contract, snap,
                                )
                                .map_err(|err| RedDBError::Query(err.to_string()))?;
                                snap.extend(virtuals);
                            }
                        }
                    }
                    let mut result = build_returning_result(items, &snaps, Some(outputs));
                    result
                        .records
                        .splice(0..0, conflict_returning_records.drain(..));
                    returning_result = Some(result);
                }
            }
        } else {
            // Issue #419: surface the inserted entity id on every INSERT path.
            // For Node/Edge/Vector/Document/Kv we now keep each CreateEntityOutput
            // so a RETURNING clause (and the unconditional inserted_ids list,
            // below) can expose the engine-assigned id. TimeSeries (the row
            // branch in this else) still returns the not-supported error
            // because create_timeseries_point isn't plumbed through this fn.
            let mut entity_outputs: Vec<crate::application::entity::CreateEntityOutput> =
                Vec::with_capacity(effective_rows.len());
            let mut returning_field_snaps: Vec<Vec<(String, Value)>> = if query.returning.is_some()
            {
                Vec::with_capacity(effective_rows.len())
            } else {
                Vec::new()
            };
            if matches!(
                query.entity_type,
                InsertEntityType::Node | InsertEntityType::Edge
            ) {
                enum PreparedGraphInsert {
                    Node {
                        fields: Vec<(String, Value)>,
                        input: CreateNodeInput,
                    },
                    Edge {
                        fields: Vec<(String, Value)>,
                        input: CreateEdgeInput,
                    },
                }

                let mut prepared = Vec::with_capacity(effective_rows.len());
                let mut accepted_graph_fields: Vec<Vec<(String, Value)>> = Vec::new();
                for row_values in &effective_rows {
                    if row_values.len() != query.columns.len() {
                        return Err(RedDBError::Query(format!(
                            "INSERT column count ({}) does not match value count ({})",
                            query.columns.len(),
                            row_values.len()
                        )));
                    }

                    match query.entity_type {
                        InsertEntityType::Node => {
                            let (node_values, mut metadata) = split_insert_metadata(
                                self,
                                &query.table,
                                &secret_columns,
                                &query.columns,
                                row_values,
                            )?;
                            if let Some(clause) = &query.on_conflict {
                                if let Some(conflict_id) = self
                                    .on_conflict_unique_index_conflict_id(
                                        &query.table,
                                        &node_values,
                                        clause.target.as_deref(),
                                    )?
                                {
                                    match &clause.action {
                                        OnConflictAction::DoNothing => continue,
                                        OnConflictAction::DoSelect => {
                                            unreachable!("DO SELECT requires a relational table")
                                        }
                                        OnConflictAction::DoUpdate { assignments, .. } => {
                                            let updated = self
                                                .execute_unique_index_conflict_update(
                                                    raw_query,
                                                    query,
                                                    conflict_id,
                                                    UpdateTarget::Nodes,
                                                    &node_values,
                                                    assignments,
                                                )?;
                                            inserted_count += updated.affected_rows;
                                            conflict_returning_records
                                                .extend(updated.result.records);
                                            continue;
                                        }
                                    }
                                }
                                if matches!(&clause.action, OnConflictAction::DoNothing)
                                    && self.has_on_conflict_unique_index_conflict_with_fields(
                                        &query.table,
                                        &node_values,
                                        &accepted_graph_fields,
                                        clause.target.as_deref(),
                                    )?
                                {
                                    continue;
                                }
                            }
                            merge_with_clauses(
                                &mut metadata,
                                query.ttl_ms,
                                query.expires_at_ms,
                                &query.with_metadata,
                            );
                            ensure_non_tree_reserved_metadata_entries(&metadata)?;
                            apply_collection_default_ttl_metadata(
                                self,
                                &query.table,
                                &mut metadata,
                            );
                            let (columns, values) = pairwise_columns_values(&node_values);
                            let label = find_column_value_string(&columns, &values, "label")?;
                            let node_type = columns
                                .iter()
                                .position(|name| name.eq_ignore_ascii_case("node_type"))
                                .map(|index| match &values[index] {
                                    Value::Text(value) => Ok(value.to_string()),
                                    _ => Err(RedDBError::Query(
                                        "node_type must be one text value".into(),
                                    )),
                                })
                                .transpose()?;
                            let properties = extract_remaining_properties(
                                &columns,
                                &values,
                                &["label", "node_type"],
                            );
                            crate::reserved_fields::ensure_no_reserved_public_item_fields(
                                properties.iter().map(|(key, _)| key.as_str()),
                                &format!("node '{}'", query.table),
                            )?;
                            accepted_graph_fields.push(node_values.clone());
                            prepared.push(PreparedGraphInsert::Node {
                                fields: node_values,
                                input: CreateNodeInput {
                                    collection: query.table.clone(),
                                    label,
                                    node_type,
                                    properties,
                                    metadata,
                                    embeddings: Vec::new(),
                                    table_links: Vec::new(),
                                    node_links: Vec::new(),
                                },
                            });
                        }
                        InsertEntityType::Edge => {
                            let (edge_values, mut metadata) = split_insert_metadata(
                                self,
                                &query.table,
                                &secret_columns,
                                &query.columns,
                                row_values,
                            )?;
                            if let Some(clause) = &query.on_conflict {
                                if let Some(conflict_id) = self
                                    .on_conflict_unique_index_conflict_id(
                                        &query.table,
                                        &edge_values,
                                        clause.target.as_deref(),
                                    )?
                                {
                                    match &clause.action {
                                        OnConflictAction::DoNothing => continue,
                                        OnConflictAction::DoSelect => {
                                            unreachable!("DO SELECT requires a relational table")
                                        }
                                        OnConflictAction::DoUpdate { assignments, .. } => {
                                            let updated = self
                                                .execute_unique_index_conflict_update(
                                                    raw_query,
                                                    query,
                                                    conflict_id,
                                                    UpdateTarget::Edges,
                                                    &edge_values,
                                                    assignments,
                                                )?;
                                            inserted_count += updated.affected_rows;
                                            conflict_returning_records
                                                .extend(updated.result.records);
                                            continue;
                                        }
                                    }
                                }
                                if matches!(&clause.action, OnConflictAction::DoNothing)
                                    && self.has_on_conflict_unique_index_conflict_with_fields(
                                        &query.table,
                                        &edge_values,
                                        &accepted_graph_fields,
                                        clause.target.as_deref(),
                                    )?
                                {
                                    continue;
                                }
                            }
                            merge_with_clauses(
                                &mut metadata,
                                query.ttl_ms,
                                query.expires_at_ms,
                                &query.with_metadata,
                            );
                            ensure_non_tree_reserved_metadata_entries(&metadata)?;
                            apply_collection_default_ttl_metadata(
                                self,
                                &query.table,
                                &mut metadata,
                            );
                            let (columns, values) = pairwise_columns_values(&edge_values);
                            let label = find_column_value_string(&columns, &values, "label")?;
                            ensure_non_tree_structural_edge_label(&label)?;
                            let from_id = resolve_edge_endpoint_any(
                                self,
                                &query.table,
                                &columns,
                                &values,
                                &["from_rid", "from"],
                            )?;
                            let to_id = resolve_edge_endpoint_any(
                                self,
                                &query.table,
                                &columns,
                                &values,
                                &["to_rid", "to"],
                            )?;
                            let weight = find_column_value_f32_opt(&columns, &values, "weight");
                            let properties = extract_remaining_properties(
                                &columns,
                                &values,
                                &["label", "from_rid", "to_rid", "from", "to", "weight"],
                            );
                            crate::reserved_fields::ensure_no_reserved_public_item_fields(
                                properties.iter().map(|(key, _)| key.as_str()),
                                &format!("edge '{}'", query.table),
                            )?;
                            accepted_graph_fields.push(edge_values.clone());
                            prepared.push(PreparedGraphInsert::Edge {
                                fields: edge_values,
                                input: CreateEdgeInput {
                                    collection: query.table.clone(),
                                    label,
                                    from: EntityId::new(from_id),
                                    to: EntityId::new(to_id),
                                    weight,
                                    properties,
                                    metadata,
                                },
                            });
                        }
                        _ => unreachable!("prepared graph insert only handles NODE and EDGE"),
                    }
                }

                ensure_graph_insert_contract(self, &query.table)?;
                let growth = prepared.iter().map(|item| {
                    let (PreparedGraphInsert::Node { fields, .. }
                    | PreparedGraphInsert::Edge { fields, .. }) = item;
                    super::memory_admission::estimate_row_growth(fields)
                });
                self.check_memory_line(&query.table, growth.sum())?;
                let mut batch = self.inner.db.snapshot().batch();
                let mut graph_index_fields: Vec<Vec<(String, Value)>> =
                    Vec::with_capacity(prepared.len());
                for item in prepared {
                    match item {
                        PreparedGraphInsert::Node { fields, input } => {
                            crate::application::ports::ensure_insert_node_rls(self, &input)?;
                            if query.returning.is_some() {
                                returning_field_snaps.push(fields.clone());
                            }
                            graph_index_fields.push(fields);
                            let node_type = input.node_type.unwrap_or_else(|| input.label.clone());
                            batch = batch.add_node_with_type(
                                input.collection,
                                input.label,
                                node_type,
                                input.properties.into_iter().collect(),
                                input.metadata.into_iter().collect(),
                            );
                        }
                        PreparedGraphInsert::Edge { fields, input } => {
                            crate::application::ports::ensure_insert_edge_rls(self, &input)?;
                            if query.returning.is_some() {
                                returning_field_snaps.push(fields.clone());
                            }
                            graph_index_fields.push(fields);
                            batch = batch.add_edge(
                                input.collection,
                                input.label,
                                input.from,
                                input.to,
                                input.weight.unwrap_or(1.0),
                                input.properties.into_iter().collect(),
                                input.metadata.into_iter().collect(),
                            );
                        }
                    }
                }
                let batch = batch
                    .with_graph_xmin(
                        self.write_xid(&query.table)
                            .or_else(|| self.graph_insert_xid()),
                    )
                    .with_graph_branch(self.vcs_writer_epoch(&query.table)?);
                let nodes = query.entity_type == InsertEntityType::Node;
                let entity_kind = if nodes { "graph_node" } else { "graph_edge" };
                let count = graph_index_fields.len();
                let (ids, records) =
                    self.add_rows(&query.table, entity_kind, count, true, None, || {
                        let added = batch
                            .execute()
                            .map_err(|err| RedDBError::Internal(format!("{err:?}")))?;
                        Ok(if nodes { added.nodes } else { added.edges })
                    })?;
                #[cfg(test)]
                self.index_store_ref().mutation_test_hook(
                    &query.table,
                    super::index_store::MutationTestPhase::StoragePublished,
                );
                if !graph_index_fields.is_empty() {
                    let index_rows: Vec<_> = ids
                        .iter()
                        .zip(graph_index_fields)
                        .map(|(id, fields)| (*id, fields))
                        .collect();
                    self.inner
                        .index_store
                        .index_entity_insert_batch(&query.table, &index_rows)
                        .map_err(RedDBError::Internal)?;
                }
                if query.returning.is_some() {
                    returning_field_snaps = graph_insert_returning_snapshots(
                        self.inner.db.snapshot().store().as_ref(),
                        &query.table,
                        &ids,
                    );
                }
                self.announce_new_rows(&query.table, entity_kind, &ids, records)?;
                let store = self.inner.db.snapshot().store();
                entity_outputs.extend(ids.iter().map(|id| {
                    crate::application::entity::CreateEntityOutput {
                        id: *id,
                        entity: store.get(&query.table, *id),
                    }
                }));
                inserted_count += ids.len() as u64;
            } else if query.entity_type == InsertEntityType::Kv && effective_rows.len() > 1 {
                let mut kv_inputs = Vec::with_capacity(effective_rows.len());
                for row_values in &effective_rows {
                    if row_values.len() != query.columns.len() {
                        return Err(RedDBError::Query(format!(
                            "INSERT column count ({}) does not match value count ({})",
                            query.columns.len(),
                            row_values.len()
                        )));
                    }
                    let (kv_values, mut metadata) = split_insert_metadata(
                        self,
                        &query.table,
                        &secret_columns,
                        &query.columns,
                        row_values,
                    )?;
                    merge_with_clauses(
                        &mut metadata,
                        query.ttl_ms,
                        query.expires_at_ms,
                        &query.with_metadata,
                    );
                    let (columns, values) = pairwise_columns_values(&kv_values);
                    let key = find_column_value_string(&columns, &values, "key")?;
                    let value = find_column_value(&columns, &values, "value")?;
                    if query.returning.is_some() {
                        returning_field_snaps.push(kv_values);
                    }
                    kv_inputs.push(CreateKvInput {
                        collection: query.table.clone(),
                        key,
                        value,
                        metadata,
                    });
                }
                let need_entities = query.returning.is_some() || query.auto_embed.is_some();
                let outputs = crate::runtime::kv_write::create_batch(
                    self,
                    &query.table,
                    kv_inputs,
                    need_entities,
                )?;
                inserted_count += outputs.len() as u64;
                entity_outputs.extend(outputs);
            } else if matches!(query.entity_type, InsertEntityType::Vector) {
                let mut seen_dense = false;
                let mut seen_content = false;
                let mut seen_metadata = false;
                for col in &query.columns {
                    if resolve_sql_ttl_metadata_key(col).is_some() {
                        continue;
                    }
                    match col.to_ascii_lowercase().as_str() {
                        "dense" | "embedding" => {
                            if seen_dense {
                                return Err(RedDBError::InvalidOperation(format!(
                                    "INSERT INTO {} VECTOR specifies duplicate embedding column '{}'",
                                    query.table, col
                                )));
                            }
                            seen_dense = true;
                        }
                        "content" => {
                            if seen_content {
                                return Err(RedDBError::InvalidOperation(format!(
                                    "INSERT INTO {} VECTOR specifies duplicate column '{}'",
                                    query.table, col
                                )));
                            }
                            seen_content = true;
                        }
                        "metadata" => {
                            if seen_metadata {
                                return Err(RedDBError::InvalidOperation(format!(
                                    "INSERT INTO {} VECTOR specifies duplicate column '{}'",
                                    query.table, col
                                )));
                            }
                            seen_metadata = true;
                        }
                        _ => {
                            return Err(RedDBError::InvalidOperation(format!(
                                "INSERT INTO {} VECTOR does not persist column '{}'; supported vector columns are dense/embedding, content, and metadata",
                                query.table, col
                            )));
                        }
                    }
                }
                let mut prepared_vectors: Vec<(CreateVectorInput, Vec<(String, Value)>)> =
                    Vec::with_capacity(effective_rows.len());
                for row_values in &effective_rows {
                    if row_values.len() != query.columns.len() {
                        return Err(RedDBError::Query(format!(
                            "INSERT column count ({}) does not match value count ({})",
                            query.columns.len(),
                            row_values.len()
                        )));
                    }
                    let (vector_values, mut metadata) = split_insert_metadata(
                        self,
                        &query.table,
                        &secret_columns,
                        &query.columns,
                        row_values,
                    )?;
                    merge_with_clauses(
                        &mut metadata,
                        query.ttl_ms,
                        query.expires_at_ms,
                        &query.with_metadata,
                    );
                    let (columns, values) = pairwise_columns_values(&vector_values);
                    let dense =
                        find_column_value_vec_f32_any(&columns, &values, &["dense", "embedding"])?;
                    merge_vector_metadata_column(&mut metadata, &columns, &values)?;
                    let content = find_column_value_opt_string(&columns, &values, "content");
                    let input = CreateVectorInput {
                        collection: query.table.clone(),
                        dense,
                        content,
                        metadata,
                        link_row: None,
                        link_node: None,
                    };
                    let snap = if query.returning.is_some() {
                        vector_values
                    } else {
                        Vec::new()
                    };
                    prepared_vectors.push((input, snap));
                }
                if Self::is_vector_batch(query) {
                    self.check_collection_privilege(
                        reddb_rql::ast::PolicyAction::Insert,
                        &query.table,
                    )?;
                    let db = self.db();
                    let contract = crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(
                        self, &db, &query.table,
                    );
                    contract.ensure_model(crate::catalog::CollectionModel::Vector)?;
                    for (input, _) in &prepared_vectors {
                        contract.ensure_vector_dimension(input.dense.len())?;
                    }
                }
                for (input, snap) in prepared_vectors {
                    let output = self.create_vector(input)?;
                    if query.returning.is_some() {
                        returning_field_snaps.push(snap);
                    }
                    entity_outputs.push(output);
                    inserted_count += 1;
                    #[cfg(test)]
                    tests::after_vector_insert(inserted_count);
                }
            } else {
                for row_values in &effective_rows {
                    if row_values.len() != query.columns.len() {
                        return Err(RedDBError::Query(format!(
                            "INSERT column count ({}) does not match value count ({})",
                            query.columns.len(),
                            row_values.len()
                        )));
                    }

                    match query.entity_type {
                        InsertEntityType::Row => {
                            if query.returning.is_some() {
                                return Err(RedDBError::Query(
                                "RETURNING is not yet supported for this INSERT path (TimeSeries)"
                                    .to_string(),
                            ));
                            }
                            let (fields, mut metadata) = split_insert_metadata(
                                self,
                                &query.table,
                                &secret_columns,
                                &query.columns,
                                row_values,
                            )?;
                            merge_with_clauses(
                                &mut metadata,
                                query.ttl_ms,
                                query.expires_at_ms,
                                &query.with_metadata,
                            );
                            self.insert_timeseries_point(&query.table, fields, metadata)?;
                        }
                        InsertEntityType::Node | InsertEntityType::Edge => {
                            unreachable!("NODE and EDGE are handled by the prepared graph path")
                        }
                        InsertEntityType::Vector => {
                            unreachable!("VECTOR is handled by the prepared vector path")
                        }
                        InsertEntityType::Document => {
                            let (document_values, mut metadata) = split_insert_metadata(
                                self,
                                &query.table,
                                &secret_columns,
                                &query.columns,
                                row_values,
                            )?;
                            let (columns, values) = pairwise_columns_values(&document_values);
                            let body = find_document_body_json(&columns, &values)?;
                            if let Some(clause) = &query.on_conflict {
                                let conflict_fields =
                                    document_on_conflict_fields(&document_values, &body)?;
                                if let Some(conflict_id) = self
                                    .on_conflict_unique_index_conflict_id(
                                        &query.table,
                                        &conflict_fields,
                                        clause.target.as_deref(),
                                    )?
                                {
                                    match &clause.action {
                                        OnConflictAction::DoNothing => continue,
                                        OnConflictAction::DoSelect => {
                                            unreachable!("DO SELECT requires a relational table")
                                        }
                                        OnConflictAction::DoUpdate { assignments, .. } => {
                                            let updated = self
                                                .execute_unique_index_conflict_update(
                                                    raw_query,
                                                    query,
                                                    conflict_id,
                                                    UpdateTarget::Documents,
                                                    &conflict_fields,
                                                    assignments,
                                                )?;
                                            inserted_count += updated.affected_rows;
                                            conflict_returning_records
                                                .extend(updated.result.records);
                                            continue;
                                        }
                                    }
                                }
                            }
                            merge_with_clauses(
                                &mut metadata,
                                query.ttl_ms,
                                query.expires_at_ms,
                                &query.with_metadata,
                            );
                            let input = CreateDocumentInput {
                                collection: query.table.clone(),
                                body,
                                metadata,
                                node_links: Vec::new(),
                                vector_links: Vec::new(),
                            };
                            let output =
                                self.create_document_inner(input, true, query.suppress_events)?;
                            if query.returning.is_some() {
                                let fields = output
                                    .entity
                                    .as_ref()
                                    .map(|entity| {
                                        entity_row_fields_snapshot(
                                            &StoredRows::of(&self.db(), &query.table).read(entity),
                                        )
                                    })
                                    .filter(|fields| !fields.is_empty())
                                    .unwrap_or(document_values);
                                returning_field_snaps.push(fields);
                            }
                            entity_outputs.push(output);
                        }
                        InsertEntityType::Kv => {
                            let (kv_values, mut metadata) = split_insert_metadata(
                                self,
                                &query.table,
                                &secret_columns,
                                &query.columns,
                                row_values,
                            )?;
                            merge_with_clauses(
                                &mut metadata,
                                query.ttl_ms,
                                query.expires_at_ms,
                                &query.with_metadata,
                            );
                            let (columns, values) = pairwise_columns_values(&kv_values);
                            let key = find_column_value_string(&columns, &values, "key")?;
                            let value = find_column_value(&columns, &values, "value")?;
                            if query.returning.is_some() {
                                returning_field_snaps.push(kv_values.clone());
                            }
                            let input = CreateKvInput {
                                collection: query.table.clone(),
                                key,
                                value,
                                metadata,
                            };
                            entity_outputs.push(self.create_kv(input)?);
                        }
                    }

                    inserted_count += 1;
                }
            }

            if query.auto_embed.is_some() {
                auto_embed_ids.extend(entity_outputs.iter().map(|output| output.id));
            }

            if let Some(items) = query.returning.as_ref() {
                let mut result =
                    build_returning_result(items, &returning_field_snaps, Some(&entity_outputs));
                result
                    .records
                    .splice(0..0, conflict_returning_records.drain(..));
                returning_result = Some(result);
            }
        }

        // Auto-embed pipeline: batch-embed fields across all inserted rows via AiBatchClient.
        if let Some((provider, model, connection, fields)) = resolved_auto_embed.as_ref() {
            let store = self.inner.db.snapshot().store();
            let is_local_provider = matches!(provider, crate::ai::AiProvider::Local);
            let (api_key, api_base) = connection
                .as_ref()
                .map(|connection| (connection.api_key.as_str(), connection.api_base.as_str()))
                .unwrap_or(("", ""));

            // Read only this INSERT's returned IDs. A pre-write statement
            // snapshot correctly excludes newly committed rows; a fresh/global
            // scan could instead pick another writer's rows or conflict skips.
            let recent: Vec<_> = auto_embed_ids
                .iter()
                .filter_map(|id| store.get(&query.table, *id))
                .collect();

            // Collector phase: (entity_index, combined_text) for rows that have non-empty fields.
            let entity_combos: Vec<(usize, String)> = recent
                .iter()
                .enumerate()
                .filter_map(|(i, entity)| {
                    if let EntityData::Row(ref row) = entity.data {
                        let texts: Vec<String> = fields
                            .iter()
                            .filter_map(|field| match row.get_field(field) {
                                Some(Value::Text(t)) if !t.is_empty() => Some(t.to_string()),
                                _ => None,
                            })
                            .collect();
                        if !texts.is_empty() {
                            return Some((i, texts.join(" ")));
                        }
                    }
                    None
                })
                .collect();

            if !entity_combos.is_empty() {
                // Batch phase: single provider round-trip for all rows.
                let batch_texts: Vec<String> =
                    entity_combos.iter().map(|(_, t)| t.clone()).collect();

                // Issue #682 — when the provider is `local`, bypass
                // AiBatchClient (which is HTTP-only) and dispatch
                // directly through the in-process local embedding
                // backend. All texts go in one call, mirroring the
                // single-round-trip shape of the remote path. The
                // local backend does not perform intra-batch dedup —
                // each input position gets its own row in the output
                // — which keeps the per-row "create_vector" loop
                // below correct without additional fan-out logic.
                let embeddings = if is_local_provider {
                    let response = crate::runtime::ai::local_embedding::embed_local_with_db(
                        &self.inner.db.snapshot(),
                        model,
                        batch_texts,
                    )?;
                    response.embeddings
                } else {
                    let batch_client =
                        crate::runtime::ai::batch_client::AiBatchClient::from_runtime(self);

                    super::ai::block_on_provider(batch_client.embed_batch_at(
                        provider,
                        model,
                        api_key,
                        api_base,
                        batch_texts,
                    ))
                    .ok_or_else(|| {
                        RedDBError::Query("AUTO EMBED requires a Tokio runtime context".into())
                    })?
                    .map_err(|e| RedDBError::Query(e.to_string()))?
                };

                // Distribute phase: persist one vector per non-empty embedding.
                for ((_, combined), dense) in entity_combos.iter().zip(embeddings) {
                    if dense.is_empty() {
                        continue;
                    }
                    self.create_vector(CreateVectorInput {
                        collection: query.table.clone(),
                        dense,
                        content: Some(combined.clone()),
                        metadata: Vec::new(),
                        link_row: None,
                        link_node: None,
                    })?;
                }
            }
        }

        if inserted_count > 0 {
            if matches!(query.entity_type, InsertEntityType::Row) {
                self.record_custom_table_fields(&query.table, &query.columns);
                if let Some(OnConflictAction::DoUpdate { assignments, .. }) =
                    query.on_conflict.as_ref().map(|clause| &clause.action)
                {
                    let conflict_cols: Vec<String> =
                        assignments.iter().map(|(col, _)| col.clone()).collect();
                    self.record_custom_table_fields(&query.table, &conflict_cols);
                }
            }
            self.note_table_write(&query.table);
        }

        let mut result = RuntimeQueryResult::dml_result(
            raw_query.to_string(),
            inserted_count,
            "insert",
            "runtime-dml",
        );
        if let Some(returning) = returning_result {
            result.result = returning;
        }
        Ok(result)
    }

    /// Persist newly observed undeclared custom fields on `FLEXIBLE`
    /// (`SchemaMode::SemiStructured`) tables so sparse custom-field predicates
    /// (`WHERE custom_col + 1 > 10`) evaluate missing fields to `NULL` even
    /// after a paged checkpoint and cold reopen, while keeping genuine typos
    /// rejecting with `unknown column`.
    ///
    /// Zero overhead on strict tables, homogeneous/declared-only writes, and
    /// repeat writes of already-observed custom fields.
    pub(crate) fn record_custom_table_fields(&self, table: &str, columns: &[String]) {
        if columns.is_empty() || table.starts_with("red.") {
            return;
        }
        let db = self.inner.db.snapshot();
        let Some(contract) = db.collection_contract_arc(table) else {
            return;
        };
        if !contract.declared_model.is_table()
            || contract.schema_mode != crate::catalog::SchemaMode::SemiStructured
            || contract.declared_columns.is_empty()
        {
            return;
        }
        let custom_cols: Vec<String> = columns
            .iter()
            .filter(|col| {
                !col.starts_with('_')
                    && resolve_sql_ttl_metadata_key(col).is_none()
                    && !contract
                        .declared_columns
                        .iter()
                        .any(|declared| declared.name == **col)
            })
            .cloned()
            .collect();
        if custom_cols.is_empty() {
            return;
        }
        let store = db.store();
        let Some(manager) = store.get_collection(table) else {
            return;
        };
        manager.register_observed_row_fields(custom_cols.iter().cloned());
        if !manager.mark_custom_fields_persisted(&custom_cols) {
            return;
        }
        let config_key = format!("table_custom_fields.{table}");
        let mut merged: std::collections::BTreeSet<String> = manager
            .persisted_custom_fields_snapshot()
            .into_iter()
            .collect();
        if let Ok(Some(Value::Array(existing))) = store.try_get_storage_metadata(&config_key) {
            for item in existing {
                if let Value::Text(name) = item {
                    merged.insert(name.to_string());
                }
            }
        }
        // Keep only undeclared custom fields in the durable metadata entry.
        merged.retain(|name| {
            !contract
                .declared_columns
                .iter()
                .any(|declared| declared.name == *name)
        });
        let array = Value::Array(merged.into_iter().map(Value::text).collect());
        let _ = store.try_set_storage_metadata_value(&config_key, array);
    }

    pub(crate) fn validate_insert_conflict_select(
        &self,
        query: &InsertQuery,
        clause: &reddb_rql::ast::OnConflictClause,
    ) -> RedDBResult<Vec<String>> {
        use super::authz::policy_columns::push_returning_policy_column;
        use reddb_rql::ast::PolicyAction;

        self.check_collection_privilege(PolicyAction::Insert, &query.table)?;
        self.check_collection_privilege(PolicyAction::Select, &query.table)?;
        let db = self.db();
        let table = db
            .collection_contract_arc(&query.table)
            .filter(|contract| {
                query.entity_type == InsertEntityType::Row
                    && contract.declared_model == crate::catalog::CollectionModel::TABLE
            })
            .ok_or_else(|| {
                RedDBError::InvalidOperation(
                    "ON CONFLICT DO SELECT requires a relational table".into(),
                )
            })?;
        let target = clause
            .target
            .as_deref()
            .filter(|target| !target.is_empty())
            .ok_or_else(|| {
                RedDBError::Query("ON CONFLICT DO SELECT requires a column target".into())
            })?;
        let returning = query
            .returning
            .as_deref()
            .filter(|items| !items.is_empty())
            .ok_or_else(|| RedDBError::Query("ON CONFLICT DO SELECT requires RETURNING".into()))?;
        let contract =
            crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(
                self,
                &db,
                &query.table,
            );
        if !contract.has_row_uniqueness_target(target) {
            return Err(RedDBError::Query(format!(
                "no unique or primary-key constraint on collection '{}' matches ON CONFLICT ({})",
                query.table,
                target.join(", ")
            )));
        }
        let mut columns = Vec::new();
        if returning
            .iter()
            .any(|item| matches!(item, ReturningItem::All))
        {
            columns.extend(
                [
                    "rid",
                    "collection",
                    "kind",
                    "tenant",
                    "created_at",
                    "updated_at",
                ]
                .map(str::to_string),
            );
            columns.extend(
                table
                    .declared_columns
                    .iter()
                    .map(|column| column.name.clone()),
            );
        } else {
            columns.extend(returning.iter().filter_map(|item| match item {
                ReturningItem::Column(name) => Some(name.clone()),
                ReturningItem::All => None,
            }));
        }
        let mut seen = std::collections::HashSet::new();
        columns.retain(|column| seen.insert(column.clone()));
        let mut read_columns = target.to_vec();
        for column in &columns {
            push_returning_policy_column(&mut read_columns, column);
        }
        self.check_insert_conflict_select_columns(&query.table, read_columns)?;
        Ok(columns)
    }

    fn authorize_insert_conflict_row(
        &self,
        query: &InsertQuery,
        fields: &mut Vec<(String, Value)>,
    ) -> RedDBResult<()> {
        use reddb_rql::ast::PolicyAction;

        super::mutation::enforce_tenant_fields(self, &query.table, fields)?;
        let engine = self.mutation_engine();
        engine.check_insert_row_policy(&query.table, fields)?;
        if !engine.proposed_row_passes_policy(&query.table, fields, PolicyAction::Select)? {
            return Err(RedDBError::Query(format!(
                "permission denied by row-level security on collection '{}'",
                query.table
            )));
        }
        Ok(())
    }

    fn return_insert_conflict(
        &self,
        raw_query: &str,
        query: &InsertQuery,
        conflict_id: crate::storage::EntityId,
        returning: &[ReturningItem],
    ) -> RedDBResult<RuntimeQueryResult> {
        use super::table_row_mvcc_resolver::TableRowMvccReadResolver;
        use reddb_rql::ast::PolicyAction;

        let serialization_error = || {
            RedDBError::Query(format!(
            "serialization conflict: ON CONFLICT row in '{}' is not visible to this transaction; retry the transaction",
            query.table
        ))
        };
        let store = self.db().store();
        let manager = store
            .get_collection(&query.table)
            .ok_or_else(serialization_error)?;
        let read_workspace = manager
            .has_backing()
            .then(|| self.reserve_index_scan(&manager))
            .transpose()?;
        let read_limit = read_workspace
            .as_ref()
            .map_or(usize::MAX, |(_, limit)| *limit);
        let entity = manager
            .try_get(conflict_id, read_limit)?
            .ok_or_else(serialization_error)?;
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot_guard = super::impl_core::CurrentSnapshotGuard::install(snapshot);
        if TableRowMvccReadResolver::current_statement()
            .resolve_candidate(&entity)
            .is_none()
        {
            return Err(serialization_error());
        }

        let now_ms = u64::try_from(crate::auth::now_ms()).unwrap_or(u64::MAX);
        if self
            .db()
            .try_entity_expired_at(&query.table, &entity, now_ms)?
        {
            return Err(serialization_error());
        }

        let rid = entity.logical_id();
        if !super::rls_injection::entity_passes_rls_action(
            self,
            &query.table,
            PolicyAction::Select,
            &entity,
        )? || (self.ensure_integrity_tombstones_loaded()?
            && self
                .inner
                .integrity_tombstones
                .lock()
                .iter()
                .any(|range| range.covers_rid(rid.raw())))
        {
            return Err(RedDBError::Query(format!(
                "permission denied to read conflicting row in collection '{}'",
                query.table
            )));
        }

        let fields = entity_row_fields_snapshot(&entity);
        let outputs = [CreateEntityOutput {
            id: rid,
            entity: Some(entity),
        }];
        let mut result =
            RuntimeQueryResult::dml_result(raw_query.to_string(), 1, "insert", "runtime-dml");
        result.result = build_returning_result(returning, &[fields], Some(&outputs));
        super::masking::mask_records_for_table(&query.table, &mut result.result.records);
        Ok(result)
    }

    pub(super) fn check_insert_column_policy(&self, query: &InsertQuery) -> RedDBResult<()> {
        let Some((username, outcome)) =
            self.write_column_outcome("insert", &query.table, || query.columns.clone())
        else {
            return Ok(());
        };
        let table_allowed = matches!(
            outcome.table_decision,
            crate::auth::policies::Decision::Allow { .. }
                | crate::auth::policies::Decision::AdminBypass
        );
        if !table_allowed {
            return Err(RedDBError::Query(format!(
                "principal=`{username}` action=`insert` resource=`{}:{}` denied by IAM policy",
                outcome.table_resource.kind, outcome.table_resource.name
            )));
        }
        if let Some(denied) = outcome.first_denied_column() {
            return Err(RedDBError::Query(format!(
                "principal=`{username}` action=`insert` resource=`{}:{}` denied by IAM policy",
                denied.resource.kind, denied.resource.name
            )));
        }
        let rows = query.values.iter();
        self.check_fields_inserted(
            &query.table,
            rows.flat_map(|row| query.columns.iter().map(String::as_str).zip(row)),
        )
    }

    pub(crate) fn insert_timeseries_point(
        &self,
        collection: &str,
        fields: Vec<(String, Value)>,
        metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<EntityId> {
        if self.vcs_is_versioned(collection)? {
            let store = self.db().store();
            let _publication = store.vault_publication_lock.lock();
            self.with_versioned_graph_insert(|| {
                self.insert_timeseries_point_inner(collection, fields, metadata)
            })
        } else {
            self.insert_timeseries_point_inner(collection, fields, metadata)
        }
    }

    fn insert_timeseries_point_inner(
        &self,
        collection: &str,
        mut fields: Vec<(String, Value)>,
        mut metadata: Vec<(String, MetadataValue)>,
    ) -> RedDBResult<EntityId> {
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
        crate::runtime::mutation::enforce_tenant_fields(self, collection, &mut fields)?;
        apply_collection_default_ttl_metadata(self, collection, &mut metadata);

        let (columns, values) = pairwise_columns_values(&fields);
        validate_timeseries_insert_columns(&columns)?;

        // Issue #577 — AnalyticsSchemaRegistry hook. If the row carries
        // an `event_name` whose schema is registered, validate the
        // `payload` JSON against it BEFORE any write side-effect. On
        // failure we return a typed error and the row is not
        // persisted. When no schema is registered for the event name
        // (or no `event_name` column is supplied at all) we fall
        // through to the normal write path for back-compat with
        // existing timeseries rows.
        let event_name_opt = find_column_value_opt_string(&columns, &values, "event_name");
        let payload_opt = find_column_value_opt_string(&columns, &values, "payload");
        if let Some(event_name) = event_name_opt.as_deref() {
            let store_for_schema = self.inner.db.snapshot().store();
            if super::analytics_schema_registry::latest(store_for_schema.as_ref(), event_name)
                .is_some()
            {
                let payload_json = payload_opt.as_deref().unwrap_or("{}");
                super::analytics_schema_registry::validate(
                    store_for_schema.as_ref(),
                    event_name,
                    payload_json,
                )
                .map_err(super::analytics_schema_registry::validation_error_to_reddb)?;
            }
        }

        // `metric` is required by the existing timeseries write path;
        // when an analytics-style row supplies `event_name` but not
        // `metric`, fall back to the event name so the storage path
        // still has a non-empty metric tag.
        let metric = match find_column_value_opt_string(&columns, &values, "metric") {
            Some(m) => m,
            None => event_name_opt.clone().ok_or_else(|| {
                RedDBError::Query(
                    "timeseries INSERT requires either `metric` or `event_name`".to_string(),
                )
            })?,
        };
        // `value` is optional for analytics-event rows (which are
        // semantically counts of 1); default to 1.0 when missing so
        // analytics inserts don't have to fabricate a metric value.
        let value = find_timeseries_value(&columns, &values, &metric)?.unwrap_or(1.0);
        let timestamp_ns =
            find_timeseries_timestamp_ns(&columns, &values)?.unwrap_or_else(current_unix_ns);
        let mut tags = find_timeseries_tags(&columns, &values)?;
        if let Some(ref name) = event_name_opt {
            tags.entry("event_name".to_string())
                .or_insert_with(|| name.clone());
        }
        if let Some(ref payload) = payload_opt {
            tags.entry("payload".to_string())
                .or_insert_with(|| payload.clone());
        }
        let fields = extract_remaining_properties(
            &columns,
            &values,
            &[
                "metric",
                "value",
                "tags",
                "timestamp",
                "timestamp_ns",
                "time",
                "event_name",
                "payload",
            ],
        );
        let mut index_fields = fields.clone();
        let growth = crate::runtime::memory_admission::estimate_timeseries_point_growth(
            &metric, &tags, &fields,
        );
        self.check_memory_line(collection, growth)?;
        let _segment_reservation = self.admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            &format!("insert into {collection}"),
            growth,
        )?;
        let indexed_columns = self
            .inner
            .index_store
            .list_indices(collection)
            .into_iter()
            .flat_map(|index| index.columns)
            .collect::<Vec<_>>();
        // A point keeps these outside its other fields.
        for column in &indexed_columns {
            let own = match column.as_str() {
                "metric" => Value::text(metric.as_str()),
                "timestamp_ns" | "timestamp" | "time" => Value::UnsignedInteger(timestamp_ns),
                "value" => Value::Float(value),
                _ => continue,
            };
            if !index_fields.iter().any(|(name, _)| name == column) {
                index_fields.push((column.clone(), own));
            }
        }
        let _index_reservation = if indexed_columns.is_empty() {
            None
        } else {
            Some(self.admit_non_evictable_growth(
                crate::storage::memory_pools::MemoryPool::IndexMemory,
                &format!("index insert into {collection}"),
                crate::runtime::memory_admission::estimate_index_growth(
                    std::slice::from_ref(&index_fields),
                    &indexed_columns,
                ),
            )?)
        };
        let series_id = super::impl_timeseries::intern_timeseries_series(
            self.inner.db.snapshot().store().as_ref(),
            collection,
            &metric,
            &tags,
        )?;

        let mut entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                series: collection.to_string(),
                metric: metric.clone(),
            })),
            EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                metric,
                series_id: Some(series_id),
                timestamp_ns,
                value,
                tags: HashMap::new(),
                fields: fields.into_iter().collect(),
            })),
        );
        if !crate::runtime::rls_injection::entity_passes_rls_action(
            self,
            collection,
            reddb_rql::ast::PolicyAction::Insert,
            &entity,
        )? {
            return Err(RedDBError::Query(format!(
                "insert into collection '{collection}' denied by row-level security"
            )));
        }
        // MVCC #30: stamp xmin with the active tx xid (inside a tx)
        // or an autocommit xid (allocated and committed up-front so
        // future snapshots see the row as soon as it lands).
        let writer_xid = match self
            .write_xid(collection)
            .or_else(|| self.graph_insert_xid())
        {
            Some(xid) => xid,
            None => {
                let mgr = self.snapshot_manager();
                let xid = mgr.begin();
                mgr.commit(xid);
                xid
            }
        };
        entity.set_xmin(writer_xid);
        self.stamp_vcs_creation(collection, &mut entity)?;

        let db = self.inner.db.snapshot();
        crate::runtime::chunk_list::list_chunks_of_new_rows(&db, collection, [&entity]);
        let store = db.store();
        let metadata =
            (!metadata.is_empty()).then(|| Metadata::with_fields(metadata.into_iter().collect()));
        let (id, records) = self.add_row(collection, "timeseries", metadata.is_some(), || {
            store
                .insert_auto_with_metadata(collection, entity, metadata)
                .map_err(|err| RedDBError::Internal(err.to_string()))
        })?;
        self.inner
            .index_store
            .index_entity_insert(collection, id, &index_fields)
            .map_err(RedDBError::Internal)?;

        let _ = self
            .inner
            .db
            .snapshot()
            .hypertables()
            .route(collection, timestamp_ns);

        self.announce_new_row(collection, "timeseries", id, records)?;

        Ok(id)
    }

    /// Run the subqueries of the row policies this INSERT will check.
    fn prepare_insert_policies(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Option<super::rls_injection::RowPolicyScope>> {
        use reddb_rql::ast::PolicyAction;

        let scope = self.row_policy_scope();
        self.prepare_entity_policies(&query.table, &[PolicyAction::Insert])?;
        match query.on_conflict.as_ref().map(|clause| &clause.action) {
            Some(OnConflictAction::DoSelect) => {
                self.prepare_entity_policies(&query.table, &[PolicyAction::Select])?;
            }
            Some(OnConflictAction::DoUpdate { .. }) => {
                self.prepare_row_policies(&query.table, &[PolicyAction::Update])?;
            }
            Some(OnConflictAction::DoNothing) | None => {}
        }
        Ok(scope)
    }

    /// Run the subqueries of `ON CONFLICT DO UPDATE ... WHERE` once, before
    /// any row is written. `None` when the clause has none.
    fn resolve_conflict_subqueries(&self, query: &InsertQuery) -> RedDBResult<Option<Expr>> {
        let Some(OnConflictAction::DoUpdate {
            predicate: Some(predicate),
            ..
        }) = query.on_conflict.as_ref().map(|clause| &clause.action)
        else {
            return Ok(None);
        };
        if !super::where_subquery::contains_subquery(predicate) {
            return Ok(None);
        }
        self.check_subquery_privileges(predicate)?;
        let target = written_table(&query.table, None);
        let mut outer = OuterScope::of([&target]);
        outer.names.push("excluded".to_string());
        self.refuse_wrong_subqueries(predicate, &outer.names)?;
        let predicate =
            self.resolve_where_subqueries(predicate.clone(), &outer, &self.ai_scope())?;
        refuse_filled(&self.db(), &query.table, &predicate).map_or(Ok(Some(predicate)), Err)
    }

    /// Run the subqueries of an UPDATE's WHERE once, so that every path that
    /// tests a row compares constants. `None` when the clause has none.
    fn resolve_update_subqueries(&self, query: &UpdateQuery) -> RedDBResult<Option<UpdateQuery>> {
        if !query
            .where_expr
            .as_ref()
            .is_some_and(super::where_subquery::contains_subquery)
        {
            return Ok(None);
        }
        let Some(filter) = effective_update_filter(query) else {
            return Ok(None);
        };
        let predicate = reddb_rql::sql_lowering::filter_to_expr(&filter);
        let target = written_table(&query.table, None);
        let outer = OuterScope::of([&target]);
        self.refuse_wrong_subqueries(&predicate, &outer.names)?;
        let predicate = self.resolve_where_subqueries(predicate, &outer, &self.ai_scope())?;
        if let Some(refusal) = refuse_filled(&self.db(), &query.table, &predicate) {
            return Err(refusal);
        }
        let mut resolved = query.clone();
        resolved.filter = Some(reddb_rql::sql_lowering::expr_to_filter(&predicate));
        resolved.where_expr = Some(predicate);
        Ok(Some(resolved))
    }

    /// Execute UPDATE table SET col=val, ... WHERE filter
    ///
    /// Scans the target collection, evaluates the WHERE filter against each
    /// record, and patches every matching entity.
    pub fn execute_update(
        &self,
        raw_query: &str,
        query: &UpdateQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        crate::reserved_fields::ensure_not_moderation_mark(
            query.assignment_exprs.iter().map(|(name, _)| name.as_str()),
            &query.table,
        )?;
        if let Some(source) = &query.source {
            return self.execute_joined_update(raw_query, query, source);
        }
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let resolved_subqueries;
        let query = match self.resolve_update_subqueries(query)? {
            Some(resolved) => {
                resolved_subqueries = resolved;
                &resolved_subqueries
            }
            None => query,
        };
        let _row_policies = self.prepare_row_policies(
            &query.table,
            if query.claim_limit.is_some() {
                &[
                    reddb_rql::ast::PolicyAction::Update,
                    reddb_rql::ast::PolicyAction::Select,
                ]
            } else {
                &[reddb_rql::ast::PolicyAction::Update]
            },
        )?;
        let branch_locks = (self.vcs_is_versioned(&query.table)?
            || self.needs_constraint_publication(&query.table))
        .then(|| self.locks_to_change(&query.table));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            self,
            &query.table,
        );
        // Issue #523 — blockchain collections are immutable. Reject before
        // RLS / RETURNING work so the operator sees a clean 409-mapped
        // error instead of a partially-applied mutation surface.
        if crate::runtime::blockchain_kind::try_is_chain_for_db(
            &self.inner.db.snapshot(),
            &query.table,
        )? {
            return Err(RedDBError::InvalidOperation(format!(
                "BlockchainCollectionImmutable: UPDATE not allowed on '{}'",
                query.table
            )));
        }
        // Queue-shaped CLAIM (ADR 0020, #1609): a CLAIM on a queue collection
        // is a QueueLifecycle delivery acquisition, not a raw row UPDATE.
        // Route it through the lifecycle seam before the table-shaped
        // contract / RLS gates below (which would reject an UPDATE against a
        // queue's declared model) so QueueLifecycle stays the sole authority
        // for delivery state.
        if query.claim_limit.is_some() && self.is_queue_collection(&query.table) {
            return self.execute_queue_shaped_claim(raw_query, query);
        }
        // ADR 0067 (#1711): the DOCUMENTS / ROWS / KV UPDATE markers were
        // removed. Resolve the model of an unmarked UPDATE from the catalog so
        // a document collection routes to document semantics and a KV
        // collection keeps its key-immutability guard, and gate dotted SET
        // targets that only a document body can satisfy. Runs before the
        // contract / RLS gates so every downstream path — the inner scan,
        // RETURNING — observes the resolved target.
        let inferred_owned;
        let query = match self.resolve_unmarked_update_target(query)? {
            Some(rewritten) => {
                inferred_owned = rewritten;
                &inferred_owned
            }
            None => query,
        };
        // CollectionContract gate (#50): runs the APPEND ONLY guard
        // (and any future contract bits) before RLS / RETURNING work
        // so the operator's immutability declaration is honoured
        // uniformly and the error message points at the DDL rather
        // than at a downstream symptom.
        crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &query.table,
            crate::runtime::collection_contract::MutationKind::Update,
        )?;
        ensure_update_target_contract(self, &query.table, query.target)?;
        ensure_kv_key_update_target_allowed(query)?;
        ensure_graph_identity_update_target_allowed(query)?;
        if self.current_xid().is_some()
            && matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges)
            && !self.update_keeps_old_version(&query.table)?
        {
            return Err(RedDBError::InvalidOperation(
                "graph node/edge UPDATE is not supported inside an explicit transaction unless \
                 the graph is VERSIONED"
                    .to_string(),
            ));
        }
        if let Some(contract) = self.db().collection_contract_arc(&query.table) {
            if let Some(column) = contract
                .table_def
                .iter()
                .flat_map(|table| &table.columns)
                .find(|column| {
                    column
                        .metadata
                        .get("identity_generation")
                        .is_some_and(|mode| mode == "ALWAYS")
                        && (query
                            .assignment_exprs
                            .iter()
                            .any(|(name, _)| name == &column.name)
                            || query
                                .assignments
                                .iter()
                                .any(|(name, _)| name == &column.name))
                })
            {
                return Err(RedDBError::Query(format!(
                    "cannot update identity column '{}' to a non-default value",
                    column.name
                )));
            }
        }

        // Apply RLS augmentation first so every downstream path — plain
        // UPDATE, UPDATE...RETURNING, the inner scan — observes the
        // same policy-filtered target set. This prevents RETURNING
        // from ever exposing rows the UPDATE policy would have
        // denied.
        let rls_gated = crate::runtime::impl_core::rls_is_enabled(self, &query.table);
        let mut post_image_policy = None;
        let augmented_query: UpdateQuery;
        let effective_query: &UpdateQuery = if rls_gated {
            let update_filter = crate::runtime::impl_core::rls_policy_filter(
                self,
                &query.table,
                reddb_rql::ast::PolicyAction::Update,
            )?;
            let Some(mut policy) = update_filter else {
                // No admitting policy: zero rows affected, empty
                // RETURNING (never leak rows the caller can't touch).
                let mut response = RuntimeQueryResult::dml_result(
                    raw_query.to_string(),
                    0,
                    "update",
                    "runtime-dml-rls",
                );
                if let Some(items) = query.returning.clone() {
                    response.result = build_returning_result(&items, &[], None);
                }
                return Ok(response);
            };
            post_image_policy = Some(policy.clone());
            if query.claim_limit.is_some() {
                let read_filter = crate::runtime::impl_core::rls_policy_filter(
                    self,
                    &query.table,
                    reddb_rql::ast::PolicyAction::Select,
                )?;
                let Some(read_policy) = read_filter else {
                    let mut response = RuntimeQueryResult::dml_result(
                        raw_query.to_string(),
                        0,
                        "update",
                        "runtime-dml-rls",
                    );
                    if let Some(items) = query.returning.clone() {
                        response.result = build_returning_result(&items, &[], None);
                    }
                    return Ok(response);
                };
                policy = reddb_rql::ast::Filter::And(Box::new(read_policy), Box::new(policy));
            }
            let mut augmented = query.clone();
            augmented.filter = Some(super::rls_injection::with_row_policy(
                augmented.filter.take(),
                policy,
            ));
            augmented_query = augmented;
            &augmented_query
        } else {
            query
        };

        if !rls_gated && _branch_publication.is_none() {
            if let Some(lock) = &constraint_lock {
                if let Some(result) =
                    self.try_execute_point_update(raw_query, effective_query, lock)?
                {
                    return Ok(result);
                }
            }
        }
        // Kept until the statement ends: the table is open for other rows, or
        // it is locked.
        let _open = match &constraint_lock {
            Some(lock) if !rls_gated && _branch_publication.is_none() => {
                self.lock_beside_other_rows(effective_query, lock)?
            }
            _ => None,
        };
        let _constraint_guard = constraint_lock
            .as_ref()
            .filter(|_| _open.is_none())
            .map(|lock| lock.lock());

        // RETURNING wraps the inner executor and uses the touched-id
        // list the inner reports so the post-image reflects exactly
        // the rows the UPDATE actually mutated (not whatever a
        // separate SELECT might have observed).
        if let Some(items) = effective_query.returning.clone() {
            let mut inner_query = effective_query.clone();
            inner_query.returning = None;
            let (mut response, touched_ids) =
                self.execute_update_inner_tracked(raw_query, &inner_query, post_image_policy)?;

            let mut snapshots = if matches!(
                effective_query.target,
                UpdateTarget::Nodes | UpdateTarget::Edges
            ) {
                graph_update_returning_snapshots(self, &effective_query.table, &touched_ids)
            } else {
                super::dml_target_scan::DmlTargetScan::new(self, &effective_query.table, None, None)
                    .row_snapshots(&touched_ids)?
            };
            if matches!(effective_query.target, UpdateTarget::Kv) {
                restore_kv_returning_keys(
                    self,
                    &effective_query.table,
                    &touched_ids,
                    &mut snapshots,
                );
            }

            response.result = build_returning_result(&items, &snapshots, None);
            crate::runtime::masking::mask_records_for_table(
                &effective_query.table,
                &mut response.result.records,
            );
            response.engine = "runtime-dml-returning";
            return Ok(response);
        }

        self.execute_update_inner_tracked(raw_query, effective_query, post_image_policy)
            .map(|(response, _)| response)
    }

    /// Whether `query` can run while others change other rows of its table, as
    /// far as the statement itself shows it. Its columns are not checked yet.
    fn update_allows_others_beside_it(&self, query: &UpdateQuery) -> bool {
        query.target == UpdateTarget::Rows
            && query.returning.is_none()
            && query.claim_limit.is_none()
            && query.limit.is_none()
            && query.order_by.is_empty()
            && self.current_xid().is_none()
            && !self.update_may_emit_events(query)
            && !super::function_budget::stored_function_active()
            && self.db().store().can_group_same_table_updates()
            && query
                .assignment_exprs
                .iter()
                .all(|(_, expr)| point_update_expr(expr))
    }

    /// An `UPDATE` of any number of rows that changes no column of a uniqueness
    /// rule needs no lock of the whole table: no other row can collide with
    /// what it writes. It shares the table with `UPDATE`s of one row and with
    /// each `INSERT` that locks only its key, and each of its rows is read and
    /// checked again under the lock of that row (B-1016). Whoever changes such a
    /// column, or the rules, still waits until it has ended, and so does an
    /// `INSERT` into a table with more rules than its key.
    ///
    /// `None` when the statement has to lock the table.
    fn lock_beside_other_rows<'l>(
        &self,
        query: &UpdateQuery,
        constraint_lock: &'l crate::application::collection_contract_enforcer::RowConstraintLock,
    ) -> RedDBResult<Option<parking_lot::RwLockReadGuard<'l, ()>>> {
        if !self.update_allows_others_beside_it(query) {
            return Ok(None);
        }
        // The rules are read with the lock in hand, so they stay as they are.
        let Some(open) = constraint_lock.lock_for_point_update() else {
            return Ok(None);
        };
        let same_table = self
            .db()
            .store()
            .get_collection(&query.table)
            .is_some_and(|manager| constraint_lock.protects(&manager.row_update_gate()));
        let is_table = self
            .db()
            .collection_contract_arc(&query.table)
            .is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::TABLE
            });
        if !same_table || !is_table || self.vcs_is_versioned(&query.table)? {
            return Ok(None);
        }
        let keeps_the_rules = self.compile_update_plan(query)?.keeps_columns_with_rules();
        Ok(keeps_the_rules.then_some(open))
    }

    fn try_execute_point_update(
        &self,
        raw_query: &str,
        query: &UpdateQuery,
        constraint_lock: &crate::application::collection_contract_enforcer::RowConstraintLock,
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        if !self.update_allows_others_beside_it(query) {
            return Ok(None);
        }
        #[cfg(not(target_family = "wasm"))]
        if crate::cluster::live_coordinator::is_cluster_range_write_scoped(&query.table) {
            return Ok(None);
        }
        let Some(filter) = effective_update_filter(query) else {
            return Ok(None);
        };
        let Filter::Compare {
            field,
            op: CompareOp::Eq,
            value: Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_),
        } = &filter
        else {
            return Ok(None);
        };
        let Some(_point_guard) = constraint_lock.lock_for_point_update() else {
            return Ok(None);
        };
        let topology_lock = self
            .index_store_ref()
            .collection_topology_lock(&query.table);
        let topology_guard = topology_lock.read();
        if !self
            .db()
            .store()
            .get_collection(&query.table)
            .is_some_and(|manager| constraint_lock.protects(&manager.row_update_gate()))
        {
            return Ok(None);
        }
        let Some(contract) = self.db().collection_contract_arc(&query.table) else {
            return Ok(None);
        };
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || !contract.table_def.as_ref().is_some_and(|table| {
                let [key] = table.primary_key.as_slice() else {
                    return false;
                };
                field_ref_matches_update_column(field, &query.table, key)
                    && table.columns.iter().any(|column| {
                        column.name == *key
                            && matches!(
                                column.data_type,
                                reddb_types::DataType::Integer
                                    | reddb_types::DataType::BigInt
                                    | reddb_types::DataType::UnsignedInteger
                            )
                    })
            })
            || self.vcs_is_versioned(&query.table)?
        {
            return Ok(None);
        }
        let plan = self.compile_update_plan(query)?;
        if !plan.keeps_columns_with_rules() {
            return Ok(None);
        }
        let manager = self.snapshot_manager();
        let _snapshot =
            super::impl_core::CurrentSnapshotGuard::install(super::impl_core::SnapshotContext {
                snapshot: manager.fresh_read_snapshot(),
                manager,
                branch: None,
                own_xids: Default::default(),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            });
        let target = super::dml_target_scan::DmlTargetScan::with_update_target(
            self,
            &query.table,
            Some(&filter),
            None,
            UpdateTarget::Rows,
        );
        let Some(id) = target.indexed_point_update_target()? else {
            return Ok(None);
        };
        let ids = self.filter_claim_locked_target_ids(&query.table, vec![id])?;
        let _indexed_mutation = self.begin_row_mutation(&query.table);
        let (result, _) = self.execute_update_inner_tracked_locked(
            raw_query,
            query,
            &plan,
            &ids,
            Some(&filter),
            topology_guard,
        )?;
        Ok(Some(result))
    }

    /// Enforce the concurrent-claim ORDER BY index-gate (ADR 0063, #1607).
    ///
    /// A `CLAIM LIMIT n` / `CLAIM EXACT n` on a logical-identity model (tables
    /// and documents) must order its candidates through a compatible index; the
    /// planner rejects an ordering no index on the collection can serve rather
    /// than falling back to a broad write-path sort. KV (key identity) and graph
    /// nodes/edges are exempt — their claim identity is intrinsic, not a user
    /// ORDER BY column that needs a secondary index.
    fn enforce_claim_order_by_index_gate(&self, query: &UpdateQuery) -> RedDBResult<()> {
        if query.claim_limit.is_none()
            || !matches!(query.target, UpdateTarget::Rows | UpdateTarget::Documents)
        {
            return Ok(());
        }
        let available_indexes: Vec<Vec<String>> = self
            .index_store_ref()
            .list_indices(&query.table)
            .into_iter()
            .map(|index| index.columns)
            .collect();
        reddb_rql::planner::check_claim_order_by_index_gate(query, &available_indexes)
            .map_err(RedDBError::InvalidOperation)
    }

    fn execute_update_inner_tracked(
        &self,
        raw_query: &str,
        query: &UpdateQuery,
        post_image_policy: Option<Filter>,
    ) -> RedDBResult<(RuntimeQueryResult, Vec<EntityId>)> {
        self.enforce_claim_order_by_index_gate(query)?;
        let store = self.inner.db.snapshot().store();
        let topology_lock = self
            .index_store_ref()
            .collection_topology_lock(&query.table);
        let mut effective_filter = effective_update_filter(query);
        if let Some(filter) = &mut effective_filter {
            super::query_exec::bind_typed_filter(&self.db(), &query.table, &query.table, filter);
            super::query_exec::hide_nested_fields(&self.db(), &query.table, &query.table, filter);
        }
        let mut compiled_plan = self.compile_update_plan(query)?;
        compiled_plan.post_image_policy = post_image_policy;
        // Autocommit table-row UPDATE replaces an MVCC version even when its
        // assignments are constants. Resolve the current pre-image under the
        // RMW lock. Explicit transactions keep their statement snapshot and
        // first-committer-wins conflict detection.
        let autocommit_table_update =
            matches!(query.target, UpdateTarget::Rows) && self.current_xid().is_none();
        // A node or an edge without old versions is written over as a whole, with
        // the fields that this statement does not name (B-1062).
        let writes_over = matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges)
            && self.current_xid().is_none()
            && !self.update_keeps_old_version(&query.table)?;
        let computes = update_needs_rmw_lock(query);
        let needs_rmw_lock = autocommit_table_update || writes_over || computes;
        let claim_model = update_model_name(update_target_model(query.target));
        if query.claim_limit.is_some() {
            self.inner
                .claim_telemetry
                .record_attempt(&query.table, claim_model);
        }
        let claim_lock = query.claim_limit.map(|_| {
            self.inner
                .rmw_locks
                .lock_for(&query.table, "__table_claim_update__")
        });
        let _claim_guard = if let Some(lock) = claim_lock.as_ref() {
            let Some(guard) = lock.try_lock() else {
                let skipped_locked = query.claim_limit.unwrap_or(1);
                self.inner.claim_telemetry.record_skipped_locked(
                    &query.table,
                    claim_model,
                    skipped_locked,
                );
                tracing::debug!(
                    target: "reddb::claim",
                    collection = %query.table,
                    model = claim_model,
                    skipped_locked,
                    "concurrent claim skipped locked candidates"
                );
                return Ok((
                    RuntimeQueryResult::dml_result(
                        raw_query.to_string(),
                        0,
                        "update",
                        "runtime-dml",
                    ),
                    Vec::new(),
                ));
            };
            Some(guard)
        } else {
            None
        };
        let single_pk_lookup_spec: Option<(String, &Value)> = if autocommit_table_update
            && query.claim_limit.is_none()
            && query.order_by.is_empty()
            && query.limit.is_none()
            && !compiled_plan.row_touches_unique_columns
            && !compiled_plan.touches_unique_index
            && !self.is_rls_enabled(&query.table)
            && !self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(&query.table)
            && !self.vcs_is_versioned(&query.table).unwrap_or(true)
        {
            match effective_filter.as_ref() {
                Some(Filter::Compare {
                    field:
                        reddb_rql::ast::FieldRef::TableColumn {
                            table: filter_table,
                            column,
                        },
                    op: CompareOp::Eq,
                    value,
                }) if (filter_table.is_empty()
                    || filter_table.eq_ignore_ascii_case(&query.table))
                    && !column.contains('.') =>
                {
                    let idx_store = self.index_store_ref();
                    if idx_store.collection_indexes_queryable(&query.table) {
                        idx_store
                            .unique_indexes(&query.table)
                            .into_iter()
                            .find(|idx| {
                                idx.columns.len() == 1
                                    && idx.columns[0].eq_ignore_ascii_case(column)
                            })
                            .map(|idx| (idx.hash_lookup_name().into_owned(), value))
                    } else {
                        None
                    }
                }
                _ => None,
            }
        } else {
            None
        };

        // Single-PK autocommit updates take the shared update-table gate so
        // concurrent updates targeting distinct primary keys run in parallel and
        // coalesce into one `fdatasync` inside `row_publication.rs`, while
        // per-row `lock_row` strictly serializes same-row RMW. Multi-row, scan,
        // unique-column, claim, and explicit-tx updates take the exclusive gate.
        let mut _table_rmw_guard: Option<super::OwnedRmwUpdateTableGuard> = None;
        let mut fast_single_pk_ids: Option<Vec<EntityId>> = None;
        if let Some((ref pocket, pk_val)) = single_pk_lookup_spec {
            if let Some(encoded) = super::impl_fast_path::encode_stack_hash_key(pk_val) {
                let shared_guard = self.inner.rmw_locks.lock_update_table_shared(&query.table);
                let _topology_guard = topology_lock.read();
                let mut found: Vec<EntityId> = Vec::new();
                let resident = self
                    .index_store_ref()
                    .hash
                    .lookup_resident_with(&query.table, pocket, encoded.as_bytes(), |slice| {
                        found.extend_from_slice(slice);
                    })
                    .ok()
                    .flatten();
                if resident.is_some() && !found.is_empty() {
                    if found.len() > 1 {
                        found.sort_unstable();
                    }
                    _table_rmw_guard = Some(shared_guard);
                    fast_single_pk_ids = Some(found);
                }
            }
        }
        if writes_over && !computes {
            // The locks of its nodes are enough. They are taken in one order.
            _table_rmw_guard = Some(self.inner.rmw_locks.lock_update_table_shared(&query.table));
        }
        if needs_rmw_lock && _table_rmw_guard.is_none() {
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                &query.table,
                super::index_store::MutationTestPhase::BeforeUpdateTableLock,
            );
            _table_rmw_guard = Some(
                self.inner
                    .rmw_locks
                    .lock_update_table_exclusive(&query.table),
            );
        }
        let mut touched_ids: Vec<EntityId> = Vec::new();
        let claim_cap = query.claim_limit.map(|limit| limit as usize);
        let limit_cap = claim_cap.or_else(|| query.limit.map(|limit| limit as usize));
        let manager = store
            .get_collection(&query.table)
            .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;
        let scan_limit = if query.order_by.is_empty() {
            limit_cap
        } else {
            None
        };
        let key_range_ids = if autocommit_table_update
            && fast_single_pk_ids.is_none()
            && query.claim_limit.is_none()
            && query.order_by.is_empty()
            && query.limit.is_none()
        {
            let _topology_guard = topology_lock.read();
            super::dml_target_scan::DmlTargetScan::with_update_target(
                self,
                &query.table,
                effective_filter.as_ref(),
                None,
                query.target,
            )
            .key_range_targets()?
        } else {
            None
        };
        let ids_to_update = if let Some(ids) = fast_single_pk_ids.or(key_range_ids) {
            ids
        } else {
            let mut target_scan = super::dml_target_scan::DmlTargetScan::with_update_target(
                self,
                &query.table,
                effective_filter.as_ref(),
                scan_limit,
                query.target,
            );
            // A rollback can remove an uncommitted physical version during
            // the scan or after selection, before we read its logical ID.
            // Select committed row versions under the table lock instead.
            // Keep the transaction's own writes and the pinned view of a branch.
            let refresh_rows = autocommit_table_update
                || (needs_rmw_lock
                    && query.target == UpdateTarget::Rows
                    && crate::runtime::impl_core::capture_current_snapshot()
                        .is_none_or(|ctx| ctx.branch.is_none()));
            // A computed document UPDATE already holds the exclusive lock.
            // Only advance an ordinary autocommit view overtaken by a writer.
            // Keep pinned views, claims and policy checks on their original path.
            let refresh_documents = needs_rmw_lock
                && query.target == UpdateTarget::Documents
                && self.current_xid().is_none()
                && query.claim_limit.is_none()
                && query.order_by.is_empty()
                && query.limit.is_none()
                && !super::function_budget::stored_function_active()
                && !self.is_rls_enabled(&query.table)
                && !self
                    .inner
                    .db
                    .snapshot()
                    .collection_has_timed_visibility(&query.table)
                && crate::runtime::impl_core::capture_current_snapshot().is_some_and(|ctx| {
                    ctx.branch.is_none()
                        && !ctx.requires_index_fallback
                        && ctx
                            .manager
                            .real_writer_of_began_after(&ctx.snapshot, &query.table)
                });
            let refresh_targets = refresh_rows || refresh_documents;
            if needs_rmw_lock && !refresh_targets {
                target_scan = target_scan.with_live_table_rows();
            }
            let _topology_guard = topology_lock.read();
            // The statement snapshot predates the table lock. Refresh it
            // after acquiring that lock so earlier autocommits are visible,
            // but never select an uncommitted physical tip. Historical
            // versions can be absent from current indexes while a writer is
            // active, so retain the snapshot-aware index fallback then.
            let _fresh_snapshot = if refresh_targets {
                let mut ctx =
                    crate::runtime::impl_core::capture_current_snapshot().unwrap_or_else(|| {
                        let manager = self.snapshot_manager();
                        crate::runtime::impl_core::SnapshotContext {
                            branch: None,
                            snapshot: manager.fresh_read_snapshot(),
                            manager,
                            own_xids: std::collections::HashSet::new(),
                            requires_index_fallback: false,
                            hidden_writers_only: false,
                            serializable_reader: None,
                        }
                    });
                // A writer of this table still in flight would be hidden from
                // the fresh snapshot and force a scan for the targets. It takes
                // milliseconds; the scan takes far longer.
                // An explicit transaction can itself be one of those writers.
                if autocommit_table_update {
                    ctx.manager
                        .await_real_writers_of(&query.table, std::time::Duration::from_millis(100));
                }
                ctx.snapshot = ctx.manager.fresh_read_snapshot();
                ctx.branch = self.vcs_branch_read_view(&ctx.snapshot, None)?;
                if !ctx.requires_index_fallback
                    && ctx.manager.snapshot_hides_real_writers(&ctx.snapshot)
                {
                    ctx.requires_index_fallback = true;
                    ctx.hidden_writers_only = true;
                }
                Some(crate::runtime::impl_core::CurrentSnapshotGuard::install(
                    ctx,
                ))
            } else {
                None
            };
            target_scan.find_target_ids()?
        };
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            &query.table,
            super::index_store::MutationTestPhase::DmlTargetsSelected,
        );
        #[cfg(not(target_family = "wasm"))]
        let ids_to_update = crate::cluster::live_coordinator::filter_cluster_range_write_targets(
            &store,
            &query.table,
            ids_to_update,
        )?;
        let order_limit = if query.claim_limit.is_some() {
            None
        } else {
            limit_cap
        };
        let ids_to_update = if query.order_by.is_empty() {
            ids_to_update
        } else {
            ordered_update_target_ids(
                &manager,
                &StoredRows::of(&self.db(), &query.table),
                &ids_to_update,
                &query.order_by,
                order_limit,
            )?
        };
        let mut ids_to_update = if query.claim_limit.is_some() || autocommit_table_update {
            self.filter_claim_locked_target_ids(&query.table, ids_to_update)?
        } else {
            ids_to_update
        };
        if let Some(claim_cap) = claim_cap {
            ids_to_update.truncate(claim_cap);
        }
        if query.claim_exact
            && claim_cap.is_some_and(|claim_count| ids_to_update.len() < claim_count)
        {
            self.inner
                .claim_telemetry
                .record_miss(&query.table, claim_model);
            return Ok((
                RuntimeQueryResult::dml_result(raw_query.to_string(), 0, "update", "runtime-dml"),
                Vec::new(),
            ));
        }

        // The rows are read again under their locks, so they may change while
        // this waits.
        let _large = autocommit_table_update
            .then(|| {
                self.index_store_ref()
                    .admit_large(&store, &query.table, ids_to_update.len())
            })
            .flatten();
        // Cover the interval from post-image preparation through storage and
        // secondary-index publication. Target selection above remains indexed.
        let _indexed_mutation = self.begin_row_mutation(&query.table);
        if needs_rmw_lock {
            let result = self.execute_update_inner_tracked_locked(
                raw_query,
                query,
                &compiled_plan,
                &ids_to_update,
                effective_filter.as_ref(),
                topology_lock.read(),
            )?;
            if query.claim_limit.is_some() {
                self.record_pending_claim_locks_for_touched_ids(&query.table, &result.1);
            }
            record_claim_outcome(
                &self.inner.claim_telemetry,
                query.claim_limit,
                &query.table,
                claim_model,
                result.0.affected_rows,
            );
            return Ok(result);
        }

        // Keep topology fixed while reserving every post-image. No chunk is
        // published until all targets fit; a later denial cannot leave earlier
        // autocommit chunks visible. Prepared payload is bounded by admission.
        let topology_guard = topology_lock.read();
        // Another client can have locked the rows with `FOR UPDATE`.
        let _row_reservations = if query.target == UpdateTarget::Rows {
            let rows = self.logical_ids(&query.table, &ids_to_update)?;
            Some(self.reserve_table_rows(&query.table, rows, false, false)?)
        } else {
            None
        };
        let denied = self.denied_in_results(query);
        let statement = crate::application::entity::StatementUpdate::default();
        let mut prepared = PreparedRows::new(store.get_collection(&query.table));
        let mut reservations = super::memory_admission::MutationMemoryReservations::new(self);
        for (place, chunk) in ids_to_update.chunks(UPDATE_APPLY_CHUNK_SIZE).enumerate() {
            self.check_memory_for_update(
                &query.table,
                prepared.len(),
                ids_to_update.len() - place * UPDATE_APPLY_CHUNK_SIZE,
                || prepared.row_bytes(),
            )?;
            for id in chunk {
                #[cfg(test)]
                self.index_store_ref().mutation_test_hook(
                    &query.table,
                    super::index_store::MutationTestPhase::DmlPostImageCandidate,
                );
                super::query_budget::charge(1)?;
                let Some(entity) = manager.try_get(*id, usize::MAX)? else {
                    continue;
                };
                let assignments =
                    self.materialize_update_assignments_for_entity(query, &entity, &compiled_plan)?;
                if let Some(denied) = &denied {
                    denied.check_results(&assignments.dynamic_field_assignments)?;
                }
                let applied = self.apply_materialized_update_for_entity(
                    query,
                    entity,
                    &compiled_plan,
                    assignments,
                    &statement,
                )?;
                reservations.admit(&applied)?;
                touched_ids.push(applied.id);
                prepared.push(applied);
            }
        }
        self.validate_entity_changes(
            &query.table,
            &prepared.iter().map(|item| &item.entity).collect::<Vec<_>>(),
            &prepared
                .iter()
                .map(|item| {
                    item.replaced_entity
                        .as_ref()
                        .map_or(item.id, |entity| entity.id)
                })
                .collect::<Vec<_>>(),
        )?;
        let affected = prepared.len() as u64;
        let published = std::cell::Cell::new(0);
        let _update_publication =
            self.begin_update_publication(&query.table, prepared.to_store().number);
        let mut records = self.statement_records(prepared.len());
        let mut _durable_publication = None;
        let persistence = (|| -> RedDBResult<()> {
            super::query_budget::charge(0)?;
            // Standalone UNIQUE keys are admitted for the whole statement
            // before any chunk is published.
            self.enforce_unique_update_post_images(&query.table, &compiled_plan, &prepared)?;
            self.check_memory_for_update(&query.table, prepared.len(), 0, || prepared.row_bytes())?;
            // This is the cancellation boundary. Once durable publication
            // starts, finish the prepared statement rather than exposing a
            // timeout with only a prefix of its chunks committed.
            _durable_publication = Some(super::query_budget::begin_durable_publication()?);
            let _chunk_checkpoints = self.chunk_checkpoints_for(&query.table, prepared.len());
            let mut last_lsn = 0;
            let stored = self.store_update_as_one(prepared.to_store(), &published, &mut last_lsn, || {
                let free = self.may_free_stored_rows(query, &prepared, records.is_some());
                for place in 0..prepared.blocks() {
                    let chunk = prepared.block(place);
                    if compiled_plan.row_touches_unique_columns
                        || compiled_plan
                            .row_contract_plan
                            .as_ref()
                            .is_some_and(|plan| plan.has_expressions)
                    {
                        let db = self.db();
                        let contract = crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(self, &db, &query.table);
                        for item in chunk {
                            let fields =
                                crate::application::ports::entity_row_fields_snapshot(&item.entity);
                            let previous_id =
                                item.replaced_entity.as_ref().map_or(item.id, |old| old.id);
                            let before = item.pre_mutation_fields();
                            let previous = (!before.is_empty()).then_some(&before[..]);
                            contract.enforce_updated_row_uniqueness(
                                &fields,
                                previous,
                                Some(previous_id),
                            )?;
                        }
                    }
                    self.persist_update_chunk(chunk, records.as_mut())?;
                    published.set(published.get() + chunk.len());
                    if free {
                        self.free_stored_rows(&mut prepared, place);
                    }
                }
                Ok(())
            });
            if let Some(records) = &mut records {
                records.logged(last_lsn);
            }
            stored
        })();
        // An error undid the rows. Only changes in place stay as far as they
        // came: finish their indexes and events before returning it.
        self.announce_update(query, &prepared, published.get(), records, topology_guard)?;
        persistence?;
        drop(reservations);

        if affected > 0 {
            if query.target == UpdateTarget::Rows {
                self.record_custom_table_fields(&query.table, &compiled_plan.row_modified_columns);
            }
            let native_row_update = query.target == UpdateTarget::Rows && prepared.versioned();
            self.note_table_write_with_ranges(&query.table, native_row_update);
        }
        if query.claim_limit.is_some() {
            self.record_pending_claim_locks_for_touched_ids(&query.table, &touched_ids);
        }
        record_claim_outcome(
            &self.inner.claim_telemetry,
            query.claim_limit,
            &query.table,
            claim_model,
            affected,
        );

        Ok((
            RuntimeQueryResult::dml_result(
                raw_query.to_string(),
                affected,
                "update",
                "runtime-dml",
            ),
            touched_ids,
        ))
    }

    fn filter_claim_locked_target_ids(
        &self,
        table: &str,
        ids: Vec<EntityId>,
    ) -> RedDBResult<Vec<EntityId>> {
        let conn_id = current_connection_id();
        let locks = self.inner.pending_claim_locks.read();
        if locks.is_empty() {
            return Ok(ids);
        }
        let mut admitted = Vec::with_capacity(ids.len());
        for id in ids {
            super::query_budget::charge(1)?;
            if let Some(entity) = self
                .inner
                .db
                .snapshot()
                .store()
                .try_get(table, id, usize::MAX)?
            {
                let key = (table.to_string(), entity.logical_id());
                if locks.get(&key).is_none_or(|owner| *owner == conn_id) {
                    admitted.push(id);
                }
            }
        }
        Ok(admitted)
    }

    fn record_pending_claim_locks_for_touched_ids(&self, table: &str, ids: &[EntityId]) {
        if self.current_xid().is_none() || ids.is_empty() {
            return;
        }

        let conn_id = current_connection_id();
        let store = self.inner.db.snapshot().store();
        let mut locks = self.inner.pending_claim_locks.write();
        for id in ids {
            let Some(entity) = store.get(table, *id) else {
                continue;
            };
            locks.insert((table.to_string(), entity.logical_id()), conn_id);
        }
    }

    fn execute_update_inner_tracked_locked(
        &self,
        raw_query: &str,
        query: &UpdateQuery,
        compiled_plan: &CompiledUpdatePlan,
        ids_to_update: &[EntityId],
        effective_filter: Option<&Filter>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<(RuntimeQueryResult, Vec<EntityId>)> {
        // Existing table/claim locks precede topology; per-row RMW locks
        // below follow it. Keep the same index set through persistence/flush.
        let store = self.inner.db.snapshot().store();
        let manager = store.get_collection(&query.table);
        let mut touched_ids = Vec::new();
        let mut lock_entries = Vec::with_capacity(ids_to_update.len());

        for id in ids_to_update {
            super::query_budget::charge(1)?;
            let logical_id = if let Some(lid) = manager
                .as_ref()
                .and_then(|mgr| mgr.get_with(*id, |entity| entity.logical_id()))
            {
                lid
            } else {
                let Some(candidate) = store.try_get(&query.table, *id, usize::MAX)? else {
                    continue;
                };
                candidate.logical_id()
            };
            let rmw_lock = self.inner.rmw_locks.lock_row(&query.table, logical_id);
            let lock_key = if ids_to_update.len() > 1 {
                super::RmwLockTable::row_key(logical_id)
            } else {
                String::new()
            };
            lock_entries.push((lock_key, logical_id, rmw_lock, *id));
        }

        let _row_reservations = self.reserve_table_rows(
            &query.table,
            lock_entries.iter().map(|entry| entry.1).collect(),
            false,
            false,
        )?;
        if lock_entries.len() > 1 {
            lock_entries.sort_by(|left, right| left.0.cmp(&right.0));
            lock_entries.dedup_by(|left, right| left.0 == right.0);
        }
        let _rmw_guards: Vec<_> = lock_entries.iter().map(|entry| entry.2.lock()).collect();
        let pre_images = UpdatePreImages::under_row_locks(self, &query.table)?;
        let of_transaction = (query.target == UpdateTarget::Rows)
            .then(|| RowsOfTransaction::of(self, &query.table))
            .flatten();

        let stored = StoredRows::of(&self.db(), &query.table);
        let denied = self.denied_in_results(query);
        let statement = crate::application::entity::StatementUpdate::default();
        let mut applied_chunk = PreparedRows::new(store.get_collection(&query.table));
        let mut reservations = super::memory_admission::MutationMemoryReservations::new(self);
        for (place, (_, logical_id, _, selected)) in lock_entries.iter().enumerate() {
            if place % UPDATE_APPLY_CHUNK_SIZE == 0 {
                self.check_memory_for_update(
                    &query.table,
                    applied_chunk.len(),
                    lock_entries.len() - place,
                    || applied_chunk.row_bytes(),
                )?;
            }
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                &query.table,
                super::index_store::MutationTestPhase::DmlPostImageCandidate,
            );
            super::query_budget::charge(1)?;
            let Some(entity) = pre_images.read(*logical_id, *selected)? else {
                continue;
            };
            if let Some(rows) = &of_transaction {
                if rows.came_later(&entity)? {
                    continue;
                }
            }
            if let Some(filter) = effective_filter {
                if !crate::runtime::query_exec::evaluate_entity_filter_result_with_db(
                    Some(self.inner.db.snapshot().as_ref()),
                    &stored.read(&entity),
                    filter,
                    &query.table,
                    &query.table,
                )? {
                    continue;
                }
            }

            let assignments =
                self.materialize_update_assignments_for_entity(query, &entity, compiled_plan)?;
            if let Some(denied) = &denied {
                denied.check_results(&assignments.dynamic_field_assignments)?;
            }
            let applied = self.apply_materialized_update_for_entity(
                query,
                entity,
                compiled_plan,
                assignments,
                &statement,
            )?;
            reservations.admit(&applied)?;
            touched_ids.push(applied.id);
            applied_chunk.push(applied);
        }

        self.validate_entity_changes(
            &query.table,
            &applied_chunk
                .iter()
                .map(|item| &item.entity)
                .collect::<Vec<_>>(),
            &applied_chunk
                .iter()
                .map(|item| {
                    item.replaced_entity
                        .as_ref()
                        .map_or(item.id, |entity| entity.id)
                })
                .collect::<Vec<_>>(),
        )?;
        let affected = applied_chunk.len() as u64;
        let published = std::cell::Cell::new(0);
        let _update_publication =
            self.begin_update_publication(&query.table, applied_chunk.to_store().number);
        let mut records = self.statement_records(applied_chunk.len());
        let mut _durable_publication = None;
        let persistence = (|| -> RedDBResult<()> {
            super::query_budget::charge(0)?;
            self.enforce_unique_update_post_images(&query.table, compiled_plan, &applied_chunk)?;
            self.check_memory_for_update(&query.table, applied_chunk.len(), 0, || {
                applied_chunk.row_bytes()
            })?;
            // Final cooperative checkpoint before the first durable chunk.
            // Cancellation after this point cannot safely abort a prefix.
            _durable_publication = Some(super::query_budget::begin_durable_publication()?);
            let _chunk_checkpoints = self.chunk_checkpoints_for(&query.table, applied_chunk.len());
            let mut last_lsn = 0;
            let stored = self.store_update_as_one(applied_chunk.to_store(), &published, &mut last_lsn, || {
                let free = self.may_free_stored_rows(query, &applied_chunk, records.is_some());
                for place in 0..applied_chunk.blocks() {
                    let chunk = applied_chunk.block(place);
                    if compiled_plan.row_touches_unique_columns
                        || compiled_plan
                            .row_contract_plan
                            .as_ref()
                            .is_some_and(|plan| plan.has_expressions)
                    {
                        let db = self.db();
                        let contract = crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer::new(self, &db, &query.table);
                        for item in chunk {
                            let fields =
                                crate::application::ports::entity_row_fields_snapshot(&item.entity);
                            let previous_id =
                                item.replaced_entity.as_ref().map_or(item.id, |old| old.id);
                            let before = item.pre_mutation_fields();
                            let previous = (!before.is_empty()).then_some(&before[..]);
                            contract.enforce_updated_row_uniqueness(
                                &fields,
                                previous,
                                Some(previous_id),
                            )?;
                        }
                    }
                    self.persist_update_chunk(chunk, records.as_mut())?;
                    published.set(published.get() + chunk.len());
                    if free {
                        self.free_stored_rows(&mut applied_chunk, place);
                    }
                }
                Ok(())
            });
            if let Some(records) = &mut records {
                records.logged(last_lsn);
            }
            stored
        })();
        // An error undid the rows. Only changes in place stay as far as they
        // came: finish their indexes and events before returning it.
        self.announce_update(
            query,
            &applied_chunk,
            published.get(),
            records,
            topology_guard,
        )?;
        persistence?;

        if affected > 0 {
            if query.target == UpdateTarget::Rows {
                self.record_custom_table_fields(&query.table, &compiled_plan.row_modified_columns);
            }
            let native_row_update = query.target == UpdateTarget::Rows && applied_chunk.versioned();
            self.note_table_write_with_ranges(&query.table, native_row_update);
        }

        Ok((
            RuntimeQueryResult::dml_result(
                raw_query.to_string(),
                affected,
                "update",
                "runtime-dml",
            ),
            touched_ids,
        ))
    }

    fn enforce_unique_update_post_images(
        &self,
        collection: &str,
        compiled_plan: &CompiledUpdatePlan,
        applied: &PreparedRows,
    ) -> RedDBResult<()> {
        if !compiled_plan.touches_unique_index {
            return Ok(());
        }
        let post_images: Vec<_> = applied
            .iter()
            .map(|item| {
                (
                    item.replaced_entity.as_ref().map_or(item.id, |old| old.id),
                    crate::application::ports::entity_row_fields_snapshot(&item.entity),
                )
            })
            .collect();
        self.enforce_unique_updates(collection, &post_images)
    }

    fn compile_update_plan(&self, query: &UpdateQuery) -> RedDBResult<CompiledUpdatePlan> {
        let mut static_field_assignments = Vec::new();
        let mut static_metadata_assignments = Vec::new();
        let mut dynamic_assignments = Vec::new();
        let row_contract_plan = build_row_update_contract_plan(&self.db(), &query.table)?;
        let mut row_modified_columns = Vec::new();

        for (idx, (column, expr)) in query.assignment_exprs.iter().enumerate() {
            // It would count as "no value" for every row.
            if super::where_subquery::contains_subquery(expr) {
                return Err(RedDBError::Query(format!(
                    "NOT_YET_SUPPORTED: SET {column} uses a subquery; run it first and use its result"
                )));
            }
            let compound_op = query.compound_assignment_ops.get(idx).copied().flatten();
            // A column that the table declares is a column.
            let metadata_key = resolve_sql_ttl_metadata_key(column)
                .filter(|_| !self.declares_column(&query.table, column));
            if compound_op.is_some() && metadata_key.is_some() {
                return Err(RedDBError::Query(format!(
                    "compound assignment is only supported for row fields: {column}"
                )));
            }
            // The calculation for each row would store NULL.
            if let Some(reason) = failed_constant_cast(expr) {
                return Err(RedDBError::Query(format!("SET {column}: {reason}")));
            }
            if compound_op.is_none() {
                if let Some(value) = constant_value(expr) {
                    // Without a declared type, a text constant may overwrite an
                    // existing Secret. Resolve it per row to preserve encryption.
                    let unknown_text_target = metadata_key.is_none()
                        && matches!(value, Value::Text(_))
                        && row_contract_plan
                            .as_ref()
                            .and_then(|plan| plan.declared_rules.get(column))
                            .is_none();
                    if !unknown_text_target {
                        if let Some(metadata_key) = metadata_key {
                            let raw_value = sql_literal_to_metadata_value(metadata_key, &value)?;
                            let (canonical_key, canonical_value) =
                                canonicalize_sql_ttl_metadata(metadata_key, raw_value);
                            static_metadata_assignments
                                .push((canonical_key.to_string(), canonical_value));
                        } else {
                            let is_secret_column = row_contract_plan
                                .as_ref()
                                .and_then(|plan| plan.declared_rules.get(column))
                                .is_some_and(|rule| {
                                    rule.data_type == reddb_types::DataType::Secret
                                });
                            let value =
                                self.resolve_secret_column_value(value, is_secret_column)?;
                            static_field_assignments.push((
                                column.clone(),
                                normalize_row_update_assignment_with_plan(
                                    &query.table,
                                    column,
                                    value,
                                    row_contract_plan.as_ref(),
                                )?,
                            ));
                            row_modified_columns.push(column.clone());
                        }
                        continue;
                    }
                }
            }

            dynamic_assignments.push(CompiledUpdateAssignment {
                column: column.clone(),
                expr: expr.clone(),
                compound_op,
                metadata_key,
                row_rule: if metadata_key.is_none() {
                    if let Some(plan) = row_contract_plan.as_ref() {
                        if plan.timestamps_enabled
                            && (column == "created_at" || column == "updated_at")
                        {
                            return Err(RedDBError::Query(format!(
                                "collection '{}' manages '{}' automatically — do not set it in UPDATE",
                                query.table, column
                            )));
                        }
                        if let Some(rule) = plan.declared_rules.get(column) {
                            Some(rule.clone())
                        } else if plan.strict_schema {
                            return Err(RedDBError::Query(format!(
                                "collection '{}' is strict and does not allow undeclared fields: {}",
                                query.table, column
                            )));
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                },
            });
            if metadata_key.is_none() {
                row_modified_columns.push(column.clone());
            }
        }

        if let Some(denied) = self.denied_in_results(query) {
            denied.check_results(&static_field_assignments)?;
        }

        let row_modified_columns = dedupe_update_columns(row_modified_columns);
        let row_touches_unique_columns = row_contract_plan.as_ref().is_some_and(|plan| {
            row_modified_columns.iter().any(|column| {
                plan.unique_columns
                    .keys()
                    .any(|unique| unique.eq_ignore_ascii_case(column))
            })
        });

        let touches_unique_index = self
            .index_store_ref()
            .touches_unique_index(&query.table, &row_modified_columns);

        if let Some(ttl_ms) = query.ttl_ms {
            static_metadata_assignments
                .push(("_ttl_ms".to_string(), metadata_u64_to_value(ttl_ms)));
        }
        if let Some(expires_at_ms) = query.expires_at_ms {
            static_metadata_assignments.push((
                "_expires_at".to_string(),
                metadata_u64_to_value(expires_at_ms),
            ));
        }
        for (key, val) in &query.with_metadata {
            static_metadata_assignments.push((key.clone(), storage_value_to_metadata_value(val)));
        }

        Ok(CompiledUpdatePlan {
            post_image_policy: None,
            static_field_assignments,
            static_metadata_assignments,
            dynamic_assignments,
            row_contract_plan,
            row_modified_columns,
            row_touches_unique_columns,
            touches_unique_index,
        })
    }

    /// Whether `expr` has no value because one of its operands is `NULL`. It
    /// also has none after a division by zero or with a wrong type, and a name
    /// that is no column is an error.
    fn has_null_operand(
        &self,
        table: &str,
        expr: &Expr,
        evaluate: &dyn Fn(&Expr) -> RedDBResult<Option<Value>>,
    ) -> RedDBResult<bool> {
        let operands: Vec<&Expr> = match expr {
            Expr::Column { field, .. } => {
                let FieldRef::TableColumn {
                    table: from,
                    column,
                } = field
                else {
                    return Ok(false);
                };
                let is_table = from.is_empty() || from.eq_ignore_ascii_case(table);
                let name = if is_table { column } else { from };
                let db = self.inner.db.snapshot();
                let Some(contract) = db.collection_contract_arc(table) else {
                    return Ok(true);
                };
                let known = contract.declared_columns.iter().any(|c| c.name == *name)
                    || super::join_filter::may_have_undeclared_field(&db, &contract, name);
                return match known {
                    true => Ok(true),
                    false => Err(RedDBError::Query(format!("unknown column '{name}'"))),
                };
            }
            Expr::UnaryOp { operand, .. } => vec![operand],
            Expr::Cast { inner, .. } => vec![inner],
            Expr::BinaryOp { lhs, rhs, .. } => vec![lhs, rhs],
            Expr::Between {
                target, low, high, ..
            } => vec![target, low, high],
            Expr::InList { target, .. } => vec![target],
            Expr::FunctionCall { name, args, .. }
                if !reddb_types::function_catalog::lookup(name).is_empty() =>
            {
                args.iter().collect()
            }
            Expr::Case {
                branches, else_, ..
            } => {
                let mut chosen = else_.as_deref();
                for (condition, value) in branches {
                    if evaluate(condition)? == Some(Value::Boolean(true)) {
                        chosen = Some(value);
                        break;
                    }
                }
                chosen.into_iter().collect()
            }
            _ => return Ok(false),
        };
        let mut found = false;
        for operand in operands {
            found |= match evaluate(operand)? {
                Some(value) => value.is_null(),
                None => self.has_null_operand(table, operand, evaluate)?,
            };
        }
        Ok(found)
    }

    fn materialize_update_assignments_for_entity(
        &self,
        query: &UpdateQuery,
        entity: &UnifiedEntity,
        compiled_plan: &CompiledUpdatePlan,
    ) -> RedDBResult<MaterializedUpdateAssignments> {
        let mut assignments = MaterializedUpdateAssignments::default();
        let mut record: Option<UnifiedRecord> = None;

        for assignment in &compiled_plan.dynamic_assignments {
            if assignment.compound_op.is_some()
                && !matches!(
                    entity.data,
                    EntityData::Row(_) | EntityData::Node(_) | EntityData::Edge(_)
                )
            {
                return Err(RedDBError::Query(format!(
                    "compound assignment is only supported for row or graph UPDATE column '{}'",
                    assignment.column
                )));
            }
            if record.is_none() {
                record = runtime_any_record_from_entity_ref(
                    &StoredRows::of(&self.db(), &query.table).read(entity),
                );
            }
            let Some(record) = record.as_ref() else {
                return Err(RedDBError::Query(format!(
                    "UPDATE could not materialize runtime record for entity {} in '{}'",
                    entity.id.raw(),
                    query.table
                )));
            };
            let evaluate = |expr: &Expr| {
                super::expr_eval::try_evaluate_runtime_expr_with_db(
                    Some(self.inner.db.snapshot().as_ref()),
                    expr,
                    record,
                    Some(query.table.as_str()),
                    Some(query.table.as_str()),
                )
            };
            let rhs = match evaluate(&assignment.expr)? {
                Some(value) => value,
                None if self.has_null_operand(&query.table, &assignment.expr, &evaluate)? => {
                    Value::Null
                }
                None => {
                    return Err(RedDBError::Query(format!(
                        "failed to evaluate UPDATE expression for column '{}'",
                        assignment.column
                    )))
                }
            };
            let value = if let Some(op) = assignment.compound_op {
                evaluate_compound_update_assignment(&assignment.column, record, op, rhs)?
            } else {
                rhs
            };

            let sensitive = super::join_filter::expression_uses_secret(
                &assignment.expr,
                record,
                Some(&query.table),
                Some(&query.table),
            );
            let secret_target = assignment
                .row_rule
                .as_ref()
                .is_some_and(|rule| rule.data_type == reddb_types::DataType::Secret)
                || record
                    .get(&assignment.column)
                    .is_some_and(|value| matches!(value, Value::Secret(_)));
            if sensitive && !secret_target {
                return Err(RedDBError::Query(
                    "secret-derived UPDATE values require a SECRET target column".into(),
                ));
            }
            if let Some(metadata_key) = assignment.metadata_key {
                let raw_value = sql_literal_to_metadata_value(metadata_key, &value)?;
                let (canonical_key, canonical_value) =
                    canonicalize_sql_ttl_metadata(metadata_key, raw_value);
                assignments
                    .dynamic_metadata_assignments
                    .push((canonical_key.to_string(), canonical_value));
            } else {
                assignments.dynamic_field_assignments.push((
                    assignment.column.clone(),
                    normalize_row_update_value_for_rule(
                        &query.table,
                        self.resolve_secret_column_value(
                            value,
                            assignment.row_rule.as_ref().is_some_and(|rule| {
                                rule.data_type == reddb_types::DataType::Secret
                            }) || record
                                .get(&assignment.column)
                                .is_some_and(|value| matches!(value, Value::Secret(_))),
                        )?,
                        assignment.row_rule.as_ref(),
                    )?,
                ));
            }
        }

        Ok(assignments)
    }

    fn apply_materialized_update_for_entity(
        &self,
        query: &UpdateQuery,
        entity: UnifiedEntity,
        compiled_plan: &CompiledUpdatePlan,
        mut assignments: MaterializedUpdateAssignments,
        statement: &crate::application::entity::StatementUpdate,
    ) -> RedDBResult<AppliedEntityMutation> {
        if matches!(query.target, UpdateTarget::Kv)
            && !compiled_plan
                .static_field_assignments
                .iter()
                .any(|(column, _)| column.eq_ignore_ascii_case("key"))
            && !assignments
                .dynamic_field_assignments
                .iter()
                .any(|(column, _)| column.eq_ignore_ascii_case("key"))
        {
            if let Some(key) = runtime_any_record_from_entity_ref(&entity)
                .and_then(|record| record.get("key").cloned())
            {
                assignments
                    .dynamic_field_assignments
                    .push(("key".to_string(), key));
            }
        }
        let applied = if matches!(entity.data, EntityData::Row(_)) {
            self.apply_loaded_sql_update_row_core(
                query.table.clone(),
                entity,
                &compiled_plan.static_field_assignments,
                assignments.dynamic_field_assignments,
                &compiled_plan.static_metadata_assignments,
                assignments.dynamic_metadata_assignments,
                compiled_plan.row_contract_plan.as_ref(),
                &compiled_plan.row_modified_columns,
                compiled_plan.row_touches_unique_columns,
                statement,
            )?
        } else {
            if self.current_xid().is_some()
                && !(matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_))
                    && self.update_keeps_old_version(&query.table)?)
            {
                return Err(RedDBError::InvalidOperation(
                    "non-MVCC entity UPDATE is not supported inside an explicit transaction"
                        .to_string(),
                ));
            }
            ensure_graph_identity_update_allowed(&entity, compiled_plan, &assignments)?;

            let operations = build_patch_operations_from_materialized_assignments(
                &entity,
                compiled_plan,
                assignments,
            );
            self.apply_loaded_patch_entity_core(
                query.table.clone(),
                entity,
                crate::json::Value::Null,
                operations,
                statement,
            )?
        };
        if let Some(policy) = &compiled_plan.post_image_policy {
            if !super::query_exec::evaluate_entity_filter_result_with_db(
                Some(&self.inner.db.snapshot()),
                &applied.entity,
                policy,
                &query.table,
                &query.table,
            )? {
                return Err(RedDBError::Query(
                    "permission denied: updated row violates row-level security".into(),
                ));
            }
        }
        Ok(applied)
    }

    /// Execute DELETE FROM table WHERE filter
    pub fn execute_delete(
        &self,
        raw_query: &str,
        query: &DeleteQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let _row_policies = self.prepare_row_policies(
            &query.table,
            if query.returning.is_some() {
                &[
                    reddb_rql::ast::PolicyAction::Delete,
                    reddb_rql::ast::PolicyAction::Select,
                ]
            } else {
                &[reddb_rql::ast::PolicyAction::Delete]
            },
        )?;
        let branch_locks = (self.vcs_is_versioned(&query.table)?
            || self.needs_constraint_publication(&query.table))
        .then(|| self.locks_to_change(&query.table));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            self,
            &query.table,
        );
        let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
        // Issue #523 — blockchain collections are immutable; see
        // execute_update for the same gate.
        if crate::runtime::blockchain_kind::try_is_chain_for_db(
            &self.inner.db.snapshot(),
            &query.table,
        )? {
            return Err(RedDBError::InvalidOperation(format!(
                "BlockchainCollectionImmutable: DELETE not allowed on '{}'",
                query.table
            )));
        }
        // CollectionContract gate (#50) — see execute_update for
        // rationale. The gate handles APPEND ONLY rejection and is
        // the single point where future contract bits land.
        crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &query.table,
            crate::runtime::collection_contract::MutationKind::Delete,
        )?;
        if self.current_xid().is_some()
            && !self.vcs_is_versioned(&query.table)?
            && self
                .db()
                .collection_contract_arc(&query.table)
                .is_some_and(|contract| {
                    contract.declared_model == crate::catalog::CollectionModel::Vector
                })
        {
            return Err(RedDBError::InvalidOperation(
                "DELETE on non-MVCC vector collection is not supported inside an explicit transaction"
                    .to_string(),
            ));
        }

        // Declared tables return the preimages selected under the mutation's row locks.
        let declared_returning = query.returning.as_ref().filter(|_| {
            self.db()
                .collection_contract_arc(&query.table)
                .is_some_and(|contract| contract.table_def.is_some())
        });
        if let Some(items) = declared_returning {
            use super::authz::policy_columns::push_returning_policy_column;
            let contract = self
                .db()
                .collection_contract_arc(&query.table)
                .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;
            let mut columns = Vec::new();
            for item in items {
                match item {
                    ReturningItem::Column(name) => push_returning_policy_column(&mut columns, name),
                    ReturningItem::All => columns.extend(
                        contract
                            .declared_columns
                            .iter()
                            .map(|column| column.name.clone()),
                    ),
                }
            }
            if let Some(filter) = effective_delete_filter(query) {
                let mut predicate_columns = std::collections::BTreeSet::new();
                super::authz::policy_columns::collect_filter_columns(
                    &filter,
                    &query.table,
                    None,
                    &mut predicate_columns,
                );
                columns.extend(predicate_columns);
            }
            self.check_insert_conflict_select_columns(&query.table, columns)?;
        }

        // Legacy non-table RETURNING captures the pre-image via an internal
        // SELECT that reuses the same WHERE, then run the delete with
        // the RETURNING clause stripped, then project the captured
        // rows through the requested items. The extra SELECT is a
        // pragmatic MVP — a future pass can fuse the scan with the
        // delete to avoid the second pass over the heap.
        if let Some(items) = query
            .returning
            .clone()
            .filter(|_| declared_returning.is_none())
        {
            let mut has_subquery = false;
            if let Some(expr) = &query.where_expr {
                reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
                    if matches!(part, Expr::Subquery { .. }) {
                        has_subquery = true;
                    }
                });
            }
            if has_subquery {
                return Err(RedDBError::Query("DELETE RETURNING with a predicate subquery requires returning the actual deleted row versions".into()));
            }
            // `SELECT *` is refused to a caller who may not read every column.
            // The statement gate has checked the ones that are named here.
            let mut columns = "*".to_string();
            if self.denied_columns(&query.table).is_some() {
                let names = items.iter().map(|item| match item {
                    ReturningItem::Column(name) => {
                        Some(format!("\"{}\"", name.replace('"', "\"\"")))
                    }
                    ReturningItem::All => None,
                });
                if let Some(names) = names.collect::<Option<Vec<_>>>() {
                    columns = names.join(", ");
                }
            }
            let select_sql = delete_to_select_sql(raw_query, &columns).ok_or_else(|| {
                RedDBError::Query(
                    "DELETE ... RETURNING: cannot rewrite query for pre-image scan".to_string(),
                )
            })?;
            let mut captured = self.execute_query(&select_sql)?;

            let mut inner_query = query.clone();
            inner_query.returning = None;
            let deleted = self.execute_delete(raw_query, &inner_query)?;
            // SELECT and DELETE can have different row policies. A readable
            // pre-image is not a successful deletion.
            if deleted.affected_rows == 0 {
                captured.result.records.clear();
            }

            let snapshots: Vec<Vec<(String, Value)>> = captured
                .result
                .records
                .iter()
                .map(|rec| {
                    rec.iter_fields()
                        .map(|(k, v)| (k.as_ref().to_string(), v.clone()))
                        .collect()
                })
                .collect();
            let affected = snapshots.len() as u64;
            let result = build_returning_result(&items, &snapshots, None);

            let mut response = RuntimeQueryResult::dml_result(
                raw_query.to_string(),
                affected,
                "delete",
                "runtime-dml-returning",
            );
            response.result = result;
            return Ok(response);
        }
        // Row-Level Security enforcement (Phase 2.5.2 PG parity).
        //
        // When the table has RLS enabled, gate the DELETE by the
        // per-role policy set: mutations only touch rows that *every*
        // matching `FOR DELETE` policy would accept. No policies =>
        // zero rows affected (PG restrictive-default).
        if crate::runtime::impl_core::rls_is_enabled(self, &query.table) {
            let rls_filter = crate::runtime::impl_core::rls_policy_filter(
                self,
                &query.table,
                reddb_rql::ast::PolicyAction::Delete,
            )?;
            let policy = if declared_returning.is_some() {
                let select_filter = crate::runtime::impl_core::rls_policy_filter(
                    self,
                    &query.table,
                    reddb_rql::ast::PolicyAction::Select,
                )?;
                rls_filter.zip(select_filter).map(|(delete, select)| {
                    reddb_rql::ast::Filter::And(Box::new(delete), Box::new(select))
                })
            } else {
                rls_filter
            };
            let Some(policy) = policy else {
                let mut response = RuntimeQueryResult::dml_result(
                    raw_query.to_string(),
                    0,
                    "delete",
                    "runtime-dml-rls",
                );
                if let Some(items) = declared_returning {
                    response.result = build_returning_result(items, &[], None);
                }
                return Ok(response);
            };
            // Fold the policy predicate into the user's WHERE before
            // dispatching — the remainder of this function reads the
            // filter from `query` via `effective_delete_filter`, which
            // respects the updated value.
            let mut augmented = query.clone();
            augmented.filter = Some(super::rls_injection::with_row_policy(
                augmented.filter.take(),
                policy,
            ));
            return self.execute_delete_inner(raw_query, &augmented);
        }
        self.execute_delete_inner(raw_query, query)
    }

    fn execute_delete_inner(
        &self,
        raw_query: &str,
        query: &DeleteQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let maintenance_limit = super::retention_sweeper::take_delete_limit();
        let topology_lock = self
            .index_store_ref()
            .collection_topology_lock(&query.table);
        let mut effective_filter = effective_delete_filter(query);
        let exists = if let Some(filter) = &mut effective_filter {
            let plan = super::having_exists::RowExists::prepare(
                self,
                &query.table,
                None,
                filter,
                query.where_expr.as_ref(),
                &self.ai_scope(),
            )?;
            if let Some(plan) = &plan {
                self.check_masked_outer_columns(&query.table, &plan.outer_columns)?;
            }
            super::query_exec::bind_typed_filter(&self.db(), &query.table, &query.table, filter);
            super::query_exec::hide_nested_fields(&self.db(), &query.table, &query.table, filter);
            plan
        } else {
            None
        };

        // Find the rows that match the WHERE clause. The "find target
        // rows" loop lives in DmlTargetScan so UPDATE (#52) can reuse
        // the same scan strategy.
        let scan = super::dml_target_scan::DmlTargetScan::new(
            self,
            &query.table,
            effective_filter.as_ref(),
            maintenance_limit,
        )
        .with_delete_exists(exists.as_ref());
        let (ids_to_delete, batch_size) = {
            let _topology_guard = topology_lock.read();
            let ids = scan.find_target_ids()?;
            #[cfg(not(target_family = "wasm"))]
            let ids = crate::cluster::live_coordinator::filter_cluster_range_write_targets(
                &self.db().store(),
                &query.table,
                ids,
            )?;
            let bulk = ids.len() > UPDATE_APPLY_CHUNK_SIZE && self.current_xid().is_none();
            let bulk_table = bulk
                && self
                    .db()
                    .collection_contract_arc(&query.table)
                    .is_some_and(|contract| {
                        contract.declared_model == crate::catalog::CollectionModel::TABLE
                    });
            // Keep the table's topology and all logical row locks through
            // conflict checking, WAL and visibility before emitting any CDC.
            let batch_size = if bulk_table {
                ids.len()
            } else {
                UPDATE_APPLY_CHUNK_SIZE
            };
            let ids = if bulk && !bulk_table && UnifiedStore::deferred_store_wal_capture_active() {
                super::delete_publication::order_target_ids(self, &query.table, ids)?
            } else {
                ids
            };
            (ids, batch_size)
        };

        self.check_memory_for_delete(&query.table, ids_to_delete.len())?;
        let needs_delete_events =
            !query.suppress_events && self.collection_has_delete_subscriptions(&query.table);
        // Final cooperative checkpoint before DELETE begins publishing its
        // prepared target set. A later timeout must not strand a partial
        // statement merely to stop sooner.
        let _durable_publication = super::query_budget::begin_durable_publication()?;
        // The first batch is gone when a later one finds a row that somebody
        // has locked. Only a transaction has several batches of table rows.
        let _row_reservations = if ids_to_delete.len() > batch_size && self.current_xid().is_some()
        {
            let rows = self.logical_ids(&query.table, &ids_to_delete)?;
            Some(self.reserve_table_rows(&query.table, rows, false, false)?)
        } else {
            None
        };
        self.delete_cascade_dependents(&query.table, &ids_to_delete, query.suppress_events)?;
        self.validate_entity_changes(&query.table, &[], &ids_to_delete)?;
        let mut returned = Vec::new();
        let side_values = Default::default();
        let affected = self.delete_target_rows(
            &query.table,
            &ids_to_delete,
            batch_size,
            effective_filter
                .as_ref()
                .map(|filter| super::having_exists::DeletePredicate {
                    filter,
                    exists: exists.as_ref(),
                    side_values: &side_values,
                }),
            needs_delete_events,
            query.returning.as_ref().map(|_| &mut returned),
        )?;
        let mut response = RuntimeQueryResult::dml_result(
            raw_query.to_string(),
            affected,
            "delete",
            "runtime-dml",
        );
        if let Some(items) = &query.returning {
            let snapshots: Vec<_> = returned
                .iter()
                .map(|row| {
                    row.iter_fields()
                        .map(|(name, value)| (name.to_string(), value.clone()))
                        .collect()
                })
                .collect();
            response.engine = "runtime-dml-returning";
            response.result = build_returning_result(items, &snapshots, None);
            crate::runtime::masking::mask_records_for_table(
                &query.table,
                &mut response.result.records,
            );
        }
        Ok(response)
    }

    pub(super) fn delete_target_rows(
        &self,
        table: &str,
        ids: &[EntityId],
        batch_size: usize,
        filter: Option<super::having_exists::DeletePredicate<'_>>,
        needs_delete_events: bool,
        mut returning: Option<&mut Vec<UnifiedRecord>>,
    ) -> RedDBResult<u64> {
        let topology_lock = self.index_store_ref().collection_topology_lock(table);
        let mut affected = 0;
        for chunk in ids.chunks(batch_size.max(1)) {
            let mut deleted = self.delete_entities_batch(
                table,
                chunk,
                topology_lock.read(),
                filter,
                needs_delete_events,
                returning.is_some(),
            )?;
            #[cfg(test)]
            self.index_store_ref()
                .mutation_test_hook(table, super::index_store::MutationTestPhase::BeforeEvents);
            affected += deleted.affected;
            if deleted.affected > 0 {
                super::row_reservation::statement_has_changed();
            }
            if let Some(rows) = returning.as_deref_mut() {
                rows.append(&mut deleted.returned);
            }
            if needs_delete_events {
                self.emit_delete_events(table, &deleted)?;
            }
        }

        if affected > 0 {
            self.note_table_write(table);
        }

        Ok(affected)
    }

    /// The identity that all versions of a row share, for each of the versions
    /// `ids` that is still there.
    fn logical_ids(&self, table: &str, ids: &[EntityId]) -> RedDBResult<Vec<EntityId>> {
        let store = self.db().store();
        let Some(rows) = store.get_collection(table) else {
            return Ok(Vec::new());
        };
        let mut found = Vec::with_capacity(ids.len());
        for &id in ids {
            super::query_budget::charge(1)?;
            found.extend(match rows.get_with(id, |row| row.logical_id()) {
                None => store
                    .try_get(table, id, usize::MAX)?
                    .map(|row| row.logical_id()),
                row => row,
            });
        }
        Ok(found)
    }

    /// The events of rows deleted with their old versions kept.
    pub(crate) fn emit_delete_events(
        &self,
        table: &str,
        deleted: &super::impl_dml_batch::DeleteBatchResult,
    ) -> RedDBResult<()> {
        let (ids, lsns): (Vec<_>, Vec<_>) = deleted.changes.iter().copied().unzip();
        self.emit_delete_events_for_collection(table, &ids, &lsns, &deleted.pre_images)
    }
}

// Shared admission cannot run expressions that enter another DML statement.
impl CompiledUpdatePlan {
    /// The statement changes no column of a uniqueness rule, and nothing but
    /// what it names.
    fn keeps_columns_with_rules(&self) -> bool {
        !self.row_touches_unique_columns
            && !self.touches_unique_index
            && !self
                .row_contract_plan
                .as_ref()
                .is_some_and(|plan| plan.has_expressions || plan.timestamps_enabled)
    }
}

fn point_update_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => point_update_expr(lhs) && point_update_expr(rhs),
        Expr::UnaryOp { operand, .. } => point_update_expr(operand),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use crate::storage::wal::{WalReader, WalRecord};
    use crate::storage::{DeployProfile, StoragePackaging, StorageProfileSelection};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::path::Path;

    #[test]
    fn late_writer_conflict_leaves_no_durable_bulk_update_or_delete_prefix() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{mpsc, Arc, Mutex};
        use std::time::Duration;

        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(128 * 1024 * 1024),
        )
        .unwrap();
        runtime
            .execute_query("CREATE TABLE bulk_conflict (id INTEGER, rev INTEGER)")
            .unwrap();
        let rows = super::UPDATE_APPLY_CHUNK_SIZE + 2;
        for batch in (0..rows).collect::<Vec<_>>().chunks(512) {
            let values = batch
                .iter()
                .map(|id| format!("({id},0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO bulk_conflict (id, rev) VALUES {values}"
                ))
                .unwrap();
        }
        let mut keys: Vec<_> = runtime
            .db()
            .store()
            .get_collection("bulk_conflict")
            .unwrap()
            .query_all(|_| true)
            .iter()
            .map(|row| row.logical_id())
            .collect();
        keys.sort_by_key(|id| format!("row:{}", id.raw()));
        let tail = keys[rows - 2].raw();
        let (start, ready) = mpsc::channel();
        let (staged, done) = mpsc::channel();
        let peer = runtime.clone();
        let writer = std::thread::spawn(move || {
            ready
                .recv_timeout(Duration::from_secs(60))
                .expect("prepared tail row");
            set_current_connection_id(875_100);
            peer.execute_query("BEGIN").unwrap();
            let write = peer
                .execute_query(&format!(
                    "UPDATE bulk_conflict SET rev = 7 WHERE rid = {tail}"
                ))
                .unwrap();
            assert_eq!(write.affected_rows, 1);
            clear_current_connection_id();
            staged.send(()).unwrap();
        });
        let calls = AtomicUsize::new(0);
        let done = Mutex::new(done);
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                if table == "bulk_conflict"
                    && phase == super::super::index_store::MutationTestPhase::DmlPostImageCandidate
                    && calls.fetch_add(1, Ordering::Relaxed) == rows - 1
                {
                    start.send(()).unwrap();
                    done.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(30))
                        .expect("writer staged before publication");
                }
            })));
        let update = "UPDATE bulk_conflict SET rev = rev + 1";
        for sql in [update, "DELETE FROM bulk_conflict"] {
            let before = runtime.cdc_current_lsn();
            let error = runtime
                .execute_query(sql)
                .expect_err("pending tail row conflicts");
            assert!(
                error.to_string().contains("serialization conflict"),
                "{sql}: {error}"
            );
            assert!(
                runtime
                    .cdc_poll(before, rows + 1)
                    .iter()
                    .all(|event| event.collection != "bulk_conflict"
                        || event.operation != crate::replication::cdc::ChangeOperation::Delete),
                "aborted statement emitted a deletion"
            );
            let scan = runtime
                .execute_query("SELECT rev FROM bulk_conflict")
                .unwrap();
            assert_eq!(scan.result.records.len(), rows, "{sql}");
            assert!(
                scan.result
                    .records
                    .iter()
                    .all(|row| row.get("rev") == Some(&Value::Integer(0))),
                "{sql} changed a prefix"
            );
        }
        writer.join().unwrap();
        runtime.index_store_ref().set_mutation_test_hook(None);
        set_current_connection_id(875_100);
        runtime.execute_query("ROLLBACK").unwrap();
        clear_current_connection_id();
        assert_eq!(
            runtime.execute_query(update).unwrap().affected_rows,
            rows as u64
        );
        let scan = runtime
            .execute_query("SELECT rev FROM bulk_conflict")
            .unwrap();
        assert_eq!(scan.result.records.len(), rows);
        assert!(scan
            .result
            .records
            .iter()
            .all(|row| row.get("rev") == Some(&Value::Integer(1))));
    }

    #[test]
    fn captured_bulk_table_delete_locks_all_rows_in_global_order() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        let runtime = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::in_memory().with_memory_budget(128 * 1024 * 1024),
            )
            .expect("bulk lock fixture"),
        );
        runtime
            .execute_query("CREATE TABLE bulk_lock_order (id INTEGER)")
            .expect("table");
        let count = super::UPDATE_APPLY_CHUNK_SIZE + 16;
        for batch in (0..count).collect::<Vec<_>>().chunks(512) {
            let values = batch
                .iter()
                .map(|id| format!("({id})"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO bulk_lock_order (id) VALUES {values}"))
                .expect("seed chunk boundary");
        }
        let manager = runtime
            .db()
            .store()
            .get_collection("bulk_lock_order")
            .expect("rows");
        // Imported/versioned rows can have logical identities independent
        // of their physical positions. Cross decimal-width boundaries too;
        // fresh time-based physical IDs alone keep the same string order.
        let mut rows = manager.query_all(|_| true);
        rows.sort_unstable_by_key(|entity| entity.id);
        for (position, mut entity) in rows.into_iter().enumerate() {
            entity.set_logical_id(crate::storage::EntityId::new(
                u64::try_from(position + 1).expect("small identity"),
            ));
            manager
                .update(entity)
                .expect("independent logical identity");
        }
        let mut expected: Vec<_> = manager
            .query_all(|_| true)
            .iter()
            .map(|entity| format!("row:{}", entity.logical_id().raw()))
            .collect();
        expected.sort_unstable();
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        let weak_runtime = Arc::downgrade(&runtime);
        *runtime.index_store_ref().mutation_hook.lock() =
            Some(Arc::new(move |collection, phase| {
                if collection == "bulk_lock_order"
                    && phase == super::super::index_store::MutationTestPhase::BeforeEvents
                {
                    let runtime = weak_runtime.upgrade().expect("writer still alive");
                    let held =
                        super::super::delete_publication::pending_lock_keys(&runtime, collection);
                    assert_eq!(held.len(), expected.len());
                    let mismatch = held
                        .iter()
                        .zip(&expected)
                        .position(|(actual, expected)| actual != expected);
                    assert!(
                        mismatch.is_none(),
                        "captured DELETE violated global lock order at position {mismatch:?}"
                    );
                    hook_calls.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let result = runtime
            .with_deferred_store_wal_for_dml(true, || {
                runtime.execute_query("DELETE FROM bulk_lock_order")
            })
            .expect("captured bulk delete");
        assert_eq!(
            result.affected_rows,
            u64::try_from(count).expect("small fixture")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(runtime
            .execute_query("SELECT id FROM bulk_lock_order")
            .expect("deleted rows")
            .result
            .records
            .is_empty());
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    }

    #[test]
    fn locked_update_recheck_read_failure_preserves_preimages_and_retry() {
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::PagedCollection;
        use std::sync::Arc;

        let directory = tempfile::tempdir().expect("locked update fixture");
        let options = RedDBOptions::persistent(directory.path().join("locked-update.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("locked update profile");
        let runtime = RedDBRuntime::with_options(options).expect("locked update runtime");
        for sql in [
            "CREATE TABLE recheck_probe (id INTEGER)",
            "INSERT INTO recheck_probe (id) VALUES (1), (2)",
            "SET CONFIG fixture.flag = 'ready'",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let sql = "UPDATE recheck_probe SET id = id + 10 WHERE id = 1 OR CONFIG('fixture.flag') = 'ready'";
        let reddb_rql::ast::QueryExpr::Update(query) =
            reddb_rql::parse(sql).expect("parse update").query
        else {
            panic!("expected UPDATE");
        };
        let compiled = runtime.compile_update_plan(&query).expect("compile update");
        let filter = reddb_rql::sql_lowering::effective_update_filter(&query);
        let ids = super::super::dml_target_scan::DmlTargetScan::new(
            &runtime,
            "recheck_probe",
            filter.as_ref(),
            None,
        )
        .find_target_ids()
        .expect("discover targets before failure");
        assert_eq!(ids.len(), 2);
        let store = runtime.db().store();
        store.persist().expect("publish recheck configuration");
        let root = store
            .collection_root_page("red.config")
            .expect("configuration root");
        let manager = store
            .get_collection("red.config")
            .expect("configuration collection");
        let install = |limit| {
            let tree = BTree::with_root(Arc::clone(store.pager().expect("pager")), root);
            manager.install_backing(
                Arc::new(PagedCollection::new(Arc::new(tree))),
                root,
                store.format_version(),
                limit,
                manager.count() as u64,
            );
        };
        let assert_ids = |expected: [i64; 2]| {
            runtime.invalidate_result_cache();
            let rows = runtime
                .execute_query("SELECT id FROM recheck_probe ORDER BY id")
                .expect("read preimages");
            let actual: Vec<_> = rows
                .result
                .records
                .iter()
                .map(|row| row.get("id").cloned().expect("row value"))
                .collect();
            assert_eq!(actual, expected.map(Value::Integer));
        };
        // Candidate discovery has succeeded. Fail only the locked recheck,
        // after the first row's postimage can already have been prepared.
        let topology = runtime
            .index_store_ref()
            .collection_topology_lock(&query.table);
        install(1);
        let error = runtime
            .execute_update_inner_tracked_locked(
                sql,
                &query,
                &compiled,
                &ids,
                filter.as_ref(),
                topology.read(),
            )
            .err()
            .expect("locked recheck must propagate its read failure");
        assert!(error.to_string().contains("read memory limit"), "{error}");
        install(4096);
        assert_ids([1, 2]);
        let retried = runtime
            .execute_update_inner_tracked_locked(
                sql,
                &query,
                &compiled,
                &ids,
                filter.as_ref(),
                topology.read(),
            )
            .expect("retry locked recheck");
        assert_eq!(retried.0.affected_rows, 2);
        assert_ids([11, 12]);
    }

    #[test]
    fn concurrent_constant_updates_leave_one_visible_row_per_logical_id() {
        use std::sync::{Arc, Barrier};

        const WRITERS: usize = 3;
        const ROUNDS: usize = 8;
        let rt = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        rt.execute_query("CREATE TABLE capabilities (id TEXT, observed_at TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO capabilities (id, observed_at) VALUES ('A', 'initial')")
            .unwrap();
        let barrier = Arc::new(Barrier::new(WRITERS));
        let handles: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let rt = Arc::clone(&rt);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    for round in 0..ROUNDS {
                        barrier.wait();
                        rt.execute_query(&format!(
                            "UPDATE capabilities SET observed_at = '{writer}-{round}' WHERE id = 'A'"
                        ))
                        .unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        let selected = rt
            .execute_query("SELECT id, observed_at FROM capabilities WHERE id = 'A'")
            .unwrap();
        assert_eq!(
            selected.result.records.len(),
            1,
            "concurrent updates published multiple visible versions"
        );
    }

    #[test]
    fn locked_constant_updates_preserve_unique_constraints() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE)")
            .unwrap();
        rt.execute_query("INSERT INTO accounts (id, email) VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        assert!(rt
            .execute_query("UPDATE accounts SET email = 'b' WHERE id = 1")
            .is_err());
        let selected = rt
            .execute_query("SELECT id FROM accounts WHERE email = 'a'")
            .unwrap();
        assert_eq!(selected.result.records.len(), 1);
    }

    #[test]
    fn concurrent_transactions_do_not_both_commit_the_same_row_update() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE capabilities (id TEXT, observed_at TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO capabilities (id, observed_at) VALUES ('A', 'initial')")
            .unwrap();
        for connection in [41, 42] {
            set_current_connection_id(connection);
            rt.execute_query("BEGIN").unwrap();
        }
        set_current_connection_id(41);
        rt.execute_query("UPDATE capabilities SET observed_at = 'first' WHERE id = 'A'")
            .unwrap();
        set_current_connection_id(42);
        let competing =
            rt.execute_query("UPDATE capabilities SET observed_at = 'second' WHERE id = 'A'");
        set_current_connection_id(41);
        rt.execute_query("COMMIT").unwrap();
        set_current_connection_id(42);
        if competing.is_ok() {
            assert!(
                rt.execute_query("COMMIT").is_err(),
                "both writers committed"
            );
        } else {
            rt.execute_query("ROLLBACK").unwrap();
        }
        clear_current_connection_id();
        let selected = rt
            .execute_query("SELECT id FROM capabilities WHERE id = 'A'")
            .unwrap();
        assert_eq!(selected.result.records.len(), 1);
    }

    #[test]
    fn transaction_and_autocommit_update_do_not_publish_two_live_versions() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE capabilities (id TEXT, observed_at TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO capabilities (id, observed_at) VALUES ('A', 'initial')")
            .unwrap();
        set_current_connection_id(41);
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("UPDATE capabilities SET observed_at = 'transaction' WHERE id = 'A'")
            .unwrap();
        clear_current_connection_id();
        let autocommit =
            rt.execute_query("UPDATE capabilities SET observed_at = 'auto' WHERE id = 'A'");
        set_current_connection_id(41);
        let commit = rt.execute_query("COMMIT");
        clear_current_connection_id();
        assert!(
            autocommit.is_err() || commit.is_err(),
            "conflicting writers both committed"
        );
        let selected = rt
            .execute_query("SELECT id FROM capabilities WHERE id = 'A'")
            .unwrap();
        assert_eq!(selected.result.records.len(), 1);
    }

    #[test]
    fn transaction_update_does_not_target_rows_created_after_snapshot() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE capabilities (id TEXT, observed_at TEXT)")
            .unwrap();
        set_current_connection_id(41);
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("SELECT id FROM capabilities").unwrap();
        clear_current_connection_id();
        rt.execute_query("INSERT INTO capabilities (id, observed_at) VALUES ('A', 'after')")
            .unwrap();
        set_current_connection_id(41);
        let updated = rt
            .execute_query("UPDATE capabilities SET observed_at = 'changed' WHERE id = 'A'")
            .unwrap();
        assert_eq!(
            updated.affected_rows, 0,
            "updated a row outside the transaction snapshot"
        );
        rt.execute_query("COMMIT").unwrap();
        clear_current_connection_id();
        let selected = rt
            .execute_query("SELECT observed_at FROM capabilities WHERE id = 'A'")
            .unwrap();
        assert_eq!(selected.result.records.len(), 1);
        assert_eq!(
            selected.result.records[0].get("observed_at"),
            Some(&Value::text("after"))
        );
    }

    #[test]
    fn autocommit_update_does_not_filter_on_uncommitted_row_image() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE capabilities (id TEXT, status TEXT, payload TEXT)")
            .unwrap();
        rt.execute_query(
            "INSERT INTO capabilities (id, status, payload) VALUES ('A', 'ready', 'old')",
        )
        .unwrap();
        set_current_connection_id(41);
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("UPDATE capabilities SET status = 'busy' WHERE id = 'A'")
            .unwrap();
        clear_current_connection_id();
        let autocommit =
            rt.execute_query("UPDATE capabilities SET payload = 'new' WHERE status = 'ready'");
        if let Ok(result) = &autocommit {
            assert_eq!(
                result.affected_rows, 1,
                "uncommitted status hid the committed target"
            );
        }
        set_current_connection_id(41);
        rt.execute_query("ROLLBACK").unwrap();
        clear_current_connection_id();
        let selected = rt
            .execute_query("SELECT status, payload FROM capabilities WHERE id = 'A'")
            .unwrap();
        assert_eq!(selected.result.records.len(), 1);
        assert_eq!(
            selected.result.records[0].get("status"),
            Some(&Value::text("ready"))
        );
        if autocommit.is_ok() {
            assert_eq!(
                selected.result.records[0].get("payload"),
                Some(&Value::text("new"))
            );
        }
    }

    #[test]
    fn autocommit_update_skips_row_claimed_by_another_transaction() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE capabilities (id INT, rank INT, status TEXT, note TEXT)")
            .unwrap();
        rt.execute_query("CREATE INDEX capabilities_rank ON capabilities (rank)")
            .unwrap();
        rt.execute_query(
            "INSERT INTO capabilities (id, rank, status, note) VALUES (1, 10, 'ready', 'old')",
        )
        .unwrap();
        set_current_connection_id(41);
        rt.execute_query("BEGIN").unwrap();
        let claim = rt.execute_query("UPDATE capabilities SET status = 'claimed' WHERE status = 'ready' CLAIM LIMIT 1 ORDER BY rank ASC").unwrap();
        assert_eq!(claim.affected_rows, 1);
        set_current_connection_id(42);
        let other = rt
            .execute_query("UPDATE capabilities SET note = 'new' WHERE id = 1")
            .unwrap();
        assert_eq!(other.affected_rows, 0);
        set_current_connection_id(41);
        rt.execute_query("ROLLBACK").unwrap();
        clear_current_connection_id();
        let rows = rt
            .execute_query("SELECT status, note FROM capabilities WHERE id = 1")
            .unwrap();
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(
            rows.result.records[0].get("status"),
            Some(&Value::text("ready"))
        );
        assert_eq!(
            rows.result.records[0].get("note"),
            Some(&Value::text("old"))
        );
    }

    fn persistent_operational_options(path: &Path) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageProfileSelection {
                deploy_profile: DeployProfile::Embedded,
                packaging: StoragePackaging::OperationalDirectory,
                replica_count: 0,
                managed_backup: false,
                wal_retention: false,
            })
            .unwrap()
    }

    fn store_commit_batches(wal_path: &Path) -> Vec<Vec<Vec<u8>>> {
        WalReader::open(wal_path)
            .expect("wal opens")
            .iter()
            .map(|record| record.expect("wal record decodes").1)
            .filter_map(|record| match record {
                WalRecord::TxCommitBatch { actions, .. } => Some(actions),
                _ => None,
            })
            .collect()
    }

    fn action_contains_text(action: &[u8], needle: &str) -> bool {
        action
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
    }

    fn claim_metric_count(
        snapshot: &crate::runtime::ClaimTelemetrySnapshot,
        metric: &str,
        collection: &str,
        model: &str,
    ) -> u64 {
        let rows = match metric {
            "attempts" => &snapshot.attempts,
            "successful" => &snapshot.successful,
            "misses" => &snapshot.misses,
            "skipped_locked" => &snapshot.skipped_locked,
            other => panic!("unknown claim metric {other}"),
        };
        rows.iter()
            .find(|((actual_collection, actual_model), _)| {
                actual_collection == collection && actual_model == model
            })
            .map(|(_, count)| *count)
            .unwrap_or(0)
    }

    fn assert_statement_writes_collections_in_one_new_wal_batch(
        rt: &RedDBRuntime,
        wal_path: &Path,
        statement: &str,
        source: &str,
        event_queue: &str,
    ) {
        let before_batches = store_commit_batches(wal_path).len();

        rt.execute_query(statement).unwrap();

        let batches = store_commit_batches(wal_path);
        let statement_batches = &batches[before_batches..];
        let source_batch = statement_batches
            .iter()
            .position(|actions| {
                actions.iter().any(|action| {
                    action_contains_text(action, source)
                        && !action_contains_text(action, event_queue)
                })
            })
            .expect("source collection write batch is present");
        let event_batch = statement_batches
            .iter()
            .position(|actions| {
                actions
                    .iter()
                    .any(|action| action_contains_text(action, event_queue))
            })
            .expect("event queue write batch is present");

        assert_eq!(
            source_batch, event_batch,
            "WITH EVENTS must persist the source write and queue event in the same WAL batch"
        );
    }

    #[test]
    fn with_events_autocommit_persists_mutation_and_event_in_one_wal_batch() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("events_dual_write.rdb");
        let wal_path = reddb_file::layout::unified_wal_path(&db_path);
        let rt = RedDBRuntime::with_options(persistent_operational_options(&db_path)).unwrap();

        rt.execute_query("CREATE TABLE users (id INT, email TEXT) WITH EVENTS")
            .unwrap();
        assert_statement_writes_collections_in_one_new_wal_batch(
            &rt,
            &wal_path,
            "INSERT INTO users (id, email) VALUES (1, 'a@example.test')",
            "users",
            "users_events",
        );
    }

    #[test]
    fn with_events_autocommit_update_persists_mutation_and_event_in_one_wal_batch() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("events_update_atomic.rdb");
        let wal_path = reddb_file::layout::unified_wal_path(&db_path);
        let rt = RedDBRuntime::with_options(persistent_operational_options(&db_path)).unwrap();

        rt.execute_query(
            "CREATE TABLE users (id INT, email TEXT) WITH EVENTS (UPDATE) TO user_updates",
        )
        .unwrap();
        rt.execute_query("INSERT INTO users (id, email) VALUES (1, 'a@example.test')")
            .unwrap();

        assert_statement_writes_collections_in_one_new_wal_batch(
            &rt,
            &wal_path,
            "UPDATE users SET email = 'b@example.test' WHERE id = 1",
            "users",
            "user_updates",
        );
    }

    #[test]
    fn with_events_autocommit_delete_persists_mutation_and_event_in_one_wal_batch() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("events_delete_atomic.rdb");
        let wal_path = reddb_file::layout::unified_wal_path(&db_path);
        let rt = RedDBRuntime::with_options(persistent_operational_options(&db_path)).unwrap();

        rt.execute_query(
            "CREATE TABLE users (id INT, email TEXT) WITH EVENTS (DELETE) TO user_deletes",
        )
        .unwrap();
        rt.execute_query("INSERT INTO users (id, email) VALUES (1, 'a@example.test')")
            .unwrap();

        assert_statement_writes_collections_in_one_new_wal_batch(
            &rt,
            &wal_path,
            "DELETE FROM users WHERE id = 1",
            "users",
            "user_deletes",
        );
    }

    #[test]
    fn update_where_id_in_with_hash_index_updates_expected_rows() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, score INT)")
            .unwrap();
        for id in 0..5 {
            rt.execute_query(&format!("INSERT INTO users (id, score) VALUES ({id}, 0)"))
                .unwrap();
        }
        rt.execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();

        let updated = rt
            .execute_query("UPDATE users SET score = 42 WHERE id IN (1,3,4)")
            .unwrap();
        assert_eq!(updated.affected_rows, 3);

        let selected = rt
            .execute_query("SELECT id, score FROM users ORDER BY id")
            .unwrap();
        let scores: Vec<(i64, i64)> = selected
            .result
            .records
            .iter()
            .map(|record| {
                let id = match record.get("id").unwrap() {
                    Value::Integer(value) => *value,
                    other => panic!("expected integer id, got {other:?}"),
                };
                let score = match record.get("score").unwrap() {
                    Value::Integer(value) => *value,
                    other => panic!("expected integer score, got {other:?}"),
                };
                (id, score)
            })
            .collect();
        assert_eq!(scores, vec![(0, 0), (1, 42), (2, 0), (3, 42), (4, 42)]);
    }

    /// Drives UPDATE through the shared `DmlTargetScan` module — the
    /// same code path DELETE uses (#51, #52). Exercises the indexed
    /// equality fast-path (WHERE id = N with a HASH index), the
    /// unindexed range scan (WHERE score > N), and the no-WHERE
    /// full-scan branch to confirm the extracted "find target rows"
    /// loop preserves affected-row counts and the resulting row state.
    #[test]
    fn update_routes_through_dml_target_scan_for_indexed_and_scan_paths() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE items (id INT, score INT)")
            .unwrap();
        for id in 0..5 {
            rt.execute_query(&format!(
                "INSERT INTO items (id, score) VALUES ({id}, {})",
                id * 10
            ))
            .unwrap();
        }
        rt.execute_query("CREATE INDEX idx_items_id ON items (id) USING HASH")
            .unwrap();

        // Indexed equality UPDATE — hits the hash fast-path inside
        // DmlTargetScan::find_target_ids. id=2 has score=20, drop it
        // below the score>25 cutoff so the next assertion stays clean.
        let updated_one = rt
            .execute_query("UPDATE items SET score = 5 WHERE id = 2")
            .unwrap();
        assert_eq!(updated_one.affected_rows, 1);

        // Unindexed scan UPDATE — bumps everyone with score > 25,
        // i.e. ids 3 and 4 (scores 30, 40). Goes through the
        // zoned/full-scan branch.
        let updated_many = rt
            .execute_query("UPDATE items SET score = 7 WHERE score > 25")
            .unwrap();
        assert_eq!(updated_many.affected_rows, 2);

        let snapshot = rt
            .execute_query("SELECT id, score FROM items ORDER BY id")
            .unwrap();
        let pairs: Vec<(i64, i64)> = snapshot
            .result
            .records
            .iter()
            .map(|record| {
                let id = match record.get("id").unwrap() {
                    Value::Integer(value) => *value,
                    other => panic!("expected integer id, got {other:?}"),
                };
                let score = match record.get("score").unwrap() {
                    Value::Integer(value) => *value,
                    other => panic!("expected integer score, got {other:?}"),
                };
                (id, score)
            })
            .collect();
        assert_eq!(pairs, vec![(0, 0), (1, 10), (2, 5), (3, 7), (4, 7)]);

        // Full-scan UPDATE with no WHERE rewrites every remaining row.
        let updated_all = rt.execute_query("UPDATE items SET score = 1").unwrap();
        assert_eq!(updated_all.affected_rows, 5);
        let after = rt
            .execute_query("SELECT score FROM items ORDER BY id")
            .unwrap();
        let scores: Vec<i64> = after
            .result
            .records
            .iter()
            .map(|record| match record.get("score").unwrap() {
                Value::Integer(value) => *value,
                other => panic!("expected integer score, got {other:?}"),
            })
            .collect();
        assert_eq!(scores, vec![1, 1, 1, 1, 1]);
    }

    /// Drives DELETE through the new `DmlTargetScan` module. Exercises
    /// both the index fast-path (WHERE id = N with a HASH index) and
    /// the unindexed scan path (WHERE score > N) to confirm the
    /// extracted "find target rows" loop preserves the affected-row
    /// count and which rows survive.
    #[test]
    fn delete_routes_through_dml_target_scan_for_indexed_and_scan_paths() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE items (id INT, score INT)")
            .unwrap();
        for id in 0..5 {
            rt.execute_query(&format!(
                "INSERT INTO items (id, score) VALUES ({id}, {})",
                id * 10
            ))
            .unwrap();
        }
        rt.execute_query("CREATE INDEX idx_items_id ON items (id) USING HASH")
            .unwrap();

        // Indexed equality DELETE — hits the hash fast-path inside
        // DmlTargetScan::find_target_ids.
        let deleted_one = rt.execute_query("DELETE FROM items WHERE id = 2").unwrap();
        assert_eq!(deleted_one.affected_rows, 1);

        // Unindexed scan DELETE — drops everyone with score > 25,
        // i.e. ids 3 and 4 (scores 30, 40). Goes through the
        // zoned/full-scan branch.
        let deleted_many = rt
            .execute_query("DELETE FROM items WHERE score > 25")
            .unwrap();
        assert_eq!(deleted_many.affected_rows, 2);

        let surviving = rt
            .execute_query("SELECT id FROM items ORDER BY id")
            .unwrap();
        let ids: Vec<i64> = surviving
            .result
            .records
            .iter()
            .map(|record| match record.get("id").unwrap() {
                Value::Integer(value) => *value,
                other => panic!("expected integer id, got {other:?}"),
            })
            .collect();
        assert_eq!(ids, vec![0, 1]);

        // Sanity: full-scan DELETE with no WHERE clears the rest.
        let deleted_rest = rt.execute_query("DELETE FROM items").unwrap();
        assert_eq!(deleted_rest.affected_rows, 2);
        let empty = rt.execute_query("SELECT id FROM items").unwrap();
        assert!(empty.result.records.is_empty());
    }

    /// CollectionContract gate (#49 + #50): APPEND ONLY tables accept
    /// INSERT but reject UPDATE and DELETE with the documented
    /// operator-facing error strings. Drives all three DML verbs so
    /// the centralized gate is exercised end-to-end.
    #[test]
    fn collection_contract_gate_blocks_update_and_delete_on_append_only() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE events (id INT, payload TEXT) APPEND ONLY")
            .unwrap();

        // INSERT must succeed — APPEND ONLY exists precisely to allow
        // appends. The gate should be a no-op for INSERT.
        let inserted = rt
            .execute_query("INSERT INTO events (id, payload) VALUES (1, 'hello')")
            .unwrap();
        assert_eq!(inserted.affected_rows, 1);

        // UPDATE is rejected with the gate's UPDATE-specific message.
        let update_err = rt
            .execute_query("UPDATE events SET payload = 'mut' WHERE id = 1")
            .unwrap_err();
        let msg = format!("{update_err}");
        assert!(
            msg.contains("APPEND ONLY") && msg.contains("UPDATE is rejected"),
            "expected UPDATE rejection message, got: {msg}"
        );

        // DELETE is rejected with the gate's DELETE-specific message.
        let delete_err = rt
            .execute_query("DELETE FROM events WHERE id = 1")
            .unwrap_err();
        let msg = format!("{delete_err}");
        assert!(
            msg.contains("APPEND ONLY") && msg.contains("DELETE is rejected"),
            "expected DELETE rejection message, got: {msg}"
        );

        // Row should still be present — neither rejected mutation
        // touched storage.
        let surviving = rt.execute_query("SELECT id FROM events").unwrap();
        assert_eq!(surviving.result.records.len(), 1);
    }

    /// CollectionContract gate: tables without an APPEND ONLY contract
    /// permit INSERT, UPDATE, and DELETE — the gate's default branch
    /// is a true pass-through, not an accidental block.
    #[test]
    fn collection_contract_gate_allows_all_verbs_on_unrestricted_table() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE notes (id INT, body TEXT)")
            .unwrap();

        rt.execute_query("INSERT INTO notes (id, body) VALUES (1, 'a')")
            .unwrap();
        let updated = rt
            .execute_query("UPDATE notes SET body = 'b' WHERE id = 1")
            .unwrap();
        assert_eq!(updated.affected_rows, 1);
        let deleted = rt.execute_query("DELETE FROM notes WHERE id = 1").unwrap();
        assert_eq!(deleted.affected_rows, 1);
    }

    #[test]
    fn insert_into_event_enabled_table_emits_event_to_configured_queue() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE users (id INT, email TEXT) WITH EVENTS (INSERT) TO audit_log",
        )
        .unwrap();

        let inserted = rt
            .execute_query("INSERT INTO users (id, email) VALUES (7, 'a@example.com')")
            .unwrap();
        assert_eq!(inserted.affected_rows, 1);

        let events = queue_payloads(&rt, "audit_log");
        assert_eq!(events.len(), 1);
        let event = events[0].as_object().expect("event payload object");
        assert!(event
            .get("event_id")
            .and_then(crate::json::Value::as_str)
            .is_some_and(|value| !value.is_empty()));
        assert_eq!(
            event.get("op").and_then(crate::json::Value::as_str),
            Some("insert")
        );
        assert_eq!(
            event.get("collection").and_then(crate::json::Value::as_str),
            Some("users")
        );
        assert_eq!(
            event.get("id").and_then(crate::json::Value::as_u64),
            Some(7)
        );
        assert!(event
            .get("ts")
            .and_then(crate::json::Value::as_u64)
            .is_some());
        assert!(event
            .get("lsn")
            .and_then(crate::json::Value::as_u64)
            .is_some());
        assert!(matches!(
            event.get("tenant"),
            Some(crate::json::Value::Null)
        ));
        assert!(matches!(
            event.get("before"),
            Some(crate::json::Value::Null)
        ));
        let after = event
            .get("after")
            .and_then(crate::json::Value::as_object)
            .expect("after object");
        assert_eq!(
            after.get("id").and_then(crate::json::Value::as_u64),
            Some(7)
        );
        assert_eq!(
            after.get("email").and_then(crate::json::Value::as_str),
            Some("a@example.com")
        );
    }

    #[test]
    fn multi_row_insert_emits_one_insert_event_per_row_in_order() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, email TEXT) WITH EVENTS")
            .unwrap();

        rt.execute_query(
            "INSERT INTO users (id, email) VALUES (1, 'a@example.com'), (2, 'b@example.com')",
        )
        .unwrap();

        let events = queue_payloads(&rt, "users_events");
        assert_eq!(events.len(), 2);
        let mut previous_lsn = 0;
        for (event, expected_id) in events.iter().zip([1_u64, 2]) {
            let object = event.as_object().expect("event payload object");
            assert_eq!(
                object.get("op").and_then(crate::json::Value::as_str),
                Some("insert")
            );
            assert_eq!(
                object.get("id").and_then(crate::json::Value::as_u64),
                Some(expected_id)
            );
            let lsn = object
                .get("lsn")
                .and_then(crate::json::Value::as_u64)
                .expect("event lsn");
            assert!(
                lsn > previous_lsn,
                "event LSNs should increase in row order"
            );
            previous_lsn = lsn;
            let after = object
                .get("after")
                .and_then(crate::json::Value::as_object)
                .expect("after object");
            assert_eq!(
                after.get("id").and_then(crate::json::Value::as_u64),
                Some(expected_id)
            );
        }
    }

    #[test]
    fn claim_metrics_increment_skipped_locked_without_counting_miss() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query("CREATE TABLE claim_metric_locked (id INT, rank INT, status TEXT)")
            .expect("create table");
        // ADR 0063: index-backed claim ordering on `rank`.
        rt.execute_query("CREATE INDEX idx_claim_metric_locked_rank ON claim_metric_locked (rank)")
            .expect("create index");
        rt.execute_query(
            "INSERT INTO claim_metric_locked (id, rank, status) VALUES \
             (1, 10, 'ready'), (2, 20, 'ready')",
        )
        .expect("insert rows");

        let claim_lock = rt
            .inner
            .rmw_locks
            .lock_for("claim_metric_locked", "__table_claim_update__");
        let _guard = claim_lock.lock();
        let updated = rt
            .execute_query(
                "UPDATE claim_metric_locked SET status = 'claimed' WHERE status = 'ready' \
                 CLAIM LIMIT 2 ORDER BY rank ASC",
            )
            .expect("claim skips locked candidates");

        assert_eq!(updated.affected_rows, 0);
        let snapshot = rt.claim_telemetry_snapshot();
        assert_eq!(
            claim_metric_count(&snapshot, "attempts", "claim_metric_locked", "table"),
            1
        );
        assert_eq!(
            claim_metric_count(&snapshot, "skipped_locked", "claim_metric_locked", "table"),
            2
        );
        assert_eq!(
            claim_metric_count(&snapshot, "misses", "claim_metric_locked", "table"),
            0
        );
        assert_eq!(
            snapshot.skipped_locked.len(),
            1,
            "skipped-lock labels stay bounded to collection/model"
        );
    }

    fn queue_payloads(rt: &RedDBRuntime, queue: &str) -> Vec<crate::json::Value> {
        let result = rt
            .execute_query(&format!("QUEUE PEEK {queue} 10"))
            .expect("peek queue");
        result
            .result
            .records
            .iter()
            .map(
                |record| match record.get("payload").expect("payload column") {
                    Value::Json(bytes) => crate::json::from_slice(bytes).expect("json payload"),
                    other => panic!("expected JSON queue payload, got {other:?}"),
                },
            )
            .collect()
    }

    // ── #112: auto-index user `id` on first insert ─────────────────────

    /// First insert into a fresh collection that carries a column named
    /// `id` registers an implicit HASH index on `id`. Subsequent inserts
    /// populate it transparently, and `WHERE id = N` lookups exercise
    /// the hash-index fast path in `DmlTargetScan::find_target_ids`.
    ///
    /// This is the load-bearing acceptance test for #112 — without the
    /// hook, `find_index_for_column` returns `None` and DELETE/UPDATE
    /// fall through to a full segment scan (the 4× perf gap documented
    /// in `docs/perf/delete-sequential-2026-05-06.md`).
    #[test]
    fn auto_index_id_fires_on_first_insert() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE bench_users (id INT, score INT)")
            .unwrap();

        // Pre-condition: no index on `id` yet.
        assert!(
            rt.index_store_ref()
                .find_index_for_column("bench_users", "id")
                .is_none(),
            "freshly created collection should not have an `id` index"
        );

        // Single-row INSERT — drives `MutationEngine::append_one`.
        rt.execute_query("INSERT INTO bench_users (id, score) VALUES (1, 10)")
            .unwrap();

        // Post-condition: hash index registered on `id`.
        let registered = rt
            .index_store_ref()
            .find_index_for_column("bench_users", "id")
            .expect("auto-index hook should have registered idx_id on first insert");
        assert_eq!(registered.name, "idx_id");
        assert_eq!(registered.collection, "bench_users");
        assert_eq!(registered.columns, vec!["id".to_string()]);
        assert!(matches!(
            registered.method,
            super::super::index_store::IndexMethodKind::Hash
        ));

        // Subsequent inserts populate the index; `WHERE id = N` should
        // resolve via the hash fast path and round-trip every row.
        for id in 2..=5 {
            rt.execute_query(&format!(
                "INSERT INTO bench_users (id, score) VALUES ({id}, {})",
                id * 10
            ))
            .unwrap();
        }
        for id in 1..=5 {
            let result = rt
                .execute_query(&format!("SELECT score FROM bench_users WHERE id = {id}"))
                .unwrap();
            assert_eq!(
                result.result.records.len(),
                1,
                "id={id} should match one row"
            );
        }

        // Delete via the hash fast-path — exactly the bench scenario the
        // perf doc identified as the 4× regression. With the index
        // present, `find_target_ids` short-circuits before
        // `for_each_entity_zoned` runs.
        let deleted = rt
            .execute_query("DELETE FROM bench_users WHERE id = 3")
            .unwrap();
        assert_eq!(deleted.affected_rows, 1);
    }

    /// Bulk INSERT (the multi-row VALUES path) drives
    /// `MutationEngine::append_batch`. The hook must fire there too —
    /// otherwise the batch entry points (gRPC binary bulk, HTTP bulk,
    /// wire bulk INSERT) skip auto-indexing entirely.
    #[test]
    fn auto_index_id_fires_on_first_bulk_insert() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE bench_bulk (id INT, score INT)")
            .unwrap();

        rt.execute_query("INSERT INTO bench_bulk (id, score) VALUES (1, 10), (2, 20), (3, 30)")
            .unwrap();

        let registered = rt
            .index_store_ref()
            .find_index_for_column("bench_bulk", "id")
            .expect("auto-index hook should fire on first bulk insert");
        assert_eq!(registered.name, "idx_id");

        // Every row populated via `index_entity_insert_batch`.
        for id in 1..=3 {
            let result = rt
                .execute_query(&format!("SELECT score FROM bench_bulk WHERE id = {id}"))
                .unwrap();
            assert_eq!(result.result.records.len(), 1);
        }
    }

    /// Hook is a no-op when the row carries no `id` column. Conservative
    /// match (case-sensitive `id`) — `Id`, `ID`, and `rid`
    /// don't trigger it.
    #[test]
    fn auto_index_id_skips_when_no_id_column() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE plain (uid INT, label TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO plain (uid, label) VALUES (1, 'a')")
            .unwrap();

        assert!(rt
            .index_store_ref()
            .find_index_for_column("plain", "id")
            .is_none());
        assert!(rt
            .index_store_ref()
            .find_index_for_column("plain", "uid")
            .is_none());
    }

    /// Hook only fires once per collection. If an explicit
    /// `CREATE INDEX ... USING BTREE` already covers `id`, the hook
    /// detects it via `find_index_for_column` and does NOT clobber it
    /// with a HASH index on the next insert.
    #[test]
    fn auto_index_id_skips_when_index_already_exists() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE pre (id INT, score INT)")
            .unwrap();
        // User-declared BTREE index on `id` before any insert.
        rt.execute_query("CREATE INDEX user_idx ON pre (id) USING BTREE")
            .unwrap();
        rt.execute_query("INSERT INTO pre (id, score) VALUES (1, 10)")
            .unwrap();

        let registered = rt
            .index_store_ref()
            .find_index_for_column("pre", "id")
            .expect("user index should still be there");
        assert_eq!(
            registered.name, "user_idx",
            "auto-index hook must not overwrite an existing index"
        );
    }

    /// Implicit `idx_id` is reaped when the collection drops. The
    /// existing `execute_drop_table` walks `list_indices` and drops every
    /// entry — confirm the auto-created index participates.
    #[test]
    fn auto_index_id_dropped_with_collection() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE ephemeral (id INT, score INT)")
            .unwrap();
        rt.execute_query("INSERT INTO ephemeral (id, score) VALUES (1, 10)")
            .unwrap();
        assert!(rt
            .index_store_ref()
            .find_index_for_column("ephemeral", "id")
            .is_some());

        rt.execute_query("DROP TABLE ephemeral").unwrap();

        assert!(
            rt.index_store_ref()
                .find_index_for_column("ephemeral", "id")
                .is_none(),
            "implicit `idx_id` must be reaped when its collection drops"
        );
    }

    /// Opt-out via `RedDBOptions::with_auto_index_id(false)` (which
    /// forwards to `UnifiedStoreConfig::auto_index_id`). With the knob
    /// off, first insert leaves the collection without an `id` index —
    /// DELETE/UPDATE fall back to the scan path.
    #[test]
    fn auto_index_id_disabled_by_config() {
        let opts = RedDBOptions::in_memory().with_auto_index_id(false);
        let rt = RedDBRuntime::with_options(opts).unwrap();

        rt.execute_query("CREATE TABLE off (id INT, score INT)")
            .unwrap();
        rt.execute_query("INSERT INTO off (id, score) VALUES (1, 10)")
            .unwrap();

        assert!(
            rt.index_store_ref()
                .find_index_for_column("off", "id")
                .is_none(),
            "with auto_index_id=false, no implicit index should be created"
        );
    }

    // ── #293: UPDATE / DELETE events ─────────────────────────────────────

    #[test]
    fn update_single_row_emits_update_event() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE users (id INT, name TEXT) WITH EVENTS (UPDATE) TO audit_log",
        )
        .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice')")
            .unwrap();

        rt.execute_query("UPDATE users SET name = 'Bob' WHERE id = 1")
            .unwrap();

        let events = queue_payloads(&rt, "audit_log");
        assert_eq!(events.len(), 1, "expected exactly 1 update event");
        let event = events[0].as_object().expect("event payload object");
        assert_eq!(
            event.get("op").and_then(crate::json::Value::as_str),
            Some("update")
        );
        assert_eq!(
            event.get("collection").and_then(crate::json::Value::as_str),
            Some("users")
        );
        assert!(event
            .get("event_id")
            .and_then(crate::json::Value::as_str)
            .is_some_and(|v| !v.is_empty()));
        let before = event
            .get("before")
            .and_then(crate::json::Value::as_object)
            .expect("before must be an object");
        let after = event
            .get("after")
            .and_then(crate::json::Value::as_object)
            .expect("after must be an object");
        assert_eq!(
            before.get("name").and_then(crate::json::Value::as_str),
            Some("Alice"),
            "before.name should be the old value"
        );
        assert_eq!(
            after.get("name").and_then(crate::json::Value::as_str),
            Some("Bob"),
            "after.name should be the new value"
        );
    }

    #[test]
    fn update_event_only_includes_changed_fields() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE users (id INT, name TEXT, email TEXT) WITH EVENTS (UPDATE) TO evts",
        )
        .unwrap();
        rt.execute_query("INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'a@x.com')")
            .unwrap();

        rt.execute_query("UPDATE users SET name = 'Bob' WHERE id = 1")
            .unwrap();

        let events = queue_payloads(&rt, "evts");
        assert_eq!(events.len(), 1);
        let event = events[0].as_object().unwrap();
        let before = event
            .get("before")
            .and_then(crate::json::Value::as_object)
            .unwrap();
        let after = event
            .get("after")
            .and_then(crate::json::Value::as_object)
            .unwrap();
        // Only changed field included.
        assert!(
            before.contains_key("name"),
            "before must include changed field"
        );
        assert!(
            after.contains_key("name"),
            "after must include changed field"
        );
        // Unchanged fields must not appear.
        assert!(
            !before.contains_key("email"),
            "before must not include unchanged email"
        );
        assert!(
            !after.contains_key("email"),
            "after must not include unchanged email"
        );
    }

    #[test]
    fn multi_row_update_emits_one_event_per_row() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE items (id INT, status TEXT) WITH EVENTS (UPDATE) TO evts")
            .unwrap();
        rt.execute_query(
            "INSERT INTO items (id, status) VALUES (1, 'new'), (2, 'new'), (3, 'new')",
        )
        .unwrap();

        rt.execute_query("UPDATE items SET status = 'done'")
            .unwrap();

        let events = queue_payloads(&rt, "evts");
        assert_eq!(events.len(), 3, "expected one update event per row");
        for event in &events {
            let obj = event.as_object().unwrap();
            assert_eq!(
                obj.get("op").and_then(crate::json::Value::as_str),
                Some("update")
            );
        }
    }

    #[test]
    fn delete_single_row_emits_delete_event() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS (DELETE) TO del_log")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (42, 'Alice')")
            .unwrap();

        rt.execute_query("DELETE FROM users WHERE id = 42").unwrap();

        let events = queue_payloads(&rt, "del_log");
        assert_eq!(events.len(), 1);
        let event = events[0].as_object().expect("event payload object");
        assert_eq!(
            event.get("op").and_then(crate::json::Value::as_str),
            Some("delete")
        );
        assert_eq!(
            event.get("collection").and_then(crate::json::Value::as_str),
            Some("users")
        );
        assert!(event
            .get("event_id")
            .and_then(crate::json::Value::as_str)
            .is_some_and(|v| !v.is_empty()));
        let before = event
            .get("before")
            .and_then(crate::json::Value::as_object)
            .expect("before must be an object for delete");
        assert_eq!(
            before.get("id").and_then(crate::json::Value::as_u64),
            Some(42)
        );
        assert_eq!(
            before.get("name").and_then(crate::json::Value::as_str),
            Some("Alice")
        );
        assert!(matches!(event.get("after"), Some(crate::json::Value::Null)));
    }

    #[test]
    fn multi_row_delete_emits_one_event_per_row() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE items (id INT, val INT) WITH EVENTS (DELETE) TO del_log")
            .unwrap();
        rt.execute_query("INSERT INTO items (id, val) VALUES (1, 10), (2, 20), (3, 30)")
            .unwrap();

        rt.execute_query("DELETE FROM items").unwrap();

        let events = queue_payloads(&rt, "del_log");
        assert_eq!(events.len(), 3, "expected one delete event per deleted row");
        for event in &events {
            let obj = event.as_object().unwrap();
            assert_eq!(
                obj.get("op").and_then(crate::json::Value::as_str),
                Some("delete")
            );
            assert!(matches!(obj.get("after"), Some(crate::json::Value::Null)));
        }
    }

    #[test]
    fn ops_filter_update_does_not_emit_on_insert_or_delete() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS (UPDATE) TO evts")
            .unwrap();

        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice')")
            .unwrap();
        rt.execute_query("DELETE FROM users WHERE id = 1").unwrap();

        let events = queue_payloads(&rt, "evts");
        assert!(
            events.is_empty(),
            "UPDATE-only filter must not emit INSERT or DELETE events"
        );
    }

    // ── SUPPRESS EVENTS ────────────────────────────────────────────────────

    #[test]
    fn suppress_events_on_insert_emits_no_events() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO evts")
            .unwrap();

        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice') SUPPRESS EVENTS")
            .unwrap();

        let events = queue_payloads(&rt, "evts");
        assert!(
            events.is_empty(),
            "SUPPRESS EVENTS must prevent INSERT events"
        );
    }

    #[test]
    fn suppress_events_on_update_emits_no_events() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO evts")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice')")
            .unwrap();
        // drain the INSERT event
        let _ = queue_payloads(&rt, "evts");
        // Force pop to drain; simpler: just check new count after UPDATE
        rt.execute_query("QUEUE PURGE evts").unwrap();

        rt.execute_query("UPDATE users SET name = 'Bob' WHERE id = 1 SUPPRESS EVENTS")
            .unwrap();

        let events = queue_payloads(&rt, "evts");
        assert!(
            events.is_empty(),
            "SUPPRESS EVENTS must prevent UPDATE events"
        );
    }

    #[test]
    fn suppress_events_on_delete_emits_no_events() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(
            "CREATE TABLE users (id INT, name TEXT) WITH EVENTS (INSERT, DELETE) TO evts",
        )
        .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice') SUPPRESS EVENTS")
            .unwrap();

        rt.execute_query("DELETE FROM users WHERE id = 1 SUPPRESS EVENTS")
            .unwrap();

        let events = queue_payloads(&rt, "evts");
        assert!(
            events.is_empty(),
            "SUPPRESS EVENTS must prevent DELETE events"
        );
    }

    #[test]
    fn normal_insert_after_suppress_still_emits() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO evts")
            .unwrap();

        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'Alice') SUPPRESS EVENTS")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, name) VALUES (2, 'Bob')")
            .unwrap();

        let events = queue_payloads(&rt, "evts");
        assert_eq!(
            events.len(),
            1,
            "only the non-suppressed INSERT should emit"
        );
        assert_eq!(
            events[0].get("id").and_then(crate::json::Value::as_u64),
            Some(2)
        );
    }

    fn b92_sync_primary_to_replica(
        primary: &RedDBRuntime,
        replica: &RedDBRuntime,
        applied_lsn: &mut u64,
    ) {
        // The background worker writes this file after the statement has answered.
        let sent = primary.primary_replication().expect("primary");
        sent.sync_durable_projections().expect("write the file");
        let plan = primary.primary_replica_file_plan().expect("file plan");
        let wal_path = plan.wal_segment_path(1);
        if !wal_path.exists() {
            return;
        }
        let records = reddb_file::PrimaryReplicaWalSegment::read_from_path(wal_path)
            .expect("read primary logical WAL")
            .records;
        let applier = crate::replication::logical::LogicalChangeApplier::new(*applied_lsn);
        for rec in records {
            if rec.lsn <= *applied_lsn {
                continue;
            }
            let decoded = crate::replication::cdc::ChangeRecord::decode(&rec.payload)
                .expect("decode change record");
            applier
                .apply(
                    replica.db().as_ref(),
                    &decoded,
                    crate::replication::logical::ApplyMode::Replica,
                )
                .expect("apply record to replica");
            *applied_lsn = rec.lsn;
        }
        replica
            .load_probabilistic_state()
            .expect("sync replicated probabilistic state");
    }

    fn b92_assert_tx_fails_closed_no_head_advance(
        rt: &RedDBRuntime,
        conn_id: u64,
        sql: &str,
        primary_mode: bool,
    ) {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let head_before = if primary_mode {
            rt.primary_logical_head_lsn()
        } else {
            0
        };
        set_current_connection_id(conn_id);
        rt.execute_query("BEGIN").expect("begin");
        let outcome = rt.execute_query(sql);
        let head_during = if primary_mode {
            rt.primary_logical_head_lsn()
        } else {
            0
        };
        rt.execute_query("ROLLBACK").expect("rollback");
        clear_current_connection_id();
        assert!(
            matches!(outcome, Err(crate::api::RedDBError::InvalidOperation(_))),
            "{sql}: expected InvalidOperation inside explicit tx, got {outcome:?}"
        );
        if primary_mode {
            assert_eq!(
                head_during, head_before,
                "{sql}: must not advance replication head inside BEGIN"
            );
            assert_eq!(
                rt.primary_logical_head_lsn(),
                head_before,
                "{sql}: must not advance replication head after ROLLBACK"
            );
        }
    }

    /// Runs a statement that changes one row in a transaction, then ends the
    /// transaction. The replicas may only hear of it from a COMMIT.
    fn b629_one_row_in_a_transaction(rt: &RedDBRuntime, conn_id: u64, sql: &str, end: &str) {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let is_primary = rt.primary_replication().is_some();
        let head = || is_primary.then(|| rt.primary_logical_head_lsn());
        let before = head();
        set_current_connection_id(conn_id);
        rt.execute_query("BEGIN").expect("begin");
        let changed = rt.execute_query(sql).expect(sql).affected_rows;
        let during = head();
        rt.execute_query(end).expect(end);
        clear_current_connection_id();
        assert_eq!(changed, 1, "{sql}");
        assert_eq!(during, before, "{sql}: sent before {end}");
        assert_eq!(
            head() != before,
            is_primary && end == "COMMIT",
            "{sql}: {end}"
        );
    }

    #[test]
    fn b92_non_mvcc_mutators_fail_closed_in_explicit_tx_standalone_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b92_standalone.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");

        {
            let rt = open();
            // Seed all 5 non-MVCC families in autocommit.
            rt.execute_query("CREATE HLL b92_hll").unwrap();
            rt.execute_query("HLL ADD b92_hll 'seed'").unwrap();

            rt.execute_query("CREATE FILTER b92_cf").unwrap();
            rt.execute_query("FILTER ADD b92_cf 'keep'").unwrap();

            rt.execute_query("CREATE CONFIG b92_cfg").unwrap();
            rt.execute_query("PUT CONFIG b92_cfg mode = 'initial'")
                .unwrap();

            rt.execute_query("CREATE GRAPH b92_g").unwrap();
            rt.execute_query("INSERT INTO b92_g NODE (label, mark) VALUES ('n1', 1)")
                .unwrap();
            rt.execute_query("INSERT INTO b92_g NODE (label, mark) VALUES ('n2', 2)")
                .unwrap();
            rt.execute_query(
                "INSERT INTO b92_g EDGE (from, to, label, mark) VALUES ('n1', 'n2', 'e1', 1)",
            )
            .unwrap();

            rt.execute_query("CREATE VECTOR b92_vec DIM 3 METRIC cosine")
                .unwrap();
            rt.execute_query(
                "INSERT INTO b92_vec VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'alpha')",
            )
            .unwrap();

            // Every non-MVCC mutator must fail closed inside BEGIN ... ROLLBACK with 0 side effects.
            for (idx, sql) in [
                "HLL ADD b92_hll 'aborted_a' 'aborted_b' 'aborted_c'",
                "FILTER ADD b92_cf 'aborted'",
                "FILTER DELETE b92_cf 'keep'",
                "PUT CONFIG b92_cfg mode = 'aborted'",
                "ROTATE CONFIG b92_cfg mode = 'aborted_rot'",
                "DELETE CONFIG b92_cfg mode",
                "UPDATE b92_g NODES SET mark = 9 WHERE label = 'n1'",
                "UPDATE b92_g EDGES SET mark = 9 WHERE label = 'e1'",
                "DELETE FROM b92_vec WHERE content = 'alpha'",
            ]
            .into_iter()
            .enumerate()
            {
                b92_assert_tx_fails_closed_no_head_advance(&rt, 92_100 + idx as u64, sql, false);
            }
            let delete = "DELETE FROM b92_g WHERE label = 'n2'";
            b629_one_row_in_a_transaction(&rt, 92_150, delete, "ROLLBACK");
            rt.checkpoint().expect("checkpoint");
        }

        // Reopen: all seeded values intact, zero aborted leaks; autocommit positive controls succeed.
        let rt = open();
        assert_eq!(
            rt.execute_query("HLL COUNT b92_hll")
                .unwrap()
                .result
                .records[0]
                .get("count"),
            Some(&Value::UnsignedInteger(1))
        );
        assert_eq!(
            rt.execute_query("FILTER CHECK b92_cf 'keep'")
                .unwrap()
                .result
                .records[0]
                .get("exists"),
            Some(&Value::Boolean(true))
        );
        assert_eq!(
            rt.execute_query("FILTER CHECK b92_cf 'aborted'")
                .unwrap()
                .result
                .records[0]
                .get("exists"),
            Some(&Value::Boolean(false))
        );
        assert_eq!(
            rt.execute_query("GET CONFIG b92_cfg mode")
                .unwrap()
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("initial"))
        );
        assert_eq!(
            rt.execute_query("SELECT mark FROM b92_g WHERE label = 'n1'")
                .unwrap()
                .result
                .records[0]
                .get("mark"),
            Some(&Value::Integer(1))
        );
        assert_eq!(
            rt.execute_query("SELECT mark FROM b92_g WHERE label = 'e1'")
                .unwrap()
                .result
                .records[0]
                .get("mark"),
            Some(&Value::Integer(1))
        );
        assert_eq!(
            rt.execute_query("SELECT mark FROM b92_g WHERE label = 'n2'")
                .unwrap()
                .result
                .records
                .len(),
            1,
            "graph node n2 must survive aborted DELETE"
        );
        assert_eq!(
            rt.execute_query("SELECT content FROM b92_vec")
                .unwrap()
                .result
                .records
                .len(),
            1
        );

        // Autocommit positive controls continue to work cleanly.
        rt.execute_query("HLL ADD b92_hll 'live2'").unwrap();
        rt.execute_query("FILTER ADD b92_cf 'live_added'").unwrap();
        rt.execute_query("ROTATE CONFIG b92_cfg mode = 'rotated'")
            .unwrap();
        assert_eq!(
            rt.execute_query("UPDATE b92_g NODES SET mark = 7 WHERE label = 'n1'")
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(
            rt.execute_query("UPDATE b92_g EDGES SET mark = 8 WHERE label = 'e1'")
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(
            rt.execute_query("DELETE FROM b92_g WHERE label = 'n2'")
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(
            rt.execute_query("DELETE FROM b92_vec WHERE content = 'alpha'")
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(
            rt.execute_query("GET CONFIG b92_cfg mode")
                .unwrap()
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("rotated"))
        );
        assert_eq!(
            rt.execute_query("SELECT content FROM b92_vec")
                .unwrap()
                .result
                .records
                .len(),
            0
        );
    }

    #[test]
    fn b92_1p1r_non_mvcc_mutators_fail_closed_no_replica_leak_across_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("b92_primary.rdb");
        let replica_path = dir.path().join("b92_replica.rdb");
        let open_primary = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&primary_path)
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("open primary")
        };
        let open_replica = || {
            RedDBRuntime::with_options(RedDBOptions::persistent(&replica_path))
                .expect("open replica")
        };

        let mut applied_lsn = 0u64;
        {
            let primary = open_primary();
            let replica = open_replica();

            for rt in [&primary, &replica] {
                rt.execute_query("CREATE HLL r_hll").unwrap();
                rt.execute_query("CREATE FILTER r_cf").unwrap();
                rt.execute_query("CREATE CONFIG r_cfg").unwrap();
                rt.execute_query("CREATE GRAPH r_g").unwrap();
                rt.execute_query("CREATE VECTOR r_vec DIM 3 METRIC cosine")
                    .unwrap();
            }

            primary.execute_query("HLL ADD r_hll 'seed'").unwrap();
            primary.execute_query("FILTER ADD r_cf 'keep'").unwrap();
            primary.execute_query("PUT CONFIG r_cfg k = 'v1'").unwrap();
            primary
                .execute_query("INSERT INTO r_g NODE (label, mark) VALUES ('n1', 1)")
                .unwrap();
            primary
                .execute_query("INSERT INTO r_g NODE (label, mark) VALUES ('n2', 2)")
                .unwrap();
            primary
                .execute_query(
                    "INSERT INTO r_g EDGE (from, to, label, mark) VALUES ('n1', 'n2', 'e1', 1)",
                )
                .unwrap();
            primary
                .execute_query(
                    "INSERT INTO r_vec VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'alpha')",
                )
                .unwrap();
            b92_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);
            let head_before = primary.primary_logical_head_lsn();

            // Attempt every non-MVCC mutation inside BEGIN ... ROLLBACK on Primary.
            for (idx, sql) in [
                "HLL ADD r_hll 'leak1' 'leak2'",
                "FILTER ADD r_cf 'leak_item'",
                "FILTER DELETE r_cf 'keep'",
                "PUT CONFIG r_cfg k = 'leak'",
                "ROTATE CONFIG r_cfg k = 'leak_rot'",
                "DELETE CONFIG r_cfg k",
                "UPDATE r_g NODES SET mark = 9 WHERE label = 'n1'",
                "UPDATE r_g EDGES SET mark = 9 WHERE label = 'e1'",
                "DELETE FROM r_vec WHERE content = 'alpha'",
            ]
            .into_iter()
            .enumerate()
            {
                b92_assert_tx_fails_closed_no_head_advance(
                    &primary,
                    92_200 + idx as u64,
                    sql,
                    true,
                );
            }

            let delete = "DELETE FROM r_g WHERE label = 'n2'";
            b629_one_row_in_a_transaction(&primary, 92_250, delete, "ROLLBACK");
            assert_eq!(primary.primary_logical_head_lsn(), head_before);

            primary
                .execute_query("INSERT INTO r_g NODE (label, mark) VALUES ('n3', 3)")
                .unwrap();
            b92_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);
            let delete = "DELETE FROM r_g WHERE label = 'n3'";
            b629_one_row_in_a_transaction(&primary, 92_251, delete, "COMMIT");
            b92_sync_primary_to_replica(&primary, &replica, &mut applied_lsn);
            primary.checkpoint().expect("primary checkpoint");
            replica.checkpoint().expect("replica checkpoint");
        }

        // Cold reopen BOTH Primary and Replica: identical pre-tx state, ZERO leaked mutations!
        for (label, rt) in [("primary", open_primary()), ("replica", open_replica())] {
            assert_eq!(
                rt.execute_query("HLL COUNT r_hll").unwrap().result.records[0].get("count"),
                Some(&Value::UnsignedInteger(1)),
                "{label}: HLL count must stay 1"
            );
            assert_eq!(
                rt.execute_query("FILTER CHECK r_cf 'keep'")
                    .unwrap()
                    .result
                    .records[0]
                    .get("exists"),
                Some(&Value::Boolean(true)),
                "{label}: FILTER keep must survive"
            );
            assert_eq!(
                rt.execute_query("FILTER CHECK r_cf 'leak_item'")
                    .unwrap()
                    .result
                    .records[0]
                    .get("exists"),
                Some(&Value::Boolean(false)),
                "{label}: FILTER aborted add must not leak"
            );
            assert_eq!(
                rt.execute_query("GET CONFIG r_cfg k")
                    .unwrap()
                    .result
                    .records[0]
                    .get("value"),
                Some(&Value::text("v1")),
                "{label}: CONFIG must remain 'v1'"
            );
            assert_eq!(
                rt.execute_query("SELECT mark FROM r_g WHERE label = 'n1'")
                    .unwrap()
                    .result
                    .records[0]
                    .get("mark"),
                Some(&Value::Integer(1)),
                "{label}: graph node mark must remain 1"
            );
            assert_eq!(
                rt.execute_query("SELECT mark FROM r_g WHERE label = 'e1'")
                    .unwrap()
                    .result
                    .records[0]
                    .get("mark"),
                Some(&Value::Integer(1)),
                "{label}: graph edge mark must remain 1"
            );
            assert_eq!(
                rt.execute_query("SELECT mark FROM r_g WHERE label = 'n2'")
                    .unwrap()
                    .result
                    .records
                    .len(),
                1,
                "{label}: graph node n2 must survive aborted DELETE"
            );
            assert!(
                rt.execute_query("SELECT mark FROM r_g WHERE label = 'n3'")
                    .unwrap()
                    .result
                    .records
                    .is_empty(),
                "{label}: graph node n3 must stay deleted after COMMIT"
            );
            assert_eq!(
                rt.execute_query("SELECT content FROM r_vec")
                    .unwrap()
                    .result
                    .records
                    .len(),
                1,
                "{label}: vector row must survive aborted DELETE"
            );
        }
    }

    #[test]
    fn b147e_document_batches_preserve_nested_fields() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE DOCUMENT docs").unwrap();
        for batch in 0..10 {
            let values = (0..100)
                .map(|row| {
                    let id = 100 * batch + row;
                    format!(r#"({{"doc_id":{id},"title":"item-{id}","active":true,"details":{{"label":"group-{batch}","tags":["one","two"]}},"score":1.25,"optional":null}})"#)
                })
                .collect::<Vec<_>>()
                .join(",");
            let inserted = rt
                .execute_query(&format!("INSERT INTO docs DOCUMENT VALUES {values}"))
                .unwrap();
            assert_eq!(inserted.affected_rows, 100);
        }
        let rows = rt
            .execute_query("SELECT title FROM docs WHERE details.label = 'group-9' ORDER BY doc_id")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 100);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                row.get("title"),
                Some(&Value::text(format!("item-{}", 900 + i)))
            );
        }
    }

    fn b159_check_documents(rt: &RedDBRuntime) {
        let query = |sql: &str| {
            rt.execute_query(sql)
                .unwrap_or_else(|err| panic!("{sql}: {err}"))
                .result
                .records
        };
        let titles = |sql: &str| {
            query(sql)
                .iter()
                .map(|row| row.get("title").cloned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            titles("SELECT title FROM docs ORDER BY title"),
            [Some(Value::text("alpha")), Some(Value::text("zulu"))]
        );
        assert_eq!(
            titles("SELECT title FROM docs WHERE title = 'zulu'"),
            [Some(Value::text("zulu"))]
        );
        assert_eq!(
            titles("SELECT title FROM docs WHERE info.tag = 'a'"),
            [Some(Value::text("alpha"))]
        );
        let rows = query("SELECT info.tag AS tag, score, active FROM docs ORDER BY title");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("tag"), Some(&Value::text("a")));
        assert_eq!(rows[1].get("tag"), Some(&Value::text("z")));
        assert_eq!(rows[0].get("score"), Some(&Value::Integer(7)));
        assert_eq!(rows[1].get("active"), Some(&Value::Boolean(false)));
        let all = query("SELECT * FROM docs ORDER BY title");
        assert_eq!(all[0].get("title"), Some(&Value::text("alpha")));
        let Some(Value::Json(body)) = all[0].get("body") else {
            panic!("missing document body")
        };
        let body = crate::json::from_slice::<crate::json::Value>(body).unwrap();
        assert_eq!(body.get("title").and_then(|v| v.as_str()), Some("alpha"));
    }

    #[test]
    fn b159_plain_and_binary_document_reads_and_returning() {
        for binary in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("projection.rdb");
            for memory in [true, false] {
                let options = || {
                    if memory {
                        RedDBOptions::in_memory()
                    } else {
                        RedDBOptions::persistent(&path).with_bounded_disk_residency(true)
                    }
                };
                let rt = RedDBRuntime::with_options(options()).unwrap();
                rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                    .unwrap();
                rt.execute_query("CREATE DOCUMENT docs").unwrap();
                rt.execute_query(&format!(
                    "SET CONFIG storage.binary_document_body = {binary}"
                ))
                .unwrap();
                let inserted = rt.execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"title":"zulu","info":{"tag":"z"},"active":false,"score":9}),({"title":"alpha","info":{"tag":"a"},"active":true,"score":7}) RETURNING title, score"#).unwrap();
                assert_eq!(inserted.result.records.len(), 2);
                assert_eq!(
                    inserted.result.records[0].get("title"),
                    Some(&Value::text("zulu"))
                );
                assert_eq!(
                    inserted.result.records[1].get("score"),
                    Some(&Value::Integer(7))
                );
                b159_check_documents(&rt);
                if !memory {
                    rt.checkpoint().unwrap();
                    b159_check_documents(&rt);
                    drop(rt);
                    let reopened = RedDBRuntime::with_options(options()).unwrap();
                    b159_check_documents(&reopened);
                }
            }
        }
    }

    /// Documents kept as JSON text give the answers of the default form: the
    /// same statements run on both, and all documents are compared after each.
    #[test]
    fn b512_writes_hit_the_same_text_and_binary_documents() {
        const DOCUMENTS: &str = r#"({"code":1,"org":"x","n":5,"deep":{"org":"x"}}),
            ({"code":2,"org":"y","n":7,"deep":{"org":"y"}}),
            ({"code":3,"deep":{}}),
            ({"code":4,"org":null,"n":-3}),
            ({"code":5,"org":"x","n":9})"#;
        const CONDITIONS: &[&str] = &[
            "org = 'x'",
            "org <> 'x'",
            "org NOT IN ('x')",
            "NOT (org = 'x')",
            "org IS NULL",
            "org IS NOT NULL",
            "org LIKE 'x%'",
            "UPPER(org) = 'X'",
            "deep.org = 'x'",
            "deep.org NOT IN ('x')",
            "deep.org IS NULL",
            "body.org = 'y'",
            "n > 4",
            "n NOT IN (5)",
            "n + 1 = 6",
            "code NOT IN (SELECT code FROM docs WHERE org = 'x')",
        ];
        let read = |rt: &RedDBRuntime, sql: &str| -> Vec<Vec<Option<Value>>> {
            rt.execute_query(sql)
                .unwrap_or_else(|err| panic!("{sql}: {err}"))
                .result
                .records
                .iter()
                .map(|row| {
                    ["code", "org", "n", "hit", "twin"]
                        .iter()
                        .map(|column| row.get(column).cloned())
                        .collect()
                })
                .collect()
        };
        let all = "SELECT code, org, n, hit, twin FROM docs ORDER BY code";
        let mut statements = Vec::new();
        for condition in CONDITIONS {
            statements.push(format!(
                "SELECT code FROM docs WHERE {condition} ORDER BY code"
            ));
            statements.push(format!("UPDATE docs SET hit = 1 WHERE {condition}"));
            // A `DELETE` with a subquery can't return its rows.
            let returning = if condition.contains("SELECT") {
                ""
            } else {
                "RETURNING code, org, n"
            };
            statements.push(format!("DELETE FROM docs WHERE {condition} {returning}"));
        }
        for (set, condition) in [
            // Refused for a document without the field, in both forms.
            ("n = n + 1", "WHERE n IS NOT NULL"),
            ("twin = org", "WHERE code <> 3"),
            ("twin = deep.org, n = NULL", "WHERE code < 3"),
        ] {
            statements.push(format!(
                "UPDATE docs SET {set} {condition} RETURNING code, org, n, twin"
            ));
        }
        statements.push("UPDATE docs SET hit = 1 ORDER BY n DESC LIMIT 1".into());

        let mut hits = 0;
        for index in ["", "CREATE INDEX docs_org ON docs (org) USING HASH"] {
            for statement in &statements {
                let mut answers = Vec::new();
                for binary in [false, true] {
                    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
                    rt.execute_query("CREATE DOCUMENT docs").unwrap();
                    if !index.is_empty() {
                        rt.execute_query(index).unwrap();
                    }
                    rt.execute_query(&format!(
                        "SET CONFIG storage.binary_document_body = {binary}"
                    ))
                    .unwrap();
                    rt.execute_query(&format!("INSERT INTO docs DOCUMENT VALUES {DOCUMENTS}"))
                        .unwrap();
                    let mut returned = read(&rt, statement);
                    returned.sort_by_key(|row| format!("{row:?}"));
                    answers.push((returned, read(&rt, all)));
                }
                assert_eq!(answers[0], answers[1], "{index} {statement}");
                hits += answers[1].0.len() + 5 - answers[1].1.len();
            }
        }
        assert!(hits > 100, "the statements have to find documents: {hits}");
    }

    #[test]
    fn b159_table_json_body_does_not_promote_document_fields() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE TABLE ordinary (body JSON, title TEXT)")
            .unwrap();
        rt.execute_query(r#"INSERT INTO ordinary (body, title) VALUES ({"title":"inside","nested":123}, 'outside')"#).unwrap();
        let rows = rt
            .execute_query("SELECT * FROM ordinary")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0].get("body"), Some(Value::Json(_))));
        assert_eq!(rows[0].get("title"), Some(&Value::text("outside")));
        assert!(rows[0].get("nested").is_none());
    }

    #[test]
    fn b147e_document_returning_and_rollback_survive_reopen() {
        for binary in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("docs.rdb");
            let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            let mut ids = Vec::new();
            {
                let rt = open();
                rt.execute_query("CREATE DOCUMENT docs").unwrap();
                rt.execute_query(&format!(
                    "SET CONFIG storage.binary_document_body = {binary}"
                ))
                .unwrap();
                assert_eq!(rt.binary_document_body_enabled(), binary);
                let err = rt
                    .execute_query(
                        r#"INSERT INTO docs DOCUMENT VALUES ({"title":"prefix"}),({"rid":3})"#,
                    )
                    .unwrap_err();
                assert!(err.to_string().contains("reserved system field"), "{err}");
                let result = rt.execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"title":"first","info":{"tag":"a"}}),({"title":"second","info":{"tag":"b"}}) RETURNING *"#).unwrap();
                assert_eq!(result.affected_rows, 2);
                assert_eq!(result.result.records.len(), 2);
                for row in &result.result.records {
                    ids.push(match row.get("rid") {
                        Some(Value::UnsignedInteger(id)) => *id,
                        Some(Value::Integer(id)) => *id as u64,
                        other => panic!("expected a returned document id, got {other:?}"),
                    });
                }
                rt.checkpoint().unwrap();
            }
            let rt = open();
            assert_eq!(
                rt.execute_query("SELECT rid FROM docs")
                    .unwrap()
                    .result
                    .records
                    .len(),
                2
            );
            for (id, expected) in ids.into_iter().zip([
                r#"{"title":"first","info":{"tag":"a"}}"#,
                r#"{"title":"second","info":{"tag":"b"}}"#,
            ]) {
                let entity = rt
                    .db()
                    .store()
                    .get("docs", crate::storage::EntityId::new(id))
                    .unwrap();
                let crate::storage::EntityData::Row(row) = entity.data else {
                    panic!("expected a row")
                };
                let Some(Value::Json(bytes)) = row.get_field("body") else {
                    panic!("expected a document body")
                };
                assert_eq!(crate::document_body::is_binary_container(bytes), binary);
                let body = if binary {
                    crate::document_body::decode_container_to_json(bytes).unwrap()
                } else {
                    crate::json::from_slice(bytes).unwrap()
                };
                assert_eq!(
                    body,
                    crate::json::from_str::<crate::json::Value>(expected).unwrap()
                );
            }
            let hits = rt
                .execute_query("SELECT title FROM docs WHERE info.tag = 'b'")
                .unwrap()
                .result
                .records;
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].get("title"), Some(&Value::text("second")));
        }
    }

    #[test]
    fn b147e_document_tenant_injection_precedes_body_encoding() {
        use crate::application::entity::CreateDocumentInput;
        use crate::runtime::execution_context::{clear_current_tenant, set_current_tenant};

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE DOCUMENT docs").unwrap();
        rt.register_tenant_table("docs", "body.tenant_id");
        let insert = |json: &str| {
            rt.create_document_inner(
                CreateDocumentInput {
                    collection: "docs".into(),
                    body: crate::json::from_str(json).unwrap(),
                    metadata: vec![],
                    node_links: vec![],
                    vector_links: vec![],
                },
                true,
                false,
            )
        };
        for binary in [false, true] {
            rt.execute_query(&format!(
                "SET CONFIG storage.binary_document_body = {binary}"
            ))
            .unwrap();
            set_current_tenant("alpha".into());
            let inserted = insert(r#"{"title":"item"}"#);
            let mismatch = insert(r#"{"tenant_id":"beta"}"#);
            clear_current_tenant();
            assert!(
                matches!(mismatch, Err(err) if err.to_string().contains("must match active tenant"))
            );
            let entity = inserted.unwrap().entity.unwrap();
            let crate::storage::EntityData::Row(row) = entity.data else {
                panic!("expected a row")
            };
            let Some(Value::Json(bytes)) = row.get_field("body") else {
                panic!("expected a body")
            };
            assert_eq!(crate::document_body::is_binary_container(bytes), binary);
            let body: crate::json::Value = crate::document_body::decode_container_to_json(bytes)
                .unwrap_or_else(|| crate::json::from_slice(bytes).unwrap());
            assert_eq!(
                body.get("tenant_id").and_then(crate::json::Value::as_str),
                Some("alpha")
            );
        }
    }

    /// Both take the publication lock and the lock of the unique index. In
    /// opposite order they block each other, and the whole store, for good.
    #[test]
    fn document_api_and_sql_insert_run_together_on_versioned_documents() {
        use crate::application::entity::CreateDocumentInput;
        use crate::application::ports::RuntimeEntityPort;

        const ROWS: usize = 200;
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        for sql in [
            "CREATE DOCUMENT docs",
            "CREATE UNIQUE INDEX docs_k ON docs (k) USING HASH",
            "ALTER TABLE docs SET VERSIONED = true",
        ] {
            rt.execute_query(sql).unwrap();
        }
        let (done, finished) = std::sync::mpsc::channel();
        for writer in 0..4 {
            let (rt, done) = (rt.clone(), done.clone());
            // Not scoped: a scope would wait for blocked threads forever.
            std::thread::spawn(move || {
                for row in 0..ROWS {
                    let body = format!(r#"{{"k":"{writer}-{row}"}}"#);
                    let result = if writer % 2 == 0 {
                        rt.create_document(CreateDocumentInput {
                            collection: "docs".into(),
                            body: crate::json::from_str(&body).unwrap(),
                            metadata: vec![],
                            node_links: vec![],
                            vector_links: vec![],
                        })
                        .map(drop)
                    } else {
                        rt.execute_query(&format!("INSERT INTO docs DOCUMENT VALUES ({body})"))
                            .map(drop)
                    };
                    result.unwrap();
                }
                done.send(()).unwrap();
            });
        }
        for _ in 0..4 {
            finished
                .recv_timeout(std::time::Duration::from_secs(120))
                .expect("a writer failed or the writers block each other");
        }
        let rows = rt.execute_query("SELECT k FROM docs").unwrap();
        assert_eq!(rows.result.records.len(), 4 * ROWS);
    }

    #[test]
    fn b147e_document_conflicts_keep_excluded_fields_and_returning() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query("CREATE DOCUMENT profiles").unwrap();
        rt.execute_query("CREATE UNIQUE INDEX profile_email ON profiles (email) USING HASH")
            .unwrap();
        rt.execute_query(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"a","name":"Ada"}),({"email":"b","name":"Ben"})"#).unwrap();
        let ignored = rt.execute_query(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"a","name":"ignored"}),({"email":"b","name":"ignored"}) ON CONFLICT (email) DO NOTHING"#).unwrap();
        assert_eq!(ignored.affected_rows, 0);
        let updated = rt.execute_query(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"a","name":"Ann"}) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name"#).unwrap();
        assert_eq!(updated.affected_rows, 1);
        assert_eq!(
            updated.result.records[0].get("name"),
            Some(&Value::text("Ann"))
        );
        let original = rt
            .execute_query("SELECT name FROM profiles WHERE email = 'b'")
            .unwrap();
        assert_eq!(
            original.result.records[0].get("name"),
            Some(&Value::text("Ben"))
        );
    }

    // Thread-local hooks let a test stop the writer between saves without sleeps.
    thread_local! {
        static VECTOR_PAUSE: std::cell::RefCell<Option<(u64, Box<dyn FnOnce()>)>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn after_vector_insert(rows: u64) {
        VECTOR_PAUSE.with(|slot| {
            if slot.borrow().as_ref().is_some_and(|(at, _)| *at == rows) {
                let (_, action) = slot.take().unwrap();
                action();
            }
        });
    }

    fn pause_vector_batch(at: u64, action: impl FnOnce() + 'static) {
        VECTOR_PAUSE.with(|slot| *slot.borrow_mut() = Some((at, Box::new(action))));
    }

    fn vector_batch_sql(bad_last: bool) -> String {
        let rows = (0..16)
            .map(|i| {
                let dense = if bad_last && i == 15 { "[1]" } else { "[1,0]" };
                format!(r#"({dense}, 'item-{i:02}', '{{"category":"batch"}}')"#)
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("INSERT INTO emb VECTOR (embedding, content, metadata) VALUES {rows} RETURNING *")
    }

    const B143_CREATE: &str = "CREATE VECTOR emb DIM 2 METRIC cosine";
    const B143_READ: &str = "SELECT rid, content FROM emb ORDER BY content";
    const B143_SEARCH: &str =
        "VECTOR SEARCH emb SIMILAR TO [1.0, 0.0] WHERE category = 'batch' MODE EXACT LIMIT 16";

    fn assert_vector_batch(rt: &RedDBRuntime, expected: usize) {
        let rows = rt.execute_query(B143_READ).unwrap().result.records;
        assert_eq!(rows.len(), expected);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                row.get("content"),
                Some(&Value::text(format!("item-{i:02}")))
            );
        }
        let hits = rt.execute_query(B143_SEARCH).unwrap().result.records;
        assert_eq!(hits.len(), expected, "metadata-filtered exact search");
        if rt.db().turbo_state("emb").is_some() {
            let approximate = B143_SEARCH.replace("MODE EXACT", "MODE APPROXIMATE");
            let hits = rt.execute_query(&approximate).unwrap().result.records;
            assert_eq!(hits.len(), expected, "metadata-filtered approximate search");
        }
    }

    fn assert_turbo_count(rt: &RedDBRuntime, expected: usize) {
        let db = rt.db();
        let state = db.turbo_state("emb").unwrap();
        state.ensure_populated(&db.store(), "emb").unwrap();
        assert_eq!(state.index.read().len(), expected);
    }

    #[test]
    fn b143_standard_vector_batch_rolls_back_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("standard.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        {
            let rt = open();
            rt.execute_query(B143_CREATE).unwrap();
            let db = rt.db();
            let mut contract = db.collection_contract("emb").unwrap();
            contract.vector_index_strategy = crate::catalog::VectorIndexStrategy::Standard;
            db.save_collection_contract(contract).unwrap();
            db.persist_metadata().unwrap();
            assert!(db.turbo_state("emb").is_none());
            assert!(rt.execute_query(&vector_batch_sql(true)).is_err());
            assert_vector_batch(&rt, 0);
            db.store()
                .test_fail_deferred_wal_append
                .store(true, std::sync::atomic::Ordering::Release);
            assert!(rt.execute_query(&vector_batch_sql(false)).is_err());
            assert_vector_batch(&rt, 0);
            rt.execute_query(&vector_batch_sql(false)).unwrap();
            assert_vector_batch(&rt, 16);
            rt.checkpoint().unwrap();
        }
        let rt = open();
        assert!(rt.db().turbo_state("emb").is_none());
        assert_vector_batch(&rt, 16);
    }

    #[test]
    fn b143_bad_last_dimension_and_failed_append_leave_no_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollback.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        {
            let rt = open();
            rt.execute_query(B143_CREATE).unwrap();
            pause_vector_batch(1, || panic!("dimension validation must precede every save"));
            let err = rt.execute_query(&vector_batch_sql(true)).unwrap_err();
            assert!(
                err.to_string().contains("vector dimension mismatch"),
                "{err}"
            );
            VECTOR_PAUSE.with(|slot| assert!(slot.take().is_some()));
            assert_vector_batch(&rt, 0);
            rt.db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, std::sync::atomic::Ordering::Release);
            let err = rt.execute_query(&vector_batch_sql(false)).unwrap_err();
            assert!(
                err.to_string()
                    .contains("injected deferred WAL append failure"),
                "{err}"
            );
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
            assert_vector_batch(&rt, 0);
            assert_turbo_count(&rt, 0);
            rt.checkpoint().unwrap();
        }
        let rt = open();
        assert_vector_batch(&rt, 0);
        assert_turbo_count(&rt, 0);
    }

    #[test]
    fn b143_vector_batch_shares_xid_and_isolates_repeatable_read() {
        use crate::runtime::mvcc::set_current_connection_id;
        use std::sync::mpsc;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("visibility.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        {
            let rt = open();
            rt.execute_query(B143_CREATE).unwrap();
            let (paused, ready) = mpsc::channel();
            let (resume, wait) = mpsc::channel();
            let writer = rt.clone();
            let handle = std::thread::spawn(move || {
                set_current_connection_id(143_001);
                pause_vector_batch(8, move || {
                    paused.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(30)).unwrap();
                });
                writer.execute_query(&vector_batch_sql(false)).unwrap()
            });
            ready.recv_timeout(Duration::from_secs(30)).unwrap();
            rt.execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
                .unwrap();
            assert_vector_batch(&rt, 0);
            assert_turbo_count(&rt, 0);
            resume.send(()).unwrap();
            let result = handle.join().unwrap();
            assert_eq!(result.affected_rows, 16);
            assert_eq!(result.result.records.len(), 16);
            let mut xids = std::collections::HashSet::new();
            for (i, record) in result.result.records.iter().enumerate() {
                assert_eq!(
                    record.get("content"),
                    Some(&Value::text(format!("item-{i:02}")))
                );
                let rid = match record.get("rid") {
                    Some(Value::UnsignedInteger(id)) => *id,
                    Some(Value::Integer(id)) => *id as u64,
                    other => panic!("missing vector rid {other:?}"),
                };
                let row = rt
                    .db()
                    .store()
                    .get("emb", crate::storage::EntityId::new(rid))
                    .unwrap();
                assert_ne!(row.xmin, 0);
                xids.insert(row.xmin);
            }
            assert_eq!(xids.len(), 1);
            assert_vector_batch(&rt, 0);
            rt.execute_query("COMMIT").unwrap();
            assert_vector_batch(&rt, 16);
            rt.checkpoint().unwrap();
        }
        assert_vector_batch(&open(), 16);
    }

    #[test]
    fn b143_vector_process_exit_recovers_only_committed_batches() {
        const CHILD: &str = "REDDB_TEST_B143_VECTOR_EXIT";
        if let Some(root) = std::env::var_os(CHILD) {
            let root = std::path::PathBuf::from(root);
            let at = std::fs::read_to_string(root.join("exit-after"))
                .unwrap()
                .parse::<u64>()
                .unwrap();
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(root.join("crash.rdb")))
                .unwrap();
            rt.execute_query(B143_CREATE).unwrap();
            rt.checkpoint().unwrap();
            if at != 0 {
                pause_vector_batch(at, || std::process::exit(73));
            }
            rt.execute_query(&vector_batch_sql(false)).unwrap();
            // Skip destructors and any final checkpoint even on the ACK path.
            std::process::exit(74);
        }
        for at in [1, 8, 15, 16, 0] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("exit-after"), at.to_string()).unwrap();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "runtime::impl_dml::tests::b143_vector_process_exit_recovers_only_committed_batches", "--test-threads=1"])
                .env(CHILD, dir.path()).output().unwrap();
            assert_eq!(
                child.status.code(),
                Some(if at == 0 { 74 } else { 73 }),
                "after row {at}: {}",
                String::from_utf8_lossy(&child.stderr)
            );
            let rt =
                RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("crash.rdb")))
                    .unwrap();
            let expected = if at == 0 { 16 } else { 0 };
            assert_vector_batch(&rt, expected);
            assert_turbo_count(&rt, expected);
        }
    }

    #[test]
    fn b143_primary_vector_batch_publishes_one_logical_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("primary.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap();
        rt.execute_query(B143_CREATE).unwrap();
        let primary = rt.primary_replication().unwrap();
        let start = primary.current_logical_lsn();
        let err = rt.execute_query(&vector_batch_sql(true)).unwrap_err();
        assert!(
            err.to_string().contains("vector dimension mismatch"),
            "{err}"
        );
        assert_eq!(primary.current_logical_lsn(), start);
        assert!(rt.current_xid().is_none());
        assert_vector_batch(&rt, 0);
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        let error = rt.execute_query(&vector_batch_sql(false)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected deferred WAL append failure"),
            "{error}"
        );
        assert_eq!(primary.current_logical_lsn(), start);
        assert!(rt.current_xid().is_none());
        assert_turbo_count(&rt, 0);
        assert_vector_batch(&rt, 0);
        let observer = primary.clone();
        pause_vector_batch(8, move || assert_eq!(observer.current_logical_lsn(), start));
        let result = rt.execute_query(&vector_batch_sql(false)).unwrap();
        assert_eq!(result.affected_rows, 16);
        assert_eq!(result.result.records.len(), 16);
        assert!(rt.current_xid().is_none());
        use crate::replication::cdc::{ChangeOperation, ChangeRecord};
        assert_eq!(primary.current_logical_lsn(), start + 1);
        primary.sync_durable_projections().unwrap();
        let records = primary
            .logical_wal_spool
            .as_ref()
            .unwrap()
            .read_since(start, 20)
            .unwrap();
        assert_eq!(records.len(), 1);
        let transaction = ChangeRecord::decode(&records[0].1).unwrap();
        assert_eq!(transaction.operation, ChangeOperation::Transaction);
        let members = transaction.refresh_records.as_ref().unwrap();
        assert_eq!(members.len(), 16);
        let mut ids = std::collections::HashSet::new();
        for raw in members {
            let record = ChangeRecord::decode(raw).unwrap();
            assert_eq!(record.operation, ChangeOperation::Insert);
            assert_eq!(record.collection, "emb");
            assert!(ids.insert(record.entity_id));
        }
        assert_turbo_count(&rt, 16);
        assert_vector_batch(&rt, 16);
    }

    #[test]
    fn b143_explicit_transaction_retains_vector_batch_ownership() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        rt.execute_query(B143_CREATE).unwrap();
        rt.execute_query("BEGIN").unwrap();
        let xid = rt.current_xid().unwrap();
        rt.execute_query(&vector_batch_sql(false)).unwrap();
        assert_eq!(rt.current_xid(), Some(xid));
        assert_vector_batch(&rt, 16);
        rt.execute_query("ROLLBACK").unwrap();
        assert_vector_batch(&rt, 0);
    }

    /// More vectors than the index looks at for one hit, from east to north.
    /// The first ones are the farthest from west, so the index does not look
    /// at them for a search there.
    fn vectors_from_east_to_north(rt: &RedDBRuntime) {
        rt.execute_query(B143_CREATE).unwrap();
        let rows: Vec<String> = (0..200)
            .map(|i| {
                let (y, x) = (i as f32 * 0.0078).sin_cos();
                format!("([{x}, {y}], 'v-{i}')")
            })
            .collect();
        rt.execute_query(&format!(
            "INSERT INTO emb VECTOR (embedding, content) VALUES {}",
            rows.join(", ")
        ))
        .unwrap();
        assert!(nearest_to_west(rt).starts_with("v-1"));
    }

    fn nearest_to_west(rt: &RedDBRuntime) -> String {
        let found = rt
            .execute_query("VECTOR SEARCH emb SIMILAR TO [-1, 0] MODE APPROXIMATE LIMIT 1")
            .unwrap()
            .result;
        match found.records[0].get("content") {
            Some(Value::Text(content)) => content.to_string(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn approximate_search_finds_a_changed_vector() {
        use crate::application::ports::RuntimeEntityPort;

        let rt = RedDBRuntime::in_memory().unwrap();
        vectors_from_east_to_north(&rt);
        let id = rt
            .execute_query("SELECT rid FROM emb WHERE content = 'v-0'")
            .unwrap()
            .result
            .records[0]
            .get("rid")
            .unwrap()
            .display_string()
            .parse()
            .unwrap();
        let payload = r#"{ "fields": { "dense": [-1.0, 0.0] } }"#;
        rt.patch_entity(crate::application::entity::PatchEntityInput {
            collection: "emb".into(),
            id: crate::storage::EntityId::new(id),
            payload: crate::json::from_str(payload).unwrap(),
            operations: Vec::new(),
        })
        .unwrap();
        assert_eq!(nearest_to_west(&rt), "v-0");
    }

    #[test]
    fn a_vector_write_waits_for_the_disk_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("one_wait.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        let row = |i: usize| format!(r#"([1,0], 'item-{i:02}', '{{"category":"batch"}}')"#);
        let insert = |rows: std::ops::Range<usize>| {
            let rows: Vec<String> = rows.map(row).collect();
            format!(
                "INSERT INTO emb VECTOR (embedding, content, metadata) VALUES {}",
                rows.join(", ")
            )
        };
        {
            let rt = open();
            rt.execute_query(B143_CREATE).unwrap();
            assert!(rt.db().turbo_state("emb").is_some());
            // A thread of the new collection writes a marker of its own. Count
            // only the writes of the statements.
            for worker in rt.db().turbo_rebuild_workers.lock().drain(..) {
                worker.join().unwrap();
            }
            let store = rt.db().store();
            let waits = |statements: &[String]| {
                let before = store.wal_fsync_count();
                for sql in statements {
                    rt.execute_query(sql).unwrap();
                }
                store.wal_fsync_count() - before
            };
            assert_eq!(waits(&[insert(0..1)]), 1, "one vector");
            assert_eq!(waits(&[insert(1..4)]), 1, "one statement");
            let transaction = [
                "BEGIN".to_string(),
                insert(4..8),
                insert(8..9),
                insert(9..16),
                "COMMIT".to_string(),
            ];
            assert_eq!(waits(&transaction), 1, "one transaction");
            assert_vector_batch(&rt, 16);
            assert_turbo_count(&rt, 16);

            rt.execute_query("BEGIN").unwrap();
            rt.execute_query(&insert(16..20)).unwrap();
            rt.execute_query("ROLLBACK").unwrap();
            assert_vector_batch(&rt, 16);
            // The end of the process, without a checkpoint.
            std::mem::forget(rt);
        }
        let copy = dir.path().join("after_a_crash");
        std::fs::create_dir(&copy).unwrap();
        for file in std::fs::read_dir(dir.path()).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_file() {
                std::fs::copy(file.path(), copy.join(file.file_name())).unwrap();
            }
        }
        let path = copy.join("one_wait.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        assert_vector_batch(&rt, 16);
        assert_turbo_count(&rt, 16);
    }

    /// Versions up to v1.62.24 wrote a vector to the log before its `COMMIT`.
    /// After a crash its id can belong to a vector of this version.
    #[test]
    fn a_log_record_of_an_older_version_does_not_replace_a_vector() {
        use crate::storage::wal::{WalRecord, WalWriter};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("older.rdb");
        let id = {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            rt.execute_query(B143_CREATE).unwrap();
            rt.execute_query("INSERT INTO emb VECTOR (embedding, content) VALUES ([1, 0], 'east')")
                .unwrap();
            let found = rt.execute_query("SELECT rid FROM emb").unwrap().result;
            let id = found.records[0].get("rid").unwrap().display_string();
            // The end of the process, without a checkpoint.
            std::mem::forget(rt);
            id.parse().unwrap()
        };
        let copy = dir.path().join("after_a_crash");
        std::fs::create_dir(&copy).unwrap();
        for file in std::fs::read_dir(dir.path()).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_file() {
                std::fs::copy(file.path(), copy.join(file.file_name())).unwrap();
            }
        }
        let path = copy.join("older.rdb");
        let mut log = WalWriter::open(&reddb_file::unified_wal_path(&path)).unwrap();
        log.append(&WalRecord::VectorInsert {
            collection: "emb".into(),
            entity_id: id,
            vector: vec![-1.0, 0.0],
        })
        .unwrap();
        log.sync().unwrap();
        drop(log);

        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        assert_turbo_count(&rt, 1);
        let state = rt.db().turbo_state("emb").unwrap();
        let metric = crate::storage::engine::distance::DistanceMetric::Cosine;
        let nearest = state.index.read().search(&[1.0, 0.0], 1, metric);
        assert_eq!(nearest[0].entity_id.raw(), id);
        assert!(nearest[0].score > 0.5, "{}", nearest[0].score);
    }

    #[test]
    fn b89_vector_insert_rejects_unpersisted_columns_before_first_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b89_reject.rdb");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .unwrap(),
            )
            .unwrap()
        };

        {
            let rt = open();
            rt.execute_query("CREATE VECTOR v DIM 2 METRIC cosine")
                .unwrap();

            for bad_sql in [
                "INSERT INTO v VECTOR (embedding, content, id) VALUES ([1, 0], 'alpha', 900001) RETURNING *",
                "INSERT INTO v VECTOR (embedding, content, region) VALUES ([1, 0], 'alpha', 'west')",
                "INSERT INTO v VECTOR (embedding, content, id) VALUES ([1, 0], 'alpha', 900001), ([0, 1], 'beta', 1030)",
                "INSERT INTO v VECTOR (dense, embedding, content) VALUES ([1, 0], [0, 1], 'dup')",
                "INSERT INTO v VECTOR (embedding, content, content) VALUES ([1, 0], 'a', 'b')",
            ] {
                let err = rt.execute_query(bad_sql).unwrap_err();
                assert!(
                    matches!(err, crate::RedDBError::InvalidOperation(_)),
                    "expected InvalidOperation for `{bad_sql}`, got {err:?}"
                );
            }

            let count_live = rt.execute_query("SELECT rid FROM v").unwrap();
            assert_eq!(
                count_live.result.records.len(),
                0,
                "rejected vector inserts must leave 0 rows before reopen"
            );
            rt.checkpoint().unwrap();
        }

        let reopened = open();
        let count_reopened = reopened.execute_query("SELECT rid FROM v").unwrap();
        assert_eq!(
            count_reopened.result.records.len(),
            0,
            "rejected vector inserts must leave 0 rows after checkpoint + reopen"
        );
    }

    #[test]
    fn b89_vector_insert_returning_persisted_fields_and_rid_consistency_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b89_valid.rdb");
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .unwrap(),
            )
            .unwrap()
        };

        let (rid1, rid2) = {
            let rt = open();
            rt.execute_query("CREATE VECTOR v DIM 2 METRIC cosine")
                .unwrap();

            let r1 = rt
                .execute_query(
                    r#"INSERT INTO v VECTOR (embedding, content, metadata) VALUES ([1, 0], 'alpha', '{"region":"west"}') RETURNING *"#,
                )
                .unwrap();
            assert_eq!(r1.result.records.len(), 1);
            let rec1 = &r1.result.records[0];
            assert_eq!(rec1.get("content"), Some(&Value::text("alpha")));
            assert!(
                rec1.get("id").is_none(),
                "RETURNING * must not fabricate unpersisted id"
            );
            assert!(
                rec1.get("region").is_none(),
                "RETURNING * must not fabricate unpersisted top-level region"
            );
            let rid1 = match rec1.get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("expected rid, got {other:?}"),
            };

            let r2 = rt
                .execute_query(
                    r#"INSERT INTO v VECTOR (embedding, content, metadata) VALUES ([0, 1], 'beta', '{"region":"east"}') RETURNING *"#,
                )
                .unwrap();
            assert_eq!(r2.result.records.len(), 1);
            let rec2 = &r2.result.records[0];
            assert_eq!(rec2.get("content"), Some(&Value::text("beta")));
            let rid2 = match rec2.get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("expected rid, got {other:?}"),
            };
            assert_ne!(rid1, rid2);

            rt.checkpoint().unwrap();
            (rid1, rid2)
        };

        {
            let rt = open();
            let q1 = rt
                .execute_query(&format!("SELECT rid, content FROM v WHERE rid = {rid1}"))
                .unwrap();
            assert_eq!(q1.result.records.len(), 1);
            assert_eq!(
                q1.result.records[0].get("content"),
                Some(&Value::text("alpha"))
            );

            let q2 = rt
                .execute_query(&format!("SELECT rid, content FROM v WHERE rid = {rid2}"))
                .unwrap();
            assert_eq!(q2.result.records.len(), 1);
            assert_eq!(
                q2.result.records[0].get("content"),
                Some(&Value::text("beta"))
            );

            let del = rt
                .execute_query(&format!("DELETE FROM v WHERE rid = {rid1}"))
                .unwrap();
            assert_eq!(del.affected_rows, 1);
            rt.checkpoint().unwrap();
        }

        let rt = open();
        let remaining = rt
            .execute_query("SELECT rid, content FROM v ORDER BY content")
            .unwrap();
        assert_eq!(remaining.result.records.len(), 1);
        assert_eq!(
            remaining.result.records[0].get("content"),
            Some(&Value::text("beta"))
        );
        assert_eq!(
            remaining.result.records[0].get("rid"),
            Some(&Value::UnsignedInteger(rid2))
        );
    }
}
