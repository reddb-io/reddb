use std::collections::HashMap;

use crate::application::collection_contract_enforcer::{
    normalize_row_update_assignment_with_plan, CollectionContractWriteEnforcer,
};
use crate::application::entity::{
    AppliedEntityMutation, CreateDocumentInput, CreateKvInput, CreateTimeSeriesPointInput,
    RowUpdateColumnRule, RowUpdateContractPlan,
};
use crate::application::patch_payload::{
    check_patch_of_a_row, document_fields, lifetime_orders, no_lifetime,
};
use crate::application::ttl_payload::{
    normalize_ttl_patch_operations, parse_lifetime_orders, parse_top_level_ttl_metadata_entries,
};
use crate::json::{to_vec as json_to_vec, Value as JsonValue};
use crate::runtime::insert_table_lock::{is_unexplained, InsertTableLock};
use crate::storage::unified::MetadataValue;
use reddb_types::Value;

use super::*;

const TREE_METADATA_PREFIX: &str = "red.tree.";
const TREE_CHILD_EDGE_LABEL: &str = "TREE_CHILD";

fn refresh_context_index(
    db: &crate::storage::unified::devx::RedDB,
    collection: &str,
    id: crate::storage::EntityId,
) -> RedDBResult<()> {
    let store = db.store();
    let Some(entity) = store.get(collection, id) else {
        return Ok(());
    };

    store.context_index().index_entity(collection, &entity);
    Ok(())
}

/// The rows as an `INSERT` stored them, for its answer. Read them while their
/// keys are locked: no `UPDATE` or `DELETE` reaches them before that ends.
fn rows_as_stored(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    ids: &[crate::storage::EntityId],
) -> Vec<CreateEntityOutput> {
    ids.iter()
        .map(|&id| CreateEntityOutput {
            id,
            entity: store.get(collection, id),
        })
        .collect()
}

/// Where a test lets another client change rows that are stored and unlocked,
/// but not yet answered.
#[inline]
fn rows_are_unlocked() {
    #[cfg(test)]
    if let Some(pause) = crate::runtime::ROWS_UNLOCKED.take() {
        pause();
    }
}

pub(crate) fn ensure_insert_entity_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    entity: &crate::storage::UnifiedEntity,
) -> RedDBResult<()> {
    if crate::runtime::rls_injection::entity_passes_rls_action(
        runtime,
        collection,
        reddb_rql::ast::PolicyAction::Insert,
        entity,
    )? {
        Ok(())
    } else {
        Err(crate::RedDBError::Query(format!(
            "insert into collection '{collection}' denied by row-level security"
        )))
    }
}

/// [`ensure_insert_entity_rls`] for a vector and its metadata.
fn ensure_insert_vector_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    vector: &crate::storage::UnifiedEntity,
    metadata: &[(String, crate::storage::unified::MetadataValue)],
) -> RedDBResult<()> {
    let metadata = crate::storage::Metadata::with_fields(metadata.iter().cloned().collect());
    if crate::runtime::rls_injection::vector_passes_rls(
        runtime,
        collection,
        reddb_rql::ast::PolicyAction::Insert,
        vector,
        &metadata,
    )? {
        return Ok(());
    }
    Err(crate::RedDBError::Query(format!(
        "insert into collection '{collection}' denied by row-level security"
    )))
}

/// [`ensure_insert_entity_rls`] for a node, before it is stored.
pub(crate) fn ensure_insert_node_rls(
    runtime: &RedDBRuntime,
    input: &CreateNodeInput,
) -> RedDBResult<()> {
    if !runtime.is_rls_enabled(&input.collection) {
        return Ok(());
    }
    let node_type = input
        .node_type
        .clone()
        .unwrap_or_else(|| input.label.clone());
    let candidate = crate::storage::UnifiedEntity::new(
        crate::storage::EntityId::new(0),
        crate::storage::EntityKind::GraphNode(Box::new(crate::storage::unified::GraphNodeKind {
            label: input.label.clone(),
            node_type,
        })),
        crate::storage::EntityData::Node(Box::new(crate::storage::NodeData::with_properties(
            input.properties.iter().cloned().collect(),
        ))),
    );
    ensure_insert_entity_rls(runtime, &input.collection, &candidate)
}

/// The property that names the tenant of a node, with its value. An edge that
/// comes with the node belongs to the same tenant.
fn tenant_field(
    runtime: &RedDBRuntime,
    collection: &str,
    properties: &[(String, Value)],
) -> RedDBResult<Option<(String, Value)>> {
    use crate::runtime::impl_dml_support::{dotted_tenant_text, merge_dotted_tenant};
    let Some(column) = runtime.tenant_column(collection) else {
        return Ok(None);
    };
    let (root, tail) = match column.split_once('.') {
        Some((root, tail)) => (root, Some(tail)),
        None => (column.as_str(), None),
    };
    let Some((name, value)) = properties
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(root))
    else {
        return Ok(None);
    };
    let Some(tail) = tail else {
        return Ok(Some((name.clone(), value.clone())));
    };
    // Only the tenant, not what else this property holds.
    let Some(tenant) = dotted_tenant_text(value, tail)? else {
        return Ok(None);
    };
    let value = merge_dotted_tenant(Value::Null, tail, &tenant)?;
    Ok(Some((name.clone(), value)))
}

/// [`ensure_insert_entity_rls`] for an edge, before it is stored.
pub(crate) fn ensure_insert_edge_rls(
    runtime: &RedDBRuntime,
    input: &CreateEdgeInput,
) -> RedDBResult<()> {
    if !runtime.is_rls_enabled(&input.collection) {
        return Ok(());
    }
    let weight = input.weight.unwrap_or(1.0);
    let candidate = crate::storage::UnifiedEntity::new(
        crate::storage::EntityId::new(0),
        crate::storage::EntityKind::GraphEdge(Box::new(crate::storage::unified::GraphEdgeKind {
            label: input.label.clone(),
            from_node: input.from.raw().to_string(),
            to_node: input.to.raw().to_string(),
            weight: (weight * 1000.0) as u32,
        })),
        crate::storage::EntityData::Edge(Box::new(crate::storage::EdgeData::with_properties(
            weight,
            input.properties.iter().cloned().collect(),
        ))),
    );
    ensure_insert_entity_rls(runtime, &input.collection, &candidate)
}

/// Pull `(name, value)` pairs for every indexable field on an entity.
/// Returns empty if field names are not recoverable here, so secondary-index
/// maintenance has nothing to act on. Used by the delete + update paths.
pub(crate) fn entity_row_fields_snapshot(
    entity: &crate::storage::UnifiedEntity,
) -> Vec<(String, Value)> {
    let mut fields = match &entity.data {
        crate::storage::EntityData::Row(row) => {
            if let Some(named) = &row.named {
                named.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
            } else if let Some(schema) = &row.schema {
                schema
                    .iter()
                    .zip(row.columns.iter())
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect()
            } else {
                Vec::new()
            }
        }
        crate::storage::EntityData::Node(node) => node
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        crate::storage::EntityData::Edge(edge) => edge
            .properties
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        _ => Vec::new(),
    };
    expand_binary_document_body_snapshot(&mut fields);
    fields
}

fn expand_binary_document_body_snapshot(fields: &mut Vec<(String, Value)>) {
    let Some(body_idx) = fields.iter().position(|(name, _)| name == "body") else {
        return;
    };
    let Value::Json(bytes) = &fields[body_idx].1 else {
        return;
    };
    let body_fields = crate::document_body::body_fields(bytes);
    if let Some(body_json) = crate::document_body::decode_container_to_json(bytes) {
        if let Ok(json_bytes) = crate::json::to_vec(&body_json) {
            fields[body_idx].1 = Value::Json(json_bytes);
        }
    }
    let Some(body_fields) = body_fields else {
        return;
    };
    for (name, value) in body_fields {
        if fields.iter().all(|(existing, _)| existing != &name) {
            fields.push((name, value));
        }
    }
}

fn set_row_field(row: &mut crate::storage::unified::entity::RowData, name: &str, value: Value) {
    if let Some(named) = row.named.as_mut() {
        named.insert(name.to_string(), value);
        return;
    }

    if let Some(schema) = row.schema.as_ref() {
        if let Some(index) = schema.iter().position(|column| column == name) {
            if let Some(slot) = row.columns.get_mut(index) {
                *slot = value;
                return;
            }
        }

        let mut named = HashMap::with_capacity(schema.len().saturating_add(1));
        for (column, current) in schema.iter().zip(row.columns.iter()) {
            named.insert(column.clone(), current.clone());
        }
        named.insert(name.to_string(), value);
        row.named = Some(Box::new(named));
        return;
    }

    let mut named = HashMap::with_capacity(1);
    named.insert(name.to_string(), value);
    row.named = Some(Box::new(named));
}

fn collect_row_fields(row: &crate::storage::unified::entity::RowData) -> Vec<(String, Value)> {
    if let Some(named) = row.named.as_ref() {
        named
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    } else if let Some(schema) = row.schema.as_ref() {
        schema
            .iter()
            .cloned()
            .zip(row.columns.iter().cloned())
            .collect()
    } else {
        Vec::new()
    }
}

fn apply_row_field_assignments_raw<I>(
    row: &mut crate::storage::unified::entity::RowData,
    field_assignments: I,
) where
    I: IntoIterator<Item = (String, Value)>,
{
    for (column, value) in field_assignments {
        set_row_field(row, &column, value);
    }
}

fn apply_row_field_assignments_incremental<I>(
    collection: &str,
    row: &mut crate::storage::unified::entity::RowData,
    field_assignments: I,
    row_contract_plan: Option<&RowUpdateContractPlan>,
) -> RedDBResult<()>
where
    I: IntoIterator<Item = (String, Value)>,
{
    for (column, value) in field_assignments {
        let value = normalize_row_update_assignment_with_plan(
            collection,
            &column,
            value,
            row_contract_plan,
        )?;

        set_row_field(row, &column, value);
    }

    Ok(())
}

fn dedupe_modified_columns(mut modified_columns: Vec<String>) -> Vec<String> {
    if modified_columns.is_empty() {
        return modified_columns;
    }

    let mut unique = Vec::with_capacity(modified_columns.len());
    for column in modified_columns.drain(..) {
        if !unique
            .iter()
            .any(|existing: &String| existing.eq_ignore_ascii_case(&column))
        {
            unique.push(column);
        }
    }
    unique
}

fn reject_document_array_position_path(path: &[String]) -> RedDBResult<()> {
    if path.iter().any(|segment| segment.parse::<usize>().is_ok()) {
        return Err(crate::RedDBError::Query(
            "array positional document patch paths are unsupported; replace the array or full document body instead"
                .to_string(),
        ));
    }
    Ok(())
}

/// Reject a document body `set` whose path would traverse *through* an existing
/// non-object value (e.g. `SET a.b = …` where `a` is already a scalar). This
/// mirrors the HTTP JSON-patch contract: intermediate objects are created only
/// where a slot is absent, never by silently clobbering a scalar. `body` is the
/// pre-merge document body.
fn reject_document_patch_path_through_scalar(body: &JsonValue, path: &[String]) -> RedDBResult<()> {
    if path.len() < 2 {
        return Ok(());
    }
    let scalar_error = |prefix: &str| {
        crate::RedDBError::Query(format!(
            "cannot set nested path '{}': '{}' is not an object; setting a path through a non-object value is unsupported — replace that value or the full document body instead",
            path.join("."),
            prefix
        ))
    };
    let mut current = body;
    // Walk the parent path (every segment but the leaf). Each container we index
    // into must be an object; an absent slot is fine (the merge creates it).
    for (idx, segment) in path[..path.len() - 1].iter().enumerate() {
        let JsonValue::Object(map) = current else {
            return Err(scalar_error(&path[..idx].join(".")));
        };
        match map.get(segment) {
            Some(next) => current = next,
            None => return Ok(()),
        }
    }
    // `current` is now the leaf's parent container; it must be an object.
    if !matches!(current, JsonValue::Object(_)) {
        return Err(scalar_error(&path[..path.len() - 1].join(".")));
    }
    Ok(())
}

/// Apply document body `set`/`unset` operations, enforcing the shared document
/// patch contract first: array-positional paths and paths that traverse through
/// a scalar are rejected with clear errors before any mutation touches `body`.
/// Used by both the SQL nested-`SET` executor and the HTTP JSON-patch operation
/// path so the two surfaces stay consistent (ADR 0067).
fn apply_document_body_patch_operations(
    body: &mut JsonValue,
    operations: &[PatchEntityOperation],
) -> RedDBResult<()> {
    for op in operations {
        reject_document_array_position_path(&op.path)?;
        if matches!(op.op, PatchEntityOperationType::Set) {
            reject_document_patch_path_through_scalar(body, &op.path)?;
        }
    }
    apply_patch_operations_to_json(body, operations).map_err(crate::RedDBError::Query)
}

fn document_body_from_row(
    row: &crate::storage::unified::entity::RowData,
) -> RedDBResult<JsonValue> {
    match row.get_field("body") {
        Some(Value::Json(bytes)) => {
            // The stored body may be the native binary container (PRD-1398) or
            // plain JSON; decode either form back to JSON.
            if let Some(body) = crate::document_body::decode_container_to_json(bytes) {
                Ok(body)
            } else {
                crate::json::from_slice(bytes).map_err(|err| {
                    crate::RedDBError::Query(format!("failed to decode document body: {err}"))
                })
            }
        }
        Some(_) => Err(crate::RedDBError::Query(
            "document body field must contain JSON".to_string(),
        )),
        None => Ok(JsonValue::Object(Default::default())),
    }
}

fn document_body_from_assignment(value: &Value) -> RedDBResult<JsonValue> {
    match value {
        Value::Json(bytes) | Value::Blob(bytes) => crate::json::from_slice(bytes)
            .map_err(|err| crate::RedDBError::Query(format!("invalid JSON body: {err}"))),
        Value::Text(text) => crate::json::from_str(text.as_ref())
            .map_err(|err| crate::RedDBError::Query(format!("invalid JSON body: {err}"))),
        Value::Integer(value) => crate::json::from_str(&value.to_string())
            .map_err(|err| crate::RedDBError::Query(format!("invalid JSON body: {err}"))),
        Value::UnsignedInteger(value) => crate::json::from_str(&value.to_string())
            .map_err(|err| crate::RedDBError::Query(format!("invalid JSON body: {err}"))),
        Value::Float(value) => crate::json::from_str(&value.to_string())
            .map_err(|err| crate::RedDBError::Query(format!("invalid JSON body: {err}"))),
        other => Err(crate::RedDBError::Query(format!(
            "column 'body' expected JSON body, got {other:?}"
        ))),
    }
}

fn document_body_set_operation(column: &str, value: Value) -> PatchEntityOperation {
    // `body.x` is the field `x` of the document. `body` alone, which replaces
    // the document, doesn't get here.
    let field = column.strip_prefix("body.").unwrap_or(column);
    PatchEntityOperation {
        op: PatchEntityOperationType::Set,
        path: field.split('.').map(str::to_string).collect(),
        value: Some(value.to_json()),
    }
}

fn replace_document_fields_body(
    fields: &mut HashMap<String, Value>,
    body: JsonValue,
    binary: bool,
    modified_columns: &mut Vec<String>,
) -> RedDBResult<()> {
    modified_columns.push("body".to_string());

    let old_keys: Vec<String> = fields
        .keys()
        .filter(|key| key.as_str() != "body")
        .cloned()
        .collect();
    for key in old_keys {
        fields.remove(&key);
        modified_columns.push(key);
    }

    let body_bytes = crate::document_body::serialize_document_body(&body, binary)?;
    fields.insert("body".to_string(), Value::Json(body_bytes));

    Ok(())
}

fn ensure_no_reserved_document_body_fields(body: &JsonValue, collection: &str) -> RedDBResult<()> {
    if let JsonValue::Object(map) = body {
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            map.keys().map(String::as_str),
            &format!("document '{collection}'"),
        )?;
    }
    Ok(())
}

fn replace_document_row_body(
    row: &mut crate::storage::unified::entity::RowData,
    body: JsonValue,
    collection: &str,
    binary: bool,
    modified_columns: &mut Vec<String>,
) -> RedDBResult<()> {
    ensure_no_reserved_document_body_fields(&body, collection)?;
    let fields = row.named.get_or_insert_with(Default::default);
    replace_document_fields_body(fields, body, binary, modified_columns)?;

    // Full body replacement rebuilds the document from the canonical `body`.
    // Stale positional/schema values would otherwise leak back through JSON
    // presentation even after the named map was pruned.
    row.columns.clear();
    row.schema = None;
    Ok(())
}

fn apply_document_json_merge_patch(body: &mut JsonValue, patch: &JsonValue) -> RedDBResult<()> {
    if !matches!(patch, JsonValue::Object(_)) {
        *body = patch.clone();
        return Ok(());
    }

    if matches!(patch, JsonValue::Object(object) if object.is_empty()) {
        if !matches!(body, JsonValue::Object(_)) {
            *body = JsonValue::Object(Default::default());
        }
        return Ok(());
    }

    let mut operations = Vec::new();
    collect_document_json_merge_patch_operations(body, Vec::new(), patch, &mut operations);
    apply_patch_operations_to_json(body, &operations).map_err(crate::RedDBError::Query)
}

fn collect_document_json_merge_patch_operations(
    target: &JsonValue,
    path: Vec<String>,
    patch: &JsonValue,
    operations: &mut Vec<PatchEntityOperation>,
) {
    let JsonValue::Object(patch_object) = patch else {
        operations.push(PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path,
            value: Some(patch.clone()),
        });
        return;
    };

    for (key, value) in patch_object {
        let mut child_path = path.clone();
        child_path.push(key.clone());
        match value {
            JsonValue::Null => operations.push(PatchEntityOperation {
                op: PatchEntityOperationType::Unset,
                path: child_path,
                value: None,
            }),
            JsonValue::Object(object) if object.is_empty() => {
                let child_target = match target {
                    JsonValue::Object(target_object) => target_object.get(key),
                    _ => None,
                };
                if !matches!(child_target, Some(JsonValue::Object(_))) {
                    operations.push(PatchEntityOperation {
                        op: PatchEntityOperationType::Set,
                        path: child_path,
                        value: Some(JsonValue::Object(Default::default())),
                    });
                }
            }
            JsonValue::Object(_) => {
                let child_target = match target {
                    JsonValue::Object(target_object) => target_object.get(key),
                    _ => None,
                }
                .unwrap_or(&JsonValue::Null);
                collect_document_json_merge_patch_operations(
                    child_target,
                    child_path,
                    value,
                    operations,
                );
            }
            _ => operations.push(PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: child_path,
                value: Some(value.clone()),
            }),
        }
    }
}

/// A row of a table, a document or a key: what an `UPDATE` gives a new version
/// and a `DELETE` marks as deleted.
fn is_table_row(entity: &crate::storage::UnifiedEntity) -> bool {
    matches!(entity.kind, crate::storage::EntityKind::TableRow { .. })
        && matches!(entity.data, crate::storage::EntityData::Row(_))
}

impl RedDBRuntime {
    pub(crate) fn apply_loaded_patch_entity_core(
        &self,
        collection: String,
        mut entity: crate::storage::UnifiedEntity,
        payload: JsonValue,
        operations: Vec<PatchEntityOperation>,
    ) -> RedDBResult<AppliedEntityMutation> {
        let id = entity.id;
        let closes = Some(crate::storage::transaction::snapshot::ClosedVersion {
            id,
            row: Some(entity.logical_id()),
        });
        let epoch = self.vcs_writer_epoch(&collection)?;
        let previous_xmax = epoch.map_or(entity.xmax, |epoch| entity.branch_xmax(epoch));
        let operations = normalize_ttl_patch_operations(operations)?;
        // Snapshot pre-patch row fields for the secondary-index hook —
        // empty for non-row entities, which is the desired no-op.
        let pre_mutation_fields = entity_row_fields_snapshot(&entity);

        // A row gets a new version, like by an UPDATE: an older transaction
        // still reads the old one, and a ROLLBACK brings it back. The others
        // keep their history for VCS and transactional graph contracts.
        let patch_versions = is_table_row(&entity)
            || epoch.is_some()
            || self.needs_constraint_publication(&collection);
        let mut replaced_entity = patch_versions.then(|| entity.clone());

        let db = self.db();
        let store = db.store();
        if store.get_collection(&collection).is_none() {
            return Err(crate::RedDBError::NotFound(format!(
                "collection not found: {collection}"
            )));
        }

        let mut patch_metadata: Option<crate::storage::unified::Metadata> = None;
        let mut metadata_changed = false;
        let mut modified_columns: Vec<String> = Vec::new();
        let mut context_index_dirty = false;
        let mut graph_node_type: Option<String> = None;
        let mut graph_edge_weight: Option<f32> = None;
        // The names in a document that set its lifetime. The others are fields.
        let mut document_orders = None;

        let row_contract_timestamps = db
            .collection_contract(&collection)
            .map(|c| c.timestamps_enabled)
            .unwrap_or(false);

        match &mut entity.data {
            crate::storage::EntityData::Row(row) => {
                // PATCH mutates a named map. A recovered row may instead own
                // its values under a shared schema; move those values into
                // the map before applying only the requested field changes.
                if row.named.is_none() {
                    if let Some(schema) = row.schema.as_ref() {
                        let fields: HashMap<String, Value> = if schema.len() == row.columns.len() {
                            schema
                                .iter()
                                .cloned()
                                .zip(std::mem::take(&mut row.columns))
                                .collect()
                        } else {
                            collect_row_fields(row).into_iter().collect()
                        };
                        row.named = Some(Box::new(fields));
                    }
                }
                let is_document_collection = db
                    .collection_contract(&collection)
                    .map(|contract| {
                        contract.declared_model == crate::catalog::CollectionModel::Document
                    })
                    .unwrap_or(false);
                let binary_body = self.binary_document_body_enabled();
                let mut field_ops = Vec::new();
                let mut metadata_ops = Vec::new();
                let mut document_body_ops = Vec::new();
                let mut document_body_replace: Option<JsonValue> = None;
                let has_patch_operations = !operations.is_empty();
                // Beside `operations` a document takes no fields either.
                if !is_document_collection || has_patch_operations {
                    check_patch_of_a_row(&payload)?;
                }

                for mut op in operations {
                    // `/fields/body` is the document, as `/body` is.
                    if is_document_collection
                        && matches!(
                            op.path.first().map(String::as_str),
                            Some("fields" | "named")
                        )
                        && op.path.get(1).is_some_and(|name| name == "body")
                    {
                        op.path.remove(0);
                    }
                    let Some(root) = op.path.first().map(String::as_str) else {
                        return Err(crate::RedDBError::Query(
                            "patch path cannot be empty".to_string(),
                        ));
                    };

                    match root {
                        "body" if is_document_collection => {
                            if op.path.len() == 1 {
                                match op.op {
                                    PatchEntityOperationType::Set
                                    | PatchEntityOperationType::Replace => {
                                        let Some(value) = op.value.take() else {
                                            return Err(crate::RedDBError::Query(
                                                "document body replacement requires a value"
                                                    .to_string(),
                                            ));
                                        };
                                        document_body_replace = Some(value);
                                    }
                                    PatchEntityOperationType::Unset => {
                                        return Err(crate::RedDBError::Query(
                                            "document body cannot be unset; replace it instead"
                                                .to_string(),
                                        ));
                                    }
                                }
                                continue;
                            }
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "document body patch paths require a nested key; use payload.body for full replacement"
                                        .to_string(),
                                ));
                            }
                            op.path.remove(0);
                            reject_document_array_position_path(&op.path)?;
                            document_body_ops.push(op);
                        }
                        "fields" | "named" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'fields' requires a nested key".to_string(),
                                ));
                            }
                            if row_contract_timestamps {
                                let leaf = op.path.get(1).map(String::as_str);
                                if matches!(leaf, Some("created_at") | Some("updated_at")) {
                                    return Err(crate::RedDBError::Query(format!(
                                        "collection '{}' manages '{}' automatically — do not set it in UPDATE",
                                        collection,
                                        leaf.unwrap_or("")
                                    )));
                                }
                            }
                            op.path.remove(0);
                            field_ops.push(op);
                        }
                        "metadata" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'metadata' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            metadata_ops.push(op);
                        }
                        _ => {
                            return Err(crate::RedDBError::Query(format!(
                                "unsupported patch target '{root}' for table rows. Use fields/*, metadata/*, or weight"
                            )));
                        }
                    }
                }

                if document_body_replace.is_some() || !document_body_ops.is_empty() {
                    context_index_dirty = true;
                    let mut body = match document_body_replace {
                        Some(body) => body,
                        None => document_body_from_row(row)?,
                    };
                    apply_document_body_patch_operations(&mut body, &document_body_ops)?;
                    replace_document_row_body(
                        row,
                        body,
                        &collection,
                        binary_body,
                        &mut modified_columns,
                    )?;
                }

                if is_document_collection && !has_patch_operations {
                    let mut body = document_body_from_row(row)?;
                    let previous_body = body.clone();
                    let orders = lifetime_orders(&payload, &body);
                    apply_document_json_merge_patch(
                        &mut body,
                        &document_fields(&payload, &orders),
                    )?;
                    document_orders = Some(orders);
                    if body != previous_body {
                        context_index_dirty = true;
                        replace_document_row_body(
                            row,
                            body,
                            &collection,
                            binary_body,
                            &mut modified_columns,
                        )?;
                    }
                }

                if !field_ops.is_empty() {
                    context_index_dirty = true;
                    if is_document_collection {
                        // Document fields are projections of the canonical
                        // `body` JSON. Apply the assignment to the body so the
                        // stored document remains single-source.
                        let mut body = document_body_from_row(row)?;
                        apply_patch_operations_to_json(&mut body, &field_ops)
                            .map_err(crate::RedDBError::Query)?;
                        replace_document_row_body(
                            row,
                            body,
                            &collection,
                            binary_body,
                            &mut modified_columns,
                        )?;
                    } else {
                        let named = row.named.get_or_insert_with(Default::default);
                        for op in &field_ops {
                            if let Some(col) = op.path.first() {
                                modified_columns.push(col.clone());
                            }
                        }
                        apply_patch_operations_to_storage_map(named, &field_ops)?;
                    }
                }

                if let Some(fields) = payload
                    .get("fields")
                    .and_then(crate::json::Value::as_object)
                {
                    if row_contract_timestamps {
                        for key in fields.keys() {
                            if key == "created_at" || key == "updated_at" {
                                return Err(crate::RedDBError::Query(format!(
                                    "collection '{}' manages '{}' automatically — do not set it in UPDATE",
                                    collection, key
                                )));
                            }
                        }
                    }
                    context_index_dirty = true;
                    if is_document_collection {
                        // Mirror the `field_ops` path above: keep the canonical
                        // `body` JSON as the single stored representation.
                        let mut body = document_body_from_row(row)?;
                        // `body` is the document, as in `{"body": {...}}`.
                        if let Some(patch) = fields.get("body") {
                            if !matches!(patch, JsonValue::Object(_)) {
                                return Err(crate::RedDBError::Query(
                                    "field 'body' of a document must be an object".to_string(),
                                ));
                            }
                            apply_document_json_merge_patch(&mut body, patch)?;
                        }
                        if let JsonValue::Object(map) = &mut body {
                            for (key, value) in fields.iter().filter(|(key, _)| *key != "body") {
                                map.insert(key.clone(), value.clone());
                            }
                        }
                        replace_document_row_body(
                            row,
                            body,
                            &collection,
                            binary_body,
                            &mut modified_columns,
                        )?;
                    } else {
                        let named = row.named.get_or_insert_with(Default::default);
                        for (key, value) in fields {
                            modified_columns.push(key.clone());
                            named.insert(key.clone(), json_to_storage_value(value)?);
                        }
                    }
                }

                if !metadata_ops.is_empty() {
                    ensure_non_tree_reserved_metadata_patch_paths(&metadata_ops)?;
                    let metadata = patch_metadata.get_or_insert_with(|| {
                        store.get_metadata(&collection, id).unwrap_or_default()
                    });
                    let mut metadata_json = metadata_to_json(metadata);
                    apply_patch_operations_to_json(&mut metadata_json, &metadata_ops)
                        .map_err(crate::RedDBError::Query)?;
                    *metadata = metadata_from_json(&metadata_json)?;
                    metadata_changed = true;
                }

                if !modified_columns.is_empty() || row_contract_timestamps {
                    let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
                    let current_fields = if let Some(named) = row.named.take() {
                        named.into_iter().collect::<Vec<_>>()
                    } else if let Some(schema) = row.schema.as_ref() {
                        schema
                            .iter()
                            .cloned()
                            .zip(row.columns.iter().cloned())
                            .collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                    let normalized_fields = contract.normalize_update_fields(current_fields)?;
                    if let Some(schema) = db.collection_contract_arc(&collection) {
                        for column in schema
                            .declared_columns
                            .iter()
                            .filter(|column| column.generated.is_some())
                        {
                            modified_columns.push(column.name.clone());
                            context_index_dirty = true;
                        }
                    }
                    if row_contract_timestamps {
                        modified_columns.push("updated_at".to_string());
                        context_index_dirty = true;
                    }
                    if contract.requires_uniqueness_check(&modified_columns) {
                        contract.enforce_updated_row_uniqueness(
                            &normalized_fields,
                            (!pre_mutation_fields.is_empty())
                                .then_some(pre_mutation_fields.as_slice()),
                            Some(id),
                        )?;
                    }
                    if self
                        .index_store_ref()
                        .touches_unique_index(&collection, &modified_columns)
                    {
                        self.enforce_unique_updates(
                            &collection,
                            &[(id, normalized_fields.clone())],
                        )?;
                    }
                    row.named = Some(Box::new(normalized_fields.into_iter().collect()));
                }
            }
            crate::storage::EntityData::Node(node) => {
                check_patch_of_a_row(&payload)?;
                let mut field_ops = Vec::new();
                let mut metadata_ops = Vec::new();
                let mut node_type_ops = Vec::new();

                for mut op in operations {
                    let Some(root) = op.path.first().map(String::as_str) else {
                        return Err(crate::RedDBError::Query(
                            "patch path cannot be empty".to_string(),
                        ));
                    };

                    match root {
                        "fields" | "properties" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'fields' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            field_ops.push(op);
                        }
                        "metadata" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'metadata' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            metadata_ops.push(op);
                        }
                        "node_type" => {
                            if op.path.len() != 1 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'node_type' does not allow nested keys".to_string(),
                                ));
                            }
                            op.path.clear();
                            node_type_ops.push(op);
                        }
                        _ => {
                            return Err(crate::RedDBError::Query(format!(
                                "unsupported patch target '{root}' for graph nodes. Use fields/*, properties/*, node_type, or metadata/*"
                            )));
                        }
                    }
                }

                for op in node_type_ops {
                    context_index_dirty = true;
                    let value = op.value.ok_or_else(|| {
                        crate::RedDBError::Query("node_type operations require a value".to_string())
                    })?;

                    match op.op {
                        PatchEntityOperationType::Unset => {
                            return Err(crate::RedDBError::Query(
                                "node_type cannot be unset through patch operations".to_string(),
                            ));
                        }
                        PatchEntityOperationType::Set | PatchEntityOperationType::Replace => {
                            let Some(node_type) = value.as_str() else {
                                return Err(crate::RedDBError::Query(
                                    "node_type operation requires a text value".to_string(),
                                ));
                            };
                            graph_node_type = Some(node_type.to_string());
                            modified_columns.push("node_type".to_string());
                        }
                    }
                }

                if !field_ops.is_empty() {
                    context_index_dirty = true;
                    apply_patch_operations_to_storage_map(&mut node.properties, &field_ops)?;
                }

                if let Some(fields) = payload
                    .get("fields")
                    .and_then(crate::json::Value::as_object)
                {
                    context_index_dirty = true;
                    for (key, value) in fields {
                        node.properties
                            .insert(key.clone(), json_to_storage_value(value)?);
                    }
                }

                if !metadata_ops.is_empty() {
                    ensure_non_tree_reserved_metadata_patch_paths(&metadata_ops)?;
                    let metadata = patch_metadata.get_or_insert_with(|| {
                        store.get_metadata(&collection, id).unwrap_or_default()
                    });
                    let mut metadata_json = metadata_to_json(metadata);
                    apply_patch_operations_to_json(&mut metadata_json, &metadata_ops)
                        .map_err(crate::RedDBError::Query)?;
                    *metadata = metadata_from_json(&metadata_json)?;
                    metadata_changed = true;
                }
            }
            crate::storage::EntityData::Edge(edge) => {
                check_patch_of_a_row(&payload)?;
                let mut field_ops = Vec::new();
                let mut metadata_ops = Vec::new();
                let mut weight_ops = Vec::new();

                for mut op in operations {
                    let Some(root) = op.path.first().map(String::as_str) else {
                        return Err(crate::RedDBError::Query(
                            "patch path cannot be empty".to_string(),
                        ));
                    };

                    match root {
                        "fields" | "properties" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'fields' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            field_ops.push(op);
                        }
                        "weight" => {
                            if op.path.len() != 1 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'weight' does not allow nested keys".to_string(),
                                ));
                            }
                            op.path.clear();
                            weight_ops.push(op);
                        }
                        "metadata" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'metadata' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            metadata_ops.push(op);
                        }
                        _ => {
                            return Err(crate::RedDBError::Query(format!(
                                "unsupported patch target '{root}' for graph edges. Use fields/*, weight, metadata/*"
                            )));
                        }
                    }
                }

                if !field_ops.is_empty() {
                    context_index_dirty = true;
                    apply_patch_operations_to_storage_map(&mut edge.properties, &field_ops)?;
                }

                for op in weight_ops {
                    context_index_dirty = true;
                    let value = op.value.ok_or_else(|| {
                        crate::RedDBError::Query("weight operations require a value".to_string())
                    })?;

                    match op.op {
                        PatchEntityOperationType::Unset => {
                            return Err(crate::RedDBError::Query(
                                "weight cannot be unset through patch operations".to_string(),
                            ));
                        }
                        PatchEntityOperationType::Set | PatchEntityOperationType::Replace => {
                            let Some(weight) = value.as_f64() else {
                                return Err(crate::RedDBError::Query(
                                    "weight operation requires a numeric value".to_string(),
                                ));
                            };
                            graph_edge_weight = Some(weight as f32);
                            edge.weight = weight as f32;
                            modified_columns.push("weight".to_string());
                        }
                    }
                }

                if let Some(fields) = payload
                    .get("fields")
                    .and_then(crate::json::Value::as_object)
                {
                    context_index_dirty = true;
                    for (key, value) in fields {
                        edge.properties
                            .insert(key.clone(), json_to_storage_value(value)?);
                    }
                }

                if !metadata_ops.is_empty() {
                    ensure_non_tree_reserved_metadata_patch_paths(&metadata_ops)?;
                    let metadata = patch_metadata.get_or_insert_with(|| {
                        store.get_metadata(&collection, id).unwrap_or_default()
                    });
                    let mut metadata_json = metadata_to_json(metadata);
                    apply_patch_operations_to_json(&mut metadata_json, &metadata_ops)
                        .map_err(crate::RedDBError::Query)?;
                    *metadata = metadata_from_json(&metadata_json)?;
                    metadata_changed = true;
                }
            }
            crate::storage::EntityData::Vector(vector) => {
                check_patch_of_a_row(&payload)?;
                let mut field_ops = Vec::new();
                let mut metadata_ops = Vec::new();

                for mut op in operations {
                    let Some(root) = op.path.first().map(String::as_str) else {
                        return Err(crate::RedDBError::Query(
                            "patch path cannot be empty".to_string(),
                        ));
                    };

                    match root {
                        "fields" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'fields' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            let Some(target) = op.path.first().map(String::as_str) else {
                                return Err(crate::RedDBError::Query(
                                    "patch path requires a target under fields".to_string(),
                                ));
                            };
                            if !matches!(target, "dense" | "content" | "sparse") {
                                return Err(crate::RedDBError::Query(format!(
                                    "unsupported vector patch target '{target}'"
                                )));
                            }
                            field_ops.push(op);
                        }
                        "metadata" => {
                            if op.path.len() < 2 {
                                return Err(crate::RedDBError::Query(
                                    "patch path 'metadata' requires a nested key".to_string(),
                                ));
                            }
                            op.path.remove(0);
                            metadata_ops.push(op);
                        }
                        _ => {
                            return Err(crate::RedDBError::Query(format!(
                                "unsupported patch target '{root}' for vectors. Use fields/* or metadata/*"
                            )));
                        }
                    }
                }

                if !field_ops.is_empty() {
                    context_index_dirty = true;
                    apply_patch_operations_to_vector_fields(vector, &field_ops)?;
                }

                if let Some(fields) = payload
                    .get("fields")
                    .and_then(crate::json::Value::as_object)
                {
                    context_index_dirty = true;
                    if let Some(name) = fields
                        .keys()
                        .find(|name| !matches!(name.as_str(), "content" | "dense"))
                    {
                        return Err(crate::RedDBError::Query(format!(
                            "unknown field '{name}' of a vector: 'fields' can have 'content' and 'dense'"
                        )));
                    }
                    if let Some(content) = fields.get("content") {
                        let Some(content) = content.as_str() else {
                            return Err(crate::RedDBError::Query(
                                "field 'content' must be a text".to_string(),
                            ));
                        };
                        vector.content = Some(content.to_string());
                    }
                    if let Some(dense) = fields.get("dense") {
                        vector.dense = dense
                            .as_array()
                            .ok_or_else(|| {
                                crate::RedDBError::Query(
                                    "field 'dense' must be an array".to_string(),
                                )
                            })?
                            .iter()
                            .map(|value| {
                                value.as_f64().map(|value| value as f32).ok_or_else(|| {
                                    crate::RedDBError::Query(
                                        "field 'dense' must contain only numbers".to_string(),
                                    )
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                    }
                }

                if !metadata_ops.is_empty() {
                    ensure_non_tree_reserved_metadata_patch_paths(&metadata_ops)?;
                    let metadata = patch_metadata.get_or_insert_with(|| {
                        store.get_metadata(&collection, id).unwrap_or_default()
                    });
                    let mut metadata_json = metadata_to_json(metadata);
                    apply_patch_operations_to_json(&mut metadata_json, &metadata_ops)
                        .map_err(crate::RedDBError::Query)?;
                    *metadata = metadata_from_json(&metadata_json)?;
                    metadata_changed = true;
                }
            }
            crate::storage::EntityData::TimeSeries(_)
            | crate::storage::EntityData::QueueMessage(_) => {
                return Err(crate::RedDBError::Query(
                    "patch operations are not supported for TimeSeries or QueueMessage entities"
                        .to_string(),
                ));
            }
        }

        if let Some(node_type) = graph_node_type {
            if let crate::storage::EntityKind::GraphNode(node) = &mut entity.kind {
                node.node_type = node_type;
            }
        }
        if let Some(weight) = graph_edge_weight {
            if let crate::storage::EntityKind::GraphEdge(edge) = &mut entity.kind {
                edge.weight = (weight * 1000.0) as u32;
            }
        }

        if let Some(metadata) = payload
            .get("metadata")
            .and_then(crate::json::Value::as_object)
        {
            let patch_metadata = patch_metadata
                .get_or_insert_with(|| store.get_metadata(&collection, id).unwrap_or_default());
            for (key, value) in metadata {
                ensure_non_tree_reserved_metadata_key(key)?;
                patch_metadata.set(key.clone(), json_to_metadata_value(value)?);
            }
            metadata_changed = true;
        }

        let lifetime = match &document_orders {
            Some(orders) => parse_lifetime_orders(&payload, orders).map_err(no_lifetime)?,
            None => parse_top_level_ttl_metadata_entries(&payload)?,
        };
        for (key, value) in lifetime {
            let patch_metadata = patch_metadata
                .get_or_insert_with(|| store.get_metadata(&collection, id).unwrap_or_default());
            if matches!(value, crate::storage::unified::MetadataValue::Null) {
                patch_metadata.remove(&key);
            } else {
                patch_metadata.set(key, value);
            }
            metadata_changed = true;
        }

        entity.field_bloom =
            crate::storage::unified::entity::compute_entity_field_bloom(&entity.data);
        entity.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        // Versioned PATCH: re-stamp the merged post-image as a fresh
        // physical version keyed on the same logical_id, and close the
        // prior version's xmax at the same xid. `install_versioned_*`
        // in persist installs the new row and tombstones the old one;
        // `record_pending_versioned_update` arms first-committer-wins.
        let current_xid = if patch_versions {
            self.write_xid_closing(&collection, closes)
        } else {
            self.write_xid(&collection)
        };
        let autocommit_update = (patch_versions && current_xid.is_none()).then(|| {
            crate::application::entity::AutocommitUpdate::new(
                self.snapshot_manager(),
                &collection,
                closes,
            )
        });
        let versioned_update_xid = if patch_versions {
            current_xid.or_else(|| autocommit_update.as_ref().map(|update| update.xid))
        } else {
            None
        };
        if let Some(xid) = versioned_update_xid {
            let logical_id = entity.logical_id();
            entity.id = store.next_entity_id();
            entity.set_logical_id(logical_id);
            entity.set_xmin(xid);
            entity.set_xmax(0);
            self.stamp_vcs_creation(&collection, &mut entity)?;
            if let Some(old) = replaced_entity.as_mut() {
                old.set_xmax(xid);
            }
        }

        modified_columns = dedupe_modified_columns(modified_columns);

        Ok(AppliedEntityMutation {
            autocommit_update,
            id: entity.id,
            collection,
            entity,
            metadata: patch_metadata,
            modified_columns,
            persist_metadata: metadata_changed,
            context_index_dirty,
            replaced_entity,
            replaced_entity_previous_xmax: previous_xmax,
            pre_mutation_fields,
        })
    }

    pub(crate) fn apply_loaded_sql_update_row_core(
        &self,
        collection: String,
        mut entity: crate::storage::UnifiedEntity,
        static_field_assignments: &[(String, Value)],
        dynamic_field_assignments: Vec<(String, Value)>,
        static_metadata_assignments: &[(String, MetadataValue)],
        dynamic_metadata_assignments: Vec<(String, MetadataValue)>,
        row_contract_plan: Option<&RowUpdateContractPlan>,
        row_modified_columns_template: &[String],
        row_touches_unique_columns: bool,
    ) -> RedDBResult<AppliedEntityMutation> {
        let id = entity.id;
        let closes = Some(crate::storage::transaction::snapshot::ClosedVersion {
            id,
            row: Some(entity.logical_id()),
        });
        let epoch = self.vcs_writer_epoch(&collection)?;
        let previous_xmax = epoch.map_or(entity.xmax, |epoch| entity.branch_xmax(epoch));
        let current_xid = self.write_xid_closing(&collection, closes);
        if current_xid.is_none() {
            self.check_autocommit_predecessor(&collection, entity.logical_id(), previous_xmax)?;
        }
        let db = self.db();
        let store = db.store();
        let Some(_) = store.get_collection(&collection) else {
            return Err(crate::RedDBError::NotFound(format!(
                "collection not found: {collection}"
            )));
        };

        let mut replaced_entity = Some(entity.clone());

        let mut patch_metadata: Option<crate::storage::unified::Metadata> = None;
        let row_contract_timestamps = row_contract_plan
            .map(|plan| plan.timestamps_enabled)
            .unwrap_or(false);
        let mut metadata_changed = false;
        let mut modified_columns = row_modified_columns_template.to_vec();
        let mut context_index_dirty = !modified_columns.is_empty();

        // Snapshot OLD field values BEFORE applying the assignments —
        // the secondary-index maintenance hook needs both before/after to
        // delete-then-insert under changed indexed columns.
        let pre_mutation_fields = entity_row_fields_snapshot(&entity);

        let crate::storage::EntityData::Row(row) = &mut entity.data else {
            return Err(crate::RedDBError::Query(
                "SQL row update fast path requires a row entity".to_string(),
            ));
        };

        let _ = row_contract_plan;

        // Documents store the full JSON under the `body` column. Legacy rows
        // also promote top-level keys for filtering, while binary body mode
        // keeps `body` as the single source of truth. Reflect non-body SET
        // assignments into `body` as patch operations so dotted paths update
        // nested JSON instead of becoming literal top-level keys.
        let declared_model = db
            .collection_contract_arc(&collection)
            .map(|contract| contract.declared_model);
        let is_document_collection = matches!(
            declared_model,
            Some(crate::catalog::CollectionModel::Document)
        );
        let is_table_collection =
            matches!(declared_model, Some(crate::catalog::CollectionModel::TABLE));
        // Only preserve the implicit KV `key` column on KeyValue collections or
        // legacy schemaless KV rows — NEVER on SQL tables (`CollectionModel::TABLE`),
        // where injecting a synthetic `"key"` field corrupts the row and forces
        // columnar `RowData` (`Arc<RowSchema>`) into an unshared `HashMap`.
        let is_kv_row = !is_table_collection
            && !is_document_collection
            && (matches!(declared_model, Some(crate::catalog::CollectionModel::KV))
                || (row.get_field("key").is_some() && row.get_field("value").is_some())
                || (row.schema.is_none() && row.named.is_none() && row.columns.len() >= 2));
        let kv_key = if is_kv_row {
            row.get_field("key")
                .cloned()
                .or_else(|| row.columns.first().cloned())
        } else {
            None
        };
        if is_document_collection {
            // #1366: when a SET assigns to `body`, treat it as a FULL REPLACE of
            // the stored document — drop other column assignments, the new body
            // is the single source of truth.
            let body_assignment = static_field_assignments
                .iter()
                .chain(dynamic_field_assignments.iter())
                .rev()
                .find(|(column, _)| column == "body")
                .cloned();

            match body_assignment {
                Some((_, value)) => {
                    let body = document_body_from_assignment(&value)?;
                    replace_document_row_body(
                        row,
                        body,
                        &collection,
                        self.binary_document_body_enabled(),
                        &mut modified_columns,
                    )?;
                    context_index_dirty = true;
                }
                None => {
                    // #1365: no `body` assignment — fall back to nested-path
                    // partial update via document_body_set_operation.
                    let mut static_row_assignments = Vec::new();
                    let mut dynamic_row_assignments = Vec::new();
                    let mut document_body_ops = Vec::new();
                    for (column, value) in static_field_assignments.iter().cloned() {
                        if column == "body" {
                            static_row_assignments.push((column, value));
                        } else {
                            document_body_ops.push(document_body_set_operation(&column, value));
                        }
                    }
                    for (column, value) in dynamic_field_assignments {
                        if column == "body" {
                            dynamic_row_assignments.push((column, value));
                        } else {
                            document_body_ops.push(document_body_set_operation(&column, value));
                        }
                    }
                    apply_row_field_assignments_raw(row, static_row_assignments);
                    apply_row_field_assignments_raw(row, dynamic_row_assignments);
                    if !document_body_ops.is_empty() {
                        let mut body = document_body_from_row(row)?;
                        apply_document_body_patch_operations(&mut body, &document_body_ops)?;
                        replace_document_row_body(
                            row,
                            body,
                            &collection,
                            self.binary_document_body_enabled(),
                            &mut modified_columns,
                        )?;
                        context_index_dirty = true;
                    }
                }
            }
        } else {
            // Non-document collection: every assignment is a regular row column.
            let mut all_assignments: Vec<(String, Value)> = static_field_assignments.to_vec();
            all_assignments.extend(dynamic_field_assignments);
            apply_row_field_assignments_raw(row, all_assignments);
            if let Some(key) = kv_key {
                set_row_field(row, "key", key);
            }
        }

        for (key, value) in static_metadata_assignments
            .iter()
            .cloned()
            .chain(dynamic_metadata_assignments)
        {
            ensure_non_tree_reserved_metadata_key(&key)?;
            patch_metadata
                .get_or_insert_with(|| store.get_metadata(&collection, id).unwrap_or_default())
                .set(key, value);
            metadata_changed = true;
        }

        if !modified_columns.is_empty() || row_contract_timestamps {
            let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
            if row_contract_timestamps {
                context_index_dirty = true;
                set_row_field(row, "updated_at", contract.managed_timestamp_value());
                modified_columns.push("updated_at".to_string());
            }
            let expression_contract = if row_contract_plan.is_some_and(|plan| plan.has_expressions)
            {
                db.collection_contract_arc(&collection)
            } else {
                None
            };
            if let Some(schema) = &expression_contract {
                let normalized = contract.normalize_update_fields(collect_row_fields(row))?;
                for column in schema
                    .declared_columns
                    .iter()
                    .filter(|column| column.generated.is_some())
                {
                    modified_columns.push(column.name.clone());
                }
                for (name, value) in normalized {
                    set_row_field(row, &name, value);
                }
                context_index_dirty = true;
            }
            if row_touches_unique_columns || expression_contract.is_some() {
                let current_fields = collect_row_fields(row);
                contract.enforce_updated_row_uniqueness(
                    &current_fields,
                    (!pre_mutation_fields.is_empty()).then_some(pre_mutation_fields.as_slice()),
                    Some(id),
                )?;
            }
        }

        entity.field_bloom =
            crate::storage::unified::entity::compute_entity_field_bloom(&entity.data);
        entity.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let autocommit_update = current_xid.is_none().then(|| {
            crate::application::entity::AutocommitUpdate::new(
                self.snapshot_manager(),
                &collection,
                closes,
            )
        });
        let versioned_update_xid =
            current_xid.or_else(|| autocommit_update.as_ref().map(|update| update.xid));
        if let Some(xid) = versioned_update_xid {
            let logical_id = entity.logical_id();
            entity.id = store.next_entity_id();
            entity.set_logical_id(logical_id);
            entity.set_xmin(xid);
            entity.set_xmax(0);
            self.stamp_vcs_creation(&collection, &mut entity)?;
            if let Some(old) = replaced_entity.as_mut() {
                old.set_xmax(xid);
            }
        }

        modified_columns = dedupe_modified_columns(modified_columns);

        Ok(AppliedEntityMutation {
            autocommit_update,
            id: entity.id,
            collection,
            entity,
            metadata: patch_metadata,
            modified_columns,
            persist_metadata: metadata_changed,
            context_index_dirty,
            replaced_entity,
            replaced_entity_previous_xmax: previous_xmax,
            pre_mutation_fields,
        })
    }

    /// The caller holds store publication until every checked version has been installed.
    pub(crate) fn check_autocommit_update_predecessors(
        &self,
        manager: &crate::storage::SegmentManager,
        epoch: Option<u64>,
        applied: &[AppliedEntityMutation],
    ) -> RedDBResult<()> {
        for item in applied
            .iter()
            .filter(|item| item.autocommit_update.is_some())
        {
            let previous = item.replaced_entity.as_ref().expect("versioned update");
            let current = manager
                .try_get(previous.id, usize::MAX)?
                .ok_or_else(|| crate::RedDBError::NotFound(previous.id.to_string()))?;
            let xmax = epoch.map_or(current.xmax, |epoch| current.branch_xmax(epoch));
            self.check_autocommit_predecessor(&item.collection, current.logical_id(), xmax)?;
        }
        Ok(())
    }

    /// The other versions of the rows of `replaced` that the running
    /// transaction still sees, by row.
    ///
    /// An `UPDATE` that computes works on the last committed version, and that
    /// one can be newer than the snapshot of the transaction. The snapshot then
    /// shows a version before it, beside the new one of the transaction itself:
    /// the row twice. The caller hides these older ones from the transaction.
    fn versions_seen_beside<'a>(
        &self,
        collection: &str,
        replaced: impl Iterator<Item = &'a crate::storage::UnifiedEntity>,
    ) -> RedDBResult<
        std::collections::HashMap<crate::storage::EntityId, Vec<crate::storage::EntityId>>,
    > {
        let mut found = std::collections::HashMap::new();
        if self.current_xid().is_none() {
            return Ok(found);
        }
        // An UPDATE on a branch works on what its snapshot shows.
        let Some(mut context) = crate::runtime::impl_core::capture_current_snapshot()
            .filter(|context| context.branch.is_none())
        else {
            return Ok(found);
        };
        let rows: std::collections::HashSet<_> = replaced
            .filter(|version| {
                version.xmin != 0
                    && !context.own_xids.contains(&version.xmin)
                    && !context.snapshot.sees(version.xmin, 0)
            })
            .map(|version| version.logical_id())
            .collect();
        if rows.is_empty() {
            return Ok(found);
        }
        // Somebody closed every version that the snapshot shows of these rows.
        let closed = context
            .manager
            .closed_since(
                &context.snapshot,
                &context.own_xids,
                collection,
                crate::storage::transaction::snapshot::CLOSED_ROWS_MAX,
            )
            .filter(|closed| closed.iter().all(|version| version.row.is_some()));
        if let Some(closed) = closed {
            for version in closed {
                if let Some(row) = version.row.filter(|row| rows.contains(row)) {
                    found.entry(row).or_insert_with(Vec::new).push(version.id);
                }
            }
            return Ok(found);
        }
        // This reads for the server and not for the transaction.
        context.serializable_reader = None;
        self.db().store().try_for_each_version_of_rows(
            collection,
            |row| rows.contains(&row),
            |version| {
                if version.xmax != 0
                    && crate::runtime::impl_core::entity_visible_with_context(
                        Some(&context),
                        version,
                    )
                {
                    found
                        .entry(version.logical_id())
                        .or_insert_with(Vec::new)
                        .push(version.id);
                }
                true
            },
        )?;
        Ok(found)
    }

    pub(crate) fn persist_applied_entity_mutations(
        &self,
        applied: &[AppliedEntityMutation],
    ) -> RedDBResult<()> {
        if applied.is_empty() {
            return Ok(());
        }

        let db = self.db();
        crate::runtime::chunk_list::list_chunks_of_new_rows(
            &db,
            &applied[0].collection,
            applied.iter().map(|item| &item.entity),
        );
        let store = db.store();
        // Before the lock below: this can read the collection.
        let older_versions = self.versions_seen_beside(
            &applied[0].collection,
            applied
                .iter()
                .filter_map(|item| item.replaced_entity.as_ref()),
        )?;
        // Fence the in-memory change and its WAL append together. Otherwise a
        // checkpoint can copy a new transaction's rows or truncate a concurrent
        // autocommit's WAL before those rows belong to its frozen generation.
        let publication = store.vault_publication_lock.lock();
        let collection = &applied[0].collection;
        let Some(manager) = store.get_collection(collection) else {
            return Err(crate::RedDBError::NotFound(format!(
                "collection not found: {collection}"
            )));
        };

        let epoch = self.vcs_writer_epoch(collection)?;
        if epoch.is_some_and(|epoch| {
            applied.iter().any(|item| {
                item.entity
                    .branch_version()
                    .is_none_or(|version| version.origin != epoch)
            })
        }) {
            return Err(crate::RedDBError::InvalidOperation(
                "branch changed during update; retry the statement".into(),
            ));
        }
        let mut ordinary = Vec::with_capacity(applied.len());
        // Check the whole chunk before installing its first version. An explicit
        // writer may have claimed a preimage after the UPDATE selected its targets.
        self.check_autocommit_update_predecessors(&manager, epoch, applied)?;
        let can_defer_embedded_wait = applied.len() == 1
            && applied[0].replaced_entity.is_some()
            && applied[0].autocommit_update.is_some()
            && self.current_xid().is_none()
            && !crate::storage::UnifiedStore::deferred_store_wal_capture_active();
        for item in applied {
            if let Some(old_version) = item.replaced_entity.as_ref() {
                let mut old_version = manager
                    .try_get(old_version.id, usize::MAX)?
                    .ok_or_else(|| crate::RedDBError::NotFound(old_version.id.to_string()))?;
                let previous_xmax =
                    epoch.map_or(old_version.xmax, |epoch| old_version.branch_xmax(epoch));
                // A stale transaction can stage its replacement for conflict detection,
                // but changing a committed xmax would expose history to fresh readers.
                if previous_xmax != 0 && previous_xmax != item.entity.xmin {
                    self.snapshot_manager().record_contested_predecessor(
                        old_version.id,
                        epoch,
                        previous_xmax,
                    );
                }
                if !self.xid_is_committed(previous_xmax) {
                    if let Some(epoch) = epoch {
                        old_version.set_branch_xmax(epoch, item.entity.xmin);
                    } else {
                        old_version.set_xmax(item.entity.xmin);
                    }
                }
                if item.autocommit_update.is_some()
                    && crate::storage::UnifiedStore::deferred_store_wal_capture_active()
                    && !crate::runtime::mvcc_lifecycle::autocommit_update_capture_available()
                {
                    return Err(crate::RedDBError::Internal(
                        "missing autocommit update WAL scope".into(),
                    ));
                }
                let persist_outcome = if can_defer_embedded_wait {
                    match store.install_versioned_table_row_update_enqueued(
                        collection,
                        old_version.clone(),
                        item.entity.clone(),
                        if item.persist_metadata {
                            item.metadata.as_ref()
                        } else {
                            None
                        },
                    ) {
                        Ok(Some((mut pending, actions))) => {
                            if let Some(update) = &item.autocommit_update {
                                self.snapshot_manager().note_logged(update.xid);
                            }
                            // Release `vault_publication_lock` before awaiting the
                            // embedded group-commit fsync so concurrent autocommit
                            // writers coalesce into one durable WAL publication.
                            drop(publication);
                            let res = store.complete_grouped_actions(&mut pending, &actions);
                            if let Err(error) = res {
                                if let Some(update) = &item.autocommit_update {
                                    let changed = manager.get_with(old_version.id, |old| {
                                        epoch.map_or(old.xmax, |epoch| old.branch_xmax(epoch))
                                            == update.xid
                                    }) == Some(true);
                                    if changed {
                                        let topology = self
                                            .index_store_ref()
                                            .collection_topology_lock(collection);
                                        if let Err(undo) = self.revive_versioned_update(
                                            collection,
                                            old_version.id,
                                            item.entity.id,
                                            update.xid,
                                            item.replaced_entity_previous_xmax,
                                            topology.read(),
                                        ) {
                                            tracing::error!(
                                                %undo,
                                                "failed to undo incomplete autocommit update"
                                            );
                                        }
                                    }
                                }
                                return Err(crate::RedDBError::Internal(error.to_string()));
                            }
                            #[cfg(test)]
                            self.index_store_ref().mutation_test_hook(
                                collection,
                                crate::runtime::MutationTestPhase::LoggedBeforeCommit,
                            );
                            if let Some(update) = &item.autocommit_update {
                                crate::runtime::mvcc_lifecycle::publish_autocommit_update(
                                    self, item, update,
                                );
                            }
                            return Ok(());
                        }
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    }
                } else {
                    store.install_versioned_table_row_update(
                        collection,
                        old_version.clone(),
                        item.entity.clone(),
                        if item.persist_metadata {
                            item.metadata.as_ref()
                        } else {
                            None
                        },
                    )
                };
                if let Err(error) = persist_outcome {
                    if let Some(update) = &item.autocommit_update {
                        let changed = manager.get_with(old_version.id, |old| {
                            epoch.map_or(old.xmax, |epoch| old.branch_xmax(epoch)) == update.xid
                        }) == Some(true);
                        if changed {
                            let topology =
                                self.index_store_ref().collection_topology_lock(collection);
                            if let Err(undo) = self.revive_versioned_update(
                                collection,
                                old_version.id,
                                item.entity.id,
                                update.xid,
                                item.replaced_entity_previous_xmax,
                                topology.read(),
                            ) {
                                tracing::error!(%undo, "failed to undo incomplete autocommit update");
                            }
                        }
                    }
                    return Err(crate::RedDBError::Internal(error.to_string()));
                }
                if let Some(update) = &item.autocommit_update {
                    crate::runtime::mvcc_lifecycle::publish_autocommit_update(self, item, update);
                }
                if self.current_xid().is_some() {
                    if previous_xmax != 0 && previous_xmax != item.entity.xmin {
                        self.snapshot_manager().record_contested_predecessor(
                            old_version.id,
                            epoch,
                            item.entity.xmin,
                        );
                    }
                    for older in older_versions
                        .get(&item.entity.logical_id())
                        .into_iter()
                        .flatten()
                    {
                        self.snapshot_manager().record_contested_predecessor(
                            *older,
                            None,
                            item.entity.xmin,
                        );
                    }
                    self.record_pending_versioned_update(
                        crate::runtime::impl_core::current_connection_id(),
                        collection,
                        old_version.id,
                        item.entity.id,
                        item.entity.xmin,
                        previous_xmax,
                        crate::runtime::mvcc_lifecycle::ReplacedVersion::of(&old_version, epoch),
                    );
                }
            } else {
                ordinary.push(item);
            }
        }
        if ordinary.is_empty() {
            return Ok(());
        }

        for item in &ordinary {
            store
                .ensure_stored_update_protected(collection, &item.entity)
                .map_err(|err| crate::RedDBError::Query(err.to_string()))?;
        }
        manager
            .update_hot_batch_with_metadata(ordinary.iter().map(|item| {
                (
                    &item.entity,
                    item.modified_columns.as_slice(),
                    if item.persist_metadata {
                        item.metadata.as_ref()
                    } else {
                        None
                    },
                )
            }))
            .map_err(|err| crate::RedDBError::Query(err.to_string()))?;

        // PG-HOT-like fast path: segment in-place is done; when no
        // mutation touches a secondary-indexed column AND no metadata
        // payload needs to be folded into a B-tree record, skip the
        // in-line B-tree upsert. The WAL still records the update
        // (durability preserved; recovery replay rebuilds the B-tree),
        // and `manager.get()` prefers the live segment over the
        // B-tree for reads — so the short-circuit is invisible to
        // callers. See `persist_entities_to_pager_wal_only`.
        let indexed_cols = self
            .index_store_ref()
            .indexed_columns_set(collection.as_str());
        let all_hot = !indexed_cols.is_empty()
            && ordinary.iter().all(|item| {
                !item.persist_metadata
                    && !item
                        .modified_columns
                        .iter()
                        .any(|c| indexed_cols.contains(c))
            })
            || indexed_cols.is_empty() && ordinary.iter().all(|item| !item.persist_metadata);

        // Pass `&[&UnifiedEntity]` — no per-entity clone. The SQL UPDATE
        // inner loop hands us `applied` which already owns the post-image
        // entity; all we need for the persist path is a read borrow.
        let entity_refs: Vec<&crate::storage::UnifiedEntity> =
            ordinary.iter().map(|item| &item.entity).collect();
        let persist_fn = if all_hot {
            crate::storage::unified::UnifiedStore::persist_entity_refs_to_pager_wal_only
        } else {
            crate::storage::unified::UnifiedStore::persist_entity_refs_to_pager
        };
        persist_fn(store.as_ref(), collection, &entity_refs)
            .map_err(|err| crate::RedDBError::Internal(err.to_string()))
    }

    pub(crate) fn flush_applied_entity_mutation(
        &self,
        applied: &AppliedEntityMutation,
        records: Option<crate::runtime::transactional_replication::StatementRecords<'_>>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<u64> {
        let store = self.db().store();
        if applied.context_index_dirty {
            store
                .context_index()
                .index_entity(&applied.collection, &applied.entity);
            self.db()
                .refresh_turbo_vector(&applied.collection, &applied.entity);
        }
        // Secondary-index maintenance for SQL UPDATE / JSON-Patch flows.
        // Skip when pre_mutation_fields is empty (entity wasn't a row, or
        // didn't carry recoverable column names) — there's nothing to
        // delete-then-insert in that case.
        //
        // Also build the CDC damage vector here so downstream consumers
        // see which columns changed without re-diffing.
        let mut changed_columns: Option<Vec<String>> = None;
        if applied.replaced_entity.is_some() {
            self.refresh_indexes_of_updates(std::slice::from_ref(applied))?;
        }
        if !applied.pre_mutation_fields.is_empty() {
            let post = entity_row_fields_snapshot(&applied.entity);
            if !post.is_empty() {
                let damage = crate::application::entity::row_damage_vector(
                    &applied.pre_mutation_fields,
                    &post,
                );
                if !damage.is_empty() {
                    changed_columns = Some(
                        damage
                            .touched_columns()
                            .into_iter()
                            .map(str::to_string)
                            .collect(),
                    );
                }
            }
            if !post.is_empty() && applied.replaced_entity.is_none() {
                // HOT-like fast path (P3.T2/T3): when no modified
                // column is covered by a secondary index, skip the
                // `index_entity_update` call entirely. The function
                // would short-circuit internally, but the call still
                // reads the registry lock + walks the damage vector
                // — avoiding it saves a few microseconds per UPDATE.
                // Page-local replace + t_ctid chain support (true
                // HOT) lives in a follow-up storage spec.
                // Use the parent-expanded set so that dot-path indexes
                // (e.g. "body.service.tier") are triggered when the root
                // field ("body") appears in modified_columns.
                let indexed_cols: std::collections::HashSet<String> = self
                    .index_store_ref()
                    .indexed_columns_set_with_parents(applied.collection.as_str());
                // Single-source documents keep promoted index columns in the
                // body — surface them so the index sees the value move (a no-op
                // for ordinary stored columns).
                let pre_index_fields = self
                    .index_store_ref()
                    .augment_body_derived_index_fields(&applied.pre_mutation_fields, &indexed_cols);
                let post_index_fields = self
                    .index_store_ref()
                    .augment_body_derived_index_fields(&post, &indexed_cols);
                let modified_cols: std::collections::HashSet<String> =
                    crate::application::entity::row_damage_vector(
                        &pre_index_fields,
                        &post_index_fields,
                    )
                    .touched_columns()
                    .into_iter()
                    .map(str::to_string)
                    .collect();
                let decision = crate::storage::engine::hot_update::decide(
                    &crate::storage::engine::hot_update::HotUpdateInputs {
                        collection: applied.collection.as_str(),
                        indexed_columns: &indexed_cols,
                        modified_columns: &modified_cols,
                        // The storage layer currently handles fit via
                        // the segment abstraction; we bypass the
                        // page-size check here.
                        new_tuple_size: 0,
                        page_free_space: usize::MAX,
                    },
                );
                if !decision.can_hot {
                    self.index_store_ref()
                        .index_entity_update(
                            &applied.collection,
                            applied.id,
                            &pre_index_fields,
                            &post_index_fields,
                        )
                        .map_err(crate::RedDBError::Internal)?;
                } else {
                    // F-04: `applied.collection` is tenant-supplied;
                    // strip CR/LF/control bytes via the LogField
                    // escaper (ADR 0010).
                    tracing::debug!(
                        collection = %reddb_wire::audit_safe_log_field(&applied.collection),
                        "hot_update fast-path: skipped index_entity_update"
                    );
                }
            }
        }
        drop(topology_guard);
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            &applied.collection,
            crate::runtime::MutationTestPhase::BeforeEvents,
        );
        if let Some(records) = records {
            // They were logged with the row. Only the event is missing.
            return records.announce_update(&applied.collection, &applied.entity, changed_columns);
        }
        self.cdc_emit_prebuilt_with_columns(
            crate::replication::cdc::ChangeOperation::Update,
            &applied.collection,
            &applied.entity,
            "entity",
            applied.metadata.as_ref(),
            true,
            changed_columns,
            &applied.pre_mutation_fields,
        )
    }

    pub(crate) fn apply_loaded_patch_entity(
        &self,
        collection: String,
        entity: crate::storage::UnifiedEntity,
        payload: JsonValue,
        operations: Vec<PatchEntityOperation>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
        send_events: bool,
    ) -> RedDBResult<CreateEntityOutput> {
        let applied =
            self.apply_loaded_patch_entity_core(collection, entity, payload, operations)?;
        if !crate::runtime::rls_injection::changed_entity_passes_rls(
            self,
            &applied.collection,
            &applied.entity,
            applied
                .replaced_entity
                .as_ref()
                .map_or(applied.id, |entity| entity.id),
            applied.metadata.as_ref(),
        )? {
            return Err(crate::RedDBError::NotFound("entity not found".to_string()));
        }
        self.validate_entity_changes(
            &applied.collection,
            &[&applied.entity],
            &[applied
                .replaced_entity
                .as_ref()
                .map_or(applied.id, |entity| entity.id)],
        )?;
        let _reservation = self.admit_entity_mutation(&applied)?;
        let _publication =
            self.begin_update_publication(&applied.collection, std::slice::from_ref(&applied));
        let mut records = self.statement_records(1);
        if let Some(records) = &mut records {
            self.persist_updates_with_records(
                std::slice::from_ref(&applied),
                |_, _, _| "entity",
                records,
            )?;
        } else {
            self.persist_applied_entity_mutations(std::slice::from_ref(&applied))?;
        }
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            &applied.collection,
            crate::runtime::MutationTestPhase::StoragePublished,
        );
        let lsn = self.flush_applied_entity_mutation(&applied, records, topology_guard)?;
        self.note_table_write(&applied.collection);
        // An event names the changed columns. A patch can change none.
        if send_events && !applied.modified_columns.is_empty() {
            self.emit_update_events_for_collection(
                &applied.collection,
                std::slice::from_ref(&applied),
                &[lsn],
            )?;
        }
        // The reply carries fields the caller did not write.
        let shown = self
            .denied_columns(&applied.collection)
            .is_none_or(|denied| denied.may_show(&applied.entity));
        Ok(CreateEntityOutput {
            id: applied.entity.logical_id(),
            entity: shown.then(|| {
                public_document_entity(
                    self.mask_entity_for_caller(&applied.collection, applied.entity),
                )
            }),
        })
    }
}

/// Shape the canonical binary-body document into the public response entity.
/// The stored `body` is the single source of truth (RDOC binary container),
/// but callers read the returned entity two ways, so the response satisfies
/// both: top-level body fields are surfaced into `named` (mirroring the GET
/// presentation derive in `named_fields_json`), and `body` itself is decoded
/// back to plain JSON. Derivation runs against the binary container first,
/// then `body` is replaced with its JSON form. This only reshapes the
/// returned copy — persistence already happened against the binary body.
fn public_document_entity(
    mut entity: crate::storage::UnifiedEntity,
) -> crate::storage::UnifiedEntity {
    let crate::storage::EntityData::Row(row) = &mut entity.data else {
        return entity;
    };
    let Some(named) = row.named.as_mut() else {
        return entity;
    };
    let Some(Value::Json(bytes)) = named.get("body") else {
        return entity;
    };
    let bytes = bytes.clone();
    if let Some(fields) = crate::document_body::body_fields(&bytes) {
        for (name, value) in fields {
            named.entry(name).or_insert(value);
        }
    }
    if let Some(body_json) = crate::document_body::decode_container_to_json(&bytes) {
        if let Ok(json_bytes) = crate::json::to_vec(&body_json) {
            named.insert("body".to_string(), Value::Json(json_bytes));
        }
    }
    entity
}

fn ensure_non_tree_reserved_metadata_patch_paths(
    operations: &[PatchEntityOperation],
) -> RedDBResult<()> {
    for operation in operations {
        let Some(key) = operation.path.first().map(String::as_str) else {
            continue;
        };
        ensure_non_tree_reserved_metadata_key(key)?;
    }
    Ok(())
}

fn ensure_non_tree_reserved_metadata_key(key: &str) -> RedDBResult<()> {
    if key.starts_with(TREE_METADATA_PREFIX) {
        return Err(crate::RedDBError::Query(format!(
            "metadata key '{}' is reserved for managed trees",
            key
        )));
    }
    Ok(())
}

fn ensure_non_tree_reserved_metadata_entries(
    metadata: &[(String, MetadataValue)],
) -> RedDBResult<()> {
    for (key, _) in metadata {
        ensure_non_tree_reserved_metadata_key(key)?;
    }
    Ok(())
}

fn ensure_non_tree_structural_edge_label(label: &str) -> RedDBResult<()> {
    if label.eq_ignore_ascii_case(TREE_CHILD_EDGE_LABEL) {
        return Err(crate::RedDBError::Query(format!(
            "edge label '{}' is reserved for managed trees",
            TREE_CHILD_EDGE_LABEL
        )));
    }
    Ok(())
}

impl RedDBRuntime {
    pub(crate) fn create_node_unchecked(
        &self,
        input: CreateNodeInput,
    ) -> RedDBResult<CreateEntityOutput> {
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        // The edges to other nodes are rows of their own: all or none.
        if !input.node_links.is_empty()
            || self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection)
        {
            self.with_versioned_graph_insert(|| self.create_node_unchecked_inner(input))
        } else {
            self.create_node_unchecked_inner(input)
        }
    }

    fn create_node_unchecked_inner(
        &self,
        mut input: CreateNodeInput,
    ) -> RedDBResult<CreateEntityOutput> {
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, &input.collection)?;
        crate::runtime::mutation::enforce_tenant_fields(
            self,
            &input.collection,
            &mut input.properties,
        )?;
        ensure_insert_node_rls(self, &input)?;
        let db = self.db();
        let contract = CollectionContractWriteEnforcer::new(self, &db, &input.collection);
        contract.ensure_model(crate::catalog::CollectionModel::GRAPH)?;
        let embeddings = input.embeddings.iter();
        let vector_bytes: usize = embeddings.map(|e| size_of_val(e.vector.as_slice())).sum();
        self.check_memory_line(
            &input.collection,
            crate::runtime::memory_admission::estimate_row_growth(&input.properties)
                .saturating_add(vector_bytes as u64),
        )?;
        // Each edge is a row of its own. It is checked and completed like one,
        // before anything is stored. The node is not there yet, so a policy that
        // looks it up with a subquery refuses the edge, and with it the node.
        let id = db.store().next_entity_id();
        let tenant = tenant_field(self, &input.collection, &input.properties)?;
        let mut edges = Vec::with_capacity(input.node_links.len());
        for link in input.node_links {
            let mut edge = CreateEdgeInput {
                collection: input.collection.clone(),
                label: link.edge_label,
                from: id,
                to: link.target,
                weight: Some(link.weight),
                properties: tenant.iter().cloned().collect(),
                metadata: Vec::new(),
            };
            self.check_edge_insert(&mut edge)?;
            contract.apply_default_ttl(&mut edge.metadata);
            edges.push((edge, link.weight));
        }
        let mut metadata = input.metadata;
        contract.apply_default_ttl(&mut metadata);
        let with_metadata = !metadata.is_empty();
        let mut builder = db.node(&input.collection, &input.label).id(id);

        if let Some(node_type) = input.node_type {
            builder = builder.node_type(node_type);
        }

        for (key, value) in input.properties {
            builder = builder.property(key, value);
        }

        for (key, value) in metadata {
            builder = builder.metadata(key, value);
        }

        for embedding in input.embeddings {
            if let Some(model) = embedding.model {
                builder = builder.embedding_with_model(embedding.name, embedding.vector, model);
            } else {
                builder = builder.embedding(embedding.name, embedding.vector);
            }
        }

        for link in input.table_links {
            builder = builder.link_to_table(link.key, link.table);
        }

        let with_links = !edges.is_empty();
        for (edge, weight) in edges {
            builder =
                builder.link_to_with(edge.to, edge.label, weight, edge.properties, edge.metadata);
        }

        let xmin = self
            .write_xid(&input.collection)
            .or_else(|| self.graph_insert_xid());
        let epoch = self.vcs_writer_epoch(&input.collection)?;
        let (id, records) = self.add_row(&input.collection, "graph_node", with_metadata, || {
            Ok(builder.save_with_mvcc(xmin, epoch)?)
        })?;
        refresh_context_index(&db, &input.collection, id)?;
        self.announce_new_row(&input.collection, "graph_node", id, records)?;
        if with_links {
            let node = db.store().get(&input.collection, id);
            let edges: Vec<_> = node
                .iter()
                .flat_map(|node| node.cross_refs())
                .filter(|link| link.ref_type == crate::storage::RefType::RelatedTo)
                .map(|link| link.target)
                .collect();
            for edge in &edges {
                refresh_context_index(&db, &input.collection, *edge)?;
            }
            self.announce_new_rows(&input.collection, "graph_edge", &edges, None)?;
        }
        Ok(CreateEntityOutput {
            id,
            entity: db.store().get(&input.collection, id),
        })
    }

    pub(crate) fn create_edge_unchecked(
        &self,
        mut input: CreateEdgeInput,
    ) -> RedDBResult<CreateEntityOutput> {
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        self.check_edge_insert(&mut input)?;
        self.save_edge(input)
    }

    /// Whether the caller may insert this edge. Fills in the caller's tenant.
    pub(crate) fn check_edge_insert(&self, input: &mut CreateEdgeInput) -> RedDBResult<()> {
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, &input.collection)?;
        crate::runtime::mutation::enforce_tenant_fields(
            self,
            &input.collection,
            &mut input.properties,
        )?;
        ensure_insert_edge_rls(self, input)
    }

    /// Store an edge as it is. The caller has checked it.
    pub(crate) fn save_edge(&self, input: CreateEdgeInput) -> RedDBResult<CreateEntityOutput> {
        if self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection)
        {
            self.with_versioned_graph_insert(|| self.save_edge_inner(input))
        } else {
            self.save_edge_inner(input)
        }
    }

    fn save_edge_inner(&self, input: CreateEdgeInput) -> RedDBResult<CreateEntityOutput> {
        let db = self.db();
        let contract = CollectionContractWriteEnforcer::new(self, &db, &input.collection);
        contract.ensure_model(crate::catalog::CollectionModel::GRAPH)?;
        self.check_memory_line(
            &input.collection,
            crate::runtime::memory_admission::estimate_row_growth(&input.properties),
        )?;
        let mut metadata = input.metadata;
        contract.apply_default_ttl(&mut metadata);
        let with_metadata = !metadata.is_empty();
        let mut builder = db
            .edge(&input.collection, &input.label)
            .from(input.from)
            .to(input.to);

        if let Some(weight) = input.weight {
            builder = builder.weight(weight);
        }

        for (key, value) in input.properties {
            builder = builder.property(key, value);
        }

        for (key, value) in metadata {
            builder = builder.metadata(key, value);
        }

        let xmin = self
            .write_xid(&input.collection)
            .or_else(|| self.graph_insert_xid());
        let epoch = self.vcs_writer_epoch(&input.collection)?;
        let (id, records) = self.add_row(&input.collection, "graph_edge", with_metadata, || {
            Ok(builder.save_with_mvcc(xmin, epoch)?)
        })?;
        refresh_context_index(&db, &input.collection, id)?;
        self.announce_new_row(&input.collection, "graph_edge", id, records)?;
        Ok(CreateEntityOutput {
            id,
            entity: db.store().get(&input.collection, id),
        })
    }
}

/// Every column that at least one row of the batch sets.
fn batch_columns(input: &CreateRowsBatchInput) -> impl Iterator<Item = &str> {
    input
        .rows
        .iter()
        .flat_map(|row| row.fields.iter().map(|(name, _)| name.as_str()))
}

fn batch_fields(input: &CreateRowsBatchInput) -> impl Iterator<Item = (&str, &Value)> + Clone {
    let fields = input.rows.iter().flat_map(|row| &row.fields);
    fields.map(|(name, value)| (name.as_str(), value))
}

fn create_rows_batch_prevalidated_columnar_with_outputs(
    runtime: &RedDBRuntime,
    collection: String,
    column_names: std::sync::Arc<Vec<String>>,
    rows: Vec<Vec<reddb_types::Value>>,
) -> RedDBResult<Vec<CreateEntityOutput>> {
    use crate::storage::{
        unified::{EntityData, EntityKind, RowData},
        EntityId, UnifiedEntity,
    };
    use std::sync::Arc;

    if rows.is_empty() {
        return Ok(Vec::new());
    }
    if crate::runtime::execution_context::current_auth_identity().is_some()
        || runtime.insert_needs_named_rows(&collection)?
    {
        let inputs = rows
            .into_iter()
            .map(|values| CreateRowInput {
                collection: collection.clone(),
                fields: column_names.iter().cloned().zip(values).collect(),
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            })
            .collect();
        return runtime.create_rows_batch_prevalidated_with_outputs(CreateRowsBatchInput {
            collection,
            rows: inputs,
            suppress_events: false,
        });
    }
    // Schema prevalidation does not admit standalone index keys. Route these
    // collections through the guarded columnar kernel (O(1) batch uniqueness +
    // zero per-row tuple cloning) before installing any row. The same kernel
    // checks the types of SECRET and PASSWORD columns.
    if runtime.index_store_ref().has_unique_index(&collection)
        || runtime.insert_needs_typed_secrets(&collection)
    {
        return runtime
            .create_rows_batch_columnar_count(collection, column_names, rows, false)
            .map(|count| {
                (0..count)
                    .map(|_| CreateEntityOutput {
                        id: EntityId::new(0),
                        entity: None,
                    })
                    .collect()
            });
    }
    runtime.admit_row_insert(&collection)?;
    runtime.check_batch_size(rows.len())?;
    runtime.check_db_size()?;
    runtime.check_memory_line(
        &collection,
        crate::runtime::memory_admission::estimate_columnar_rows_growth(&column_names, &rows),
    )?;
    let _insert_publication = runtime
        .index_store_ref()
        .begin_insert_publication(&collection, 0);

    let db = runtime.db();
    let contract = CollectionContractWriteEnforcer::new(runtime, &db, &collection);
    contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;

    let store = db.store();
    let table_arc: Arc<str> = Arc::from(collection.as_str());

    let indexed_cols = runtime
        .index_store_ref()
        .indexed_columns_set(collection.as_str());
    let has_secondary_indexes = !indexed_cols.is_empty();
    let mut field_snapshots: Vec<Vec<(String, reddb_types::Value)>> = if has_secondary_indexes {
        Vec::with_capacity(rows.len())
    } else {
        Vec::new()
    };

    let hypertable_ts_col_idx: Option<usize> = db.hypertables().get(&collection).and_then(|spec| {
        column_names
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&spec.time_column))
    });
    let mut hypertable_timestamps: Vec<u64> = if hypertable_ts_col_idx.is_some() {
        Vec::with_capacity(rows.len())
    } else {
        Vec::new()
    };

    let entities: Vec<UnifiedEntity> = rows
        .into_iter()
        .map(|values| {
            if let Some(ts_idx) = hypertable_ts_col_idx {
                match values.get(ts_idx) {
                    Some(
                        reddb_types::Value::Integer(v)
                        | reddb_types::Value::BigInt(v)
                        | reddb_types::Value::Timestamp(v),
                    ) if *v >= 0 => {
                        hypertable_timestamps.push(*v as u64);
                    }
                    Some(reddb_types::Value::UnsignedInteger(v)) => {
                        hypertable_timestamps.push(*v);
                    }
                    _ => {}
                }
            }
            if has_secondary_indexes {
                let mut snap: Vec<(String, reddb_types::Value)> =
                    Vec::with_capacity(indexed_cols.len());
                for (name, val) in column_names.iter().zip(values.iter()) {
                    if indexed_cols.contains(name) {
                        snap.push((name.clone(), val.clone()));
                    }
                }
                field_snapshots.push(snap);
            }
            let mut row = RowData::new(values);
            row.schema = Some(Arc::clone(&column_names));
            UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: Arc::clone(&table_arc),
                    row_id: 0,
                },
                EntityData::Row(row),
            )
        })
        .collect();

    if hypertable_ts_col_idx.is_some() {
        crate::runtime::chunk_list::list_chunks_of_new_rows(&db, &collection, &entities);
    }
    let (ids, records) =
        runtime.add_rows(&collection, "table", entities.len(), false, None, || {
            store
                .bulk_insert(&collection, entities)
                .map_err(|e| crate::RedDBError::Internal(format!("{e:?}")))
        })?;

    if !hypertable_timestamps.is_empty() {
        let registry = db.hypertables();
        for ts_ns in hypertable_timestamps {
            let _ = registry.route(&collection, ts_ns);
        }
    }

    if has_secondary_indexes {
        let index_rows: Vec<(EntityId, Vec<(String, reddb_types::Value)>)> = ids
            .iter()
            .zip(field_snapshots)
            .map(|(id, fields)| (*id, fields))
            .collect();
        runtime
            .index_store_ref()
            .index_entity_insert_batch(&collection, &index_rows)
            .map_err(crate::RedDBError::Internal)?;
    }

    runtime.invalidate_result_cache();
    runtime.announce_new_rows(&collection, "table", &ids, records)?;

    Ok(ids
        .into_iter()
        .map(|id| CreateEntityOutput { id, entity: None })
        .collect())
}

impl RuntimeEntityPort for RedDBRuntime {
    fn check_direct_write(&self) -> RedDBResult<()> {
        RedDBRuntime::check_direct_write(self)
    }

    fn create_row(&self, input: CreateRowInput) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_insert_columns(
            &input.collection,
            input.fields.iter().map(|(name, _)| name.as_str()),
        )?;
        let fields = input.fields.iter();
        self.check_new_values(
            &input.collection,
            fields.map(|(name, value)| (name.as_str(), value)),
        )?;
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        let branch_locks = (self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection))
        .then(|| self.locks_to_change(&input.collection));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            self,
            &input.collection,
        );
        let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
        let db = self.db();
        let CreateRowInput {
            collection,
            fields,
            metadata: input_metadata,
            node_links,
            vector_links,
        } = input;
        let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
        contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;
        let mut metadata = input_metadata;
        contract.apply_default_ttl(&mut metadata);
        let fields = contract.normalize_insert_fields(fields)?;
        contract.enforce_row_uniqueness(&fields, None)?;
        // Route through MutationEngine for unified hot path. Release
        // `row_constraint_lock` before awaiting `WalDurableGrouped` fsync so
        // concurrent single-row inserts coalesce into one durable WAL flush.
        let engine = self.mutation_engine();
        let (result, pending_wal) = if _branch_publication.is_none() {
            engine.apply_with_deferred_wal(
                collection.clone(),
                vec![crate::runtime::mutation::MutationRow {
                    fields,
                    metadata,
                    node_links,
                    vector_links,
                }],
            )?
        } else {
            (
                engine.apply(
                    collection.clone(),
                    vec![crate::runtime::mutation::MutationRow {
                        fields,
                        metadata,
                        node_links,
                        vector_links,
                    }],
                )?,
                None,
            )
        };
        let id = result.ids[0];
        // Perf: `db.get(id)` does a *cross-collection* scan (get_any)
        // that also takes a write lock on the entity cache. We know
        // the collection — hit the manager directly. Cuts
        // create_row() p50 roughly in half on the hot path.
        let entity = db.store().get(&collection, id);
        drop(_constraint_guard);
        drop(_branch_publication);
        if let Some(pending) = pending_wal {
            self.complete_pending_single_row_commit(pending)?;
        }
        rows_are_unlocked();
        Ok(CreateEntityOutput { id, entity })
    }

    fn create_rows_batch(
        &self,
        input: CreateRowsBatchInput,
    ) -> RedDBResult<Vec<CreateEntityOutput>> {
        let (_, outputs, pending) = self.create_rows_batch_internal(input, true, false)?;
        debug_assert!(pending.is_none());
        Ok(outputs)
    }

    fn create_rows_batch_prevalidated_columnar(
        &self,
        collection: String,
        column_names: std::sync::Arc<Vec<String>>,
        rows: Vec<Vec<reddb_types::Value>>,
    ) -> RedDBResult<usize> {
        create_rows_batch_prevalidated_columnar_with_outputs(self, collection, column_names, rows)
            .map(|outputs| outputs.len())
    }

    fn create_rows_batch_columnar(
        &self,
        collection: String,
        column_names: std::sync::Arc<Vec<String>>,
        rows: Vec<Vec<reddb_types::Value>>,
    ) -> RedDBResult<usize> {
        self.create_rows_batch_columnar_count(collection, column_names, rows, false)
    }

    fn create_rows_batch_columnar_with_outputs(
        &self,
        collection: String,
        column_names: std::sync::Arc<Vec<String>>,
        rows: Vec<Vec<reddb_types::Value>>,
    ) -> RedDBResult<Vec<CreateEntityOutput>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        self.check_batch_size(rows.len())?;
        self.check_db_size()?;

        let db = self.db();
        let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
        contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;

        // Fast path: when the collection carries no contract (or the
        // contract has no declared columns) `normalize_insert_fields`
        // is a no-op and `enforce_row_uniqueness` finds no unique
        // columns to check. Skip the per-row `(String, Value)` tuple
        // materialisation entirely and route through the prevalidated
        // columnar kernel — same write, CDC, and index path, just
        // without the wasted (String, Value) clones. This is the
        // bench `bench_users` shape (no contract declared by the
        // adapter's `setup_schema`).
        let needs_normalisation = self.index_store_ref().has_unique_index(&collection)
            || match db.collection_contract(&collection) {
                Some(c) => {
                    c.declared_model == crate::catalog::CollectionModel::TABLE
                        && (!c.declared_columns.is_empty()
                            || c.table_def
                                .as_ref()
                                .map(|t| !t.columns.is_empty())
                                .unwrap_or(false))
                }
                None => false,
            };
        if !needs_normalisation {
            return create_rows_batch_prevalidated_columnar_with_outputs(
                self,
                collection,
                column_names,
                rows,
            );
        }

        // Slow path: contract requires per-row normalisation /
        // uniqueness checks. Materialise `Vec<(String, Value)>` from
        // the columnar layout (this still pays N×ncols `String::clone`
        // — but it's deferred out of the wire decoder hot loop and
        // happens behind a runtime API, not the per-row decode loop)
        // and fall through to the existing `create_rows_batch` path.
        let ncols = column_names.len();
        let tuple_rows: Vec<CreateRowInput> = rows
            .into_iter()
            .map(|values| {
                let mut fields: Vec<(String, reddb_types::Value)> = Vec::with_capacity(ncols);
                for (name, value) in column_names.iter().zip(values) {
                    fields.push((name.clone(), value));
                }
                CreateRowInput {
                    collection: collection.clone(),
                    fields,
                    metadata: Vec::new(),
                    node_links: Vec::new(),
                    vector_links: Vec::new(),
                }
            })
            .collect();
        self.create_rows_batch(CreateRowsBatchInput {
            collection,
            rows: tuple_rows,
            suppress_events: false,
        })
    }

    fn create_rows_batch_prevalidated(&self, input: CreateRowsBatchInput) -> RedDBResult<usize> {
        self.create_rows_batch_prevalidated_with_outputs(input)
            .map(|outputs| outputs.len())
    }

    fn create_rows_batch_prevalidated_with_outputs(
        &self,
        input: CreateRowsBatchInput,
    ) -> RedDBResult<Vec<CreateEntityOutput>> {
        if input.rows.is_empty() {
            return Ok(Vec::new());
        }
        if self.insert_needs_typed_secrets(&input.collection) {
            return self.create_rows_batch(input);
        }
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_insert_columns(&input.collection, batch_columns(&input))?;
        self.check_new_values(&input.collection, batch_fields(&input))?;
        self.check_batch_size(input.rows.len())?;
        self.check_db_size()?;

        let db = self.db();
        let collection = input.collection;
        let suppress_events = input.suppress_events;
        // Still verify the collection's declared model before we blast
        // rows at it — this one-off check is O(1), independent of
        // ncols, and catches schema-kind mismatches that the client
        // can't always see.
        let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
        contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;

        // Hoist the per-collection default TTL lookup out of the
        // per-row loop — it only depends on the collection, not on
        // individual rows, and the old path did one HashMap read per
        // row (25k reads for a 25k typed_insert bulk). Fetch it once,
        // apply to any row whose metadata doesn't already carry a TTL.
        let default_ttl_plan = contract.default_ttl_plan();

        let mutation_rows: Vec<crate::runtime::mutation::MutationRow> =
            Vec::with_capacity(input.rows.len());
        let mut mutation_rows = mutation_rows;
        for row in input.rows {
            if row.collection != collection {
                return Err(crate::RedDBError::Query(format!(
                    "batch row collection mismatch: expected '{}', got '{}'",
                    collection, row.collection
                )));
            }
            let mut metadata = row.metadata;
            default_ttl_plan.apply(&mut metadata);
            mutation_rows.push(crate::runtime::mutation::MutationRow {
                fields: row.fields,
                metadata,
                node_links: row.node_links,
                vector_links: row.vector_links,
            });
        }

        let engine = {
            let engine = self.mutation_engine();
            if suppress_events {
                engine.with_suppress_events()
            } else {
                engine
            }
        };
        let result = engine.apply(collection.clone(), mutation_rows)?;
        let store = db.store();
        Ok(result
            .ids
            .into_iter()
            .map(|id| CreateEntityOutput {
                id,
                entity: store.get(&collection, id),
            })
            .collect())
    }

    fn create_node(&self, input: CreateNodeInput) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            input.properties.iter().map(|(key, _)| key.as_str()),
            &format!("node '{}'", input.collection),
        )?;
        ensure_non_tree_reserved_metadata_entries(&input.metadata)?;
        for link in &input.node_links {
            ensure_non_tree_structural_edge_label(&link.edge_label)?;
        }
        self.create_node_unchecked(input)
    }

    fn create_edge(&self, input: CreateEdgeInput) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            input.properties.iter().map(|(key, _)| key.as_str()),
            &format!("edge '{}'", input.collection),
        )?;
        ensure_non_tree_structural_edge_label(&input.label)?;
        ensure_non_tree_reserved_metadata_entries(&input.metadata)?;
        self.create_edge_unchecked(input)
    }

    fn create_vector(&self, input: CreateVectorInput) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, &input.collection)?;
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        let versioned = self.vcs_is_versioned(&input.collection)?;
        let create = || {
            let mut vector_data = crate::storage::VectorData::new(input.dense.clone());
            vector_data.content = input.content.clone();
            let candidate = crate::storage::UnifiedEntity::new(
                crate::storage::EntityId::new(0),
                crate::storage::EntityKind::Vector {
                    collection: input.collection.clone(),
                },
                crate::storage::EntityData::Vector(Box::new(vector_data)),
            );
            ensure_insert_vector_rls(self, &input.collection, &candidate, &input.metadata)?;
            let db = self.db();
            let contract = CollectionContractWriteEnforcer::new(self, &db, &input.collection);
            contract.ensure_model(crate::catalog::CollectionModel::Vector)?;
            contract.ensure_vector_dimension(input.dense.len())?;
            // The row and the search index each keep the vector.
            let content = input.content.as_ref().map_or(0, String::len);
            let bytes = 2 * size_of_val(input.dense.as_slice()) + content;
            self.check_memory_line(
                &input.collection,
                crate::runtime::memory_admission::estimate_row_growth(&[])
                    .saturating_add(bytes as u64),
            )?;
            let mut metadata = input.metadata;
            contract.apply_default_ttl(&mut metadata);
            let with_metadata = !metadata.is_empty();
            let mut builder = db.vector(&input.collection).dense(input.dense);

            if let Some(content) = input.content {
                builder = builder.content(content);
            }

            for (key, value) in metadata {
                builder = builder.metadata(key, value);
            }

            if let Some(link_row) = input.link_row {
                builder = builder.link_to_table(link_row);
            }

            if let Some(link_node) = input.link_node {
                builder = builder.link_to_node(link_node);
            }

            // The transaction stamp must be present on the first published version.
            // Stamping after save exposed an xmin=0 vector to concurrent snapshots.
            let xmin = self
                .write_xid(&input.collection)
                .or_else(|| self.graph_insert_xid());
            let epoch = self.vcs_writer_epoch(&input.collection)?;
            let (id, records) = self.add_row(&input.collection, "vector", with_metadata, || {
                Ok(builder.save_with_mvcc(xmin, epoch)?)
            })?;
            let dense_for_turbo = match db.store().get(&input.collection, id).map(|e| e.data) {
                Some(crate::storage::unified::EntityData::Vector(data)) => Some(data.dense.clone()),
                _ => None,
            };
            refresh_context_index(&db, &input.collection, id)?;
            // The entity is in the WAL already, with its dense vector, and the
            // index is rebuilt from the entities after a restart. So the index
            // needs no WAL record of its own: it cost one more disk wait for
            // each vector, also inside a transaction.
            let turbo = db.turbo_state(&input.collection);
            let dense_for_turbo = dense_for_turbo
                .and_then(|dense| self.defer_turbo_insert(turbo.as_ref()?, id, dense));
            if let (Some(state), Some(dense)) = (turbo, dense_for_turbo) {
                // Lazy populate so an INSERT after restart sees the
                // pre-restart vectors in the index before appending its
                // own.
                state.ensure_populated(&db.store(), &input.collection)?;
                // Issue #694 — named crash boundaries for #673.
                use crate::runtime::turbo_crash_inject::{fire, InjectionPoint};
                fire(InjectionPoint::BeforeIndexCommit);
                state.index.write().insert_slice(id, &dense);
            }
            self.announce_new_row(&input.collection, "vector", id, records)?;
            Ok(CreateEntityOutput {
                id,
                entity: db.store().get(&input.collection, id),
            })
        };
        if versioned {
            self.with_versioned_graph_insert(create)
        } else {
            create()
        }
    }

    fn create_document(&self, input: CreateDocumentInput) -> RedDBResult<CreateEntityOutput> {
        if self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection)
        {
            self.with_versioned_graph_insert(|| self.create_document_inner(input, false, false))
        } else {
            self.create_document_inner(input, false, false)
        }
    }

    fn create_kv(&self, input: CreateKvInput) -> RedDBResult<CreateEntityOutput> {
        crate::runtime::kv_write::create_or_replace(self, input)
    }

    fn create_timeseries_point(
        &self,
        input: CreateTimeSeriesPointInput,
    ) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, &input.collection)?;
        let db = self.db();
        let contract = CollectionContractWriteEnforcer::new(self, &db, &input.collection);
        contract.ensure_model(crate::catalog::CollectionModel::TIME_SERIES)?;

        let mut fields = vec![
            ("metric".to_string(), reddb_types::Value::text(input.metric)),
            ("value".to_string(), reddb_types::Value::Float(input.value)),
        ];

        if let Some(timestamp_ns) = input.timestamp_ns {
            fields.push((
                "timestamp".to_string(),
                reddb_types::Value::UnsignedInteger(timestamp_ns),
            ));
        }

        if !input.tags.is_empty() {
            let tags_json = JsonValue::Object(
                input
                    .tags
                    .into_iter()
                    .map(|(key, value)| (key, JsonValue::String(value)))
                    .collect(),
            );
            let tags_bytes = json_to_vec(&tags_json).map_err(|err| {
                crate::RedDBError::Query(format!("failed to serialize timeseries tags: {err}"))
            })?;
            fields.push(("tags".to_string(), reddb_types::Value::Json(tags_bytes)));
        }

        let collection = input.collection;
        let id = self.insert_timeseries_point(&collection, fields, input.metadata)?;
        // Phase 1.1 MVCC universal: stamp xmin on the point so
        // concurrent range scans hide it until COMMIT.
        self.stamp_xmin_if_in_txn(&collection, id);
        refresh_context_index(&db, &collection, id)?;

        Ok(CreateEntityOutput {
            id,
            entity: db.store().get(&collection, id),
        })
    }

    fn get_kv(
        &self,
        collection: &str,
        key: &str,
    ) -> RedDBResult<Option<(reddb_types::Value, crate::storage::EntityId)>> {
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Select, collection)?;
        let resolver = crate::runtime::kv_read::KvReadResolver::for_rest_kv(self, collection)?;
        let Some(record) = resolver.record(key)? else {
            return Ok(None);
        };
        let visible = match self.db().store().get(collection, record.id) {
            Some(entity) => crate::runtime::rls_injection::entity_passes_rls_action(
                self,
                collection,
                reddb_rql::ast::PolicyAction::Select,
                &entity,
            )?,
            None => false,
        };
        Ok(visible.then_some((record.value.unwrap_or(Value::Null), record.id)))
    }

    fn red_config_entry(
        &self,
        key: &str,
    ) -> RedDBResult<Option<(reddb_types::Value, crate::storage::EntityId)>> {
        Ok(self
            .db()
            .store()
            .try_get_config(key)
            .map_err(crate::RedDBError::from)?
            .map(|value| (value, crate::storage::EntityId::new(0))))
    }

    fn delete_kv(&self, collection: &str, key: &str) -> RedDBResult<bool> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        crate::runtime::impl_kv::KvAtomicOps::new(self).delete(
            crate::catalog::CollectionModel::KV,
            collection,
            key,
        )
    }

    fn patch_entity(&self, input: PatchEntityInput) -> RedDBResult<CreateEntityOutput> {
        self.check_patch_by_id(&input)?;
        self.patch_entity_inner(input, None)
    }

    fn delete_entity(&self, input: DeleteEntityInput) -> RedDBResult<DeleteEntityOutput> {
        self.check_change_by_id(reddb_rql::ast::PolicyAction::Delete, &input.collection)?;
        self.delete_entity_inner(input, None)
    }
}

impl RedDBRuntime {
    /// Refuse new rows with values that the caller may not write.
    fn check_new_values<'a>(
        &self,
        collection: &str,
        fields: impl Iterator<Item = (&'a str, &'a Value)> + Clone,
    ) -> RedDBResult<()> {
        crate::reserved_fields::ensure_no_moderation_mark_set(fields.clone(), collection)?;
        self.check_fields_inserted(collection, fields)
    }

    pub(crate) fn create_document_inner(
        &self,
        input: CreateDocumentInput,
        parsed_body: bool,
        suppress_events: bool,
    ) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, &input.collection)?;
        self.check_document_inserted(&input.collection, &input.body)?;
        // They can read rows, so before any lock of the write.
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        let (output, lsn) = loop {
            // A checkpoint holds its gate while it waits for the store lock, so the
            // gate comes first.
            let publication_first = self.vcs_is_versioned(&input.collection)?
                || self.needs_constraint_publication(&input.collection);
            if publication_first {
                // Not possible any more once this thread holds the lock.
                self.checkpoint_before_statement()?;
            }
            let _admission = self.index_store_ref().admit_mutation();
            let branch_locks = publication_first.then(|| self.locks_to_change(&input.collection));
            let _publication = branch_locks.as_ref().map(|locks| locks.lock());
            let constraint_lock =
                crate::application::collection_contract_enforcer::row_constraint_lock(
                    self,
                    &input.collection,
                );
            let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
            let _indexed_mutation = self
                .index_store_ref()
                .begin_indexed_mutation(&input.collection);
            if constraint_lock.is_none()
                && self.index_store_ref().has_unique_index(&input.collection)
            {
                drop(_indexed_mutation);
                continue;
            }
            break (|| -> RedDBResult<(CreateEntityOutput, u64)> {
                let db = self.db();
                let contract = CollectionContractWriteEnforcer::new(self, &db, &input.collection);
                contract.ensure_model(crate::catalog::CollectionModel::Document)?;

                if let JsonValue::Object(ref map) = input.body {
                    crate::reserved_fields::ensure_no_reserved_public_item_fields(
                        map.keys().map(String::as_str),
                        &format!("document '{}'", input.collection),
                    )?;
                }

                // SQL has already parsed the document. Other callers can supply
                // constructed JSON values, and tenant auto-fill can rewrite the
                // body. Retain validation and normalization in both cases.
                let binary = self.binary_document_body_enabled();
                let fields = if parsed_body && self.tenant_column(&input.collection).is_none() {
                    let body = crate::document_body::serialize_document_body(&input.body, binary)?;
                    vec![("body".to_string(), Value::Json(body))]
                } else {
                    let bytes = json_to_vec(&input.body)
                        .map_err(|err| crate::RedDBError::Query(err.to_string()))?;
                    let mut fields = vec![("body".to_string(), Value::Json(bytes))];
                    crate::runtime::mutation::enforce_tenant_fields(
                        self,
                        &input.collection,
                        &mut fields,
                    )?;
                    let (names, values) =
                        crate::runtime::impl_dml_support::pairwise_columns_values(&fields);
                    let body =
                        crate::runtime::impl_dml_support::find_document_body_json(&names, &values)?;
                    fields[0].1 = Value::Json(crate::document_body::serialize_document_body(
                        &body, binary,
                    )?);
                    fields
                };
                self.check_memory_line(
                    &input.collection,
                    crate::runtime::memory_admission::estimate_row_growth(&fields),
                )?;
                let mut row = crate::storage::RowData::new(Vec::new());
                row.named = Some(Box::new(fields.iter().cloned().collect()));
                let candidate = crate::storage::UnifiedEntity::new(
                    crate::storage::EntityId::new(0),
                    crate::storage::EntityKind::TableRow {
                        table: std::sync::Arc::from(input.collection.as_str()),
                        row_id: 0,
                    },
                    crate::storage::EntityData::Row(row),
                );
                ensure_insert_entity_rls(self, &input.collection, &candidate)?;
                self.enforce_unique_fields(&input.collection, &fields)?;

                let mut metadata = input.metadata;
                contract.apply_default_ttl(&mut metadata);
                let with_metadata = !metadata.is_empty();
                let columns: Vec<(&str, reddb_types::Value)> = fields
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.clone()))
                    .collect();
                let mut builder = db.row(&input.collection, columns);

                for (key, value) in metadata {
                    builder = builder.metadata(key, value);
                }

                for node in input.node_links {
                    builder = builder.link_to_node(node);
                }

                for vector in input.vector_links {
                    builder = builder.link_to_vector(vector);
                }

                let create = || -> RedDBResult<crate::storage::EntityId> {
                    let xmin = self
                        .write_xid(&input.collection)
                        .or_else(|| self.graph_insert_xid())
                        .unwrap_or_else(|| self.snapshot_manager().allocate_committed_xid());
                    Ok(builder
                        .save_with_mvcc(Some(xmin), self.vcs_writer_epoch(&input.collection)?)?)
                };
                let (id, records) = if publication_first {
                    (self.with_versioned_graph_insert(create)?, None)
                } else {
                    self.add_row(&input.collection, "document", with_metadata, create)?
                };
                self.index_store_ref()
                    .index_entity_insert(&input.collection, id, &fields)
                    .map_err(crate::RedDBError::Internal)?;
                refresh_context_index(&db, &input.collection, id)?;
                let lsn = self.announce_new_row(&input.collection, "document", id, records)?;
                let output = CreateEntityOutput {
                    id,
                    entity: db.store().get(&input.collection, id),
                };
                Ok((output, lsn))
            })()?;
        };
        // An event is a write to its queue, so only after the locks of this one.
        if !suppress_events {
            self.emit_insert_events_for_collection(&input.collection, &[output.id], &[lsn])?;
        }
        Ok(output)
    }

    /// Writes fields that the server derives from a row back into it. No client
    /// asked for this change, so it is also done in an append-only table.
    pub(crate) fn patch_derived_fields(
        &self,
        input: PatchEntityInput,
    ) -> RedDBResult<CreateEntityOutput> {
        self.patch_entity_inner(input, None)
    }

    /// Only the review worker can resolve a pending row. Public mutations
    /// continue to use the normal read gate, including quarantine.
    pub(crate) fn apply_moderation_decision(
        &self,
        collection: &str,
        reviewed: &crate::storage::UnifiedEntity,
        marker: Option<JsonValue>,
    ) -> RedDBResult<()> {
        let id = reviewed.logical_id();
        let collection = collection.to_owned();
        if let Some(payload) = marker {
            self.patch_entity_inner(
                PatchEntityInput {
                    collection,
                    id,
                    payload,
                    operations: Vec::new(),
                },
                Some(reviewed),
            )?;
        } else {
            self.delete_entity_inner(DeleteEntityInput { collection, id }, Some(reviewed))?;
        }
        Ok(())
    }

    fn mutation_target(
        &self,
        collection: &str,
        id: crate::storage::EntityId,
        action: reddb_rql::ast::PolicyAction,
        reviewed: Option<&crate::storage::UnifiedEntity>,
    ) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
        use reddb_engine::storage::visibility::{
            MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING,
        };
        use reddb_engine::transaction::read::{entity_visibility_check, record_serializable_read};
        let Some(reviewed) = reviewed else {
            return self.get_collection_entity_for_action(collection, id, action);
        };
        // The provider may have completed after a concurrent replacement.
        // Never apply its decision to another version or to a rejected row.
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let store = self.db().store();
        let current = store
            .get_table_row_by_logical_id(collection, id)
            .filter(|row| {
                row.id == reviewed.id
                    && row.xmin == reviewed.xmin
                    && row.xmax == 0
                    && row.sequence_id == reviewed.sequence_id
                    && row.data == reviewed.data
                    && matches!(
                        row.data.as_row().and_then(|data| data.get_field(MODERATION_STATUS_FIELD)),
                        Some(Value::Text(status)) if status.as_ref() == MODERATION_STATUS_PENDING
                    )
                    && entity_visibility_check(&snapshot, row)
            });
        if let Some(row) = &current {
            record_serializable_read(&snapshot, row);
        }
        // Both mutation paths still check the action's RLS policy below.
        Ok(current)
    }

    /// The row a call by id changes, as it is now. The caller holds it, so it
    /// stays like this until the change is stored. The guards keep the
    /// snapshot it was read with.
    #[allow(clippy::type_complexity)]
    fn held_mutation_target(
        &self,
        collection: &str,
        id: crate::storage::EntityId,
        action: reddb_rql::ast::PolicyAction,
        reviewed: Option<&crate::storage::UnifiedEntity>,
    ) -> RedDBResult<(
        Option<crate::storage::UnifiedEntity>,
        (
            crate::runtime::impl_core::CurrentSnapshotGuard,
            reddb_engine::transaction::snapshot::SnapshotRetentionGuard,
        ),
    )> {
        let epoch = self.vcs_writer_epoch(collection)?;
        let in_transaction = self.current_xid().is_some();
        let mut looked_again = in_transaction;
        loop {
            let (snapshot, retention) = self.native_read_snapshot()?;
            let guards = (
                crate::runtime::impl_core::CurrentSnapshotGuard::install(snapshot),
                retention,
            );
            let target = self.mutation_target(collection, id, action, reviewed)?;
            let writer = target
                .as_ref()
                .filter(|row| is_table_row(row))
                .map(|row| epoch.map_or(row.xmax, |epoch| row.branch_xmax(epoch)));
            let Some(writer) = writer else {
                return Ok((target, guards));
            };
            if writer != 0 && !looked_again {
                // Its transaction may have ended by now. Then it has written the
                // row this call is about.
                looked_again = true;
                continue;
            }
            // In a transaction, its COMMIT finds the conflict.
            if !in_transaction {
                self.check_autocommit_predecessor(collection, id, writer)?;
            }
            return Ok((target, guards));
        }
    }

    /// Runs `write`, which stores a version that others see after the COMMIT.
    /// In a transaction, what it logs waits for that COMMIT as well.
    fn log_with_transaction<T>(&self, write: impl FnOnce() -> RedDBResult<T>) -> RedDBResult<T> {
        if crate::storage::unified::UnifiedStore::deferred_store_wal_capture_active() {
            write()
        } else {
            self.with_deferred_store_wal_if_transaction(write)
        }
    }

    fn patch_entity_inner(
        &self,
        input: PatchEntityInput,
        reviewed: Option<&crate::storage::UnifiedEntity>,
    ) -> RedDBResult<CreateEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Update])?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Update, &input.collection)?;
        self.refuse_write_to_a_view(&input.collection)?;
        self.check_legacy_uuid_writable(&input.collection)?;
        let reservation = self.reserve_row(&input.collection, input.id)?;
        let _indexed_mutation = self.begin_row_mutation(&input.collection);
        let branch_locks = (self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection))
        .then(|| self.locks_to_change(&input.collection));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            self,
            &input.collection,
        );
        let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
        let topology_lock = self
            .index_store_ref()
            .collection_topology_lock(&input.collection);
        let topology_guard = topology_lock.read();
        let PatchEntityInput {
            collection,
            id,
            payload,
            operations,
        } = input;
        let db = self.db();
        let store = db.store();
        let Some(_) = store.get_collection(&collection) else {
            return Err(crate::RedDBError::NotFound(format!(
                "collection not found: {collection}"
            )));
        };
        let _held = self.hold_row(&collection, id, reservation)?;
        let (entity, _snapshot) = self.held_mutation_target(
            &collection,
            id,
            reddb_rql::ast::PolicyAction::Update,
            reviewed,
        )?;
        let Some(entity) = entity else {
            return Err(crate::RedDBError::NotFound(format!(
                "entity not found: {}",
                id.raw()
            )));
        };
        if !crate::runtime::rls_injection::entity_passes_rls_action(
            self,
            &collection,
            reddb_rql::ast::PolicyAction::Update,
            &entity,
        )? {
            return Err(crate::RedDBError::NotFound(format!(
                "entity not found: {}",
                id.raw()
            )));
        }
        let keeps_old_version =
            is_table_row(&entity) || self.update_keeps_old_version(&collection)?;
        let patch = || {
            self.apply_loaded_patch_entity(
                collection,
                entity,
                payload,
                operations,
                topology_guard,
                reviewed.is_none(),
            )
        };
        if keeps_old_version {
            self.log_with_transaction(patch)
        } else {
            patch()
        }
    }

    fn delete_entity_inner(
        &self,
        input: DeleteEntityInput,
        reviewed: Option<&crate::storage::UnifiedEntity>,
    ) -> RedDBResult<DeleteEntityOutput> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Delete])?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Delete, &input.collection)?;
        self.refuse_write_to_a_view(&input.collection)?;
        self.check_legacy_uuid_writable(&input.collection)?;
        let reservation = self.reserve_row(&input.collection, input.id)?;
        // A rejected row goes away at once, and no list of old versions has it.
        let _indexed_mutation = if reviewed.is_some() {
            self.index_store_ref()
                .begin_indexed_mutation(&input.collection)
        } else {
            self.begin_row_mutation(&input.collection)
        };
        let branch_locks = (self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection))
        .then(|| self.locks_to_change(&input.collection));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            self,
            &input.collection,
        );
        let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
        let topology_lock = self
            .index_store_ref()
            .collection_topology_lock(&input.collection);
        let topology_guard = topology_lock.read();
        let store = self.db().store();
        // Snapshot row fields before delete so we can mirror the removal
        // into every secondary index. The fetch is best-effort: if the
        // entity is already gone, the delete below is a no-op anyway.
        let held = self.hold_row(&input.collection, input.id, reservation)?;
        let (entity, _snapshot) = self.held_mutation_target(
            &input.collection,
            input.id,
            reddb_rql::ast::PolicyAction::Delete,
            reviewed,
        )?;
        let Some(entity) = entity else {
            return Ok(DeleteEntityOutput {
                deleted: false,
                id: input.id,
            });
        };
        if !crate::runtime::rls_injection::entity_passes_rls_action(
            self,
            &input.collection,
            reddb_rql::ast::PolicyAction::Delete,
            &entity,
        )? {
            return Ok(DeleteEntityOutput {
                deleted: false,
                id: input.id,
            });
        }
        // The outcome of a review is no change by a user, so it sends no event.
        let send_events =
            reviewed.is_none() && self.collection_has_delete_subscriptions(&input.collection);
        let by_batch = send_events || self.update_keeps_old_version(&input.collection)?;
        // The batch marks a row as deleted, like a DELETE does. It does not
        // find a row that waits for its review, because nobody can see that.
        if by_batch || (reviewed.is_none() && is_table_row(&entity)) {
            if by_batch
                && self
                    .db()
                    .collection_contract_arc(&input.collection)
                    .is_some_and(|contract| contract.append_only)
            {
                return Err(crate::RedDBError::InvalidOperation(
                    "append-only collections require their native retirement operation".into(),
                ));
            }
            self.validate_entity_changes(&input.collection, &[], &[entity.id])?;
            let affected = self.log_with_transaction(|| {
                let deleted = self.delete_entities_batch_holding(
                    &input.collection,
                    &[entity.id],
                    topology_guard,
                    None,
                    send_events,
                    false,
                    Some(held),
                )?;
                #[cfg(test)]
                self.index_store_ref().mutation_test_hook(
                    &input.collection,
                    crate::runtime::MutationTestPhase::BeforeEvents,
                );
                if send_events {
                    self.emit_delete_events(&input.collection, &deleted)?;
                }
                Ok(deleted.affected)
            })?;
            if affected > 0 {
                self.note_table_write(&input.collection);
            }
            return Ok(DeleteEntityOutput {
                deleted: affected > 0,
                id: input.id,
            });
        }
        let pre_delete_fields = entity_row_fields_snapshot(&entity);
        // Store delete first (source of truth). Crash between here and index removal
        // leaves the entity invisible to most queries but recoverable; the reverse
        // (remove index first, then crash) leaves the entity permanently orphaned.
        let (removed, records) = self.remove_rows(&input.collection, "entity", &[entity.id])?;
        let deleted = !removed.is_empty();
        if deleted {
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                &input.collection,
                crate::runtime::MutationTestPhase::StoragePublished,
            );
            store.context_index().remove_entity(entity.id);
            // Secondary index maintenance — surface only registry-shape
            // errors; missing-index removals are tolerated inside the call.
            if !pre_delete_fields.is_empty() {
                self.index_store_ref()
                    .index_entity_delete(&input.collection, entity.id, &pre_delete_fields)
                    .map_err(crate::RedDBError::Internal)?;
            }
            drop(topology_guard);
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                &input.collection,
                crate::runtime::MutationTestPhase::BeforeEvents,
            );
            self.announce_removed_rows(&input.collection, "entity", &removed, records)?;
        }
        Ok(DeleteEntityOutput {
            deleted,
            id: input.id,
        })
    }
}

enum ParallelColumnarBatchResult {
    Inserted(Vec<crate::storage::EntityId>),
    Fallback(Vec<Vec<reddb_types::Value>>),
}

impl RedDBRuntime {
    /// Whether rows need the mutation engine because the table has a tenant
    /// column, row policies, synchronous moderation or versioning. The
    /// columnar writers apply none of these.
    fn insert_needs_named_rows(&self, collection: &str) -> RedDBResult<bool> {
        Ok(self.tenant_column(collection).is_some()
            || (crate::runtime::execution_context::row_policies_limit_caller()
                && crate::runtime::rls_injection::rls_is_enabled(self, collection))
            || self
                .collection_moderate_policy(collection)
                .is_some_and(|p| p.sync_gate)
            || self.vcs_is_versioned(collection)?)
    }

    /// Whether a prevalidated insert must check column types after all. A text
    /// value for a SECRET or PASSWORD column is not encrypted or hashed, so it
    /// must be refused. SQL `INSERT` has already prepared its values.
    fn insert_needs_typed_secrets(&self, collection: &str) -> bool {
        !crate::runtime::execution_context::SqlInsertScope::covers(collection)
            && self
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    contract.declared_columns.iter().any(|column| {
                        matches!(
                            reddb_types::DataType::from_sql_name(&column.data_type),
                            Some(reddb_types::DataType::Secret | reddb_types::DataType::Password)
                        )
                    })
                })
    }

    /// Direct columnar batch insert for PGWire `COPY ... FROM STDIN`.
    /// Normalizes and validates uniqueness directly over `Vec<Vec<Value>>` +
    /// shared `Arc<Vec<String>>` when no per-row features (TTL, VCS, tenant
    /// discriminator, RLS, sync moderation, generated/CHECK expressions) need
    /// named-field materialization; falls back cleanly to
    /// `create_rows_batch_internal` otherwise.
    pub(crate) fn create_rows_batch_columnar_count(
        &self,
        collection: String,
        column_names: std::sync::Arc<Vec<String>>,
        rows: Vec<Vec<reddb_types::Value>>,
        suppress_events: bool,
    ) -> RedDBResult<usize> {
        self.create_rows_batch_columnar_ids(collection, column_names, rows, suppress_events, None)
            .map(|ids| ids.len())
    }

    /// The same, and which rows it stored, in the order of `rows`. They are in
    /// `stored` as well, if the statement answers with them.
    pub(crate) fn create_rows_batch_columnar_ids(
        &self,
        collection: String,
        column_names: std::sync::Arc<Vec<String>>,
        rows: Vec<Vec<reddb_types::Value>>,
        suppress_events: bool,
        mut stored: Option<&mut Vec<CreateEntityOutput>>,
    ) -> RedDBResult<Vec<crate::storage::EntityId>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        self.check_insert_columns(&collection, column_names.iter().map(String::as_str))?;
        let columns = || column_names.iter().map(String::as_str);
        let values = rows.iter().flat_map(|row| columns().zip(row));
        // Not for every value of a long COPY.
        if columns().any(crate::reserved_fields::is_moderation_mark) {
            crate::reserved_fields::ensure_no_moderation_mark_set(values.clone(), &collection)?;
        }
        self.check_fields_inserted(&collection, values)?;
        let given_columns = std::sync::Arc::clone(&column_names);
        let (mut column_names, mut rows) = (column_names, rows);
        let columnar = !self.insert_needs_named_rows(&collection)?;
        let mut left_out = Vec::new();
        if columnar {
            let db = self.db();
            let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
            if let Some(stored) = contract.complete_columnar_rows(&column_names, &mut rows)? {
                column_names = std::sync::Arc::new(stored);
            }
            // Several rows share the column list of the table and have `NULL`
            // for the rest. One row stores only its own columns.
            if let Some(contract) = (rows.len() > 1)
                .then(|| db.collection_contract_arc(&collection))
                .flatten()
            {
                let names = contract.declared_columns.iter().map(|column| &column.name);
                left_out.extend(names.filter(|name| !column_names.contains(name)).cloned());
            }
        }
        let mut rows_slot = Some(rows);
        if columnar {
            // M-14 Pillar 1A: for multi-row resident single-PK batches, run
            // contract normalization, intra-batch PK uniqueness, entity
            // construction, and WAL record serialization 100% OUTSIDE all
            // locks in parallel across cores, holding `row_constraint_lock`
            // ONLY for the ~20 µs hash-probe + segment-append + WAL-enqueue
            // critical section before awaiting coalesced `fdatasync`.
            // One row of a saved table comes here when only the disk can tell
            // that its key is new, as for a text key. This writer reads the
            // disk before it locks.
            let saved = || {
                self.db()
                    .store()
                    .get_collection(&collection)
                    .is_some_and(|manager| manager.has_backing())
            };
            if rows_slot.as_ref().is_some_and(|r| r.len() > 1) || saved() {
                let taken_rows = rows_slot.take().expect("rows present");
                match self.try_create_rows_batch_columnar_parallel(
                    &collection,
                    &column_names,
                    &left_out,
                    taken_rows,
                    suppress_events,
                    stored.as_deref_mut(),
                )? {
                    ParallelColumnarBatchResult::Inserted(ids) => {
                        rows_are_unlocked();
                        return Ok(ids);
                    }
                    ParallelColumnarBatchResult::Fallback(recovered) => {
                        rows_slot = Some(recovered);
                    }
                }
            }
            let branch_store = self.db().store();
            let (inserted, pending_wal) = {
                let branch_locks = self
                    .needs_constraint_publication(&collection)
                    .then(|| self.locks_to_change(&collection));
                let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
                let constraint_lock =
                    crate::application::collection_contract_enforcer::row_constraint_lock(
                        self,
                        &collection,
                    );
                // An `INSERT` of literals comes here without a plan.
                let _table_lock = (constraint_lock.is_some() && is_unexplained()).then(|| {
                    let contract = self.db().collection_contract_arc(&collection);
                    let rules = contract.map_or_else(Vec::new, |contract| {
                        reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract)
                    });
                    let rows = rows_slot.as_ref().map_or(0, Vec::len);
                    InsertTableLock::because(self.insert_table_lock_reason(
                        &collection,
                        &rules,
                        rows,
                    ))
                });
                let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
                let rows_ref = rows_slot.as_mut().expect("rows present");
                self.check_batch_size(rows_ref.len())?;
                self.check_db_size()?;
                let db = self.db();
                let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
                contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;
                if contract.normalize_and_check_columnar_batch(&column_names, rows_ref)? {
                    let engine = {
                        let e = self.mutation_engine();
                        if suppress_events {
                            e.with_suppress_events()
                        } else {
                            e
                        }
                    };
                    let taken_rows = rows_slot.take().expect("rows present");
                    let defer = taken_rows.len() == 1 && _branch_publication.is_none();
                    // Only single-row commits carry undo across this lock boundary.
                    // A batch must finish its WAL wait inside bulk_insert so a
                    // failure rolls back resident rows before indexes and CDC publish.
                    let (result, pending) = engine.apply_columnar_after_contract_unique_deferred(
                        collection.clone(),
                        std::sync::Arc::clone(&column_names),
                        taken_rows,
                        &left_out,
                        defer,
                        _constraint_guard.is_some(),
                    )?;
                    if let Some(stored) = stored.as_deref_mut() {
                        *stored = rows_as_stored(&branch_store, &collection, &result.ids);
                    }
                    (Some(result.ids), pending)
                } else {
                    (None, None)
                }
            };
            // The single-row path can still coalesce the WAL flush outside the locks.
            if let Some(pending) = pending_wal {
                self.complete_pending_single_row_commit(pending)?;
            }
            if let Some(ids) = inserted {
                rows_are_unlocked();
                return Ok(ids);
            }
        }
        // Fallback: materialize `CreateRowInput` for tables with TTL/VCS/RLS/
        // tenant/moderation/generated/CHECK/subset columns. It checks the
        // rights on the columns again, so only those of the statement go there.
        let inputs = rows_slot
            .expect("rows retained on fallback")
            .into_iter()
            .map(|values| CreateRowInput {
                collection: collection.clone(),
                fields: column_names
                    .iter()
                    .cloned()
                    .zip(values)
                    .filter(|(name, _)| given_columns.contains(name))
                    .collect(),
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            })
            .collect();
        let batch = CreateRowsBatchInput {
            collection,
            rows: inputs,
            suppress_events,
        };
        let (_, outputs, pending) =
            self.create_rows_batch_internal(batch, stored.is_some(), false)?;
        debug_assert!(pending.is_none());
        let ids = outputs.iter().map(|output| output.id).collect();
        if let Some(stored) = stored {
            *stored = outputs;
        }
        Ok(ids)
    }

    /// Parallel lock-free-prep multi-row columnar batch insert (`M-14` Pillar 1A).
    ///
    /// Moves ~85% of per-batch CPU (contract normalization, intra-batch PK
    /// uniqueness validation, packed PK hash-key encoding, `UnifiedEntity`
    /// construction, ID/row_id/sequence reservation, and WAL record
    /// serialization) completely OUTSIDE `row_constraint_lock` and
    /// `vault_publication_lock`, so 8 cores run batch preparation in full
    /// parallel and only enter the ~20 µs critical section to check PK absence,
    /// append into `GrowingSegment`, enqueue the pre-serialized WAL frame, and
    /// insert PK postings — dropping all locks BEFORE awaiting the coalesced
    /// `fdatasync`.
    fn try_create_rows_batch_columnar_parallel(
        &self,
        collection: &str,
        column_names: &std::sync::Arc<Vec<String>>,
        left_out: &[String],
        rows: Vec<Vec<reddb_types::Value>>,
        suppress_events: bool,
        stored: Option<&mut Vec<CreateEntityOutput>>,
    ) -> RedDBResult<ParallelColumnarBatchResult> {
        use reddb_types::Value;
        use std::sync::Arc;

        let is_primary = self.primary_replication().is_some();
        if rows.is_empty()
            || collection.starts_with("red.")
            || self.needs_constraint_publication(collection)
            || self.current_xid().is_some()
            || crate::storage::UnifiedStore::deferred_store_wal_capture_active()
            || (is_primary && (!self.can_fuse_autocommit_primary_insert() || rows.len() > 256))
        {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }

        // This writer never reaches the mutation engine, which makes these
        // checks for every other insert.
        self.admit_row_insert(collection)?;
        self.check_batch_size(rows.len())?;
        self.check_db_size()?;

        let db = self.db();
        let store = db.store();
        if store.context_index().is_collection_enabled(collection) {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }

        let Some(contract) = db.collection_contract_arc(collection) else {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        };
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.default_ttl_ms.is_some()
        {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }
        let rules = reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract);
        if rules.len() != 1 || rules[0].columns.len() != 1 {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }
        let pk_rule = &rules[0];
        let Some(pk_slot) = column_names.iter().rposition(|c| c == &pk_rule.columns[0]) else {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        };

        let Some(manager) = store.get_collection(collection) else {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        };

        let idx_store = self.index_store_ref();
        let unique_indexes = idx_store.unique_indexes(collection);
        if unique_indexes.len() != 1
            || unique_indexes[0].columns.len() != 1
            || !unique_indexes[0].columns[0].eq_ignore_ascii_case(&pk_rule.columns[0])
            || idx_store.needs_auto_id_index_for_schema(
                collection,
                column_names,
                store.config().auto_index_id,
            )
        {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }
        let pk_pocket = unique_indexes[0].hash_lookup_name();
        let pk_hash_gen = idx_store.hash.topology_generation();
        let Some(pk_hash_index) = idx_store.hash.index_handle(collection, &pk_pocket) else {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        };

        let all_indices = idx_store.list_indices(collection);
        let pk_only = all_indices.len() == 1 && all_indices[0].is_hash();

        if manager.column_schema().is_none() {
            manager.set_column_schema_if_empty(column_names.as_ref().clone());
        }
        let Some(shared_schema) = manager.column_schema() else {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        };
        let places = crate::runtime::mutation::places_in_shared_columns(
            &shared_schema,
            column_names,
            left_out,
        );
        let (target_schema, places) = if shared_schema.as_slice() == column_names.as_slice() {
            (shared_schema, None)
        } else if places.is_some() && shared_schema.len() == column_names.len() {
            // The same columns in another order: the other writer sorts them.
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        } else if places.is_some() {
            (shared_schema, places)
        } else {
            // The shared list is from before an `ADD COLUMN`. These rows keep
            // their own, as they do in the other writer.
            (Arc::clone(column_names), None)
        };
        let schema_epoch = manager.column_schema_epoch();
        let ddl_epoch = self.ddl_epoch();

        // ── PHASE 1: 100% LOCK-FREE PARALLEL CPU PREPARATION ────────────────
        let contract_enforcer = CollectionContractWriteEnforcer::new(self, &db, collection);
        contract_enforcer.ensure_model(crate::catalog::CollectionModel::TABLE)?;
        let mut rows = rows;
        if !contract_enforcer.normalize_columnar_rows_in_place(column_names, &mut rows)? {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }
        // The keys below go into the index as they are.
        if idx_store.has_uuid_columns(collection)
            && rows.iter().filter_map(|row| row.get(pk_slot)).any(|key| {
                idx_store
                    .bind_column_value(collection, &pk_rule.columns[0], key)
                    .is_some()
            })
        {
            return Ok(ParallelColumnarBatchResult::Fallback(rows));
        }

        // Single-pass PK non-null check, intra-batch uniqueness verification,
        // and packed zero-per-row-alloc PK hash-key encoding.
        enum IntraBatchSeen {
            MonotonicI64(Option<(i64, usize)>),
            MapI64(std::collections::HashMap<i64, usize>),
            MapBytes(std::collections::HashMap<Vec<u8>, usize>),
        }
        #[inline]
        fn value_tag(v: &Value) -> u8 {
            match v {
                Value::Integer(_) | Value::BigInt(_) => 1,
                Value::UnsignedInteger(_) => 2,
                Value::Float(_) => 3,
                Value::Text(_) => 4,
                Value::Boolean(_) => 5,
                Value::Uuid(_) => 6,
                Value::Date(_) => 7,
                Value::Timestamp(_) => 8,
                Value::Decimal { .. } => 9,
                Value::Blob(_) => 10,
                _ => 15,
            }
        }
        let n = rows.len();
        let mut seen = IntraBatchSeen::MonotonicI64(None);
        let mut pk_buf: Vec<u8> = Vec::with_capacity(n.saturating_mul(8));
        let mut pk_ranges: Vec<(usize, usize)> = Vec::with_capacity(n);
        let mut pk_stripes = 0u64;
        let mut stack = [0u8; 16];
        let mut key_buf: Vec<u8> = Vec::new();
        for (row_index, row) in rows.iter().enumerate() {
            let val = match row.get(pk_slot) {
                Some(Value::Null) | None if pk_rule.primary_key => {
                    return Err(crate::RedDBError::Query(format!(
                        "primary key '{}' in collection '{}' requires non-null column '{}'",
                        pk_rule.name, collection, pk_rule.columns[0]
                    )));
                }
                Some(Value::Null) | None => {
                    return Ok(ParallelColumnarBatchResult::Fallback(rows));
                }
                Some(v) => v,
            };
            match &mut seen {
                IntraBatchSeen::MonotonicI64(max_seen) => match *val {
                    Value::BigInt(v) | Value::Integer(v) => {
                        if let Some((prev_v, prev_idx)) = *max_seen {
                            if v > prev_v {
                                *max_seen = Some((v, row_index));
                            } else if v == prev_v {
                                return Err(crate::RedDBError::Query(format!(
                                    "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                    pk_rule.name,
                                    collection,
                                    prev_idx + 1,
                                    row_index + 1
                                )));
                            } else {
                                let mut map = std::collections::HashMap::with_capacity(n);
                                for (p_idx, prior) in rows[..row_index].iter().enumerate() {
                                    if let Some(Value::BigInt(p) | Value::Integer(p)) =
                                        prior.get(pk_slot)
                                    {
                                        map.insert(*p, p_idx);
                                    }
                                }
                                if let Some(prev) = map.insert(v, row_index) {
                                    return Err(crate::RedDBError::Query(format!(
                                        "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                        pk_rule.name,
                                        collection,
                                        prev + 1,
                                        row_index + 1
                                    )));
                                }
                                seen = IntraBatchSeen::MapI64(map);
                            }
                        } else {
                            *max_seen = Some((v, row_index));
                        }
                    }
                    _ => {
                        let mut map = std::collections::HashMap::with_capacity(n);
                        for (p_idx, prior) in rows[..row_index].iter().enumerate() {
                            if let Some(p) = prior.get(pk_slot) {
                                let mut b = Vec::with_capacity(17);
                                b.push(value_tag(p));
                                let enc = crate::runtime::value_to_bytes_cow(p, &mut stack);
                                b.extend_from_slice(&enc);
                                map.insert(b, p_idx);
                            }
                        }
                        key_buf.clear();
                        key_buf.push(value_tag(val));
                        let enc = crate::runtime::value_to_bytes_cow(val, &mut stack);
                        key_buf.extend_from_slice(&enc);
                        if let Some(prev) = map.insert(key_buf.clone(), row_index) {
                            return Err(crate::RedDBError::Query(format!(
                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                pk_rule.name,
                                collection,
                                prev + 1,
                                row_index + 1
                            )));
                        }
                        seen = IntraBatchSeen::MapBytes(map);
                    }
                },
                IntraBatchSeen::MapI64(map_i64) => match *val {
                    Value::BigInt(v) | Value::Integer(v) => {
                        if let Some(prev) = map_i64.insert(v, row_index) {
                            return Err(crate::RedDBError::Query(format!(
                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                pk_rule.name,
                                collection,
                                prev + 1,
                                row_index + 1
                            )));
                        }
                    }
                    _ => {
                        let mut map =
                            std::collections::HashMap::with_capacity(map_i64.len() + n - row_index);
                        for (&k, &idx) in map_i64.iter() {
                            let mut b = Vec::with_capacity(9);
                            b.push(1);
                            b.extend_from_slice(&k.to_le_bytes());
                            map.insert(b, idx);
                        }
                        key_buf.clear();
                        key_buf.push(value_tag(val));
                        let enc = crate::runtime::value_to_bytes_cow(val, &mut stack);
                        key_buf.extend_from_slice(&enc);
                        if let Some(prev) = map.insert(key_buf.clone(), row_index) {
                            return Err(crate::RedDBError::Query(format!(
                                "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                                pk_rule.name,
                                collection,
                                prev + 1,
                                row_index + 1
                            )));
                        }
                        seen = IntraBatchSeen::MapBytes(map);
                    }
                },
                IntraBatchSeen::MapBytes(map_bytes) => {
                    key_buf.clear();
                    key_buf.push(value_tag(val));
                    let enc = crate::runtime::value_to_bytes_cow(val, &mut stack);
                    key_buf.extend_from_slice(&enc);
                    if let Some(prev) = map_bytes.insert(key_buf.clone(), row_index) {
                        return Err(crate::RedDBError::Query(format!(
                            "batch insert violates uniqueness rule '{}' in collection '{}' between rows {} and {}",
                            pk_rule.name,
                            collection,
                            prev + 1,
                            row_index + 1
                        )));
                    }
                }
            }
            let start = pk_buf.len();
            let enc = crate::runtime::value_to_bytes_cow(val, &mut stack);
            pk_buf.extend_from_slice(&enc);
            pk_ranges.push((start, pk_buf.len()));
            pk_stripes |=
                1 << crate::application::collection_contract_enforcer::pk_value_stripe(val);
        }

        // Snapshot secondary indexed columns (skipped entirely on PK-only tables).
        let (extra_indexed_schema, extra_indexed_slots): (Vec<String>, Vec<usize>) = if pk_only {
            (Vec::new(), Vec::new())
        } else {
            let indexed_cols = idx_store.indexed_columns_set(collection);
            let mut s = Vec::with_capacity(indexed_cols.len());
            let mut slots = Vec::with_capacity(indexed_cols.len());
            for (idx, name) in column_names.iter().enumerate() {
                if indexed_cols.contains(name) {
                    s.push(name.clone());
                    slots.push(idx);
                }
            }
            if s.len() < indexed_cols.len() {
                (
                    column_names.as_ref().clone(),
                    (0..column_names.len()).collect(),
                )
            } else {
                (s, slots)
            }
        };
        let mut extra_indexed_rows: Vec<Vec<Value>> = if !extra_indexed_slots.is_empty() {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };

        let hypertable_ts_col_idx: Option<usize> =
            db.hypertables().get(collection).and_then(|spec| {
                column_names
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&spec.time_column))
            });
        let mut hypertable_timestamps: Vec<u64> = if hypertable_ts_col_idx.is_some() {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };

        let growth_bytes =
            crate::runtime::memory_admission::estimate_columnar_rows_growth(column_names, &rows);
        let index_growth_bytes = idx_store.estimate_columnar_insert_growth(
            collection,
            column_names,
            &rows,
            store.config().auto_index_id,
        );
        let growth_bytes = growth_bytes.saturating_add(index_growth_bytes);
        self.check_memory_line(collection, growth_bytes)?;
        let _reservation = self.admit_non_evictable_growth_lazy(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            || format!("insert into {collection}"),
            growth_bytes,
        )?;

        // Reserve IDs, row_ids, and sequences with 3 single atomic fetch_adds,
        // construct all N entities, and PRE-SERIALIZE all N WAL records
        // completely outside all locks!
        let mut eid_range = store.reserve_entity_ids(n as u64);
        let mut rid_range = manager.reserve_row_ids(n as u64);
        let base_seq = manager.reserve_sequence_range(n as u64);
        let writer_xid = self.snapshot_manager().allocate_committed_xid();
        let table_arc: Arc<str> = Arc::from(collection);
        let batch_now = crate::storage::UnifiedEntity::now_unix_secs();
        let batch_bloom = crate::storage::UnifiedEntity::schema_field_bloom(&target_schema);
        let mut entities: Vec<crate::storage::UnifiedEntity> = Vec::with_capacity(n);
        for (i, values) in rows.into_iter().enumerate() {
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
            if !extra_indexed_slots.is_empty() {
                let mut snap = Vec::with_capacity(extra_indexed_slots.len());
                for &slot in &extra_indexed_slots {
                    snap.push(values[slot].clone());
                }
                extra_indexed_rows.push(snap);
            }
            let mut row = crate::storage::RowData::new(match &places {
                Some(places) => crate::runtime::mutation::put_in_places(values, places),
                None => values,
            });
            row.schema = Some(Arc::clone(&target_schema));
            let eid = crate::storage::EntityId::new(
                eid_range
                    .next()
                    .expect("reserved entity-id range exhausted"),
            );
            let rid = rid_range.next().expect("reserved row-id range exhausted");
            let mut entity = crate::storage::UnifiedEntity::new_at_with_bloom(
                eid,
                crate::storage::EntityKind::TableRow {
                    table: Arc::clone(&table_arc),
                    row_id: rid,
                },
                crate::storage::EntityData::Row(row),
                batch_now,
                batch_bloom,
            );
            entity.ensure_table_logical_id();
            entity.sequence_id = base_seq + i as u64;
            entity.set_xmin(writer_xid);
            entities.push(entity);
        }

        let (pre_serialized, preframed_wal) = if is_primary {
            let pre_ser = if store.is_paged() || store.config().embedded_wal_path.is_some() {
                Some(
                    crate::storage::UnifiedStore::serialize_entity_records_batch(
                        &entities,
                        store.format_version(),
                    ),
                )
            } else {
                None
            };
            (pre_ser, None)
        } else if store.is_paged() || store.config().embedded_wal_path.is_some() {
            // M-15 Slice 2: serialize the entire `BulkUpsertEntityRecords` action
            // into one flat buffer and precompute both per-row checkpoint proofs
            // and the outer WAL frame CRC32 state OFF-LOCK in parallel!
            let canonical = crate::storage::UnifiedStore::canonical_collection(collection);
            let prep = crate::storage::unified::store::PreparedBulkWalAction::build(
                canonical,
                &entities,
                store.format_version(),
            )
            .map_err(|e| crate::RedDBError::Internal(format!("preframe bulk WAL: {e}")))?;
            (None, Some(prep))
        } else {
            (None, None)
        };
        let primary_entity_bytes = is_primary.then(|| {
            let fv = store.format_version();
            entities
                .iter()
                .map(|e| crate::storage::UnifiedStore::serialize_entity(e, fv))
                .collect::<Vec<_>>()
        });

        // Pre-probe the published disk base for PK disjointness OUTSIDE
        // `row_constraint_lock` (`B-35a`) so post-checkpoint batches never hold
        // table locks across B-tree seeks or pin index trees during checkpoints.
        let pk_published_precheck = pk_hash_index.precheck_published_packed(&pk_buf, &pk_ranges);
        #[cfg(test)]
        if let Some(pause) = crate::runtime::SAVED_KEYS_READ.take() {
            pause();
        }

        if hypertable_ts_col_idx.is_some() {
            crate::runtime::chunk_list::list_chunks_of_new_rows(&db, collection, &entities);
        }

        // ── PHASE 2: MICRO-CRITICAL SECTION (~20 µs) ────────────────────────
        let constraint_lock =
            crate::application::collection_contract_enforcer::row_constraint_lock_for_manager(
                &manager,
            );
        let (ids, pending_wal, staged_primary) = {
            // The keys are enough: if one of them is in the index, or may be,
            // the batch goes on to the writer that locks the table. A point
            // UPDATE keeps its lock while it waits for the disk (B-801).
            let _constraint_guard = constraint_lock.lock_pk_stripes(pk_stripes);
            let topology_lock = idx_store.collection_topology_lock(collection);
            let _topology_guard = topology_lock.read();
            let drifted = self.ddl_epoch() != ddl_epoch
                || self.needs_constraint_publication(collection)
                || manager.column_schema_epoch() != schema_epoch
                || idx_store.hash.topology_generation() != pk_hash_gen
                || idx_store.needs_auto_id_index_for_schema(
                    collection,
                    column_names,
                    store.config().auto_index_id,
                )
                || (is_primary && !self.can_fuse_autocommit_primary_insert());
            if drifted
                || pk_hash_index.any_key_present_packed_with_precheck(
                    &pk_buf,
                    &pk_ranges,
                    pk_published_precheck,
                )
            {
                // Back to the order of `column_names`.
                let back = places.map(|places| {
                    let place = |at| places.iter().position(|place| *place == Some(at));
                    (0..column_names.len()).map(place).collect::<Vec<_>>()
                });
                let recovered: Vec<Vec<Value>> = entities
                    .into_iter()
                    .map(|e| match (e.data, &back) {
                        (crate::storage::EntityData::Row(r), None) => r.columns,
                        (crate::storage::EntityData::Row(r), Some(back)) => {
                            crate::runtime::mutation::put_in_places(r.columns, back)
                        }
                        _ => unreachable!("parallel batch only builds TableRow entities"),
                    })
                    .collect();
                return Ok(ParallelColumnarBatchResult::Fallback(recovered));
            }

            let _publication = idx_store.begin_insert_publication(collection, writer_xid);
            let (ids, pending_wal, staged_primary) = if is_primary {
                // M-07 Part 6B: hold `vault_publication_lock` continuously across
                // staging + `RBO1`/`RCB1` outbox enqueue so user rows and their
                // replication outbox fuse into ONE atomic `.rdb` WAL `TxCommitBatch`
                // and drop all locks BEFORE awaiting the single coalesced `fdatasync`.
                let _pub_guard = store.vault_publication_lock.lock();
                let (ids, row_action) = store
                    .bulk_insert_preserialized_staged(
                        collection,
                        &manager,
                        entities,
                        pre_serialized,
                    )
                    .map_err(crate::runtime::mutation::entity_write_error)?;
                match self.enqueue_autocommit_primary_batch_outbox_with_actions(
                    collection,
                    &ids,
                    "row",
                    primary_entity_bytes.expect("primary bytes pre-serialized"),
                    row_action,
                ) {
                    Ok((cdc_lsns, staged)) => (ids, None, Some((cdc_lsns, staged))),
                    Err(err) => {
                        for id in &ids {
                            let _ = store.apply_replayed_action(
                                &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
                                    collection: collection.to_string(),
                                    entity_id: id.raw(),
                                },
                                true,
                            );
                        }
                        return Err(err);
                    }
                }
            } else {
                let (ids, pending_wal) = store
                    .bulk_insert_preframed_enqueued(collection, &manager, entities, preframed_wal)
                    .map_err(crate::runtime::mutation::entity_write_error)?;
                (ids, pending_wal, None)
            };

            let index_res: RedDBResult<()> = if pk_only {
                pk_hash_index
                    .insert_packed_batch(&pk_buf, &pk_ranges, &ids)
                    .map_err(|e| crate::RedDBError::Internal(e.to_string()))
            } else {
                idx_store
                    .index_entity_insert_columnar_batch(
                        collection,
                        &ids,
                        &extra_indexed_schema,
                        &extra_indexed_rows,
                    )
                    .map_err(crate::RedDBError::Internal)
            };
            if let Err(err) = index_res {
                if let Some((_, staged)) = staged_primary {
                    self.abort_staged_primary_outbox(staged, "secondary index insert failed");
                }
                let _pub_guard = store.vault_publication_lock.lock();
                for id in &ids {
                    let _ = store.apply_replayed_action(
                        &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
                            collection: collection.to_string(),
                            entity_id: id.raw(),
                        },
                        true,
                    );
                }
                return Err(err);
            }
            if let Some(stored) = stored {
                *stored = rows_as_stored(&store, collection, &ids);
            }
            (ids, pending_wal, staged_primary)
        };

        // ── PHASE 3: LOCK-FREE FDATASYNC + CDC + RESULT CACHE ───────────────
        if let Some((cdc_lsns, staged)) = staged_primary {
            self.complete_staged_primary_outbox_with_rollback(staged, || {
                {
                    let _pub_guard = store.vault_publication_lock.lock();
                    for id in &ids {
                        let _ = store.apply_replayed_action(
                            &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
                                collection: collection.to_string(),
                                entity_id: id.raw(),
                            },
                            true,
                        );
                    }
                }
                if pk_only {
                    pk_hash_index.remove_packed_batch(&pk_buf, &pk_ranges, &ids);
                } else {
                    for (&id, row_vals) in ids.iter().zip(extra_indexed_rows.iter()) {
                        let fields: Vec<(String, Value)> = extra_indexed_schema
                            .iter()
                            .cloned()
                            .zip(row_vals.iter().cloned())
                            .collect();
                        let _ = idx_store.index_entity_delete(collection, id, &fields);
                    }
                }
            })?;
            if !hypertable_timestamps.is_empty() {
                let registry = db.hypertables();
                for ts_ns in hypertable_timestamps {
                    let _ = registry.route(collection, ts_ns);
                }
            }
            self.invalidate_result_cache();
            if !suppress_events {
                self.emit_insert_events_for_collection(collection, &ids, &cdc_lsns)?;
            }
            return Ok(ParallelColumnarBatchResult::Inserted(ids));
        }
        if let Some((pending, embedded_fallback)) = pending_wal {
            if let Err(err) =
                store.complete_preframed_batch_commit(collection, &ids, pending, embedded_fallback)
            {
                if pk_only {
                    pk_hash_index.remove_packed_batch(&pk_buf, &pk_ranges, &ids);
                } else {
                    for (&id, row_vals) in ids.iter().zip(extra_indexed_rows.iter()) {
                        let fields: Vec<(String, Value)> = extra_indexed_schema
                            .iter()
                            .cloned()
                            .zip(row_vals.iter().cloned())
                            .collect();
                        let _ = idx_store.index_entity_delete(collection, id, &fields);
                    }
                }
                return Err(crate::RedDBError::Internal(format!("{err:?}")));
            }
        }
        if !hypertable_timestamps.is_empty() {
            let registry = db.hypertables();
            for ts_ns in hypertable_timestamps {
                let _ = registry.route(collection, ts_ns);
            }
        }
        self.invalidate_result_cache();
        let lsns = self.cdc_emit_insert_batch_no_cache_invalidate(collection, &ids, "row")?;
        if !suppress_events {
            self.emit_insert_events_for_collection(collection, &ids, &lsns)?;
        }
        Ok(ParallelColumnarBatchResult::Inserted(ids))
    }

    /// PK-striped single-row columnar insert fast path driven by
    /// `FastParamInsertPlan`.
    ///
    /// Normalizes the row outside all locks, hashes the normalized single
    /// primary key into 1 of 64 stripes (`lock_pk_stripe`), checks the unique
    /// hash pocket with zero heap allocations, enqueues the row into
    /// `WalDurableGrouped`, releases the stripe lock before awaiting the
    /// coalesced `fsync`, and seamlessly falls back to
    /// `create_rows_batch_columnar_count` on any schema/DDL drift, or when a
    /// saved table cannot rule the key out without reading the disk.
    ///
    /// `row` has the values of `plan.given_columns`. The stored row is in the
    /// answer if `returning` is set.
    pub(crate) fn create_single_row_columnar_fast(
        &self,
        plan: &crate::runtime::FastParamInsertPlan,
        mut row: Vec<reddb_types::Value>,
        returning: bool,
    ) -> RedDBResult<(usize, Option<CreateEntityOutput>)> {
        let mut columns = std::sync::Arc::clone(&plan.given_columns);
        let fast_eligible = plan.single_pk_stripe.is_some()
            && self.ddl_epoch() == plan.ddl_epoch
            && !self.needs_constraint_publication(&plan.table)
            && self.tenant_column(&plan.table).is_none()
            && !(crate::runtime::execution_context::row_policies_limit_caller()
                && crate::runtime::rls_injection::rls_is_enabled(self, &plan.table))
            && !self
                .collection_moderate_policy(&plan.table)
                .is_some_and(|p| p.sync_gate)
            && !self.vcs_is_versioned(&plan.table)?;

        if fast_eligible {
            let pk_spec = plan.single_pk_stripe.as_ref().expect("checked above");
            self.check_batch_size(1)?;
            self.check_db_size()?;
            let db = self.db();
            let contract = CollectionContractWriteEnforcer::new(self, &db, &plan.table);
            contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;
            if !std::sync::Arc::ptr_eq(&columns, &plan.column_names) {
                let one = std::slice::from_mut(&mut row);
                match contract.complete_columnar_rows(&columns, one)? {
                    Some(stored) if stored == *plan.column_names => {
                        columns = std::sync::Arc::clone(&plan.column_names);
                    }
                    Some(stored) => columns = std::sync::Arc::new(stored),
                    None => {}
                }
            }
            if std::sync::Arc::ptr_eq(&columns, &plan.column_names)
                && contract.normalize_columnar_single_row_in_place(&columns, &mut row)?
            {
                let pk_val = row.get(pk_spec.col_slot);
                if matches!(pk_val, None | Some(reddb_types::Value::Null))
                    && pk_spec.rule.primary_key
                {
                    return Err(crate::RedDBError::Query(format!(
                        "primary key '{}' in collection '{}' requires non-null column '{}'",
                        pk_spec.rule.name, plan.table, pk_spec.rule.columns[0]
                    )));
                }
                let stripe = pk_val.map_or(0, |v| {
                    crate::application::collection_contract_enforcer::pk_value_stripe(v)
                });
                let has_index_form = pk_val.is_some_and(|key| {
                    self.index_store_ref()
                        .bind_column_value(&plan.table, &pk_spec.rule.columns[0], key)
                        .is_none()
                });
                if let Some(manager) = db
                    .store()
                    .get_collection(&plan.table)
                    .filter(|_| has_index_form)
                {
                    let mut row_slot = Some(row);
                    let mut output = None;
                    let (inserted_count, pending_wal) = {
                        let constraint_lock =
                            crate::application::collection_contract_enforcer::row_constraint_lock_for_manager(
                                &manager,
                            );
                        let _stripe_guard = constraint_lock.lock_pk_stripe(stripe);
                        // Re-verify invariants under `stripe_gate.read()` so
                        // concurrent DDL / FK transitions are strictly
                        // linearizable.
                        let still_valid = self.ddl_epoch() == plan.ddl_epoch
                            && !self.needs_constraint_publication(&plan.table)
                            && !self.index_store_ref().needs_auto_id_index_for_schema(
                                &plan.table,
                                &plan.column_names,
                                db.store().config().auto_index_id,
                            );
                        if still_valid {
                            let pk_ref = row_slot
                                .as_ref()
                                .expect("row present")
                                .get(pk_spec.col_slot)
                                .unwrap_or(&reddb_types::Value::Null);
                            match self.try_unique_conflict_for_single_pk_pocket(
                                &plan.table,
                                &pk_spec.pk_hash_pocket,
                                &pk_spec.rule.columns[0],
                                pk_ref,
                            ) {
                                Some(Ok(Some(_))) => {
                                    return Err(
                                        reddb_engine::catalog::enforcement::row_uniqueness_error(
                                            &pk_spec.rule,
                                            &plan.table,
                                        )
                                        .into(),
                                    );
                                }
                                Some(Err(err)) => return Err(err),
                                Some(Ok(None)) => {
                                    #[cfg(test)]
                                    if let Some(pause) = crate::runtime::KEY_IS_FREE.take() {
                                        pause();
                                    }
                                    let engine = {
                                        let e = self.mutation_engine();
                                        if plan.suppress_events {
                                            e.with_suppress_events()
                                        } else {
                                            e
                                        }
                                    };
                                    let taken = row_slot.take().expect("row present");
                                    let (result, pending) = engine.apply_columnar_with_hints(
                                        plan.table.clone(),
                                        std::sync::Arc::clone(&plan.column_names),
                                        vec![taken],
                                        crate::runtime::mutation::ColumnarApplyHints {
                                            skip_contract_unique: true,
                                            skip_standalone_unique: true,
                                            constraint_lock_held: true,
                                            defer_wal_wait: true,
                                            table_arc: Some(std::sync::Arc::clone(&plan.table_arc)),
                                            indexed_columns: plan
                                                .has_cached_indexed_slots
                                                .then_some((
                                                    plan.indexed_schema.as_slice(),
                                                    plan.indexed_slots.as_slice(),
                                                )),
                                            left_out: &[],
                                        },
                                    )?;
                                    // No UPDATE or DELETE reaches the row before
                                    // the lock of the key is free again.
                                    if returning {
                                        output = result.ids.first().map(|&id| CreateEntityOutput {
                                            id,
                                            entity: manager.get(id),
                                        });
                                    }
                                    (Some(result.ids.len()), pending)
                                }
                                None => (None, None),
                            }
                        } else {
                            (None, None)
                        }
                    };
                    // Stripe lock is dropped before awaiting the coalesced WAL fsync.
                    if let Some(pending) = pending_wal {
                        self.complete_pending_single_row_commit(pending)?;
                    }
                    if let Some(count) = inserted_count {
                        rows_are_unlocked();
                        return Ok((count, output));
                    }
                    row = row_slot.expect("row retained on fallback");
                }
            }
        }

        // The rest checks the rights on the columns again, so it gets only
        // those that the statement names.
        if !std::sync::Arc::ptr_eq(&columns, &plan.given_columns) {
            row = plan
                .given_columns
                .iter()
                .map(|name| {
                    let at = columns.iter().position(|column| column == name);
                    std::mem::replace(
                        &mut row[at.expect("a column of the row")],
                        reddb_types::Value::Null,
                    )
                })
                .collect();
        }
        let mut stored = Vec::new();
        let ids = self.create_rows_batch_columnar_ids(
            plan.table.clone(),
            std::sync::Arc::clone(&plan.given_columns),
            vec![row],
            plan.suppress_events,
            returning.then_some(&mut stored),
        )?;
        Ok((ids.len(), stored.pop()))
    }

    /// Insert a batch of table rows with full contract normalization and
    /// uniqueness validation without re-fetching every persisted `UnifiedEntity`
    /// back from storage when the caller has no `RETURNING` or auto-embed consumer.
    pub(crate) fn create_rows_batch_count(
        &self,
        input: CreateRowsBatchInput,
    ) -> RedDBResult<usize> {
        let (count, _, pending) = self.create_rows_batch_internal(input, false, false)?;
        debug_assert!(pending.is_none());
        Ok(count)
    }

    /// Variant of [`Self::create_rows_batch_count`] that returns an unawaited
    /// [`crate::runtime::mutation::PendingSingleRowCommit`] when a single-row
    /// insert can release outer `row_constraint_lock` in `execute_insert`
    /// before awaiting the coalesced `WalDurableGrouped` `fsync`.
    pub(crate) fn create_rows_batch_count_deferred(
        &self,
        input: CreateRowsBatchInput,
    ) -> RedDBResult<(
        usize,
        Option<crate::runtime::mutation::PendingSingleRowCommit>,
    )> {
        let (count, _, pending) = self.create_rows_batch_internal(input, false, true)?;
        Ok((count, pending))
    }

    fn create_rows_batch_internal(
        &self,
        input: CreateRowsBatchInput,
        fetch_entities: bool,
        return_pending_to_caller: bool,
    ) -> RedDBResult<(
        usize,
        Vec<CreateEntityOutput>,
        Option<crate::runtime::mutation::PendingSingleRowCommit>,
    )> {
        let _row_policies = self
            .prepare_entity_policies(&input.collection, &[reddb_rql::ast::PolicyAction::Insert])?;
        let branch_locks = (self.vcs_is_versioned(&input.collection)?
            || self.needs_constraint_publication(&input.collection))
        .then(|| self.locks_to_change(&input.collection));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = crate::application::collection_contract_enforcer::row_constraint_lock(
            self,
            &input.collection,
        );
        let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
        if input.rows.is_empty() {
            return Ok((0, Vec::new(), None));
        }
        self.check_insert_columns(&input.collection, batch_columns(&input))?;
        self.check_new_values(&input.collection, batch_fields(&input))?;
        self.check_batch_size(input.rows.len())?;
        self.check_db_size()?;

        let db = self.db();
        let collection = input.collection;
        let suppress_events = input.suppress_events;
        let contract = CollectionContractWriteEnforcer::new(self, &db, &collection);
        contract.ensure_model(crate::catalog::CollectionModel::TABLE)?;

        let mut mutation_rows: Vec<crate::runtime::mutation::MutationRow> =
            Vec::with_capacity(input.rows.len());
        for row in input.rows {
            if row.collection != collection {
                return Err(crate::RedDBError::Query(format!(
                    "batch row collection mismatch: expected '{}', got '{}'",
                    collection, row.collection
                )));
            }
            mutation_rows.push(crate::runtime::mutation::MutationRow {
                fields: row.fields,
                metadata: row.metadata,
                node_links: row.node_links,
                vector_links: row.vector_links,
            });
        }

        contract.normalize_and_check_insert_batch(&mut mutation_rows)?;

        let engine = {
            let e = self.mutation_engine();
            if suppress_events {
                e.with_suppress_events()
            } else {
                e
            }
        };
        let (result, pending_wal) = if mutation_rows.len() == 1 && _branch_publication.is_none() {
            engine.apply_with_deferred_wal(collection.clone(), mutation_rows)?
        } else {
            (engine.apply(collection.clone(), mutation_rows)?, None)
        };
        let count = result.ids.len();
        let outputs = if fetch_entities {
            rows_as_stored(&db.store(), &collection, &result.ids)
        } else {
            let without = |&id| CreateEntityOutput { id, entity: None };
            result.ids.iter().map(without).collect()
        };
        // Release `row_constraint_lock` before awaiting the coalesced
        // `WalDurableGrouped` fsync so concurrent writers on PRIMARY KEY /
        // UNIQUE tables overlap into a single durable WAL flush.
        drop(_constraint_guard);
        drop(_branch_publication);
        if return_pending_to_caller {
            return Ok((count, Vec::new(), pending_wal));
        }
        if let Some(pending) = pending_wal {
            self.complete_pending_single_row_commit(pending)?;
        }
        rows_are_unlocked();
        Ok((count, outputs, None))
    }

    pub(crate) fn complete_pending_single_row_commit(
        &self,
        mut pending: crate::runtime::mutation::PendingSingleRowCommit,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        if let Some(mut wal_pending) = pending.wal_pending.take() {
            if let Err(error) =
                store.complete_grouped_actions(&mut wal_pending, &pending.wal_actions)
            {
                // Canonical lock order for rollback: constraint_lock ->
                // topology_lock -> vault_publication_lock. `complete_grouped_actions`
                // already released any paged WAL epoch lease before returning Err.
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
                    let _ = store.apply_replayed_action(
                        &crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
                            collection: pending.collection.clone(),
                            entity_id: pending.id.raw(),
                        },
                        true,
                    );
                }
                drop(_topology_guard);
                drop(_constraint_guard);
                if let Some(outbox) = pending.primary_outbox.take() {
                    return self
                        .finalize_staged_primary_outbox(outbox, Err(error))
                        .map(|_| ());
                }
                return Err(crate::RedDBError::Internal(error.to_string()));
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
                None,
            )?
        };
        if !pending.suppress_events {
            self.emit_insert_events_for_collection(&pending.collection, &[pending.id], &[lsn])?;
        }
        Ok(())
    }
}
