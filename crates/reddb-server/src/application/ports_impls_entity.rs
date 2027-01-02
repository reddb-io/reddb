use crate::application::{
    collection_contract_enforcer::{
        pk_value_stripe, row_constraint_lock, row_constraint_lock_for_manager,
        CollectionContractWriteEnforcer,
    },
    entity::{row_damage_vector, AppliedEntityMutation, AutocommitUpdate, RowUpdateContractPlan},
    patch_payload::{check_patch_of_a_row, document_fields, lifetime_orders, no_lifetime},
    ttl_payload::{
        normalize_ttl_patch_operations, parse_lifetime_orders, parse_top_level_ttl_metadata_entries,
    },
};
use crate::catalog::CollectionModel;
use crate::json::{to_vec as json_to_vec, Value as JsonValue};
use crate::replication::cdc::ChangeOperation;
#[cfg(test)]
use crate::runtime::MutationTestPhase;
use crate::runtime::{
    execution_context::{current_auth_identity, row_policies_limit_caller, SqlInsertScope},
    impl_core::{current_connection_id, CurrentSnapshotGuard},
    insert_table_lock::{is_unexplained, InsertTableLock},
    kv_read::KvReadResolver,
    lock_order::TopologyRead,
    memory_admission::{estimate_columnar_rows_growth, estimate_row_growth},
    mutation::{
        enforce_tenant_fields, entity_write_error, places_in_shared_columns, put_in_places,
        ColumnarApplyHints, MutationEngine, MutationRow, PendingSingleRowCommit,
    },
    mvcc_lifecycle::{
        autocommit_update_capture_available, publish_autocommit_update, ReplacedVersion,
    },
    rls_injection,
    transactional_replication::StatementRecords,
    write_gate::WriteKind,
};
use crate::storage::{
    engine::hot_update::{self, HotUpdateInputs},
    memory_pools::MemoryPool,
    transaction::snapshot::ClosedVersion,
    unified::{
        entity::compute_entity_field_bloom,
        store::{PreparedBulkWalAction, StoreWalAction},
        GraphEdgeKind, GraphNodeKind,
    },
    EdgeData, EntityData, EntityKind, Metadata, MetadataValue, NodeData, RedDB, RefType, RowData,
    SegmentManager, UnifiedEntity, UnifiedStore, VectorData,
};
use crate::{bail, bail_if, err, RedDBError};
use reddb_rql::ast::PolicyAction;
use reddb_types::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;

const TREE_METADATA_PREFIX: &str = "red.tree.";
const TREE_CHILD_EDGE_LABEL: &str = "TREE_CHILD";

fn entity_output(store: &UnifiedStore, col: &str, id: EntityId) -> CreateEntityOutput {
    CreateEntityOutput {
        id,
        entity: store.get(col, id),
    }
}

fn refresh_context_index(db: &RedDB, col: &str, id: EntityId) {
    let store = db.store();
    if let Some(entity) = store.get(col, id) {
        store.context_index().index_entity(col, &entity);
    }
}

fn rows_as_stored(store: &UnifiedStore, col: &str, ids: &[EntityId]) -> Vec<CreateEntityOutput> {
    ids.iter()
        .map(|&id| entity_output(store, col, id))
        .collect()
}

#[inline]
fn rows_are_unlocked() {
    #[cfg(test)]
    if let Some(pause) = crate::runtime::ROWS_UNLOCKED.take() {
        pause();
    }
}

fn check_insert_rls(ok: bool, col: &str) -> RedDBResult<()> {
    bail_if!(
        !ok,
        Query,
        "insert into collection '{col}' denied by row-level security"
    );
    Ok(())
}

pub(crate) fn ensure_insert_entity_rls(
    rt: &RedDBRuntime,
    col: &str,
    e: &UnifiedEntity,
) -> RedDBResult<()> {
    check_insert_rls(
        rls_injection::entity_passes_rls_action(rt, col, PolicyAction::Insert, e)?,
        col,
    )
}

fn ensure_insert_vector_rls(
    rt: &RedDBRuntime,
    col: &str,
    vec: &UnifiedEntity,
    meta: &[(String, MetadataValue)],
) -> RedDBResult<()> {
    let meta = Metadata::with_fields(meta.iter().cloned().collect());
    check_insert_rls(
        rls_injection::vector_passes_rls(rt, col, PolicyAction::Insert, vec, &meta)?,
        col,
    )
}

pub(crate) fn ensure_insert_node_rls(
    rt: &RedDBRuntime,
    input: &CreateNodeInput,
) -> RedDBResult<()> {
    if !rt.is_rls_enabled(&input.collection) {
        return Ok(());
    }
    let node_type = input
        .node_type
        .clone()
        .unwrap_or_else(|| input.label.clone());
    let candidate = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::GraphNode(Box::new(GraphNodeKind {
            label: input.label.clone(),
            node_type,
        })),
        EntityData::Node(Box::new(NodeData::with_properties(
            input.properties.iter().cloned().collect(),
        ))),
    );
    ensure_insert_entity_rls(rt, &input.collection, &candidate)
}

fn tenant_field(
    rt: &RedDBRuntime,
    col: &str,
    props: &[(String, Value)],
) -> RedDBResult<Option<(String, Value)>> {
    use crate::runtime::impl_dml_support::{dotted_tenant_text, merge_dotted_tenant};
    let Some(column) = rt.tenant_column(col) else {
        return Ok(None);
    };
    let (root, tail) = column
        .split_once('.')
        .map_or((column.as_str(), None), |(r, t)| (r, Some(t)));
    let Some((name, value)) = props
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(root))
    else {
        return Ok(None);
    };
    let Some(tail) = tail else {
        return Ok(Some((name.clone(), value.clone())));
    };
    let Some(tenant) = dotted_tenant_text(value, tail)? else {
        return Ok(None);
    };
    Ok(Some((
        name.clone(),
        merge_dotted_tenant(Value::Null, tail, &tenant)?,
    )))
}

pub(crate) fn ensure_insert_edge_rls(
    rt: &RedDBRuntime,
    input: &CreateEdgeInput,
) -> RedDBResult<()> {
    if !rt.is_rls_enabled(&input.collection) {
        return Ok(());
    }
    let weight = input.weight.unwrap_or(1.0);
    let candidate = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::GraphEdge(Box::new(GraphEdgeKind {
            label: input.label.clone(),
            from_node: input.from.raw().to_string(),
            to_node: input.to.raw().to_string(),
            weight: (weight * 1000.0) as u32,
        })),
        EntityData::Edge(Box::new(EdgeData::with_properties(
            weight,
            input.properties.iter().cloned().collect(),
        ))),
    );
    ensure_insert_entity_rls(rt, &input.collection, &candidate)
}

fn clone_map_fields(map: &HashMap<String, Value>) -> Vec<(String, Value)> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

fn decode_binary_document_body(bytes: &[u8]) -> (Option<Vec<(String, Value)>>, Option<Value>) {
    let body_fields = crate::document_body::body_fields(bytes);
    let decoded = crate::document_body::decode_container_to_json(bytes)
        .and_then(|json| json_to_vec(&json).ok())
        .map(Value::Json);
    (body_fields, decoded)
}

pub(crate) fn entity_row_fields_snapshot(entity: &UnifiedEntity) -> Vec<(String, Value)> {
    let mut fields = match &entity.data {
        EntityData::Row(row) => collect_row_fields(row),
        EntityData::Node(node) => clone_map_fields(&node.properties),
        EntityData::Edge(edge) => clone_map_fields(&edge.properties),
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
    let (body_fields, decoded) = decode_binary_document_body(bytes);
    if let Some(decoded) = decoded {
        fields[body_idx].1 = decoded;
    }
    for (name, value) in body_fields.into_iter().flatten() {
        if fields.iter().all(|(existing, _)| existing != &name) {
            fields.push((name, value));
        }
    }
}

fn set_row_field(row: &mut RowData, name: &str, value: Value) {
    if let Some(named) = row.named.as_mut() {
        named.insert(name.to_string(), value);
        return;
    }
    let mut named = match row.schema.as_ref() {
        Some(s) => {
            if let Some(slot) = s
                .iter()
                .position(|c| c == name)
                .and_then(|i| row.columns.get_mut(i))
            {
                *slot = value;
                return;
            }
            let vals = row.columns.iter().cloned();
            s.iter().cloned().zip(vals).collect()
        }
        None => HashMap::with_capacity(1),
    };
    named.insert(name.to_string(), value);
    row.named = Some(Box::new(named));
}

fn collect_row_fields(row: &RowData) -> Vec<(String, Value)> {
    if let Some(named) = row.named.as_ref() {
        clone_map_fields(named)
    } else if let Some(s) = row.schema.as_ref() {
        let vals = row.columns.iter().cloned();
        s.iter().cloned().zip(vals).collect()
    } else {
        Vec::new()
    }
}

fn dedupe_modified_columns(cols: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(cols.len());
    for c in cols {
        if !out.iter().any(|e| e.eq_ignore_ascii_case(&c)) {
            out.push(c);
        }
    }
    out
}

fn reject_document_array_position_path(path: &[String]) -> RedDBResult<()> {
    bail_if!(
        path.iter().any(|s| s.parse::<usize>().is_ok()),
        RedDBError::query("array positional document patch paths are unsupported; replace the array or full document body instead")
    );
    Ok(())
}

fn reject_document_patch_path_through_scalar(body: &JsonValue, path: &[String]) -> RedDBResult<()> {
    if path.len() < 2 {
        return Ok(());
    }
    let scalar_err = |i: usize| {
        err!(
            Query,
            "cannot set nested path '{}': '{}' is not an object; setting a path through a non-object value is unsupported — replace that value or the full document body instead",
            path.join("."),
            path[..i].join(".")
        )
    };
    let mut cur = body;
    for (i, seg) in path[..path.len() - 1].iter().enumerate() {
        let JsonValue::Object(map) = cur else {
            return Err(scalar_err(i));
        };
        let Some(next) = map.get(seg) else {
            return Ok(());
        };
        cur = next;
    }
    bail_if!(cur.as_object().is_none(), scalar_err(path.len() - 1));
    Ok(())
}

fn apply_document_body_patch_operations(
    body: &mut JsonValue,
    ops: &[PatchEntityOperation],
) -> RedDBResult<()> {
    for op in ops {
        reject_document_array_position_path(&op.path)?;
        if matches!(op.op, PatchEntityOperationType::Set) {
            reject_document_patch_path_through_scalar(body, &op.path)?;
        }
    }
    apply_patch_operations_to_json(body, ops).map_err(RedDBError::Query)
}

fn document_body_from_row(row: &RowData) -> RedDBResult<JsonValue> {
    match row.get_field("body") {
        Some(Value::Json(b)) => crate::document_body::decode_container_to_stored_json(b)
            .map(Ok)
            .unwrap_or_else(|| {
                crate::json::from_slice(b)
                    .map_err(|e| err!(Query, "failed to decode document body: {e}"))
            }),
        Some(_) => Err(RedDBError::query("document body field must contain JSON")),
        None => Ok(JsonValue::Object(Default::default())),
    }
}

fn document_body_from_assignment(value: &Value) -> RedDBResult<JsonValue> {
    let parsed = match value {
        Value::Json(b) | Value::Blob(b) => crate::json::from_slice(b),
        Value::Text(t) => crate::json::from_str(t.as_ref()),
        Value::Integer(v) => crate::json::from_str(&v.to_string()),
        Value::UnsignedInteger(v) => crate::json::from_str(&v.to_string()),
        Value::Float(v) => crate::json::from_str(&v.to_string()),
        other => bail!(Query, "column 'body' expected JSON body, got {other:?}"),
    };
    parsed.map_err(|err| err!(Query, "invalid JSON body: {err}"))
}

fn patch_op(
    op: PatchEntityOperationType,
    path: Vec<String>,
    value: Option<JsonValue>,
) -> PatchEntityOperation {
    PatchEntityOperation { op, path, value }
}

fn document_body_set_operation(col: &str, value: Value) -> PatchEntityOperation {
    let path = col
        .strip_prefix("body.")
        .unwrap_or(col)
        .split('.')
        .map(str::to_string)
        .collect();
    patch_op(
        PatchEntityOperationType::Set,
        path,
        Some(value.to_stored_json()),
    )
}

fn ensure_no_reserved_document_body_fields(body: &JsonValue, col: &str) -> RedDBResult<()> {
    if let JsonValue::Object(map) = body {
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            map.keys().map(String::as_str),
            &format!("document '{col}'"),
        )?;
    }
    Ok(())
}

fn replace_document_row_body(
    row: &mut RowData,
    body: JsonValue,
    col: &str,
    binary: bool,
    cols: &mut Vec<String>,
) -> RedDBResult<()> {
    ensure_no_reserved_document_body_fields(&body, col)?;
    let fields = row.named.get_or_insert_with(Default::default);
    cols.push("body".to_string());
    let old: Vec<_> = fields.keys().filter(|k| *k != "body").cloned().collect();
    for key in old {
        fields.remove(&key);
        cols.push(key);
    }
    let bytes = crate::document_body::serialize_document_body(&body, binary)?;
    fields.insert("body".to_string(), Value::Json(bytes));
    row.columns.clear();
    row.schema = None;
    Ok(())
}

fn apply_document_json_merge_patch(body: &mut JsonValue, patch: &JsonValue) -> RedDBResult<()> {
    match patch {
        JsonValue::Object(obj) if obj.is_empty() => {
            if body.as_object().is_none() {
                *body = JsonValue::Object(Default::default());
            }
            Ok(())
        }
        JsonValue::Object(_) => {
            let mut ops = Vec::new();
            collect_document_json_merge_patch_operations(body, Vec::new(), patch, &mut ops);
            apply_patch_operations_to_json(body, &ops).map_err(RedDBError::Query)
        }
        _ => {
            *body = patch.clone();
            Ok(())
        }
    }
}

fn collect_document_json_merge_patch_operations(
    target: &JsonValue,
    path: Vec<String>,
    patch: &JsonValue,
    ops: &mut Vec<PatchEntityOperation>,
) {
    use PatchEntityOperationType as Op;
    let JsonValue::Object(patch_obj) = patch else {
        ops.push(patch_op(Op::Set, path, Some(patch.clone())));
        return;
    };
    let target_obj = target.as_object();
    for (k, v) in patch_obj {
        let mut p = path.clone();
        p.push(k.clone());
        match v {
            JsonValue::Null => ops.push(patch_op(Op::Unset, p, None)),
            JsonValue::Object(o) if o.is_empty() => {
                if !target_obj
                    .and_then(|t| t.get(k))
                    .is_some_and(|v| v.as_object().is_some())
                {
                    ops.push(patch_op(
                        Op::Set,
                        p,
                        Some(JsonValue::Object(Default::default())),
                    ));
                }
            }
            JsonValue::Object(_) => {
                let child = target_obj
                    .and_then(|t| t.get(k))
                    .unwrap_or(&JsonValue::Null);
                collect_document_json_merge_patch_operations(child, p, v, ops);
            }
            _ => ops.push(patch_op(Op::Set, p, Some(v.clone()))),
        }
    }
}

fn is_table_row(entity: &UnifiedEntity) -> bool {
    matches!(entity.kind, EntityKind::TableRow { .. }) && matches!(entity.data, EntityData::Row(_))
}

fn check_not_managed_timestamp(collection: &str, key: &str) -> RedDBResult<()> {
    bail_if!(
        matches!(key, "created_at" | "updated_at"),
        Query,
        "collection '{collection}' manages '{key}' automatically — do not set it in UPDATE"
    );
    Ok(())
}

fn pop_nested_patch_path(op: &mut PatchEntityOperation, label: &str) -> RedDBResult<()> {
    bail_if!(
        op.path.len() < 2,
        Query,
        "patch path '{label}' requires a nested key"
    );
    op.path.remove(0);
    Ok(())
}

fn parse_scalar_patch_op(op: PatchEntityOperation, field: &str) -> RedDBResult<JsonValue> {
    let value = op
        .value
        .ok_or_else(|| err!(Query, "{field} operations require a value"))?;
    match op.op {
        PatchEntityOperationType::Unset => {
            bail!(Query, "{field} cannot be unset through patch operations")
        }
        PatchEntityOperationType::Set | PatchEntityOperationType::Replace => Ok(value),
    }
}

fn split_graph_patch_ops(
    operations: Vec<PatchEntityOperation>,
    scalar: &str,
    err_suffix: &str,
    metadata_ops: &mut Vec<PatchEntityOperation>,
) -> RedDBResult<(Vec<PatchEntityOperation>, Vec<PatchEntityOperation>)> {
    let (mut field_ops, mut scalar_ops) = (Vec::new(), Vec::new());
    for mut op in operations {
        match op.path.first().map(String::as_str) {
            None => bail!(Query, "patch path cannot be empty"),
            Some("fields" | "properties") => {
                pop_nested_patch_path(&mut op, "fields")?;
                field_ops.push(op);
            }
            Some("metadata") => {
                pop_nested_patch_path(&mut op, "metadata")?;
                metadata_ops.push(op);
            }
            Some(s) if s == scalar => {
                bail_if!(
                    op.path.len() != 1,
                    Query,
                    "patch path '{scalar}' does not allow nested keys"
                );
                op.path.clear();
                scalar_ops.push(op);
            }
            Some(root) => bail!(Query, "unsupported patch target '{root}' for {err_suffix}"),
        }
    }
    Ok((field_ops, scalar_ops))
}

fn columnar_to_batch_input(
    collection: String,
    column_names: &[String],
    rows: Vec<Vec<Value>>,
    keep: Option<&[String]>,
    suppress_events: bool,
) -> CreateRowsBatchInput {
    let inputs = rows
        .into_iter()
        .map(|values| CreateRowInput {
            collection: collection.clone(),
            fields: column_names
                .iter()
                .cloned()
                .zip(values)
                .filter(|(name, _)| keep.is_none_or(|k| k.contains(name)))
                .collect(),
            ..Default::default()
        })
        .collect();
    CreateRowsBatchInput {
        collection,
        rows: inputs,
        suppress_events,
    }
}

fn apply_payload_fields_to_map(
    map: &mut HashMap<String, Value>,
    payload: &JsonValue,
    mut modified_columns: Option<&mut Vec<String>>,
    context_index_dirty: &mut bool,
) -> RedDBResult<()> {
    let Some(fields) = payload.get("fields").and_then(JsonValue::as_object) else {
        return Ok(());
    };
    *context_index_dirty = true;
    for (key, value) in fields {
        if let Some(cols) = modified_columns.as_deref_mut() {
            cols.push(key.clone());
        }
        map.insert(key.clone(), json_to_storage_value(value)?);
    }
    Ok(())
}

fn hypertable_ts_col_idx(db: &RedDB, collection: &str, column_names: &[String]) -> Option<usize> {
    db.hypertables().get(collection).and_then(|spec| {
        column_names
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&spec.time_column))
    })
}

fn extract_hypertable_ts(value: Option<&Value>) -> Option<u64> {
    match value {
        Some(Value::Integer(v) | Value::BigInt(v) | Value::Timestamp(v)) if *v >= 0 => {
            Some(*v as u64)
        }
        Some(Value::UnsignedInteger(v)) => Some(*v),
        _ => None,
    }
}

fn route_hypertable_timestamps(db: &RedDB, collection: &str, timestamps: &[u64]) {
    if !timestamps.is_empty() {
        let registry = db.hypertables();
        for &ts_ns in timestamps {
            let _ = registry.route(collection, ts_ns);
        }
    }
}

fn delete_replayed_entities(store: &UnifiedStore, collection: &str, ids: &[EntityId]) {
    for id in ids {
        let _ = store.apply_replayed_action(
            &StoreWalAction::DeleteEntityRecord {
                collection: collection.to_string(),
                entity_id: id.raw(),
            },
            true,
        );
    }
}

fn collect_batch_mutation_rows(
    collection: &str,
    rows: Vec<CreateRowInput>,
    mut on_metadata: impl FnMut(&mut Vec<(String, MetadataValue)>),
) -> RedDBResult<Vec<MutationRow>> {
    let mut mutation_rows = Vec::with_capacity(rows.len());
    for mut row in rows {
        bail_if!(
            row.collection != collection,
            Query,
            "batch row collection mismatch: expected '{}', got '{}'",
            collection,
            row.collection
        );
        on_metadata(&mut row.metadata);
        mutation_rows.push(MutationRow {
            fields: row.fields,
            metadata: row.metadata,
            node_links: row.node_links,
            vector_links: row.vector_links,
        });
    }
    Ok(mutation_rows)
}

fn require_collection(store: &UnifiedStore, col: &str) -> RedDBResult<Arc<SegmentManager>> {
    store
        .get_collection(col)
        .ok_or_else(|| err!(NotFound, "collection not found: {col}"))
}

fn start_entity_mutation(
    collection: String,
    entity: UnifiedEntity,
    prev_xmax: u64,
    versioned: bool,
) -> AppliedEntityMutation {
    let pre_mutation_fields = entity_row_fields_snapshot(&entity);
    let replaced_entity = versioned.then(|| entity.clone());
    AppliedEntityMutation {
        autocommit_update: None,
        id: entity.id,
        collection,
        entity,
        metadata: None,
        modified_columns: Vec::new(),
        persist_metadata: false,
        context_index_dirty: false,
        replaced_entity,
        replaced_entity_previous_xmax: prev_xmax,
        pre_mutation_fields,
    }
}

impl RedDBRuntime {
    fn contract<'a>(&'a self, db: &'a RedDB, col: &'a str) -> CollectionContractWriteEnforcer<'a> {
        CollectionContractWriteEnforcer::new(self, db, col)
    }
    fn update_version_info(
        &self,
        col: &str,
        e: &UnifiedEntity,
    ) -> RedDBResult<(Option<ClosedVersion>, Option<u64>, u64)> {
        let closes = Some(ClosedVersion {
            id: e.id,
            row: Some(e.logical_id()),
        });
        let epoch = self.vcs_writer_epoch(col)?;
        let prev_xmax = epoch.map_or(e.xmax, |ep| e.branch_xmax(ep));
        Ok((closes, epoch, prev_xmax))
    }
    fn finish_applied_entity_mutation(
        &self,
        store: &UnifiedStore,
        mut m: AppliedEntityMutation,
        patch_versions: bool,
        xid: Option<Xid>,
        closes: Option<ClosedVersion>,
    ) -> RedDBResult<AppliedEntityMutation> {
        m.entity.field_bloom = compute_entity_field_bloom(&m.entity.data);
        m.entity.updated_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        m.autocommit_update = (patch_versions && xid.is_none())
            .then(|| AutocommitUpdate::new(self.snapshot_manager(), &m.collection, closes));
        let vxid = patch_versions
            .then(|| xid.or_else(|| m.autocommit_update.as_ref().map(|u| u.xid)))
            .flatten();
        if let Some(vxid) = vxid {
            let lid = m.entity.logical_id();
            m.entity.id = store.next_entity_id();
            m.entity.set_logical_id(lid);
            m.entity.set_xmin(vxid);
            m.entity.set_xmax(0);
            self.stamp_vcs_creation(&m.collection, &mut m.entity)?;
            if let Some(old) = m.replaced_entity.as_mut() {
                old.set_xmax(vxid);
            }
        }
        m.id = m.entity.id;
        m.modified_columns = dedupe_modified_columns(std::mem::take(&mut m.modified_columns));
        Ok(m)
    }
    pub(crate) fn apply_loaded_patch_entity_core(
        &self,
        collection: String,
        entity: UnifiedEntity,
        payload: JsonValue,
        operations: Vec<PatchEntityOperation>,
    ) -> RedDBResult<AppliedEntityMutation> {
        let id = entity.id;
        let (closes, epoch, prev_xmax) = self.update_version_info(&collection, &entity)?;
        let operations = normalize_ttl_patch_operations(operations)?;
        let patch_versions = is_table_row(&entity)
            || epoch.is_some()
            || self.needs_constraint_publication(&collection);
        let mut m = start_entity_mutation(collection, entity, prev_xmax, patch_versions);
        let db = self.db();
        let store = db.store();
        require_collection(&store, &m.collection)?;
        let mut meta_ops = Vec::new();
        let (mut graph_node_type, mut graph_edge_weight, mut doc_orders) = (None, None, None);
        let contract_arc = db.collection_contract_arc(&m.collection);
        let has_ts = contract_arc.as_ref().is_some_and(|c| c.timestamps_enabled);
        let col = &m.collection;
        let cols = &mut m.modified_columns;
        let dirty = &mut m.context_index_dirty;
        match &mut m.entity.data {
            EntityData::Row(row) => {
                if row.named.is_none() {
                    if let Some(s) = row.schema.as_ref() {
                        let f = if s.len() == row.columns.len() {
                            let c = std::mem::take(&mut row.columns);
                            s.iter().cloned().zip(c).collect()
                        } else {
                            collect_row_fields(row).into_iter().collect()
                        };
                        row.named = Some(Box::new(f));
                    }
                }
                let is_doc = contract_arc
                    .as_ref()
                    .is_some_and(|c| c.declared_model == CollectionModel::Document);
                let bin = self.binary_document_body_enabled();
                let set_body = |r: &mut RowData, b, c: &mut Vec<String>| {
                    replace_document_row_body(r, b, col, bin, c)
                };
                let (mut field_ops, mut body_ops) = (Vec::new(), Vec::new());
                let mut body_replace: Option<JsonValue> = None;
                let has_ops = !operations.is_empty();
                if !is_doc || has_ops {
                    check_patch_of_a_row(&payload)?;
                }
                for mut op in operations {
                    if is_doc
                        && matches!(
                            op.path.first().map(String::as_str),
                            Some("fields" | "named")
                        )
                        && op.path.get(1).is_some_and(|n| n == "body")
                    {
                        op.path.remove(0);
                    }
                    match op.path.first().map(String::as_str) {
                        None => bail!(Query, "patch path cannot be empty"),
                        Some("body") if is_doc => {
                            if op.path.len() == 1 {
                                bail_if!(
                                    matches!(op.op, PatchEntityOperationType::Unset),
                                    Query,
                                    "document body cannot be unset; replace it instead"
                                );
                                body_replace = Some(op.value.take().ok_or_else(|| {
                                    err!(Query, "document body replacement requires a value")
                                })?);
                                continue;
                            }
                            op.path.remove(0);
                            reject_document_array_position_path(&op.path)?;
                            body_ops.push(op);
                        }
                        Some("fields" | "named") => {
                            pop_nested_patch_path(&mut op, "fields")?;
                            if has_ts {
                                if let Some(leaf) = op.path.first() {
                                    check_not_managed_timestamp(col, leaf)?;
                                }
                            }
                            field_ops.push(op);
                        }
                        Some("metadata") => {
                            pop_nested_patch_path(&mut op, "metadata")?;
                            meta_ops.push(op);
                        }
                        Some(root) => bail!(
                            Query,
                            "unsupported patch target '{root}' for table rows. Use fields/*, metadata/*, or weight"
                        ),
                    }
                }
                if body_replace.is_some() || !body_ops.is_empty() {
                    *dirty = true;
                    let mut b = body_replace.map_or_else(|| document_body_from_row(row), Ok)?;
                    apply_document_body_patch_operations(&mut b, &body_ops)?;
                    set_body(row, b, cols)?;
                }
                if is_doc && !has_ops {
                    let mut b = document_body_from_row(row)?;
                    let prev = b.clone();
                    let orders = lifetime_orders(&payload, &b);
                    apply_document_json_merge_patch(&mut b, &document_fields(&payload, &orders))?;
                    doc_orders = Some(orders);
                    if b != prev {
                        *dirty = true;
                        set_body(row, b, cols)?;
                    }
                }
                if !field_ops.is_empty() {
                    *dirty = true;
                    if is_doc {
                        let mut b = document_body_from_row(row)?;
                        apply_patch_operations_to_json(&mut b, &field_ops)
                            .map_err(RedDBError::Query)?;
                        set_body(row, b, cols)?;
                    } else {
                        let named = row.named.get_or_insert_with(Default::default);
                        cols.extend(field_ops.iter().filter_map(|o| o.path.first().cloned()));
                        apply_patch_operations_to_storage_map(named, &field_ops)?;
                    }
                }
                if let Some(fields) = payload.get("fields").and_then(JsonValue::as_object) {
                    if has_ts {
                        fields
                            .keys()
                            .try_for_each(|k| check_not_managed_timestamp(col, k))?;
                    }
                    if is_doc {
                        *dirty = true;
                        let mut b = document_body_from_row(row)?;
                        if let Some(patch) = fields.get("body") {
                            bail_if!(
                                patch.as_object().is_none(),
                                Query,
                                "field 'body' of a document must be an object"
                            );
                            apply_document_json_merge_patch(&mut b, patch)?;
                        }
                        if let JsonValue::Object(map) = &mut b {
                            let rest = fields.iter().filter(|(k, _)| *k != "body");
                            map.extend(rest.map(|(k, v)| (k.clone(), v.clone())));
                        }
                        set_body(row, b, cols)?;
                    } else {
                        let named = row.named.get_or_insert_with(Default::default);
                        apply_payload_fields_to_map(named, &payload, Some(cols), dirty)?;
                    }
                }
                if !cols.is_empty() || has_ts {
                    let contract = self.contract(&db, col);
                    let cur = row
                        .named
                        .take()
                        .map_or_else(|| collect_row_fields(row), |n| n.into_iter().collect());
                    let norm = contract.normalize_update_fields(cur)?;
                    if let Some(s) = &contract_arc {
                        for c in s.declared_columns.iter().filter(|c| c.generated.is_some()) {
                            cols.push(c.name.clone());
                            *dirty = true;
                        }
                    }
                    if has_ts {
                        cols.push("updated_at".to_string());
                        *dirty = true;
                    }
                    if contract.requires_uniqueness_check(cols) {
                        let pf = &m.pre_mutation_fields;
                        let prev = (!pf.is_empty()).then_some(pf.as_slice());
                        contract.enforce_updated_row_uniqueness(&norm, prev, Some(id))?;
                    }
                    if self.index_store_ref().touches_unique_index(col, cols) {
                        self.enforce_unique_updates(col, &[(id, norm.clone())])?;
                    }
                    row.named = Some(Box::new(norm.into_iter().collect()));
                }
            }
            EntityData::Node(node) => {
                check_patch_of_a_row(&payload)?;
                let hint = "graph nodes. Use fields/*, properties/*, node_type, or metadata/*";
                let (f_ops, nt_ops) =
                    split_graph_patch_ops(operations, "node_type", hint, &mut meta_ops)?;
                for op in nt_ops {
                    *dirty = true;
                    let v = parse_scalar_patch_op(op, "node_type")?;
                    let nt = v
                        .as_str()
                        .ok_or_else(|| err!(Query, "node_type operation requires a text value"))?;
                    graph_node_type = Some(nt.to_string());
                    cols.push("node_type".to_string());
                }
                if !f_ops.is_empty() {
                    *dirty = true;
                    apply_patch_operations_to_storage_map(&mut node.properties, &f_ops)?;
                }
                apply_payload_fields_to_map(&mut node.properties, &payload, None, dirty)?;
            }
            EntityData::Edge(edge) => {
                check_patch_of_a_row(&payload)?;
                let hint = "graph edges. Use fields/*, weight, metadata/*";
                let (f_ops, w_ops) =
                    split_graph_patch_ops(operations, "weight", hint, &mut meta_ops)?;
                if !f_ops.is_empty() {
                    *dirty = true;
                    apply_patch_operations_to_storage_map(&mut edge.properties, &f_ops)?;
                }
                for op in w_ops {
                    *dirty = true;
                    let v = parse_scalar_patch_op(op, "weight")?;
                    let w = v
                        .as_f64()
                        .ok_or_else(|| err!(Query, "weight operation requires a numeric value"))?;
                    graph_edge_weight = Some(w as f32);
                    edge.weight = w as f32;
                    cols.push("weight".to_string());
                }
                apply_payload_fields_to_map(&mut edge.properties, &payload, None, dirty)?;
            }
            EntityData::Vector(vec) => {
                check_patch_of_a_row(&payload)?;
                let mut f_ops = Vec::new();
                for mut op in operations {
                    match op.path.first().map(String::as_str) {
                        None => bail!(Query, "patch path cannot be empty"),
                        Some("fields") => {
                            pop_nested_patch_path(&mut op, "fields")?;
                            let t = op.path[0].as_str();
                            bail_if!(
                                !matches!(t, "dense" | "content" | "sparse"),
                                Query,
                                "unsupported vector patch target '{t}'"
                            );
                            f_ops.push(op);
                        }
                        Some("metadata") => {
                            pop_nested_patch_path(&mut op, "metadata")?;
                            meta_ops.push(op);
                        }
                        Some(root) => bail!(
                            Query,
                            "unsupported patch target '{root}' for vectors. Use fields/* or metadata/*"
                        ),
                    }
                }
                if !f_ops.is_empty() {
                    *dirty = true;
                    apply_patch_operations_to_vector_fields(vec, &f_ops)?;
                }
                if let Some(fields) = payload.get("fields").and_then(JsonValue::as_object) {
                    *dirty = true;
                    if let Some(n) = fields
                        .keys()
                        .find(|n| !matches!(n.as_str(), "content" | "dense"))
                    {
                        bail!(Query, "unknown field '{n}' of a vector: 'fields' can have 'content' and 'dense'");
                    }
                    if let Some(c) = fields.get("content") {
                        let s = c
                            .as_str()
                            .ok_or_else(|| err!(Query, "field 'content' must be a text"))?;
                        vec.content = Some(s.to_string());
                    }
                    if let Some(dense) = fields.get("dense") {
                        let arr = dense
                            .as_array()
                            .ok_or_else(|| err!(Query, "field 'dense' must be an array"))?;
                        vec.dense = arr
                            .iter()
                            .map(|v| {
                                v.as_f64().map(|x| x as f32).ok_or_else(|| {
                                    err!(Query, "field 'dense' must contain only numbers")
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                    }
                }
            }
            EntityData::TimeSeries(_) | EntityData::QueueMessage(_) => bail!(
                Query,
                "patch operations are not supported for TimeSeries or QueueMessage entities"
            ),
        }
        if let (Some(nt), EntityKind::GraphNode(node)) = (graph_node_type, &mut m.entity.kind) {
            node.node_type = nt;
        }
        if let (Some(w), EntityKind::GraphEdge(edge)) = (graph_edge_weight, &mut m.entity.kind) {
            edge.weight = (w * 1000.0) as u32;
        }
        fn meta_mut<'a>(
            m: &'a mut AppliedEntityMutation,
            store: &UnifiedStore,
            id: EntityId,
        ) -> &'a mut Metadata {
            m.persist_metadata = true;
            let col = &m.collection;
            m.metadata
                .get_or_insert_with(|| store.get_metadata(col, id).unwrap_or_default())
        }
        if !meta_ops.is_empty() {
            for k in meta_ops.iter().filter_map(|o| o.path.first()) {
                ensure_non_tree_reserved_metadata_key(k)?;
            }
            let meta = meta_mut(&mut m, &store, id);
            let mut json = metadata_to_json(meta);
            apply_patch_operations_to_json(&mut json, &meta_ops).map_err(RedDBError::Query)?;
            *meta = metadata_from_json(&json)?;
        }
        if let Some(meta) = payload.get("metadata").and_then(JsonValue::as_object) {
            let pm = meta_mut(&mut m, &store, id);
            for (k, v) in meta {
                ensure_non_tree_reserved_metadata_key(k)?;
                pm.set(k.clone(), json_to_metadata_value(v)?);
            }
        }
        let lifetime = match &doc_orders {
            Some(orders) => parse_lifetime_orders(&payload, orders).map_err(no_lifetime)?,
            None => parse_top_level_ttl_metadata_entries(&payload)?,
        };
        for (k, v) in lifetime {
            let pm = meta_mut(&mut m, &store, id);
            if matches!(v, MetadataValue::Null) {
                pm.remove(&k);
            } else {
                pm.set(k, v);
            }
        }
        let xid = if patch_versions {
            self.write_xid_closing(&m.collection, closes)
        } else {
            self.write_xid(&m.collection)
        };
        self.finish_applied_entity_mutation(&store, m, patch_versions, xid, closes)
    }
    pub(crate) fn apply_loaded_sql_update_row_core(
        &self,
        collection: String,
        entity: UnifiedEntity,
        static_fields: &[(String, Value)],
        dyn_fields: Vec<(String, Value)>,
        static_meta: &[(String, MetadataValue)],
        dyn_meta: Vec<(String, MetadataValue)>,
        contract_plan: Option<&RowUpdateContractPlan>,
        cols_template: &[String],
        touches_unique: bool,
    ) -> RedDBResult<AppliedEntityMutation> {
        let id = entity.id;
        let (closes, _, prev_xmax) = self.update_version_info(&collection, &entity)?;
        let xid = self.write_xid_closing(&collection, closes);
        if xid.is_none() {
            self.check_autocommit_predecessor(&collection, entity.logical_id(), prev_xmax)?;
        }
        let db = self.db();
        let store = db.store();
        require_collection(&store, &collection)?;
        let mut m = start_entity_mutation(collection, entity, prev_xmax, true);
        let has_ts = contract_plan.is_some_and(|p| p.timestamps_enabled);
        m.modified_columns = cols_template.to_vec();
        m.context_index_dirty = !m.modified_columns.is_empty();
        let col = &m.collection;
        let EntityData::Row(row) = &mut m.entity.data else {
            bail!(Query, "SQL row update fast path requires a row entity");
        };
        let model = db.collection_contract_arc(col).map(|c| c.declared_model);
        let is_doc = matches!(model, Some(CollectionModel::Document));
        let is_kv = !matches!(model, Some(CollectionModel::TABLE))
            && !is_doc
            && (matches!(model, Some(CollectionModel::KV))
                || (row.get_field("key").is_some() && row.get_field("value").is_some())
                || (row.schema.is_none() && row.named.is_none() && row.columns.len() >= 2));
        let kv_key = is_kv
            .then(|| {
                row.get_field("key")
                    .cloned()
                    .or_else(|| row.columns.first().cloned())
            })
            .flatten();
        if is_doc {
            let bin = self.binary_document_body_enabled();
            let body_assign = static_fields
                .iter()
                .chain(dyn_fields.iter())
                .rev()
                .find(|(c, _)| c == "body")
                .cloned();
            let new_body = match body_assign {
                Some((_, val)) => Some(document_body_from_assignment(&val)?),
                None => {
                    let ops: Vec<_> = static_fields
                        .iter()
                        .cloned()
                        .chain(dyn_fields)
                        .map(|(c, v)| document_body_set_operation(&c, v))
                        .collect();
                    if ops.is_empty() {
                        None
                    } else {
                        let mut b = document_body_from_row(row)?;
                        apply_document_body_patch_operations(&mut b, &ops)?;
                        Some(b)
                    }
                }
            };
            if let Some(body) = new_body {
                replace_document_row_body(row, body, col, bin, &mut m.modified_columns)?;
                m.context_index_dirty = true;
            }
        } else {
            for (c, v) in static_fields.iter().cloned().chain(dyn_fields) {
                set_row_field(row, &c, v);
            }
            if let Some(key) = kv_key {
                set_row_field(row, "key", key);
            }
        }
        for (k, v) in static_meta.iter().cloned().chain(dyn_meta) {
            ensure_non_tree_reserved_metadata_key(&k)?;
            m.metadata
                .get_or_insert_with(|| store.get_metadata(col, id).unwrap_or_default())
                .set(k, v);
            m.persist_metadata = true;
        }
        if !m.modified_columns.is_empty() || has_ts {
            let contract = self.contract(&db, col);
            if has_ts {
                m.context_index_dirty = true;
                set_row_field(row, "updated_at", contract.managed_timestamp_value());
                m.modified_columns.push("updated_at".to_string());
            }
            let expr_contract = contract_plan
                .is_some_and(|p| p.has_expressions)
                .then(|| db.collection_contract_arc(col))
                .flatten();
            if let Some(s) = &expr_contract {
                let norm = contract.normalize_update_fields(collect_row_fields(row))?;
                let gen_cols = s.declared_columns.iter().filter(|c| c.generated.is_some());
                m.modified_columns.extend(gen_cols.map(|c| c.name.clone()));
                for (c, v) in norm {
                    set_row_field(row, &c, v);
                }
                m.context_index_dirty = true;
            }
            if touches_unique || expr_contract.is_some() {
                let cur = collect_row_fields(row);
                let pf = &m.pre_mutation_fields;
                let prev = (!pf.is_empty()).then_some(pf.as_slice());
                contract.enforce_updated_row_uniqueness(&cur, prev, Some(id))?;
            }
        }
        self.finish_applied_entity_mutation(&store, m, true, xid, closes)
    }
    pub(crate) fn check_autocommit_update_predecessors(
        &self,
        manager: &SegmentManager,
        epoch: Option<u64>,
        applied: &[AppliedEntityMutation],
    ) -> RedDBResult<()> {
        for item in applied.iter().filter(|i| i.autocommit_update.is_some()) {
            let previous = item.replaced_entity.as_ref().expect("versioned update");
            let current = manager
                .try_get(previous.id, usize::MAX)?
                .ok_or_else(|| RedDBError::NotFound(previous.id.to_string()))?;
            let xmax = epoch.map_or(current.xmax, |e| current.branch_xmax(e));
            self.check_autocommit_predecessor(&item.collection, current.logical_id(), xmax)?;
        }
        Ok(())
    }
    fn fail_incomplete_autocommit_update(
        &self,
        manager: &SegmentManager,
        collection: &str,
        old_id: EntityId,
        epoch: Option<u64>,
        item: &AppliedEntityMutation,
        error: impl std::fmt::Display,
    ) -> RedDBError {
        if let Some(update) = &item.autocommit_update {
            let changed = manager.get_with(old_id, |old| {
                epoch.map_or(old.xmax, |e| old.branch_xmax(e)) == update.xid
            }) == Some(true);
            if changed {
                let topology = self.index_store_ref().collection_topology_lock(collection);
                if let Err(undo) = self.revive_versioned_update(
                    collection,
                    old_id,
                    item.entity.id,
                    update.xid,
                    item.replaced_entity_previous_xmax,
                    topology.read(),
                ) {
                    tracing::error!(%undo, "failed to undo incomplete autocommit update");
                }
            }
        }
        RedDBError::Internal(error.to_string())
    }
    pub(crate) fn persist_applied_entity_mutations(
        &self,
        applied: &[AppliedEntityMutation],
    ) -> RedDBResult<()> {
        if applied.is_empty() {
            return Ok(());
        }
        let db = self.db();
        let col = &applied[0].collection;
        crate::runtime::chunk_list::list_chunks_of_new_rows(
            &db,
            col,
            applied.iter().map(|i| &i.entity),
        );
        let store = db.store();
        let publication = store.vault_publication_lock.lock();
        let manager = require_collection(&store, col)?;
        let epoch = self.vcs_writer_epoch(col)?;
        let bad_branch = epoch.is_some_and(|e| {
            applied
                .iter()
                .any(|i| i.entity.branch_version().is_none_or(|v| v.origin != e))
        });
        bail_if!(
            bad_branch,
            RedDBError::invalid_op("branch changed during update; retry the statement")
        );
        let mut ordinary = Vec::with_capacity(applied.len());
        self.check_autocommit_update_predecessors(&manager, epoch, applied)?;
        let defer_wait = applied.len() == 1
            && applied[0].replaced_entity.is_some()
            && applied[0].autocommit_update.is_some()
            && self.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active();
        fn item_meta(i: &AppliedEntityMutation) -> Option<&Metadata> {
            i.persist_metadata.then_some(i.metadata.as_ref()).flatten()
        }
        for item in applied {
            let Some(old) = item.replaced_entity.as_ref() else {
                ordinary.push(item);
                continue;
            };
            let mut old = manager
                .try_get(old.id, usize::MAX)?
                .ok_or_else(|| RedDBError::NotFound(old.id.to_string()))?;
            let xmin = item.entity.xmin;
            let prev_xmax = epoch.map_or(old.xmax, |e| old.branch_xmax(e));
            if prev_xmax != 0 && prev_xmax != xmin {
                self.snapshot_manager()
                    .record_contested_predecessor(old.id, epoch, prev_xmax);
            }
            if !self.xid_is_committed(prev_xmax) {
                if let Some(e) = epoch {
                    old.set_branch_xmax(e, xmin);
                } else {
                    old.set_xmax(xmin);
                }
            }
            bail_if!(
                item.autocommit_update.is_some()
                    && UnifiedStore::deferred_store_wal_capture_active()
                    && !autocommit_update_capture_available(),
                RedDBError::internal("missing autocommit update WAL scope")
            );
            let fail = |err: &dyn std::fmt::Display| {
                self.fail_incomplete_autocommit_update(&manager, col, old.id, epoch, item, err)
            };
            let (old_c, new_c, meta) = (old.clone(), item.entity.clone(), item_meta(item));
            if defer_wait {
                match store.install_versioned_table_row_update_enqueued(col, old_c, new_c, meta) {
                    Ok(Some((mut pending, actions))) => {
                        if let Some(u) = &item.autocommit_update {
                            self.snapshot_manager().note_logged(u.xid);
                        }
                        drop(publication);
                        store
                            .complete_grouped_actions(&mut pending, &actions)
                            .map_err(|e| fail(&e))?;
                        #[cfg(test)]
                        self.index_store_ref()
                            .mutation_test_hook(col, MutationTestPhase::LoggedBeforeCommit);
                        if let Some(u) = &item.autocommit_update {
                            publish_autocommit_update(self, item, u);
                        }
                        return Ok(());
                    }
                    Ok(None) => {}
                    Err(err) => return Err(fail(&err)),
                }
            } else {
                store
                    .install_versioned_table_row_update(col, old_c, new_c, meta)
                    .map_err(|e| fail(&e))?;
            }
            if let Some(u) = &item.autocommit_update {
                publish_autocommit_update(self, item, u);
            }
            if self.current_xid().is_some() {
                if prev_xmax != 0 && prev_xmax != xmin {
                    self.snapshot_manager()
                        .record_contested_predecessor(old.id, epoch, xmin);
                }
                self.record_pending_versioned_update(
                    current_connection_id(),
                    col,
                    old.id,
                    item.entity.id,
                    xmin,
                    prev_xmax,
                    ReplacedVersion::of(&old, epoch),
                );
            }
        }
        if ordinary.is_empty() {
            return Ok(());
        }
        for item in &ordinary {
            store
                .ensure_stored_update_protected(col, &item.entity)
                .map_err(RedDBError::query)?;
        }
        let rows = ordinary
            .iter()
            .map(|i| (&i.entity, i.modified_columns.as_slice(), item_meta(i)));
        manager
            .update_hot_batch_with_metadata(rows)
            .map_err(RedDBError::query)?;
        let idx_cols = self.index_store_ref().indexed_columns_set(col.as_str());
        let all_hot = ordinary.iter().all(|i| {
            !i.persist_metadata
                && (idx_cols.is_empty() || !i.modified_columns.iter().any(|c| idx_cols.contains(c)))
        });
        let refs: Vec<_> = ordinary.iter().map(|i| &i.entity).collect();
        let res = if all_hot {
            store.persist_entity_refs_to_pager_wal_only(col, &refs)
        } else {
            store.persist_entity_refs_to_pager(col, &refs)
        };
        res.map_err(RedDBError::internal)
    }
    pub(crate) fn flush_applied_entity_mutation(
        &self,
        applied: &AppliedEntityMutation,
        records: Option<StatementRecords<'_>>,
        topology_guard: TopologyRead<'_>,
    ) -> RedDBResult<u64> {
        let col = &applied.collection;
        let db = self.db();
        if applied.context_index_dirty {
            db.store()
                .context_index()
                .index_entity(col, &applied.entity);
            db.refresh_turbo_vector(col, &applied.entity);
        }
        if applied.replaced_entity.is_some() {
            self.refresh_indexes_of_updates(std::slice::from_ref(applied))?;
        }
        let mut changed_columns: Option<Vec<String>> = None;
        if !applied.pre_mutation_fields.is_empty() {
            let post = entity_row_fields_snapshot(&applied.entity);
            if !post.is_empty() {
                fn touched<C: FromIterator<String>>(
                    a: &[(String, Value)],
                    b: &[(String, Value)],
                ) -> C {
                    row_damage_vector(a, b)
                        .touched_columns()
                        .into_iter()
                        .map(str::to_string)
                        .collect()
                }
                let cols: Vec<String> = touched(&applied.pre_mutation_fields, &post);
                if !cols.is_empty() {
                    changed_columns = Some(cols);
                }
                if applied.replaced_entity.is_none() {
                    let idx = self.index_store_ref();
                    let indexed = idx.indexed_columns_set_with_parents(col.as_str());
                    let pre_i = idx
                        .augment_body_derived_index_fields(&applied.pre_mutation_fields, &indexed);
                    let post_i = idx.augment_body_derived_index_fields(&post, &indexed);
                    let mod_cols: HashSet<String> = touched(&pre_i, &post_i);
                    let decision = hot_update::decide(&HotUpdateInputs {
                        collection: col.as_str(),
                        indexed_columns: &indexed,
                        modified_columns: &mod_cols,
                        new_tuple_size: 0,
                        page_free_space: usize::MAX,
                    });
                    if !decision.can_hot {
                        idx.index_entity_update(col, applied.id, &pre_i, &post_i)
                            .map_err(RedDBError::Internal)?;
                    } else {
                        tracing::debug!(
                            collection = %reddb_wire::audit_safe_log_field(col),
                            "hot_update fast-path: skipped index_entity_update"
                        );
                    }
                }
            }
        }
        drop(topology_guard);
        #[cfg(test)]
        self.index_store_ref()
            .mutation_test_hook(col, MutationTestPhase::BeforeEvents);
        if let Some(records) = records {
            return records.announce_update(col, &applied.entity, changed_columns);
        }
        self.cdc_emit_prebuilt_with_columns(
            ChangeOperation::Update,
            col,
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
        entity: UnifiedEntity,
        payload: JsonValue,
        operations: Vec<PatchEntityOperation>,
        topology_guard: TopologyRead<'_>,
        send_events: bool,
    ) -> RedDBResult<CreateEntityOutput> {
        let applied =
            self.apply_loaded_patch_entity_core(collection, entity, payload, operations)?;
        let col = &applied.collection;
        let one = std::slice::from_ref(&applied);
        let replaced_id = applied
            .replaced_entity
            .as_ref()
            .map_or(applied.id, |e| e.id);
        let meta = applied.metadata.as_ref();
        bail_if!(
            !rls_injection::changed_entity_passes_rls(
                self,
                col,
                &applied.entity,
                replaced_id,
                meta
            )?,
            RedDBError::not_found("entity not found")
        );
        self.validate_entity_changes(col, &[&applied.entity], &[replaced_id])?;
        let _reservation = self.admit_entity_mutation(&applied)?;
        let _publication = self.begin_update_publication(col, one);
        let mut records = self.statement_records(1);
        if let Some(r) = &mut records {
            self.persist_updates_with_records(one, |_, _, _| "entity", r)?;
        } else {
            self.persist_applied_entity_mutations(one)?;
        }
        #[cfg(test)]
        self.index_store_ref()
            .mutation_test_hook(col, MutationTestPhase::StoragePublished);
        let lsn = self.flush_applied_entity_mutation(&applied, records, topology_guard)?;
        self.note_table_write(col);
        if send_events && !applied.modified_columns.is_empty() {
            self.emit_update_events_for_collection(col, one, &[lsn])?;
        }
        let shown = self
            .denied_columns(col)
            .is_none_or(|d| d.may_show(&applied.entity));
        Ok(CreateEntityOutput {
            id: applied.entity.logical_id(),
            entity: shown
                .then(|| public_document_entity(self.mask_entity_for_caller(col, applied.entity))),
        })
    }
}

fn public_document_entity(mut entity: UnifiedEntity) -> UnifiedEntity {
    if let EntityData::Row(row) = &mut entity.data {
        if let Some(named) = row.named.as_mut() {
            if let Some(Value::Json(bytes)) = named.get("body") {
                let (fields, decoded) = decode_binary_document_body(bytes);
                for (name, value) in fields.into_iter().flatten() {
                    named.entry(name).or_insert(value);
                }
                if let Some(decoded) = decoded {
                    named.insert("body".to_string(), decoded);
                }
            }
        }
    }
    entity
}

fn ensure_non_tree_reserved_metadata_key(key: &str) -> RedDBResult<()> {
    bail_if!(
        key.starts_with(TREE_METADATA_PREFIX),
        Query,
        "metadata key '{key}' is reserved for managed trees"
    );
    Ok(())
}

fn ensure_non_tree_structural_edge_label(label: &str) -> RedDBResult<()> {
    bail_if!(
        label.eq_ignore_ascii_case(TREE_CHILD_EDGE_LABEL),
        Query,
        "edge label '{}' is reserved for managed trees",
        TREE_CHILD_EDGE_LABEL
    );
    Ok(())
}

impl RedDBRuntime {
    fn needs_branch_locks(&self, collection: &str) -> RedDBResult<bool> {
        Ok(self.vcs_is_versioned(collection)? || self.needs_constraint_publication(collection))
    }
    fn with_versioned_graph_insert_if<T>(
        &self,
        on: bool,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        if on {
            self.with_versioned_graph_insert(f)
        } else {
            f()
        }
    }
    fn with_row_write_locks<T>(
        &self,
        col: &str,
        f: impl FnOnce(bool) -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let branch_locks = self
            .needs_branch_locks(col)?
            .then(|| self.locks_to_change(col));
        let _branch_publication = branch_locks.as_ref().map(|locks| locks.lock());
        let constraint_lock = row_constraint_lock(self, col);
        let _constraint_guard = constraint_lock.as_ref().map(|lock| lock.lock());
        f(_branch_publication.is_some())
    }
    fn mutation_engine_for(&self, suppress_events: bool) -> MutationEngine<'_> {
        let engine = self.mutation_engine();
        if suppress_events {
            engine.with_suppress_events()
        } else {
            engine
        }
    }
    fn graph_write_xid(&self, col: &str) -> Option<Xid> {
        self.write_xid(col).or_else(|| self.graph_insert_xid())
    }
    fn save_mvcc_row(
        &self,
        col: &str,
        kind: &str,
        with_meta: bool,
        save: impl FnOnce(Option<Xid>, Option<u64>) -> RedDBResult<EntityId>,
    ) -> RedDBResult<(EntityId, Option<StatementRecords<'_>>)> {
        let xmin = self.graph_write_xid(col);
        let epoch = self.vcs_writer_epoch(col)?;
        self.add_row(col, kind, with_meta, || save(xmin, epoch))
    }
    fn check_entity_mutation_target(&self, action: PolicyAction, col: &str) -> RedDBResult<()> {
        self.check_collection_privilege(action, col)?;
        self.refuse_write_to_a_view(col)?;
        self.check_legacy_uuid_writable(col)
    }
    pub(crate) fn create_node_unchecked(
        &self,
        input: CreateNodeInput,
    ) -> RedDBResult<CreateEntityOutput> {
        let _row_policies =
            self.prepare_entity_policies(&input.collection, &[PolicyAction::Insert])?;
        let versioned =
            !input.node_links.is_empty() || self.needs_branch_locks(&input.collection)?;
        self.with_versioned_graph_insert_if(versioned, || self.create_node_unchecked_inner(input))
    }
    fn create_node_unchecked_inner(
        &self,
        mut input: CreateNodeInput,
    ) -> RedDBResult<CreateEntityOutput> {
        self.check_collection_privilege(PolicyAction::Insert, &input.collection)?;
        enforce_tenant_fields(self, &input.collection, &mut input.properties)?;
        ensure_insert_node_rls(self, &input)?;
        let col = &input.collection;
        let db = self.db();
        let contract = self.contract(&db, col);
        contract.ensure_model(CollectionModel::GRAPH)?;
        let vec_bytes: usize = input
            .embeddings
            .iter()
            .map(|e| size_of_val(e.vector.as_slice()))
            .sum();
        let growth = estimate_row_growth(&input.properties).saturating_add(vec_bytes as u64);
        self.check_memory_line(col, growth)?;
        let id = db.store().next_entity_id();
        let tenant = tenant_field(self, col, &input.properties)?;
        let mut edges = Vec::with_capacity(input.node_links.len());
        for link in input.node_links {
            let mut edge = CreateEdgeInput {
                collection: col.clone(),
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
        let with_meta = !metadata.is_empty();
        let mut builder = db.node(col, &input.label).id(id);
        if let Some(nt) = input.node_type {
            builder = builder.node_type(nt);
        }
        for (k, v) in input.properties {
            builder = builder.property(k, v);
        }
        for (k, v) in metadata {
            builder = builder.metadata(k, v);
        }
        for e in input.embeddings {
            builder = match e.model {
                Some(m) => builder.embedding_with_model(e.name, e.vector, m),
                None => builder.embedding(e.name, e.vector),
            };
        }
        for link in input.table_links {
            builder = builder.link_to_table(link.key, link.table);
        }
        let with_links = !edges.is_empty();
        for (e, w) in edges {
            builder = builder.link_to_with(e.to, e.label, w, e.properties, e.metadata);
        }
        let (id, recs) = self.save_mvcc_row(col, "graph_node", with_meta, |x, e| {
            Ok(builder.save_with_mvcc(x, e)?)
        })?;
        refresh_context_index(&db, col, id);
        self.announce_new_row(col, "graph_node", id, recs)?;
        if with_links {
            let edges: Vec<_> = db
                .store()
                .get(col, id)
                .into_iter()
                .flat_map(|n| n.cross_refs().to_vec())
                .filter(|l| l.ref_type == RefType::RelatedTo)
                .map(|l| l.target)
                .collect();
            edges
                .iter()
                .for_each(|&e| refresh_context_index(&db, col, e));
            self.announce_new_rows(col, "graph_edge", &edges, None)?;
        }
        Ok(entity_output(&db.store(), col, id))
    }
    pub(crate) fn create_edge_unchecked(
        &self,
        mut input: CreateEdgeInput,
    ) -> RedDBResult<CreateEntityOutput> {
        let _row_policies =
            self.prepare_entity_policies(&input.collection, &[PolicyAction::Insert])?;
        self.check_edge_insert(&mut input)?;
        self.save_edge(input)
    }
    pub(crate) fn check_edge_insert(&self, input: &mut CreateEdgeInput) -> RedDBResult<()> {
        self.check_collection_privilege(PolicyAction::Insert, &input.collection)?;
        enforce_tenant_fields(self, &input.collection, &mut input.properties)?;
        ensure_insert_edge_rls(self, input)
    }
    pub(crate) fn save_edge(&self, input: CreateEdgeInput) -> RedDBResult<CreateEntityOutput> {
        let versioned = self.needs_branch_locks(&input.collection)?;
        self.with_versioned_graph_insert_if(versioned, || self.save_edge_inner(input))
    }
    fn save_edge_inner(&self, input: CreateEdgeInput) -> RedDBResult<CreateEntityOutput> {
        let col = &input.collection;
        let db = self.db();
        let contract = self.contract(&db, col);
        contract.ensure_model(CollectionModel::GRAPH)?;
        self.check_memory_line(col, estimate_row_growth(&input.properties))?;
        let mut metadata = input.metadata;
        contract.apply_default_ttl(&mut metadata);
        let with_meta = !metadata.is_empty();
        let mut builder = db.edge(col, &input.label).from(input.from).to(input.to);
        if let Some(w) = input.weight {
            builder = builder.weight(w);
        }
        for (k, v) in input.properties {
            builder = builder.property(k, v);
        }
        for (k, v) in metadata {
            builder = builder.metadata(k, v);
        }
        let (id, recs) = self.save_mvcc_row(col, "graph_edge", with_meta, |x, e| {
            Ok(builder.save_with_mvcc(x, e)?)
        })?;
        refresh_context_index(&db, col, id);
        self.announce_new_row(col, "graph_edge", id, recs)?;
        Ok(entity_output(&db.store(), col, id))
    }
}

fn batch_columns(input: &CreateRowsBatchInput) -> impl Iterator<Item = &str> {
    input
        .rows
        .iter()
        .flat_map(|r| r.fields.iter().map(|(n, _)| n.as_str()))
}

fn batch_fields(input: &CreateRowsBatchInput) -> impl Iterator<Item = (&str, &Value)> + Clone {
    input
        .rows
        .iter()
        .flat_map(|r| &r.fields)
        .map(|(n, v)| (n.as_str(), v))
}

fn create_rows_batch_prevalidated_columnar_with_outputs(
    rt: &RedDBRuntime,
    col: String,
    column_names: Arc<Vec<String>>,
    rows: Vec<Vec<Value>>,
) -> RedDBResult<Vec<CreateEntityOutput>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    if current_auth_identity().is_some() || rt.insert_needs_named_rows(&col)? {
        let input = columnar_to_batch_input(col, &column_names, rows, None, false);
        return rt.create_rows_batch_prevalidated_with_outputs(input);
    }
    let idx_store = rt.index_store_ref();
    if idx_store.has_unique_index(&col) || rt.insert_needs_typed_secrets(&col) {
        let n = rt.create_rows_batch_columnar_count(col, column_names, rows, false)?;
        return Ok((0..n)
            .map(|_| CreateEntityOutput {
                id: EntityId::new(0),
                entity: None,
            })
            .collect());
    }
    rt.admit_row_insert(&col)?;
    rt.check_batch_size(rows.len())?;
    rt.check_db_size()?;
    let growth = estimate_columnar_rows_growth(&column_names, &rows);
    rt.check_memory_line(&col, growth)?;
    let _insert_pub = idx_store.begin_insert_publication(&col, 0);
    let db = rt.db();
    rt.contract(&db, &col)
        .ensure_model(CollectionModel::TABLE)?;
    let store = db.store();
    let table_arc: Arc<str> = Arc::from(col.as_str());
    let indexed_cols = idx_store.indexed_columns_set(col.as_str());
    let has_idx = !indexed_cols.is_empty();
    let mut snaps = Vec::with_capacity(if has_idx { rows.len() } else { 0 });
    let ht_idx = hypertable_ts_col_idx(&db, &col, &column_names);
    let mut ht_ts = Vec::with_capacity(ht_idx.map_or(0, |_| rows.len()));
    let entities: Vec<_> = rows
        .into_iter()
        .map(|vals| {
            if let Some(ts) = ht_idx.and_then(|i| extract_hypertable_ts(vals.get(i))) {
                ht_ts.push(ts);
            }
            if has_idx {
                snaps.push(
                    column_names
                        .iter()
                        .zip(vals.iter())
                        .filter(|(n, _)| indexed_cols.contains(*n))
                        .map(|(n, v)| (n.clone(), v.clone()))
                        .collect(),
                );
            }
            let mut row = RowData::new(vals);
            row.schema = Some(Arc::clone(&column_names));
            let kind = EntityKind::TableRow {
                table: Arc::clone(&table_arc),
                row_id: 0,
            };
            UnifiedEntity::new(EntityId::new(0), kind, EntityData::Row(row))
        })
        .collect();
    if ht_idx.is_some() {
        crate::runtime::chunk_list::list_chunks_of_new_rows(&db, &col, &entities);
    }
    let (ids, recs) = rt.add_rows(&col, "table", entities.len(), false, None, || {
        store
            .bulk_insert(&col, entities)
            .map_err(|e| err!(Internal, "{e:?}"))
    })?;
    route_hypertable_timestamps(&db, &col, &ht_ts);
    if has_idx {
        let idx_rows: Vec<_> = ids.iter().copied().zip(snaps).collect();
        idx_store
            .index_entity_insert_batch(&col, &idx_rows)
            .map_err(RedDBError::Internal)?;
    }
    rt.invalidate_result_cache();
    rt.announce_new_rows(&col, "table", &ids, recs)?;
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
        let col = &input.collection;
        self.check_write(WriteKind::Dml)?;
        self.check_insert_columns(col, input.fields.iter().map(|(n, _)| n.as_str()))?;
        self.check_new_values(col, input.fields.iter().map(|(n, v)| (n.as_str(), v)))?;
        let _row_policies = self.prepare_entity_policies(col, &[PolicyAction::Insert])?;
        let CreateRowInput {
            collection,
            fields,
            metadata: mut meta,
            node_links,
            vector_links,
        } = input;
        let (output, pending) = self.with_row_write_locks(&collection, |has_branch| {
            let db = self.db();
            let contract = self.contract(&db, &collection);
            contract.ensure_model(CollectionModel::TABLE)?;
            contract.apply_default_ttl(&mut meta);
            let fields = contract.normalize_insert_fields(fields)?;
            contract.enforce_row_uniqueness(&fields, None)?;
            let engine = self.mutation_engine();
            let rows = vec![MutationRow {
                fields,
                metadata: meta,
                node_links,
                vector_links,
            }];
            let (res, pending) = if !has_branch {
                engine.apply_with_deferred_wal(collection.clone(), rows)?
            } else {
                (engine.apply(collection.clone(), rows)?, None)
            };
            Ok((entity_output(&db.store(), &collection, res.ids[0]), pending))
        })?;
        if let Some(pending) = pending {
            self.complete_pending_single_row_commit(pending)?;
        }
        rows_are_unlocked();
        Ok(output)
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
        column_names: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
    ) -> RedDBResult<usize> {
        create_rows_batch_prevalidated_columnar_with_outputs(self, collection, column_names, rows)
            .map(|outputs| outputs.len())
    }
    fn create_rows_batch_columnar(
        &self,
        collection: String,
        column_names: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
    ) -> RedDBResult<usize> {
        self.create_rows_batch_columnar_count(collection, column_names, rows, false)
    }
    fn create_rows_batch_columnar_with_outputs(
        &self,
        collection: String,
        column_names: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
    ) -> RedDBResult<Vec<CreateEntityOutput>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        self.check_batch_size(rows.len())?;
        self.check_db_size()?;
        let db = self.db();
        self.contract(&db, &collection)
            .ensure_model(CollectionModel::TABLE)?;
        let needs_normalisation = self.index_store_ref().has_unique_index(&collection)
            || db.collection_contract_arc(&collection).is_some_and(|c| {
                c.declared_model == CollectionModel::TABLE
                    && (!c.declared_columns.is_empty()
                        || c.table_def.as_ref().is_some_and(|t| !t.columns.is_empty()))
            });
        if !needs_normalisation {
            return create_rows_batch_prevalidated_columnar_with_outputs(
                self,
                collection,
                column_names,
                rows,
            );
        }
        self.create_rows_batch(columnar_to_batch_input(
            collection,
            &column_names,
            rows,
            None,
            false,
        ))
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
        self.check_write(WriteKind::Dml)?;
        self.check_insert_columns(&input.collection, batch_columns(&input))?;
        self.check_new_values(&input.collection, batch_fields(&input))?;
        self.check_batch_size(input.rows.len())?;
        self.check_db_size()?;
        let db = self.db();
        let CreateRowsBatchInput {
            collection,
            rows,
            suppress_events,
        } = input;
        let contract = self.contract(&db, &collection);
        contract.ensure_model(CollectionModel::TABLE)?;
        let default_ttl_plan = contract.default_ttl_plan();
        let mutation_rows =
            collect_batch_mutation_rows(&collection, rows, |m| default_ttl_plan.apply(m))?;
        let result = self
            .mutation_engine_for(suppress_events)
            .apply(collection.clone(), mutation_rows)?;
        Ok(rows_as_stored(&db.store(), &collection, &result.ids))
    }
    fn create_node(&self, input: CreateNodeInput) -> RedDBResult<CreateEntityOutput> {
        self.check_write(WriteKind::Dml)?;
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            input.properties.iter().map(|(k, _)| k.as_str()),
            &format!("node '{}'", input.collection),
        )?;
        input
            .metadata
            .iter()
            .try_for_each(|(k, _)| ensure_non_tree_reserved_metadata_key(k))?;
        input
            .node_links
            .iter()
            .try_for_each(|l| ensure_non_tree_structural_edge_label(&l.edge_label))?;
        self.create_node_unchecked(input)
    }
    fn create_edge(&self, input: CreateEdgeInput) -> RedDBResult<CreateEntityOutput> {
        self.check_write(WriteKind::Dml)?;
        crate::reserved_fields::ensure_no_reserved_public_item_fields(
            input.properties.iter().map(|(k, _)| k.as_str()),
            &format!("edge '{}'", input.collection),
        )?;
        ensure_non_tree_structural_edge_label(&input.label)?;
        input
            .metadata
            .iter()
            .try_for_each(|(k, _)| ensure_non_tree_reserved_metadata_key(k))?;
        self.create_edge_unchecked(input)
    }
    fn create_vector(&self, input: CreateVectorInput) -> RedDBResult<CreateEntityOutput> {
        let col = input.collection;
        self.check_write(WriteKind::Dml)?;
        self.check_collection_privilege(PolicyAction::Insert, &col)?;
        let _row_policies = self.prepare_entity_policies(&col, &[PolicyAction::Insert])?;
        self.with_versioned_graph_insert_if(self.vcs_is_versioned(&col)?, || {
            let mut vd = VectorData::new(input.dense.clone());
            vd.content = input.content.clone();
            let kind = EntityKind::Vector {
                collection: col.clone(),
            };
            let cand = UnifiedEntity::new(EntityId::new(0), kind, EntityData::Vector(Box::new(vd)));
            ensure_insert_vector_rls(self, &col, &cand, &input.metadata)?;
            let db = self.db();
            let contract = self.contract(&db, &col);
            contract.ensure_model(CollectionModel::Vector)?;
            contract.ensure_vector_dimension(input.dense.len())?;
            let bytes = 2 * size_of_val(input.dense.as_slice())
                + input.content.as_ref().map_or(0, String::len);
            let growth = estimate_row_growth(&[]).saturating_add(bytes as u64);
            self.check_memory_line(&col, growth)?;
            let mut metadata = input.metadata;
            contract.apply_default_ttl(&mut metadata);
            let with_meta = !metadata.is_empty();
            let mut builder = db.vector(&col).dense(input.dense);
            if let Some(c) = input.content {
                builder = builder.content(c);
            }
            for (k, v) in metadata {
                builder = builder.metadata(k, v);
            }
            if let Some(r) = input.link_row {
                builder = builder.link_to_table(r);
            }
            if let Some(n) = input.link_node {
                builder = builder.link_to_node(n);
            }
            let (id, recs) = self.save_mvcc_row(&col, "vector", with_meta, |x, e| {
                Ok(builder.save_with_mvcc(x, e)?)
            })?;
            let dense = match db.store().get(&col, id).map(|e| e.data) {
                Some(EntityData::Vector(d)) => Some(d.dense.clone()),
                _ => None,
            };
            refresh_context_index(&db, &col, id);
            let turbo = db.turbo_state(&col);
            let dense = dense.and_then(|d| self.defer_turbo_insert(turbo.as_ref()?, id, d));
            if let (Some(state), Some(dense)) = (turbo, dense) {
                state.ensure_populated(&db.store(), &col)?;
                use crate::runtime::turbo_crash_inject::{fire, InjectionPoint};
                fire(InjectionPoint::BeforeIndexCommit);
                state.index.write().insert_slice(id, &dense);
            }
            self.announce_new_row(&col, "vector", id, recs)?;
            Ok(entity_output(&db.store(), &col, id))
        })
    }
    fn create_document(&self, input: CreateDocumentInput) -> RedDBResult<CreateEntityOutput> {
        let versioned = self.needs_branch_locks(&input.collection)?;
        self.with_versioned_graph_insert_if(versioned, || {
            self.create_document_inner(input, false, false)
        })
    }
    fn create_kv(&self, input: CreateKvInput) -> RedDBResult<CreateEntityOutput> {
        crate::runtime::kv_write::create_or_replace(self, input)
    }
    fn create_timeseries_point(
        &self,
        input: CreateTimeSeriesPointInput,
    ) -> RedDBResult<CreateEntityOutput> {
        let col = input.collection;
        self.check_write(WriteKind::Dml)?;
        self.check_collection_privilege(PolicyAction::Insert, &col)?;
        let db = self.db();
        self.contract(&db, &col)
            .ensure_model(CollectionModel::TIME_SERIES)?;
        let mut fields = vec![
            ("metric".to_string(), Value::text(input.metric)),
            ("value".to_string(), Value::Float(input.value)),
        ];
        if let Some(ts) = input.timestamp_ns {
            fields.push(("timestamp".to_string(), Value::UnsignedInteger(ts)));
        }
        if !input.tags.is_empty() {
            let map = input
                .tags
                .into_iter()
                .map(|(k, v)| (k, JsonValue::String(v)))
                .collect();
            let bytes = json_to_vec(&JsonValue::Object(map))
                .map_err(|e| err!(Query, "failed to serialize timeseries tags: {e}"))?;
            fields.push(("tags".to_string(), Value::Json(bytes)));
        }
        let id = self.insert_timeseries_point(&col, fields, input.metadata)?;
        self.stamp_xmin_if_in_txn(&col, id);
        refresh_context_index(&db, &col, id);
        Ok(entity_output(&db.store(), &col, id))
    }
    fn get_kv(&self, collection: &str, key: &str) -> RedDBResult<Option<(Value, EntityId)>> {
        self.check_collection_privilege(PolicyAction::Select, collection)?;
        let resolver = KvReadResolver::for_rest_kv(self, collection)?;
        let Some(record) = resolver.record(key)? else {
            return Ok(None);
        };
        let visible = match self.db().store().get(collection, record.id) {
            Some(entity) => rls_injection::entity_passes_rls_action(
                self,
                collection,
                PolicyAction::Select,
                &entity,
            )?,
            None => false,
        };
        Ok(visible.then_some((record.value.unwrap_or(Value::Null), record.id)))
    }
    fn red_config_entry(&self, key: &str) -> RedDBResult<Option<(Value, EntityId)>> {
        Ok(self
            .db()
            .store()
            .try_get_config(key)
            .map_err(RedDBError::from)?
            .map(|value| (value, EntityId::new(0))))
    }
    fn delete_kv(&self, collection: &str, key: &str) -> RedDBResult<bool> {
        self.check_write(WriteKind::Delete)?;
        crate::runtime::impl_kv::KvAtomicOps::new(self).delete(CollectionModel::KV, collection, key)
    }
    fn patch_entity(&self, input: PatchEntityInput) -> RedDBResult<CreateEntityOutput> {
        self.check_patch_by_id(&input)?;
        self.patch_entity_inner(input, None)
    }
    fn delete_entity(&self, input: DeleteEntityInput) -> RedDBResult<DeleteEntityOutput> {
        self.check_change_by_id(PolicyAction::Delete, &input.collection)?;
        self.delete_entity_inner(input, None)
    }
}

impl RedDBRuntime {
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
        let col = input.collection;
        self.check_write(WriteKind::Dml)?;
        self.check_collection_privilege(PolicyAction::Insert, &col)?;
        self.check_document_inserted(&col, &input.body)?;
        let _row_policies = self.prepare_entity_policies(&col, &[PolicyAction::Insert])?;
        let idx = self.index_store_ref();
        let (output, lsn) = loop {
            let pub_first = self.needs_branch_locks(&col)?;
            if pub_first {
                self.checkpoint_before_statement()?;
            }
            let _admission = idx.admit_mutation();
            let branch_locks = pub_first.then(|| self.locks_to_change(&col));
            let _publication = branch_locks.as_ref().map(|l| l.lock());
            let constraint_lock = row_constraint_lock(self, &col);
            let _constraint_guard = constraint_lock.as_ref().map(|l| l.lock());
            let _indexed_mutation = idx.begin_indexed_mutation(&col);
            if constraint_lock.is_none() && idx.has_unique_index(&col) {
                drop(_indexed_mutation);
                continue;
            }
            let db = self.db();
            let contract = self.contract(&db, &col);
            contract.ensure_model(CollectionModel::Document)?;
            ensure_no_reserved_document_body_fields(&input.body, &col)?;
            let bin = self.binary_document_body_enabled();
            let fields = if parsed_body && self.tenant_column(&col).is_none() {
                let body = crate::document_body::serialize_document_body(&input.body, bin)?;
                vec![("body".to_string(), Value::Json(body))]
            } else {
                let bytes = json_to_vec(&input.body).map_err(RedDBError::query)?;
                let mut f = vec![("body".to_string(), Value::Json(bytes))];
                enforce_tenant_fields(self, &col, &mut f)?;
                let (ns, vs) = crate::runtime::impl_dml_support::pairwise_columns_values(&f);
                let body = crate::runtime::impl_dml_support::find_document_body_json(&ns, &vs)?;
                f[0].1 = Value::Json(crate::document_body::serialize_document_body(&body, bin)?);
                f
            };
            self.check_memory_line(&col, estimate_row_growth(&fields))?;
            let mut row = RowData::new(Vec::new());
            row.named = Some(Box::new(fields.iter().cloned().collect()));
            let kind = EntityKind::TableRow {
                table: Arc::from(col.as_str()),
                row_id: 0,
            };
            let cand = UnifiedEntity::new(EntityId::new(0), kind, EntityData::Row(row));
            ensure_insert_entity_rls(self, &col, &cand)?;
            self.enforce_unique_fields(&col, &fields)?;
            let mut metadata = input.metadata;
            contract.apply_default_ttl(&mut metadata);
            let with_meta = !metadata.is_empty();
            let cols: Vec<_> = fields
                .iter()
                .map(|(k, v)| (k.as_str(), v.clone()))
                .collect();
            let mut builder = db.row(&col, cols);
            for (k, v) in metadata {
                builder = builder.metadata(k, v);
            }
            for n in input.node_links {
                builder = builder.link_to_node(n);
            }
            for v in input.vector_links {
                builder = builder.link_to_vector(v);
            }
            let create = || -> RedDBResult<EntityId> {
                let xmin = self
                    .graph_write_xid(&col)
                    .unwrap_or_else(|| self.snapshot_manager().allocate_committed_xid());
                Ok(builder.save_with_mvcc(Some(xmin), self.vcs_writer_epoch(&col)?)?)
            };
            let (id, records) = if pub_first {
                (self.with_versioned_graph_insert(create)?, None)
            } else {
                self.add_row(&col, "document", with_meta, create)?
            };
            idx.index_entity_insert(&col, id, &fields)
                .map_err(RedDBError::Internal)?;
            refresh_context_index(&db, &col, id);
            let lsn = self.announce_new_row(&col, "document", id, records)?;
            break (entity_output(&db.store(), &col, id), lsn);
        };
        if !suppress_events {
            self.emit_insert_events_for_collection(&col, &[output.id], &[lsn])?;
        }
        Ok(output)
    }
    pub(crate) fn patch_derived_fields(
        &self,
        input: PatchEntityInput,
    ) -> RedDBResult<CreateEntityOutput> {
        self.patch_entity_inner(input, None)
    }
    pub(crate) fn apply_moderation_decision(
        &self,
        collection: &str,
        reviewed: &UnifiedEntity,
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
        id: EntityId,
        action: PolicyAction,
        reviewed: Option<&UnifiedEntity>,
    ) -> RedDBResult<Option<UnifiedEntity>> {
        use reddb_engine::storage::visibility::{
            MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING,
        };
        use reddb_engine::transaction::read::{entity_visibility_check, record_serializable_read};
        let Some(reviewed) = reviewed else {
            return self.get_collection_entity_for_action(collection, id, action);
        };
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let current = self
            .db()
            .store()
            .get_table_row_by_logical_id(collection, id)
            .filter(|row| {
                row.id == reviewed.id
                    && row.xmin == reviewed.xmin
                    && row.xmax == 0
                    && row.sequence_id == reviewed.sequence_id
                    && row.data == reviewed.data
                    && matches!(
                        row.data.as_row().and_then(|d| d.get_field(MODERATION_STATUS_FIELD)),
                        Some(Value::Text(s)) if s.as_ref() == MODERATION_STATUS_PENDING
                    )
                    && entity_visibility_check(&snapshot, row)
            });
        if let Some(row) = &current {
            record_serializable_read(&snapshot, row);
        }
        Ok(current)
    }
    #[allow(clippy::type_complexity)]
    fn held_mutation_target(
        &self,
        col: &str,
        id: EntityId,
        action: PolicyAction,
        reviewed: Option<&UnifiedEntity>,
    ) -> RedDBResult<(
        Option<UnifiedEntity>,
        (
            CurrentSnapshotGuard,
            reddb_engine::transaction::snapshot::SnapshotRetentionGuard,
        ),
    )> {
        let epoch = self.vcs_writer_epoch(col)?;
        let in_txn = self.current_xid().is_some();
        let mut looked_again = in_txn;
        let (target, guards) = loop {
            let (snap, ret) = self.native_read_snapshot()?;
            let guards = (CurrentSnapshotGuard::install(snap), ret);
            let target = self.mutation_target(col, id, action, reviewed)?;
            let Some(writer) = target
                .as_ref()
                .filter(|r| is_table_row(r))
                .map(|r| epoch.map_or(r.xmax, |e| r.branch_xmax(e)))
            else {
                break (target, guards);
            };
            if writer != 0 && !looked_again {
                looked_again = true;
                continue;
            }
            if !in_txn {
                self.check_autocommit_predecessor(col, id, writer)?;
            }
            break (target, guards);
        };
        let target = match target {
            Some(e) if rls_injection::entity_passes_rls_action(self, col, action, &e)? => Some(e),
            _ => None,
        };
        Ok((target, guards))
    }
    fn log_with_transaction<T>(&self, write: impl FnOnce() -> RedDBResult<T>) -> RedDBResult<T> {
        if UnifiedStore::deferred_store_wal_capture_active() {
            write()
        } else {
            self.with_deferred_store_wal_if_transaction(write)
        }
    }
    fn patch_entity_inner(
        &self,
        input: PatchEntityInput,
        reviewed: Option<&UnifiedEntity>,
    ) -> RedDBResult<CreateEntityOutput> {
        let PatchEntityInput {
            collection: col,
            id,
            payload,
            operations,
        } = input;
        self.check_write(WriteKind::Dml)?;
        let _row_policies = self.prepare_entity_policies(&col, &[PolicyAction::Update])?;
        self.check_entity_mutation_target(PolicyAction::Update, &col)?;
        let reservation = self.reserve_row(&col, id)?;
        let _indexed_mutation = self.begin_row_mutation(&col);
        self.with_row_write_locks(&col, |_| {
            let topology_lock = self.index_store_ref().collection_topology_lock(&col);
            let topology_guard = topology_lock.read();
            require_collection(&self.db().store(), &col)?;
            let _held = self.hold_row(&col, id, reservation)?;
            let (entity, _snap) =
                self.held_mutation_target(&col, id, PolicyAction::Update, reviewed)?;
            let entity = entity.ok_or_else(|| err!(NotFound, "entity not found: {}", id.raw()))?;
            let keeps_old = is_table_row(&entity) || self.update_keeps_old_version(&col)?;
            let patch = || {
                self.apply_loaded_patch_entity(
                    col.clone(),
                    entity,
                    payload,
                    operations,
                    topology_guard,
                    reviewed.is_none(),
                )
            };
            if keeps_old {
                self.log_with_transaction(patch)
            } else {
                patch()
            }
        })
    }
    fn delete_entity_inner(
        &self,
        input: DeleteEntityInput,
        reviewed: Option<&UnifiedEntity>,
    ) -> RedDBResult<DeleteEntityOutput> {
        let (col, id) = (&input.collection, input.id);
        self.check_write(WriteKind::Delete)?;
        let _row_policies = self.prepare_entity_policies(col, &[PolicyAction::Delete])?;
        self.check_entity_mutation_target(PolicyAction::Delete, col)?;
        let reservation = self.reserve_row(col, id)?;
        let _indexed_mutation = if reviewed.is_some() {
            self.index_store_ref().begin_indexed_mutation(col)
        } else {
            self.begin_row_mutation(col)
        };
        let out = |deleted| DeleteEntityOutput { deleted, id };
        self.with_row_write_locks(col, |_| {
            let topology_lock = self.index_store_ref().collection_topology_lock(col);
            let topology_guard = topology_lock.read();
            let store = self.db().store();
            let held = self.hold_row(col, id, reservation)?;
            let (Some(entity), _snap) =
                self.held_mutation_target(col, id, PolicyAction::Delete, reviewed)?
            else {
                return Ok(out(false));
            };
            let send_events = reviewed.is_none() && self.collection_has_delete_subscriptions(col);
            let by_batch = send_events || self.update_keeps_old_version(col)?;
            if by_batch || (reviewed.is_none() && is_table_row(&entity)) {
                let append_only = self
                    .db()
                    .collection_contract_arc(col)
                    .is_some_and(|c| c.append_only);
                bail_if!(
                    by_batch && append_only,
                    RedDBError::invalid_op(
                        "append-only collections require their native retirement operation"
                    )
                );
                self.validate_entity_changes(col, &[], &[entity.id])?;
                let affected = self.log_with_transaction(|| {
                    let deleted = self.delete_entities_batch_holding(
                        col,
                        &[entity.id],
                        topology_guard,
                        None,
                        send_events,
                        false,
                        Some(held),
                    )?;
                    #[cfg(test)]
                    self.index_store_ref()
                        .mutation_test_hook(col, MutationTestPhase::BeforeEvents);
                    if send_events {
                        self.emit_delete_events(col, &deleted)?;
                    }
                    Ok(deleted.affected)
                })?;
                if affected > 0 {
                    self.note_table_write(col);
                }
                return Ok(out(affected > 0));
            }
            let pre_fields = entity_row_fields_snapshot(&entity);
            let (removed, records) = self.remove_rows(col, "entity", &[entity.id])?;
            let deleted = !removed.is_empty();
            if deleted {
                #[cfg(test)]
                self.index_store_ref()
                    .mutation_test_hook(col, MutationTestPhase::StoragePublished);
                store.context_index().remove_entity(entity.id);
                if !pre_fields.is_empty() {
                    self.index_store_ref()
                        .index_entity_delete(col, entity.id, &pre_fields)
                        .map_err(RedDBError::Internal)?;
                }
                drop(topology_guard);
                #[cfg(test)]
                self.index_store_ref()
                    .mutation_test_hook(col, MutationTestPhase::BeforeEvents);
                self.announce_removed_rows(col, "entity", &removed, records)?;
            }
            Ok(out(deleted))
        })
    }
}

fn check_and_pack_parallel_pks(
    col: &str,
    rule: &str,
    pk_col: &str,
    is_pk: bool,
    pk_slot: usize,
    rows: &[Vec<Value>],
) -> RedDBResult<Option<(Vec<u8>, Vec<(usize, usize)>, u64)>> {
    enum Seen {
        Mono(Option<(i64, usize)>),
        I64(HashMap<i64, usize>),
        Bytes(HashMap<Vec<u8>, usize>),
    }
    let encode = |v: &Value, st: &mut [u8; 16], buf: &mut Vec<u8>| {
        buf.clear();
        buf.push(match v {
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
        });
        buf.extend_from_slice(&crate::runtime::value_to_bytes_cow(v, st));
    };
    let dup = |prev: usize, cur: usize| {
        err!(
            Query,
            "batch insert violates uniqueness rule '{rule}' in collection '{col}' between rows {} and {}",
            prev + 1,
            cur + 1
        )
    };
    fn ins<K: Eq + std::hash::Hash>(
        m: &mut HashMap<K, usize>,
        k: K,
        idx: usize,
        dup: impl FnOnce(usize, usize) -> RedDBError,
    ) -> RedDBResult<()> {
        match m.insert(k, idx) {
            Some(prev) => Err(dup(prev, idx)),
            None => Ok(()),
        }
    }
    let n = rows.len();
    let mut seen = Seen::Mono(None);
    let (mut pk_buf, mut pk_ranges, mut pk_stripes) = (
        Vec::with_capacity(n.saturating_mul(8)),
        Vec::with_capacity(n),
        0u64,
    );
    let (mut stack, mut key_buf) = ([0u8; 16], Vec::new());
    for (idx, row) in rows.iter().enumerate() {
        let val = match row.get(pk_slot) {
            Some(Value::Null) | None if is_pk => bail!(
                Query,
                "primary key '{rule}' in collection '{col}' requires non-null column '{pk_col}'"
            ),
            Some(Value::Null) | None => return Ok(None),
            Some(v) => v,
        };
        match (&mut seen, val) {
            (Seen::Mono(max), Value::BigInt(v) | Value::Integer(v)) => match *max {
                Some((pv, pi)) if *v == pv => return Err(dup(pi, idx)),
                Some((pv, _)) if *v < pv => {
                    let mut map = HashMap::with_capacity(n);
                    for (pi, r) in rows[..idx].iter().enumerate() {
                        if let Some(Value::BigInt(p) | Value::Integer(p)) = r.get(pk_slot) {
                            map.insert(*p, pi);
                        }
                    }
                    ins(&mut map, *v, idx, dup)?;
                    seen = Seen::I64(map);
                }
                _ => *max = Some((*v, idx)),
            },
            (Seen::I64(map), Value::BigInt(v) | Value::Integer(v)) => ins(map, *v, idx, dup)?,
            (sr, _) => {
                if !matches!(sr, Seen::Bytes(_)) {
                    let mut map = HashMap::with_capacity(n);
                    for (pi, r) in rows[..idx].iter().enumerate() {
                        if let Some(p) = r.get(pk_slot) {
                            encode(p, &mut stack, &mut key_buf);
                            map.insert(key_buf.clone(), pi);
                        }
                    }
                    *sr = Seen::Bytes(map);
                }
                if let Seen::Bytes(map) = sr {
                    encode(val, &mut stack, &mut key_buf);
                    ins(map, key_buf.clone(), idx, dup)?;
                }
            }
        }
        let start = pk_buf.len();
        pk_buf.extend_from_slice(&crate::runtime::value_to_bytes_cow(val, &mut stack));
        pk_ranges.push((start, pk_buf.len()));
        pk_stripes |= 1 << pk_value_stripe(val);
    }
    Ok(Some((pk_buf, pk_ranges, pk_stripes)))
}

enum ParallelColumnarBatchResult {
    Inserted(Vec<EntityId>),
    Fallback(Vec<Vec<Value>>),
}

impl RedDBRuntime {
    fn insert_needs_named_rows(&self, collection: &str) -> RedDBResult<bool> {
        Ok(self.tenant_column(collection).is_some()
            || (row_policies_limit_caller() && rls_injection::rls_is_enabled(self, collection))
            || self
                .collection_moderate_policy(collection)
                .is_some_and(|p| p.sync_gate)
            || self.vcs_is_versioned(collection)?)
    }
    fn insert_needs_typed_secrets(&self, collection: &str) -> bool {
        !SqlInsertScope::covers(collection)
            && self
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|c| {
                    c.declared_columns.iter().any(|col| {
                        matches!(
                            reddb_types::DataType::from_sql_name(&col.data_type),
                            Some(reddb_types::DataType::Secret | reddb_types::DataType::Password)
                        )
                    })
                })
    }
    pub(crate) fn create_rows_batch_columnar_count(
        &self,
        collection: String,
        column_names: Arc<Vec<String>>,
        rows: Vec<Vec<Value>>,
        suppress_events: bool,
    ) -> RedDBResult<usize> {
        self.create_rows_batch_columnar_ids(collection, column_names, rows, suppress_events, None)
            .map(|ids| ids.len())
    }
    pub(crate) fn create_rows_batch_columnar_ids(
        &self,
        col: String,
        mut column_names: Arc<Vec<String>>,
        mut rows: Vec<Vec<Value>>,
        suppress_events: bool,
        mut stored: Option<&mut Vec<CreateEntityOutput>>,
    ) -> RedDBResult<Vec<EntityId>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let cols_iter = || column_names.iter().map(String::as_str);
        self.check_insert_columns(&col, cols_iter())?;
        let values = rows.iter().flat_map(|r| cols_iter().zip(r));
        if cols_iter().any(crate::reserved_fields::is_moderation_mark) {
            crate::reserved_fields::ensure_no_moderation_mark_set(values.clone(), &col)?;
        }
        self.check_fields_inserted(&col, values)?;
        let given = Arc::clone(&column_names);
        let columnar = !self.insert_needs_named_rows(&col)?;
        let mut left_out = Vec::new();
        if columnar {
            let try_par = {
                let db = self.db();
                let contract = self.contract(&db, &col);
                if let Some(sc) = contract.complete_columnar_rows(&column_names, &mut rows)? {
                    column_names = Arc::new(sc);
                }
                if let Some(c) = (rows.len() > 1)
                    .then(|| db.collection_contract_arc(&col))
                    .flatten()
                {
                    left_out.extend(
                        c.declared_columns
                            .iter()
                            .map(|c| &c.name)
                            .filter(|n| !column_names.contains(n))
                            .cloned(),
                    );
                }
                rows.len() > 1
                    || db
                        .store()
                        .get_collection(&col)
                        .is_some_and(|m| m.has_backing())
            };
            if try_par {
                match self.try_create_rows_batch_columnar_parallel(
                    &col,
                    &column_names,
                    &left_out,
                    rows,
                    suppress_events,
                    stored.as_deref_mut(),
                )? {
                    ParallelColumnarBatchResult::Inserted(ids) => {
                        rows_are_unlocked();
                        return Ok(ids);
                    }
                    ParallelColumnarBatchResult::Fallback(recovered) => rows = recovered,
                }
            }
            let branch_store = self.db().store();
            let (inserted, pending) = {
                let branch_locks = self
                    .needs_constraint_publication(&col)
                    .then(|| self.locks_to_change(&col));
                let _branch_pub = branch_locks.as_ref().map(|l| l.lock());
                let c_lock = row_constraint_lock(self, &col);
                let _table_lock = (c_lock.is_some() && is_unexplained()).then(|| {
                    let rules = self
                        .db()
                        .collection_contract_arc(&col)
                        .map_or_else(Vec::new, |c| {
                            reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&c)
                        });
                    InsertTableLock::because(self.insert_table_lock_reason(
                        &col,
                        &rules,
                        rows.len(),
                    ))
                });
                let _c_guard = c_lock.as_ref().map(|l| l.lock());
                self.check_batch_size(rows.len())?;
                self.check_db_size()?;
                let db = self.db();
                let contract = self.contract(&db, &col);
                contract.ensure_model(CollectionModel::TABLE)?;
                if contract.normalize_and_check_columnar_batch(&column_names, &mut rows)? {
                    let taken = std::mem::take(&mut rows);
                    let defer = taken.len() == 1 && _branch_pub.is_none();
                    let eng = self.mutation_engine_for(suppress_events);
                    let cols = Arc::clone(&column_names);
                    let locked = _c_guard.is_some();
                    let (res, pending) = eng.apply_columnar_after_contract_unique_deferred(
                        col.clone(),
                        cols,
                        taken,
                        &left_out,
                        defer,
                        locked,
                    )?;
                    if let Some(s) = stored.as_deref_mut() {
                        *s = rows_as_stored(&branch_store, &col, &res.ids);
                    }
                    (Some(res.ids), pending)
                } else {
                    (None, None)
                }
            };
            if let Some(p) = pending {
                self.complete_pending_single_row_commit(p)?;
            }
            if let Some(ids) = inserted {
                rows_are_unlocked();
                return Ok(ids);
            }
        }
        let batch =
            columnar_to_batch_input(col, &column_names, rows, Some(&given), suppress_events);
        let (_, outputs, pending) =
            self.create_rows_batch_internal(batch, stored.is_some(), false)?;
        debug_assert!(pending.is_none());
        let ids = outputs.iter().map(|o| o.id).collect();
        if let Some(s) = stored {
            *s = outputs;
        }
        Ok(ids)
    }
    fn try_create_rows_batch_columnar_parallel(
        &self,
        col: &str,
        column_names: &Arc<Vec<String>>,
        left_out: &[String],
        mut rows: Vec<Vec<Value>>,
        suppress_events: bool,
        stored: Option<&mut Vec<CreateEntityOutput>>,
    ) -> RedDBResult<ParallelColumnarBatchResult> {
        use ParallelColumnarBatchResult as PRes;
        let is_primary = self.primary_replication().is_some();
        let blocked = rows.is_empty()
            || col.starts_with("red.")
            || self.needs_constraint_publication(col)
            || self.current_xid().is_some()
            || UnifiedStore::deferred_store_wal_capture_active()
            || (is_primary && (!self.can_fuse_autocommit_primary_insert() || rows.len() > 256));
        if blocked {
            return Ok(PRes::Fallback(rows));
        }
        self.admit_row_insert(col)?;
        self.check_batch_size(rows.len())?;
        self.check_db_size()?;
        let db = self.db();
        let store = db.store();
        let idx_store = self.index_store_ref();
        let auto_id = store.config().auto_index_id;
        enum ParallelBatchMode {
            SinglePk {
                pk_rule: reddb_engine::catalog::enforcement::UniquenessRule,
                pk_slot: usize,
                pk_hash_index: Arc<crate::storage::unified::hash_index::ShardedHashIndex>,
                pk_only: bool,
            },
            Unconstrained {
                has_any_index: bool,
            },
        }
        let ddl_epoch = self.ddl_epoch();
        let hash_gen = idx_store.hash.topology_generation();
        let Some((manager, mode, schema_epoch, target_schema, places, all_idx, has_pg_pubs)) =
            (|| {
                let contract = (!store.context_index().is_collection_enabled(col))
                    .then(|| db.collection_contract_arc(col))
                    .flatten()
                    .filter(|c| {
                        c.declared_model == CollectionModel::TABLE && c.default_ttl_ms.is_none()
                    })?;
                let has_pg_pubs = !contract.pg_publications.is_empty();
                let manager = store.get_collection(col)?;
                if idx_store.needs_auto_id_index_for_schema(col, column_names, auto_id) {
                    return None;
                }
                let rules =
                    reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract);
                let uniq = idx_store.unique_indexes(col);
                let all_idx = idx_store.list_indices(col);
                let mode = if rules.len() == 1 && rules[0].columns.len() == 1 {
                    let pk_rule = rules.into_iter().next()?;
                    let pk_col = &pk_rule.columns[0];
                    let pk_slot = column_names.iter().rposition(|c| c == pk_col)?;
                    if uniq.len() != 1
                        || uniq[0].columns.len() != 1
                        || !uniq[0].columns[0].eq_ignore_ascii_case(pk_col)
                    {
                        return None;
                    }
                    let pk_hash_index = idx_store
                        .hash
                        .index_handle(col, &uniq[0].hash_lookup_name())?;
                    let pk_only = all_idx.len() == 1 && all_idx[0].is_hash();
                    ParallelBatchMode::SinglePk {
                        pk_rule,
                        pk_slot,
                        pk_hash_index,
                        pk_only,
                    }
                } else if rows.len() > 1
                    && rules.is_empty()
                    && uniq.is_empty()
                    && !idx_store.has_unique_index(col)
                    && !idx_store.has_uuid_columns(col)
                {
                    ParallelBatchMode::Unconstrained {
                        has_any_index: !all_idx.is_empty(),
                    }
                } else {
                    return None;
                };
                if manager.column_schema().is_none() {
                    manager.set_column_schema_if_empty(column_names.as_ref().clone());
                }
                let schema_epoch = manager.column_schema_epoch();
                let shared = manager.column_schema()?;
                let places = places_in_shared_columns(&shared, column_names, left_out);
                let (target_schema, places) = if shared.as_slice() == column_names.as_slice() {
                    (shared, None)
                } else if places.is_some() && shared.len() == column_names.len() {
                    return None;
                } else if places.is_some() {
                    (shared, places)
                } else {
                    (Arc::clone(column_names), None)
                };
                Some((
                    manager,
                    mode,
                    schema_epoch,
                    target_schema,
                    places,
                    all_idx,
                    has_pg_pubs,
                ))
            })()
        else {
            return Ok(PRes::Fallback(rows));
        };
        let enforcer = self.contract(&db, col);
        enforcer.ensure_model(CollectionModel::TABLE)?;
        if !enforcer.normalize_columnar_rows_in_place(column_names, &mut rows)? {
            return Ok(PRes::Fallback(rows));
        }
        let pk_packed = match &mode {
            ParallelBatchMode::SinglePk {
                pk_rule, pk_slot, ..
            } => {
                let pk_col = &pk_rule.columns[0];
                let bad_uuid = idx_store.has_uuid_columns(col)
                    && rows
                        .iter()
                        .filter_map(|r| r.get(*pk_slot))
                        .any(|k| idx_store.bind_column_value(col, pk_col, k).is_some());
                if bad_uuid {
                    return Ok(PRes::Fallback(rows));
                }
                let Some(packed) = check_and_pack_parallel_pks(
                    col,
                    &pk_rule.name,
                    pk_col,
                    pk_rule.primary_key,
                    *pk_slot,
                    &rows,
                )?
                else {
                    return Ok(PRes::Fallback(rows));
                };
                Some(packed)
            }
            ParallelBatchMode::Unconstrained { .. } => None,
        };
        let n = rows.len();
        let skip_extra_indexes = matches!(
            mode,
            ParallelBatchMode::SinglePk { pk_only: true, .. }
                | ParallelBatchMode::Unconstrained {
                    has_any_index: false
                }
        );
        let (extra_schema, extra_slots): (Vec<String>, Vec<usize>) = if skip_extra_indexes {
            (Vec::new(), Vec::new())
        } else if all_idx.iter().any(|idx| idx.is_partial()) {
            (
                column_names.as_ref().clone(),
                (0..column_names.len()).collect(),
            )
        } else {
            let idx_cols = idx_store.indexed_columns_set(col);
            let (s, slots): (Vec<_>, Vec<_>) = column_names
                .iter()
                .enumerate()
                .filter(|(_, n)| idx_cols.contains(*n))
                .map(|(i, n)| (n.clone(), i))
                .unzip();
            if s.len() < idx_cols.len() {
                (
                    column_names.as_ref().clone(),
                    (0..column_names.len()).collect(),
                )
            } else {
                (s, slots)
            }
        };
        let mut extra_rows: Vec<Vec<Value>> =
            Vec::with_capacity(if extra_slots.is_empty() { 0 } else { n });
        let ht_ts_idx = hypertable_ts_col_idx(&db, col, column_names);
        let mut ht_ts = Vec::with_capacity(ht_ts_idx.map_or(0, |_| n));
        let growth = estimate_columnar_rows_growth(column_names, &rows).saturating_add(
            idx_store.estimate_columnar_insert_growth(col, column_names, &rows, auto_id),
        );
        self.check_memory_line(col, growth)?;
        let _res = self.admit_non_evictable_growth_lazy(
            MemoryPool::SegmentArena,
            || format!("insert into {col}"),
            growth,
        )?;
        let mut eids = store.reserve_entity_ids(n as u64);
        let mut rids = manager.reserve_row_ids(n as u64);
        let base_seq = manager.reserve_sequence_range(n as u64);
        let needs_wal = store.is_paged() || store.config().embedded_wal_path.is_some();
        let defer_commit_xid = matches!(mode, ParallelBatchMode::Unconstrained { .. }) && needs_wal;
        struct UncommittedXidGuard<'a>(
            &'a crate::storage::transaction::snapshot::SnapshotManager,
            Option<u64>,
        );
        impl UncommittedXidGuard<'_> {
            fn commit(&mut self) {
                if let Some(xid) = self.1.take() {
                    self.0.commit(xid);
                }
            }
            fn rollback(&mut self) {
                if let Some(xid) = self.1.take() {
                    self.0.rollback(xid);
                }
            }
            fn disarm(&mut self) {
                self.1 = None;
            }
        }
        impl Drop for UncommittedXidGuard<'_> {
            fn drop(&mut self) {
                self.rollback();
            }
        }
        let snap_mgr = self.snapshot_manager();
        let (writer_xid, mut xid_guard) = if defer_commit_xid {
            let xid = snap_mgr.begin_listed_in(col);
            (xid, Some(UncommittedXidGuard(&snap_mgr, Some(xid))))
        } else {
            (snap_mgr.allocate_committed_xid(), None)
        };
        let table_arc: Arc<str> = Arc::from(col);
        let now = UnifiedEntity::now_unix_secs();
        let bloom = UnifiedEntity::schema_field_bloom(&target_schema);
        let mut entities = Vec::with_capacity(n);
        let batch_hlc = store
            .should_stamp_write_hlc()
            .then(|| store.next_write_hlc());
        for (i, vals) in rows.into_iter().enumerate() {
            if let Some(ts) = ht_ts_idx.and_then(|idx| extract_hypertable_ts(vals.get(idx))) {
                ht_ts.push(ts);
            }
            if !extra_slots.is_empty() {
                extra_rows.push(extra_slots.iter().map(|&s| vals[s].clone()).collect());
            }
            let mut row = RowData::new(match &places {
                Some(p) => put_in_places(vals, p),
                None => vals,
            });
            row.schema = Some(Arc::clone(&target_schema));
            let eid = EntityId::new(eids.next().expect("reserved entity-id range exhausted"));
            let rid = rids.next().expect("reserved row-id range exhausted");
            let kind = EntityKind::TableRow {
                table: Arc::clone(&table_arc),
                row_id: rid,
            };
            let mut e =
                UnifiedEntity::new_at_with_bloom(eid, kind, EntityData::Row(row), now, bloom);
            e.ensure_table_logical_id();
            e.sequence_id = base_seq + i as u64;
            e.set_xmin(writer_xid);
            if let Some(hlc) = batch_hlc {
                e.set_commit_hlc(hlc);
            }
            entities.push(e);
        }
        let fv = store.format_version();
        let (pre_ser, pre_wal, primary_preencoded, primary_bytes) = if !needs_wal {
            let pb = is_primary.then(|| {
                entities
                    .iter()
                    .map(|e| UnifiedStore::serialize_entity(e, fv))
                    .collect::<Vec<_>>()
            });
            (None, None, None, pb)
        } else if is_primary && !has_pg_pubs {
            let term = self.current_replication_term();
            let timestamp = crate::utils::now_unix_millis();
            let mut rcb1 = Vec::with_capacity(entities.len());
            for e in &entities {
                let mut buf = Vec::with_capacity(64 + col.len() + 192);
                let entity_start =
                    crate::replication::cdc::ChangeRecord::encode_compact_row_insert_into(
                        &mut buf,
                        term,
                        0,
                        timestamp,
                        e.id.raw(),
                        col,
                        |out| reddb_engine::storage::entity_codec::write_entity_binary(out, e, fv),
                    );
                rcb1.push((buf, entity_start));
            }
            let canon = UnifiedStore::canonical_collection(col);
            let prep =
                PreparedBulkWalAction::build_from_preencoded_entities(canon, &entities, &rcb1)
                    .map_err(|e| err!(Internal, "preframe primary bulk WAL: {e}"))?;
            (None, Some(prep), Some((term, rcb1)), None)
        } else if is_primary {
            let ser = UnifiedStore::serialize_entity_records_batch(&entities, fv);
            let pb = entities
                .iter()
                .map(|e| UnifiedStore::serialize_entity(e, fv))
                .collect::<Vec<_>>();
            (Some(ser), None, None, Some(pb))
        } else {
            let canon = UnifiedStore::canonical_collection(col);
            let prep = PreparedBulkWalAction::build(canon, &entities, fv)
                .map_err(|e| err!(Internal, "preframe bulk WAL: {e}"))?;
            (None, Some(prep), None, None)
        };
        let pk_precheck = match (&mode, &pk_packed) {
            (ParallelBatchMode::SinglePk { pk_hash_index, .. }, Some((pk_buf, pk_ranges, _))) => {
                Some(pk_hash_index.precheck_published_packed(pk_buf, pk_ranges))
            }
            _ => None,
        };
        #[cfg(test)]
        if let Some(pause) = crate::runtime::SAVED_KEYS_READ.take() {
            pause();
        }
        if ht_ts_idx.is_some() {
            crate::runtime::chunk_list::list_chunks_of_new_rows(&db, col, &entities);
        }
        let (pk_buf_ranges, pk_stripes) = match pk_packed {
            Some((buf, ranges, stripes)) => (Some((buf, ranges)), Some(stripes)),
            None => (None, None),
        };
        let mut records = is_primary.then(|| self.statement_records(n)).flatten();
        let constraint_lock = pk_stripes
            .as_ref()
            .map(|_| row_constraint_lock_for_manager(&manager));
        let rollback_indexes_unlocked = |ids: &[EntityId]| match (&mode, &pk_buf_ranges) {
            (
                ParallelBatchMode::SinglePk {
                    pk_hash_index,
                    pk_only: true,
                    ..
                },
                Some((pk_buf, pk_ranges)),
            ) => pk_hash_index.remove_packed_batch(pk_buf, pk_ranges, ids),
            (
                ParallelBatchMode::Unconstrained {
                    has_any_index: false,
                },
                _,
            ) => {}
            _ => {
                for (&id, vals) in ids.iter().zip(&extra_rows) {
                    let fields: Vec<_> = extra_schema
                        .iter()
                        .cloned()
                        .zip(vals.iter().cloned())
                        .collect();
                    let _ = idx_store.index_entity_delete(col, id, &fields);
                }
            }
        };
        let insert_indexes = |ids: &[EntityId]| match (&mode, &pk_buf_ranges) {
            (
                ParallelBatchMode::SinglePk {
                    pk_hash_index,
                    pk_only: true,
                    ..
                },
                Some((pk_buf, pk_ranges)),
            ) => pk_hash_index
                .insert_packed_batch(pk_buf, pk_ranges, ids)
                .map_err(RedDBError::internal),
            (
                ParallelBatchMode::Unconstrained {
                    has_any_index: false,
                },
                _,
            ) => Ok(()),
            _ => idx_store
                .index_entity_insert_columnar_batch(col, ids, &extra_schema, &extra_rows)
                .map_err(RedDBError::Internal),
        };
        let (ids, pending_wal, staged_primary) = {
            let _constraint_guard = match (&constraint_lock, pk_stripes) {
                (Some(lock), Some(stripes)) => Some(lock.lock_pk_stripes(stripes)),
                _ => None,
            };
            let topology_lock = idx_store.collection_topology_lock(col);
            let _topology_guard = topology_lock.read();
            let drifted = self.ddl_epoch() != ddl_epoch
                || self.needs_constraint_publication(col)
                || manager.column_schema_epoch() != schema_epoch
                || idx_store.hash.topology_generation() != hash_gen
                || idx_store.needs_auto_id_index_for_schema(col, column_names, auto_id)
                || (is_primary && !self.can_fuse_autocommit_primary_insert())
                || matches!(mode, ParallelBatchMode::Unconstrained { .. })
                    && idx_store.has_unique_index(col);
            let key_conflict = match (&mode, &pk_buf_ranges, pk_precheck) {
                (
                    ParallelBatchMode::SinglePk { pk_hash_index, .. },
                    Some((pk_buf, pk_ranges)),
                    Some(precheck),
                ) => {
                    pk_hash_index.any_key_present_packed_with_precheck(pk_buf, pk_ranges, precheck)
                }
                _ => false,
            };
            if drifted || key_conflict {
                let back = places.map(|p| {
                    (0..column_names.len())
                        .map(|at| p.iter().position(|x| *x == Some(at)))
                        .collect::<Vec<_>>()
                });
                let recovered = entities
                    .into_iter()
                    .map(|e| match (e.data, &back) {
                        (EntityData::Row(r), None) => r.columns,
                        (EntityData::Row(r), Some(b)) => put_in_places(r.columns, b),
                        _ => unreachable!("parallel batch only builds TableRow entities"),
                    })
                    .collect();
                return Ok(PRes::Fallback(recovered));
            }
            let _pub = idx_store.begin_insert_publication(col, writer_xid);
            if is_primary && primary_preencoded.is_some() {
                store
                    .validate_bulk_insert_entities(col, &entities)
                    .map_err(entity_write_error)?;
            }
            let (ids, pending_wal, staged_primary) = if is_primary {
                let _pub_guard = store.vault_publication_lock.lock();
                let (ids, staged_res) = if let Some((pre_term, preencoded)) = primary_preencoded {
                    let ids = store
                        .bulk_insert_preframed_staged(
                            col,
                            &manager,
                            entities,
                            pre_wal.as_ref(),
                            true,
                        )
                        .map_err(entity_write_error)?;
                    let res = self.enqueue_autocommit_primary_preframed_batch_outbox(
                        col, &ids, pre_term, preencoded, pre_wal,
                    );
                    (ids, res)
                } else {
                    let (ids, row_action) = store
                        .bulk_insert_preserialized_staged(col, &manager, entities, pre_ser)
                        .map_err(entity_write_error)?;
                    let pb = primary_bytes.expect("primary bytes pre-serialized");
                    let res = self.enqueue_autocommit_primary_batch_outbox_with_actions(
                        col, &ids, "row", pb, row_action,
                    );
                    (ids, res)
                };
                match staged_res {
                    Ok(staged) => {
                        if defer_commit_xid {
                            snap_mgr.note_logged(writer_xid);
                        }
                        (ids, None, Some(staged))
                    }
                    Err(err) => {
                        delete_replayed_entities(&store, col, &ids);
                        return Err(err);
                    }
                }
            } else {
                let (ids, pending) = store
                    .bulk_insert_preframed_enqueued(col, &manager, entities, pre_wal)
                    .map_err(entity_write_error)?;
                if defer_commit_xid {
                    snap_mgr.note_logged(writer_xid);
                }
                (ids, pending, None)
            };
            if defer_commit_xid {
                // Keep rows uncommitted and hold topology_guard across WAL fsync so failed
                // batches never become visible or leak entries into indexes.
                let wal_res = if let Some(staged) = staged_primary {
                    self.complete_staged_primary_outbox_wal_only(staged, |may_replay| {
                        if may_replay {
                            if let Some(guard) = xid_guard.as_mut() {
                                guard.disarm();
                            }
                        } else {
                            snap_mgr.note_undoing(writer_xid);
                            {
                                let _pub_guard = store.vault_publication_lock.lock();
                                delete_replayed_entities(&store, col, &ids);
                            }
                            if let Some(guard) = xid_guard.as_mut() {
                                guard.rollback();
                            }
                        }
                    })
                    .map(|logged| {
                        if let Some(r) = &mut records {
                            r.record_logged_with_retired(logged);
                        } else {
                            self.apply_retired_under_fence_now(&logged.2);
                        }
                    })
                } else if let Some((pending, fallback)) = pending_wal {
                    store
                        .complete_preframed_batch_commit(col, &ids, pending, fallback)
                        .map_err(|err| {
                            if store.failed_wave_may_replay() {
                                if let Some(guard) = xid_guard.as_mut() {
                                    guard.disarm();
                                }
                            } else {
                                snap_mgr.note_undoing(writer_xid);
                                if let Some(guard) = xid_guard.as_mut() {
                                    guard.rollback();
                                }
                            }
                            err!(Internal, "{err:?}")
                        })
                } else {
                    Ok(())
                };
                if let Err(err) = wal_res {
                    drop(_pub);
                    drop(_topology_guard);
                    if is_primary {
                        let _ = self.publish_ready_outboxes_fast();
                    }
                    return Err(err);
                }
                if let Err(err) = insert_indexes(&ids) {
                    rollback_indexes_unlocked(&ids);
                    return Err(err);
                }
                if let Some(guard) = xid_guard.as_mut() {
                    guard.commit();
                }
                if let Some(s) = stored {
                    *s = rows_as_stored(&store, col, &ids);
                }
                (ids, None, None)
            } else {
                if let Err(err) = insert_indexes(&ids) {
                    rollback_indexes_unlocked(&ids);
                    if let Some(staged) = staged_primary {
                        self.abort_staged_primary_outbox(staged, "secondary index insert failed");
                    }
                    let _pub_guard = store.vault_publication_lock.lock();
                    delete_replayed_entities(&store, col, &ids);
                    drop(_pub);
                    drop(_topology_guard);
                    if is_primary {
                        let _ = self.publish_ready_outboxes_fast();
                    }
                    return Err(err);
                }
                if let Some(s) = stored {
                    *s = rows_as_stored(&store, col, &ids);
                }
                (ids, pending_wal, staged_primary)
            }
        };
        let rollback_indexes = |ids: &[EntityId]| {
            let topology_lock = idx_store.collection_topology_lock(col);
            let _topology_guard = topology_lock.read();
            rollback_indexes_unlocked(ids);
        };
        if let Some(staged) = staged_primary {
            let logged = self.complete_staged_primary_outbox_wal_only(staged, |may_replay| {
                if !may_replay {
                    {
                        let _pub_guard = store.vault_publication_lock.lock();
                        delete_replayed_entities(&store, col, &ids);
                    }
                    rollback_indexes(&ids);
                }
            })?;
            if let Some(r) = &mut records {
                r.record_logged_with_retired(logged);
            } else {
                self.apply_retired_under_fence_now(&logged.2);
            }
        } else if let Some((pending, fallback)) = pending_wal {
            if let Err(err) = store.complete_preframed_batch_commit(col, &ids, pending, fallback) {
                rollback_indexes(&ids);
                bail!(Internal, "{err:?}");
            }
        }
        self.invalidate_result_cache();
        let announce_res = self.announce_new_rows(col, "row", &ids, records);
        route_hypertable_timestamps(&db, col, &ht_ts);
        let lsns = announce_res?;
        if !suppress_events {
            self.emit_insert_events_for_collection(col, &ids, &lsns)?;
        }
        Ok(PRes::Inserted(ids))
    }
    fn try_create_single_row_columnar_fast(
        &self,
        plan: &crate::runtime::FastParamInsertPlan,
        columns: &mut Arc<Vec<String>>,
        row: &mut Vec<Value>,
        returning: bool,
    ) -> RedDBResult<Option<(usize, Option<CreateEntityOutput>)>> {
        let Some(pk) = plan.single_pk_stripe.as_ref() else {
            return Ok(None);
        };
        let tbl = &plan.table;
        if self.ddl_epoch() != plan.ddl_epoch
            || self.needs_constraint_publication(tbl)
            || self.insert_needs_named_rows(tbl)?
        {
            return Ok(None);
        }
        self.check_batch_size(1)?;
        self.check_db_size()?;
        let db = self.db();
        let contract = self.contract(&db, tbl);
        contract.ensure_model(CollectionModel::TABLE)?;
        if !Arc::ptr_eq(columns, &plan.column_names) {
            if let Some(stored) =
                contract.complete_columnar_rows(columns, std::slice::from_mut(row))?
            {
                *columns = if stored == *plan.column_names {
                    Arc::clone(&plan.column_names)
                } else {
                    Arc::new(stored)
                };
            }
        }
        if !Arc::ptr_eq(columns, &plan.column_names)
            || !contract.normalize_columnar_single_row_in_place(columns, row)?
        {
            return Ok(None);
        }
        let pk_val = row.get(pk.col_slot);
        let pk_col = &pk.rule.columns[0];
        bail_if!(
            matches!(pk_val, None | Some(Value::Null)) && pk.rule.primary_key,
            Query,
            "primary key '{}' in collection '{tbl}' requires non-null column '{pk_col}'",
            pk.rule.name
        );
        let stripe = pk_val.map_or(0, pk_value_stripe);
        let idx_store = self.index_store_ref();
        let no_bind = pk_val.is_some_and(|k| idx_store.bind_column_value(tbl, pk_col, k).is_none());
        if !no_bind {
            return Ok(None);
        }
        let owned_manager;
        let manager: &Arc<crate::storage::unified::SegmentManager> = match plan.manager.as_ref() {
            Some(mgr) => mgr,
            None => {
                let Some(mgr) = db.store().get_collection(tbl) else {
                    return Ok(None);
                };
                owned_manager = mgr;
                &owned_manager
            }
        };
        let (count, output, pending) = {
            let lock = row_constraint_lock_for_manager(manager);
            let _stripe_guard = lock.lock_pk_stripe(stripe);
            let auto_id = db.store().config().auto_index_id;
            if self.ddl_epoch() != plan.ddl_epoch
                || self.needs_constraint_publication(tbl)
                || idx_store.needs_auto_id_index_for_schema(tbl, &plan.column_names, auto_id)
            {
                return Ok(None);
            }
            let pk_ref = row.get(pk.col_slot).unwrap_or(&Value::Null);
            let mut pk_key_stack = [0u8; 16];
            let mut encoded_pk_key: Option<[u8; 8]> = None;
            let cached_hash_ok = plan.single_pk_index_only
                && !returning
                && idx_store.hash.topology_generation() == plan.pk_hash_index_gen
                && plan.pk_hash_index.is_some();
            let direct_clean = if cached_hash_ok && !matches!(pk_ref, Value::Null) {
                let key = crate::runtime::value_to_bytes_cow(pk_ref, &mut pk_key_stack);
                if let Ok(key8) = <[u8; 8]>::try_from(key.as_ref()) {
                    let present = plan
                        .pk_hash_index
                        .as_ref()
                        .expect("invariant: checked is_some")
                        .try_contains_key(&key8);
                    encoded_pk_key = Some(key8);
                    present == Some(false)
                } else {
                    false
                }
            } else {
                false
            };
            if !direct_clean {
                let conflict = self.try_unique_conflict_for_single_pk_pocket(
                    tbl,
                    &pk.pk_hash_pocket,
                    pk_col,
                    pk_ref,
                );
                match conflict {
                    Some(Ok(Some(_))) => {
                        return Err(reddb_engine::catalog::enforcement::row_uniqueness_error(
                            &pk.rule, tbl,
                        )
                        .into());
                    }
                    Some(Err(err)) => return Err(err),
                    None => return Ok(None),
                    Some(Ok(None)) => {}
                }
            }
            #[cfg(test)]
            if let Some(pause) = crate::runtime::KEY_IS_FREE.take() {
                pause();
            }
            let eng = self.mutation_engine_for(plan.suppress_events);
            let fast_applied = if cached_hash_ok {
                if let (Some(pk_hash_index), Some(pk_key)) =
                    (plan.pk_hash_index.as_ref(), encoded_pk_key.as_ref())
                {
                    eng.apply_single_pk_columnar_row_fast(
                        plan,
                        manager,
                        pk_hash_index,
                        pk_col,
                        pk_key,
                        row,
                    )?
                } else {
                    None
                }
            } else {
                None
            };
            if let Some((_id, pending)) = fast_applied {
                (1usize, None, pending)
            } else {
                let hints = ColumnarApplyHints {
                    skip_contract_unique: true,
                    skip_standalone_unique: true,
                    constraint_lock_held: true,
                    defer_wal_wait: true,
                    table_arc: Some(Arc::clone(&plan.table_arc)),
                    indexed_columns: plan.has_cached_indexed_slots.then_some((
                        plan.indexed_schema.as_slice(),
                        plan.indexed_slots.as_slice(),
                    )),
                    left_out: &[],
                };
                let cols = Arc::clone(&plan.column_names);
                let (res, pending) = eng.apply_columnar_with_hints(
                    tbl.clone(),
                    cols,
                    vec![std::mem::take(row)],
                    hints,
                )?;
                let out = returning
                    .then(|| res.ids.first().copied())
                    .flatten()
                    .map(|id| CreateEntityOutput {
                        id,
                        entity: manager.get(id),
                    });
                (res.ids.len(), out, pending)
            }
        };
        if let Some(p) = pending {
            self.complete_pending_single_row_commit(p)?;
        }
        rows_are_unlocked();
        Ok(Some((count, output)))
    }
    pub(crate) fn create_single_row_columnar_fast(
        &self,
        plan: &crate::runtime::FastParamInsertPlan,
        mut row: Vec<Value>,
        returning: bool,
    ) -> RedDBResult<(usize, Option<CreateEntityOutput>)> {
        let mut cols = Arc::clone(&plan.given_columns);
        if let Some(r) =
            self.try_create_single_row_columnar_fast(plan, &mut cols, &mut row, returning)?
        {
            return Ok(r);
        }
        if !Arc::ptr_eq(&cols, &plan.given_columns) {
            row = plan
                .given_columns
                .iter()
                .map(|n| {
                    let at = cols.iter().position(|c| c == n);
                    std::mem::replace(&mut row[at.expect("a column of the row")], Value::Null)
                })
                .collect();
        }
        let mut stored = Vec::new();
        let ids = self.create_rows_batch_columnar_ids(
            plan.table.clone(),
            Arc::clone(&plan.given_columns),
            vec![row],
            plan.suppress_events,
            returning.then_some(&mut stored),
        )?;
        Ok((ids.len(), stored.pop()))
    }
    pub(crate) fn create_rows_batch_count(&self, i: CreateRowsBatchInput) -> RedDBResult<usize> {
        let (count, _, pending) = self.create_rows_batch_internal(i, false, false)?;
        debug_assert!(pending.is_none());
        Ok(count)
    }
    pub(crate) fn create_rows_batch_ids(
        &self,
        i: CreateRowsBatchInput,
    ) -> RedDBResult<Vec<EntityId>> {
        let (_, outputs, pending) = self.create_rows_batch_internal(i, false, false)?;
        debug_assert!(pending.is_none());
        Ok(outputs.into_iter().map(|o| o.id).collect())
    }
    pub(crate) fn create_rows_batch_count_deferred(
        &self,
        i: CreateRowsBatchInput,
    ) -> RedDBResult<(usize, Option<PendingSingleRowCommit>)> {
        let (count, _, pending) = self.create_rows_batch_internal(i, false, true)?;
        Ok((count, pending))
    }
    fn create_rows_batch_internal(
        &self,
        input: CreateRowsBatchInput,
        fetch_entities: bool,
        return_pending: bool,
    ) -> RedDBResult<(
        usize,
        Vec<CreateEntityOutput>,
        Option<PendingSingleRowCommit>,
    )> {
        let col = input.collection.clone();
        let _row_policies = self.prepare_entity_policies(&col, &[PolicyAction::Insert])?;
        let (count, outputs, pending) = self.with_row_write_locks(&col, |has_branch| {
            if input.rows.is_empty() {
                return Ok((0, Vec::new(), None));
            }
            self.check_insert_columns(&col, batch_columns(&input))?;
            self.check_new_values(&col, batch_fields(&input))?;
            self.check_batch_size(input.rows.len())?;
            self.check_db_size()?;
            let db = self.db();
            let contract = self.contract(&db, &col);
            contract.ensure_model(CollectionModel::TABLE)?;
            let mut mrows = collect_batch_mutation_rows(&col, input.rows, |_| {})?;
            contract.normalize_and_check_insert_batch(&mut mrows)?;
            let engine = self.mutation_engine_for(input.suppress_events);
            let (res, pending) = if mrows.len() == 1 && !has_branch {
                engine.apply_with_deferred_wal(col.clone(), mrows)?
            } else {
                (engine.apply(col.clone(), mrows)?, None)
            };
            let outputs = if fetch_entities {
                rows_as_stored(&db.store(), &col, &res.ids)
            } else {
                res.ids
                    .iter()
                    .map(|&id| CreateEntityOutput { id, entity: None })
                    .collect()
            };
            Ok((res.ids.len(), outputs, pending))
        })?;
        if return_pending {
            return Ok((count, Vec::new(), pending));
        }
        if let Some(p) = pending {
            self.complete_pending_single_row_commit(p)?;
        }
        rows_are_unlocked();
        Ok((count, outputs, None))
    }
    pub(crate) fn complete_pending_single_row_commit(
        &self,
        mut p: PendingSingleRowCommit,
    ) -> RedDBResult<()> {
        let store = self.db().store();
        let col = &p.collection;
        if let Some(mut wal) = p.wal_pending.take() {
            if let Err(err) = store.complete_grouped_actions(&mut wal, &p.wal_actions) {
                let c_lock = row_constraint_lock(self, col);
                let _c_guard = c_lock.as_ref().map(|l| l.lock());
                let t_lock = self.index_store_ref().collection_topology_lock(col);
                let _t_guard = t_lock.read();
                {
                    let _pub = store.vault_publication_lock.lock();
                    let _ = self
                        .index_store_ref()
                        .index_entity_delete(col, p.id, &p.fields);
                    delete_replayed_entities(&store, col, &[p.id]);
                }
                drop(_t_guard);
                drop(_c_guard);
                if let Some(outbox) = p.primary_outbox.take() {
                    return self
                        .finalize_staged_primary_outbox(outbox, Err(err))
                        .map(|_| ());
                }
                return Err(RedDBError::Internal(err.to_string()));
            }
        }
        let lsn = if let Some(outbox) = p.primary_outbox.take() {
            self.finalize_staged_primary_outbox(outbox, Ok(()))?
        } else if let Some((cdc_lsn, last_lsn)) = p.already_durable_primary.take() {
            self.publish_staged_primary_outbox_already_durable(last_lsn)?;
            cdc_lsn
        } else {
            self.cdc_emit_with_replaced_id(
                ChangeOperation::Insert,
                col,
                p.id.raw(),
                p.cdc_item_kind,
                None,
            )?
        };
        if !p.suppress_events {
            self.emit_insert_events_for_collection(col, &[p.id], &[lsn])?;
        }
        Ok(())
    }
}
