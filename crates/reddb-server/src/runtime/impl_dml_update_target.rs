//! DML UPDATE/INSERT target-contract guards extracted from `impl_dml`.
//!
//! Behaviour-preserving move (issue #1633); `pub(super)` visibility keeps the
//! sibling `impl_dml` call sites unchanged.

use super::impl_dml::{CompiledUpdatePlan, MaterializedUpdateAssignments};
use super::impl_dml_update_analysis::expr_references_update_column;
use super::*;
use reddb_rql::ast::UpdateTarget;

/// Reject UPDATE … NODES/EDGES that assign to graph identity/topology
/// columns regardless of whether any row matches the WHERE clause. The
/// per-entity guard below covers only the matched-rows case, but ADR 0019
/// declares these columns immutable on the surface itself, so a zero-row
/// UPDATE should still surface the same error to operators and SDKs.
pub(super) fn ensure_graph_identity_update_target_allowed(query: &UpdateQuery) -> RedDBResult<()> {
    if !matches!(query.target, UpdateTarget::Nodes | UpdateTarget::Edges) {
        return Ok(());
    }
    for (column, _) in &query.assignment_exprs {
        if is_immutable_graph_identity_field(column) {
            return Err(RedDBError::Query(format!(
                "immutable graph field '{column}' cannot be updated"
            )));
        }
    }
    Ok(())
}

/// Reject dotted SET targets on a non-document UPDATE (ADR 0067, #1711).
///
/// Dotted assignment targets (`SET a.b.c = …`) parse for every UPDATE now that
/// the model markers are gone — the model is not a parse-time fact. A nested
/// path deep-merges into a document body; on any other model there is no nested
/// body to address, so the parser's permissive acceptance is gated here against
/// the catalog model with a clear, model-oriented error.
pub(super) fn ensure_update_dotted_targets_allowed(
    query: &UpdateQuery,
    is_document: bool,
) -> RedDBResult<()> {
    if is_document {
        return Ok(());
    }
    if let Some((column, _)) = query
        .assignment_exprs
        .iter()
        .find(|(column, _)| column.contains('.'))
    {
        return Err(RedDBError::InvalidOperation(format!(
            "dotted assignment target '{column}' addresses a nested document field, \
             but collection '{table}' is not a document collection; nested \
             `SET a.b.c = …` paths are only valid on document collections",
            table = query.table,
        )));
    }
    Ok(())
}

pub(super) fn ensure_kv_key_update_target_allowed(query: &UpdateQuery) -> RedDBResult<()> {
    if !matches!(query.target, UpdateTarget::Kv) {
        return Ok(());
    }
    for (column, _) in &query.assignment_exprs {
        if column.eq_ignore_ascii_case("key") {
            return Err(RedDBError::Query(
                "KV key cannot be updated; delete and insert a new key instead".to_string(),
            ));
        }
    }
    Ok(())
}

pub(super) fn ensure_graph_identity_update_allowed(
    entity: &UnifiedEntity,
    compiled_plan: &CompiledUpdatePlan,
    assignments: &MaterializedUpdateAssignments,
) -> RedDBResult<()> {
    if !matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_)) {
        return Ok(());
    }

    for (column, _) in compiled_plan
        .static_field_assignments
        .iter()
        .chain(assignments.dynamic_field_assignments.iter())
    {
        if is_immutable_graph_identity_field(column) {
            return Err(RedDBError::Query(format!(
                "immutable graph field '{column}' cannot be updated"
            )));
        }
    }

    Ok(())
}

pub(super) fn is_immutable_graph_identity_field(column: &str) -> bool {
    ["rid", "label", "from_rid", "to_rid", "from", "to"]
        .iter()
        .any(|reserved| column.eq_ignore_ascii_case(reserved))
}

pub(super) fn ensure_update_target_contract(
    runtime: &RedDBRuntime,
    collection: &str,
    target: UpdateTarget,
) -> RedDBResult<()> {
    let Some(contract) = runtime.db().collection_contract_arc(collection) else {
        return Ok(());
    };
    if update_target_contract_is_advisory(&contract)
        || update_target_allows_model(contract.declared_model, update_target_model(target))
    {
        return Ok(());
    }
    Err(RedDBError::InvalidOperation(format!(
        "collection '{}' is declared as '{}' and does not allow '{}' updates",
        collection,
        update_model_name(contract.declared_model),
        update_model_name(update_target_model(target))
    )))
}

pub(super) fn update_target_contract_is_advisory(
    contract: &crate::physical::CollectionContract,
) -> bool {
    matches!(
        (&contract.origin, &contract.schema_mode),
        (
            crate::physical::ContractOrigin::Implicit,
            crate::catalog::SchemaMode::Dynamic,
        )
    )
}

pub(super) fn update_target_model(target: UpdateTarget) -> crate::catalog::CollectionModel {
    match target {
        UpdateTarget::Rows => crate::catalog::CollectionModel::TABLE,
        UpdateTarget::Documents => crate::catalog::CollectionModel::Document,
        UpdateTarget::Kv => crate::catalog::CollectionModel::KV,
        UpdateTarget::Nodes | UpdateTarget::Edges => crate::catalog::CollectionModel::GRAPH,
    }
}

pub(super) fn update_target_allows_model(
    declared_model: crate::catalog::CollectionModel,
    requested_model: crate::catalog::CollectionModel,
) -> bool {
    use crate::catalog::CollectionModel;
    declared_model == requested_model
        || (declared_model.is_table() && requested_model == CollectionModel::TABLE)
        || (declared_model.is_graph() && requested_model == CollectionModel::GRAPH)
}

pub(super) fn update_model_name(model: crate::catalog::CollectionModel) -> &'static str {
    match model {
        crate::catalog::CollectionModel::TABLE => "table",
        crate::catalog::CollectionModel::LEDGER => "ledger",
        crate::catalog::CollectionModel::Document => "document",
        crate::catalog::CollectionModel::GRAPH => "graph",
        crate::catalog::CollectionModel::TREE => "tree",
        crate::catalog::CollectionModel::Vector => "vector",
        crate::catalog::CollectionModel::KV => "kv",
        crate::catalog::CollectionModel::CONFIG => "config",
        crate::catalog::CollectionModel::VAULT => "vault",
        crate::catalog::CollectionModel::TIME_SERIES => "timeseries",
        crate::catalog::CollectionModel::Queue => "queue",
        crate::catalog::CollectionModel::Stream => "stream",
        crate::catalog::CollectionModel::METRICS => "metrics",
    }
}

pub(super) fn ensure_graph_insert_contract(
    runtime: &RedDBRuntime,
    collection: &str,
) -> RedDBResult<()> {
    let db = runtime.db();
    let store = db.store();
    let mut contract = db.collection_contract_arc(collection);
    // Two first nodes at once make one contract, with one creator.
    let _publication = contract
        .is_none()
        .then(|| store.vault_publication_lock.lock());
    if contract.is_none() {
        contract = db.collection_contract_arc(collection);
    }
    if let Some(contract) = contract {
        let advisory_implicit_dynamic = matches!(
            (&contract.origin, &contract.schema_mode),
            (
                crate::physical::ContractOrigin::Implicit,
                crate::catalog::SchemaMode::Dynamic,
            )
        );
        if advisory_implicit_dynamic
            || contract.declared_model == crate::catalog::CollectionModel::GRAPH
        {
            return Ok(());
        }
        return Err(RedDBError::InvalidOperation(format!(
            "collection '{}' is declared as '{:?}' and does not allow 'Graph' writes",
            collection, contract.declared_model
        )));
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    db.save_collection_contract(crate::physical::CollectionContract {
        graph_contract: None,
        name: collection.to_string(),
        description: None,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::GRAPH,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: db.collection_default_ttl_ms(collection),
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    })
    .map(|_| ())
    .map_err(|err| RedDBError::Internal(err.to_string()))
}

pub(super) fn update_needs_rmw_lock(query: &UpdateQuery) -> bool {
    query
        .assignment_exprs
        .iter()
        .enumerate()
        .any(|(idx, (column, expr))| {
            query
                .compound_assignment_ops
                .get(idx)
                .is_some_and(|op| op.is_some())
                || expr_references_update_column(expr, &query.table, column)
        })
}
