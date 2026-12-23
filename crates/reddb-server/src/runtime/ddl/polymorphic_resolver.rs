use crate::catalog::{CatalogModelSnapshot, CollectionModel};
use crate::{RedDBError, RedDBResult};

pub(crate) fn resolve(name: &str, snapshot: &CatalogModelSnapshot) -> RedDBResult<CollectionModel> {
    snapshot
        .collections
        .iter()
        .find(|collection| collection.name == name)
        .map(|collection| collection.declared_model.unwrap_or(collection.model))
        .ok_or_else(|| RedDBError::NotFound(format!("collection '{name}' not found")))
}

pub(crate) fn model_name(model: CollectionModel) -> &'static str {
    match model {
        CollectionModel::TABLE => "table",
        CollectionModel::LEDGER => "ledger",
        CollectionModel::Document => "document",
        CollectionModel::GRAPH => "graph",
        CollectionModel::TREE => "tree",
        CollectionModel::Vector => "vector",
        CollectionModel::KV => "kv",
        CollectionModel::CONFIG => "config",
        CollectionModel::VAULT => "vault",
        CollectionModel::TIME_SERIES => "timeseries",
        CollectionModel::Queue => "queue",
        CollectionModel::Stream => "stream",
        CollectionModel::METRICS => "metrics",
    }
}

/// Held by the first write to a KV collection until the kind of the new
/// collection is saved. Without it, others would take it for a table.
pub(crate) static CREATING_KV: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Create a collection that RedDB makes by itself. `false` when it exists, also
/// when another client has created it since the caller looked. A collection of
/// another kind is an error.
pub(crate) fn create_if_missing(
    db: &crate::storage::RedDB,
    name: &str,
    expected: CollectionModel,
) -> RedDBResult<bool> {
    match db.store().create_collection(name) {
        Ok(()) => return Ok(true),
        Err(crate::storage::StoreError::CollectionExists(_)) => {}
        Err(err) => return Err(RedDBError::Internal(err.to_string())),
    }
    if let Some(contract) = db.collection_contract_arc(name) {
        ensure_model_match(expected, contract.declared_model)?;
    }
    Ok(false)
}

pub(crate) fn ensure_model_match(
    expected: CollectionModel,
    actual: CollectionModel,
) -> RedDBResult<()> {
    if actual == expected
        || (expected == CollectionModel::TABLE && actual.is_table())
        || (expected == CollectionModel::GRAPH && actual.is_graph())
    {
        return Ok(());
    }
    Err(RedDBError::InvalidOperation(format!(
        "model mismatch: expected {}, got {}",
        model_name(expected),
        model_name(actual)
    )))
}
