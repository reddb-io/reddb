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
