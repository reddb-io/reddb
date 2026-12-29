use std::collections::HashMap;

use super::config::{EcFieldConfig, EcReducer};
use super::transactions::{
    query_pending_transactions, transaction_updates, EcOperation, EcTransaction,
};
use crate::storage::unified::entity::{EntityData, EntityId, UnifiedEntity};
use crate::storage::unified::store::{RowPublication, UnifiedStore};
use reddb_engine::query::records::runtime_row_entity_type;
use reddb_types::Value;

#[derive(Debug, Clone, Default)]
pub struct ConsolidationResult {
    pub records_consolidated: u64,
    pub transactions_applied: u64,
    pub errors: u64,
    /// Why a row couldn't take its amounts. They stay pending.
    pub error: Option<String>,
}

pub fn consolidate(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    target_id: Option<u64>,
) -> Result<ConsolidationResult, String> {
    consolidate_with(store, config, target_id, |rows| {
        store.publish_rows(rows).map_err(|e| e.to_string())
    })
}

pub(crate) fn consolidate_all_with(
    configs: Vec<EcFieldConfig>,
    mut consolidate: impl FnMut(&EcFieldConfig) -> Result<ConsolidationResult, String>,
) -> Result<u64, String> {
    let mut total = 0;
    let mut failed = None;
    for config in configs {
        match consolidate(&config) {
            Ok(result) => {
                total += result.transactions_applied;
                failed = failed.or(result.error);
            }
            Err(error) => failed = failed.or(Some(error)),
        }
    }
    failed.map_or(Ok(total), Err)
}

pub(crate) fn consolidate_with(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    target_id: Option<u64>,
    mut publish: impl FnMut(RowPublication) -> Result<(), String>,
) -> Result<ConsolidationResult, String> {
    if UnifiedStore::deferred_store_wal_capture_active() || store.is_read_only() {
        return Err("counter consolidation requires a writable, independent publication".into());
    }
    let _publication = store.vault_publication_lock.lock();
    let tx_collection = config.tx_collection_name();
    let pending = query_pending_transactions(store, &tx_collection, target_id)?;

    if pending.is_empty() {
        return Ok(ConsolidationResult::default());
    }

    // Group by target_id
    let mut groups: HashMap<u64, Vec<(EntityId, EcTransaction)>> = HashMap::new();
    for (eid, tx) in pending {
        groups.entry(tx.target_id).or_default().push((eid, tx));
    }

    let mut result = ConsolidationResult::default();

    for (tid, transactions) in groups {
        let outcome = read_counter_row(store, config, tid, true)
            .and_then(|entity| consolidate_record(store, config, entity, &transactions))
            .and_then(&mut publish);
        match outcome {
            Ok(()) => {
                result.records_consolidated += 1;
                result.transactions_applied += transactions.len() as u64;
            }
            Err(error) => {
                result.errors += 1;
                result.error.get_or_insert_with(|| {
                    format!(
                        "counter {}.{} for row {tid} ({} pending). {error}",
                        config.collection,
                        config.field,
                        transactions.len(),
                    )
                });
            }
        }
    }

    Ok(result)
}

pub(crate) fn counter_row(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    target_id: u64,
) -> Result<UnifiedEntity, String> {
    read_counter_row(store, config, target_id, false)
}

fn read_counter_row(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    target_id: u64,
    pending: bool,
) -> Result<UnifiedEntity, String> {
    let (collection, field) = (&config.collection, &config.field);
    let entity = store
        .try_get(collection, EntityId::new(target_id), usize::MAX)
        .map_err(|e| format!("can't read row {target_id} in '{collection}': {e}"))?
        .filter(|entity| {
            let live = entity.xmax == 0;
            live && entity.data.as_row().is_some_and(|row| {
                let compact = pending
                    && row
                        .schema
                        .as_ref()
                        .is_some_and(|schema| schema.len() == row.columns.len());
                (row.named.is_some() || compact)
                    && runtime_row_entity_type(row) == "table"
                    && matches!(
                        row.get_field(field),
                        None | Some(
                            Value::Null
                                | Value::Integer(_)
                                | Value::UnsignedInteger(_)
                                | Value::Float(_)
                        )
                    )
            })
        });
    entity.ok_or_else(|| {
        format!(
            "counters can't change '{field}' of row {target_id} in '{collection}'; \
             use UPDATE {collection} SET {field} = {field} + 1 WHERE ... instead"
        )
    })
}

fn consolidate_record(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    entity: UnifiedEntity,
    transactions: &[(EntityId, EcTransaction)],
) -> Result<RowPublication, String> {
    // Find the last SET operation (if any)
    let last_set_idx = transactions
        .iter()
        .rposition(|(_, tx)| tx.operation == EcOperation::Set);

    // Determine base value
    let current_value = field_value(&entity, &config.field);
    let base_value = if let Some(idx) = last_set_idx {
        transactions[idx].1.value
    } else {
        current_value.unwrap_or(config.initial_value)
    };

    // Apply subsequent operations
    let start_idx = last_set_idx.map(|i| i + 1).unwrap_or(0);
    let mut new_value = base_value;
    let mut count = 0u64;

    for (_, tx) in &transactions[start_idx..] {
        match tx.operation {
            EcOperation::Add => {
                new_value = config.reducer.apply(new_value, tx.value, count);
                count += 1;
            }
            EcOperation::Sub => {
                let negated = match config.reducer {
                    EcReducer::Sum => new_value - tx.value,
                    EcReducer::Min => new_value.min(tx.value),
                    EcReducer::Max => new_value.max(tx.value),
                    _ => config.reducer.apply(new_value, -tx.value, count),
                };
                new_value = negated;
                count += 1;
            }
            EcOperation::Set => {
                new_value = tx.value;
                count = 0;
            }
        }
    }

    let ids: Vec<_> = transactions.iter().map(|(id, _)| *id).collect();
    let mut rows = transaction_updates(store, &config.tx_collection_name(), &ids, true, true)?;
    set_counter_value(&mut rows, store, config, entity, new_value)?;
    Ok(rows)
}

pub(crate) fn set_counter_value(
    rows: &mut RowPublication,
    store: &UnifiedStore,
    config: &EcFieldConfig,
    mut entity: UnifiedEntity,
    new_value: f64,
) -> Result<(), String> {
    let target_id = entity.id.raw();
    let metadata = store
        .try_get_metadata(&config.collection, entity.id, usize::MAX)
        .map_err(|e| e.to_string())?;
    let EntityData::Row(row) = &mut entity.data else {
        return Err(format!("counter target {target_id} is not a row"));
    };
    if let Some(named) = &mut row.named {
        named.insert(config.field.clone(), Value::Float(new_value));
    } else {
        let schema = row
            .schema
            .as_mut()
            .ok_or_else(|| format!("missing schema for counter target {target_id}"))?;
        if let Some(index) = schema.iter().position(|name| name == &config.field) {
            row.columns[index] = Value::Float(new_value);
        } else {
            std::sync::Arc::make_mut(schema).push(config.field.clone());
            row.columns.push(Value::Float(new_value));
        }
    }
    entity.field_bloom = reddb_engine::storage::entity::compute_entity_field_bloom(&entity.data);
    rows.replacements
        .push((config.collection.clone(), entity, metadata));
    Ok(())
}

fn field_value(entity: &UnifiedEntity, field: &str) -> Option<f64> {
    let row = entity.data.as_row()?;
    let value = row.get_field(field)?;
    match value {
        Value::Float(f) => Some(*f),
        Value::Integer(n) => Some(*n as f64),
        Value::UnsignedInteger(n) => Some(*n as f64),
        _ => None,
    }
}

/// A status has no place for an error, so an unreadable log only shows here.
pub(crate) fn pending_for_status(
    store: &UnifiedStore,
    tx_collection: &str,
    target_id: Option<u64>,
) -> Vec<(EntityId, EcTransaction)> {
    query_pending_transactions(store, tx_collection, target_id).unwrap_or_else(|error| {
        tracing::error!(error, "counter status is incomplete");
        Vec::new()
    })
}

pub fn get_ec_status(store: &UnifiedStore, config: &EcFieldConfig, target_id: u64) -> EcStatus {
    let _publication = store.vault_publication_lock.lock();
    let consolidated = store
        .try_get(&config.collection, EntityId::new(target_id), usize::MAX)
        .ok()
        .flatten()
        .and_then(|entity| field_value(&entity, &config.field))
        .unwrap_or(config.initial_value);

    let tx_collection = config.tx_collection_name();
    let pending = pending_for_status(store, &tx_collection, Some(target_id));

    let pending_value: f64 = pending
        .iter()
        .map(|(_, tx)| match tx.operation {
            EcOperation::Add => tx.value,
            EcOperation::Sub => -tx.value,
            EcOperation::Set => 0.0,
        })
        .sum();

    let has_set = pending
        .iter()
        .any(|(_, tx)| tx.operation == EcOperation::Set);

    EcStatus {
        consolidated,
        pending_value,
        pending_transactions: pending.len() as u64,
        has_pending_set: has_set,
        field: config.field.clone(),
        collection: config.collection.clone(),
        reducer: config.reducer.as_str().to_string(),
        mode: if config.mode == super::config::EcMode::Sync {
            "sync"
        } else {
            "async"
        }
        .to_string(),
    }
}

#[derive(Debug, Clone)]
pub struct EcStatus {
    pub consolidated: f64,
    pub pending_value: f64,
    pub pending_transactions: u64,
    pub has_pending_set: bool,
    pub field: String,
    pub collection: String,
    pub reducer: String,
    pub mode: String,
}
