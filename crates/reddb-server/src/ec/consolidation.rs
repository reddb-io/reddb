use std::collections::HashMap;

use super::config::{EcFieldConfig, EcReducer};
use super::transactions::{
    mark_transactions_applied, query_pending_transactions, EcOperation, EcTransaction,
};
use crate::storage::unified::entity::{EntityData, EntityId, UnifiedEntity};
use crate::storage::unified::store::UnifiedStore;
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

/// Two consolidations at the same time would apply an amount twice or lose it.
static CONSOLIDATION: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

pub fn consolidate(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    target_id: Option<u64>,
) -> Result<ConsolidationResult, String> {
    let _one_at_a_time = CONSOLIDATION.lock();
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
        let ids: Vec<EntityId> = transactions.iter().map(|(eid, _)| *eid).collect();
        let outcome = counter_row(store, config, tid).and_then(|_| {
            // Mark applied FIRST — if crash occurs after this but before write,
            // transactions won't be re-processed (no double-counting).
            mark_transactions_applied(store, &tx_collection, &ids, true)
                .and_then(|()| consolidate_record(store, config, tid, &transactions))
                .inspect_err(|_| {
                    // The row didn't change, so its amounts have to stay pending.
                    let _ = mark_transactions_applied(store, &tx_collection, &ids, false);
                })
        });
        match outcome {
            Ok(applied_count) => {
                result.records_consolidated += 1;
                result.transactions_applied += applied_count;
            }
            Err(error) => {
                result.errors += 1;
                result.error.get_or_insert(error);
            }
        }
    }

    Ok(result)
}

/// The row a counter can change: a table row in memory that keeps its fields by
/// name and has a number, or nothing, in the field.
///
/// In every other row the new value would be lost without an error (B-359).
/// Rows created with SQL or over HTTP are among them, until B-360.
pub(crate) fn counter_row(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    target_id: u64,
) -> Result<UnifiedEntity, String> {
    let (collection, field) = (&config.collection, &config.field);
    let entity = store
        .get_collection(collection)
        .and_then(|manager| manager.get(EntityId::new(target_id)))
        .filter(|entity| {
            let live = entity.xmax == 0;
            live && entity.data.as_row().is_some_and(|row| {
                row.named.is_some()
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
    target_id: u64,
    transactions: &[(EntityId, EcTransaction)],
) -> Result<u64, String> {
    if transactions.is_empty() {
        return Ok(0);
    }

    // Find the last SET operation (if any)
    let last_set_idx = transactions
        .iter()
        .rposition(|(_, tx)| tx.operation == EcOperation::Set);

    // Determine base value
    let current_value = read_field_value(store, &config.collection, target_id, &config.field);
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

    // Write the consolidated value back to the target entity
    write_field_value(store, config, target_id, new_value)?;

    Ok(transactions.len() as u64)
}

fn read_field_value(
    store: &UnifiedStore,
    collection: &str,
    entity_id: u64,
    field: &str,
) -> Option<f64> {
    let manager = store.get_collection(collection)?;
    let entity = manager
        .try_get(EntityId::new(entity_id), usize::MAX)
        .ok()??;
    let row = entity.data.as_row()?;
    let value = row.get_field(field)?;
    match value {
        Value::Float(f) => Some(*f),
        Value::Integer(n) => Some(*n as f64),
        Value::UnsignedInteger(n) => Some(*n as f64),
        _ => None,
    }
}

fn write_field_value(
    store: &UnifiedStore,
    config: &EcFieldConfig,
    entity_id: u64,
    value: f64,
) -> Result<(), String> {
    let mut entity = counter_row(store, config, entity_id)?;
    let manager = store
        .get_collection(&config.collection)
        .ok_or_else(|| format!("collection '{}' not found", config.collection))?;

    if let EntityData::Row(ref mut row) = entity.data {
        if let Some(ref mut named) = row.named {
            named.insert(config.field.clone(), Value::Float(value));
        }
    }

    manager
        .update(entity)
        .map_err(|e| format!("update failed: {:?}", e))?;

    Ok(())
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
    let consolidated = read_field_value(store, &config.collection, target_id, &config.field)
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
