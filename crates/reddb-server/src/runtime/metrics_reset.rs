use super::{metrics_sums, RedDB, RedDBRuntime};
use crate::catalog::CollectionModel;
use crate::storage::unified::store::RowPublication;
use crate::storage::{EntityData, UnifiedStore};
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Reset {
    created_at: u128,
    previous: u64,
    next: u64,
}

pub(super) fn ambiguous_legacy_reset(db: &RedDB, name: &str) -> RedDBResult<bool> {
    let Some(contract) = db
        .collection_contract(name)
        .filter(|contract| contract.declared_model == CollectionModel::METRICS)
    else {
        return Ok(false);
    };
    let store = db.store();
    if !contract.metrics_rollup_policies.is_empty() || metrics_sums::generation(&store, name)? != 0
    {
        return Ok(true);
    }
    let mut found = false;
    if let Some(receipts) = store.get_collection(super::batch_insert::RECEIPT_COLLECTION) {
        let _publication = store.vault_publication_lock.lock();
        receipts.try_for_each_physical_with_metadata(|entity, _| {
            found = matches!(&entity.data, EntityData::Row(row)
                if matches!(row.get_field("collection"), Some(Value::Text(table)) if table.as_ref() == name));
            !found
        })?;
    }
    Ok(found)
}

pub(super) fn truncate(
    db: &RedDB,
    runtime: Option<&RedDBRuntime>,
    name: &str,
    received: Option<Reset>,
) -> RedDBResult<u64> {
    let store = db.store();
    let contract = db
        .collection_contract(name)
        .filter(|contract| contract.declared_model == CollectionModel::METRICS)
        .ok_or_else(|| {
            RedDBError::InvalidOperation(format!("missing metrics contract for {name}"))
        })?;
    let manager = store
        .get_collection(name)
        .ok_or_else(|| RedDBError::NotFound(name.into()))?;
    let current = metrics_sums::generation(&store, name)?;
    let primary = runtime.filter(|rt| received.is_none() && rt.primary_replication().is_some());
    let reset = if let Some(reset) = received {
        if reset.created_at != contract.created_at_unix_ms || reset.next <= reset.previous {
            return Err(RedDBError::InvalidOperation(
                "invalid metrics reset identity".into(),
            ));
        }
        if current == reset.next {
            return Ok(0);
        }
        if current != reset.previous {
            return Err(RedDBError::InvalidOperation(
                "metrics generation mismatch".into(),
            ));
        }
        metrics_sums::check_unused_targets(&store, &contract, reset.next)?;
        reset
    } else {
        Reset {
            created_at: contract.created_at_unix_ms,
            previous: current,
            next: metrics_sums::next_generation(&store, &contract, false)?,
        }
    };
    if UnifiedStore::deferred_store_wal_capture_active() {
        return Err(RedDBError::InvalidOperation(
            "cannot reset metrics inside another WAL batch".into(),
        ));
    }
    let _indexed = runtime.map(|rt| rt.index_store_ref().begin_indexed_mutation(name));
    let budget = runtime
        .map(|rt| rt.memory_budget().resolved_bytes)
        .or(db.options().memory_budget_bytes)
        .unwrap_or(u64::MAX);
    let mut bytes = 0u64;
    let mut rows = RowPublication::default();
    let mut unexpected = false;
    manager.try_for_each_physical_with_metadata(|row, _| {
        if !matches!(row.data, EntityData::TimeSeries(_)) {
            unexpected = true;
            return false;
        }
        bytes = bytes
            .saturating_add(crate::storage::unified::memory_size::entity_bytes(row) as u64)
            .saturating_add(name.len() as u64 + 128);
        if bytes > budget / 2 {
            return false;
        }
        rows.deletes.push((name.to_owned(), row.id));
        true
    })?;
    if unexpected || bytes > budget / 2 {
        return Err(RedDBError::InvalidOperation(format!(
            "cannot stage an atomic metrics reset for {name}"
        )));
    }
    if let Some(rt) = runtime {
        rt.check_memory_line(name, bytes)?;
    }
    let ids: Vec<_> = rows.deletes.iter().map(|(_, id)| *id).collect();
    store.stage_storage_metadata_value(
        &metrics_sums::generation_key(name),
        Value::UnsignedInteger(reset.next),
        &mut rows,
    )?;
    if let Some(rt) = primary {
        let record = rt.metrics_reset_envelope(name, &reset)?;
        store.publish_rows_with_outbox(rows, |actions| {
            rt.persist_logical_outbox(vec![record], 0, actions)
                .map_err(|e| crate::storage::StoreError::Internal(e.to_string()))
        })?;
    } else {
        store.publish_rows(rows)?;
    }
    manager.note_truncation();
    db.invalidate_vector_index(name);
    if let Some(rt) = runtime {
        rt.snapshot_manager().forget_closed(name);
        rt.inner.reconciled_rollups.lock().remove(name);
        rt.clear_table_planner_stats(name);
        rt.invalidate_result_cache();
        for id in &ids {
            if rt
                .index_store_ref()
                .index_entity_delete(name, *id, &[])
                .is_err()
            {
                rt.index_store_ref().mark_collection_incomplete(name);
                break;
            }
        }
        let cleared = rt.clear_sealed_timeseries(name);
        if primary.is_some() {
            rt.recover_transactional_replication()
                .map_err(|e| rt.stored_but_not_replicated(e))?;
        }
        if let Err(error) = cleared {
            tracing::error!(%error, collection = name, "metrics reset committed but archive cleanup failed");
            return Err(RedDBError::CommitUncertain {
                lsn: rt.primary_logical_head_lsn(),
                detail: "metrics reset committed but archive cleanup failed".into(),
            });
        }
    }
    Ok(ids.len() as u64)
}
