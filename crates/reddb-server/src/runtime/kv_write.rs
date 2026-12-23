//! Keyed writes use a single durable replacement for ordinary autocommit KV.

use crate::application::collection_contract_enforcer::CollectionContractWriteEnforcer;
use crate::application::entity::{CreateEntityOutput, CreateKvInput};
use crate::catalog::CollectionModel;
use crate::storage::EntityId;
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_types::Value;

pub(crate) fn atomic_available(runtime: &RedDBRuntime, collection: &str) -> RedDBResult<bool> {
    Ok(runtime.current_xid().is_none()
        && !crate::storage::UnifiedStore::deferred_store_wal_capture_active()
        && !super::kv_read::is_versioned(runtime, CollectionModel::KV, collection)?
        && runtime
            .db()
            .collection_contract_arc(collection)
            .is_some_and(|contract| contract.declared_model == CollectionModel::KV))
}

pub(crate) fn create(
    runtime: &RedDBRuntime,
    input: CreateKvInput,
    previous: Option<EntityId>,
) -> RedDBResult<CreateEntityOutput> {
    let collection = input.collection.clone();
    let id = create_returning_id(runtime, input, previous)?;
    Ok(CreateEntityOutput {
        id,
        entity: runtime.db().store().get(&collection, id),
    })
}

/// [`create`] for a caller that has not checked whether it may write the key.
pub(crate) fn create_checked(
    runtime: &RedDBRuntime,
    input: CreateKvInput,
) -> RedDBResult<CreateEntityOutput> {
    let vault = runtime
        .db()
        .collection_contract_arc(&input.collection)
        .is_some_and(|contract| contract.declared_model == CollectionModel::VAULT);
    if !vault && super::rls_injection::rls_is_enabled(runtime, &input.collection) {
        super::kv_read::KvReadResolver::for_rest_kv(runtime, &input.collection)?
            .check_write(&input.key, true)?;
    }
    create(runtime, input, None)
}

/// Insert a multi-row `INSERT INTO <kv> KV (key, value) VALUES ...` batch in a
/// single `MutationEngine::apply` / `bulk_insert` WAL commit (`B-59`) instead
/// of issuing one WAL `fdatasync` per row.
pub(crate) fn create_batch(
    runtime: &RedDBRuntime,
    collection: &str,
    inputs: Vec<CreateKvInput>,
    need_entities: bool,
) -> RedDBResult<Vec<CreateEntityOutput>> {
    if inputs.is_empty() {
        return Ok(Vec::new());
    }
    super::impl_kv::reject_red_config_kv(collection)?;
    let db = runtime.db();
    let contract = CollectionContractWriteEnforcer::new(runtime, &db, collection);
    let vault = db
        .collection_contract_arc(collection)
        .is_some_and(|contract| contract.declared_model == CollectionModel::VAULT);
    if vault {
        contract.ensure_model(CollectionModel::VAULT)?;
    } else {
        contract.ensure_model(CollectionModel::KV)?;
        if super::rls_injection::rls_is_enabled(runtime, collection) {
            let resolver = super::kv_read::KvReadResolver::for_rest_kv(runtime, collection)?;
            for input in &inputs {
                resolver.check_write(&input.key, true)?;
            }
        }
        let versioned = super::kv_read::is_versioned(runtime, CollectionModel::KV, collection)?;
        let mut seen_keys = std::collections::HashSet::with_capacity(inputs.len());
        let mut has_duplicate_keys = false;
        for input in &inputs {
            if !seen_keys.insert(input.key.as_str()) {
                has_duplicate_keys = true;
                break;
            }
        }
        let has_existing_key = if !versioned && !has_duplicate_keys {
            let store = db.store();
            if store
                .get_collection(collection)
                .is_some_and(|m| m.count() > 0 || m.has_backing())
            {
                let resolver = super::kv_read::KvReadResolver::for_keyed_model(
                    runtime,
                    CollectionModel::KV,
                    collection,
                )?;
                let mut found_existing = false;
                for input in &inputs {
                    if resolver.identity(&input.key)?.is_some() {
                        found_existing = true;
                        break;
                    }
                }
                found_existing
            } else {
                false
            }
        } else {
            false
        };
        // Overwrites, duplicate batch keys, or versioned KV collections must
        // go through keyed MVCC replacement so `KV GET`, `KV LIST`, and SQL
        // `SELECT` never observe duplicate live versions and `ROLLBACK` /
        // `SAVEPOINT` restores prior committed rows cleanly (`B-83`).
        if versioned || has_duplicate_keys || has_existing_key {
            let ops = super::impl_kv::KvAtomicOps::new(runtime);
            let store = db.store();
            let mut outputs = Vec::with_capacity(inputs.len());
            for input in inputs {
                let (_, id) = ops.set_with_tags_and_metadata(
                    collection,
                    &input.key,
                    input.value,
                    None,
                    &[],
                    false,
                    input.metadata,
                )?;
                outputs.push(CreateEntityOutput {
                    id,
                    entity: if need_entities {
                        store.get(collection, id)
                    } else {
                        None
                    },
                });
            }
            return Ok(outputs);
        }
    }
    let mut rows = Vec::with_capacity(inputs.len());
    for input in inputs {
        let value = if vault {
            runtime.seal_vault_value(collection, input.value)?
        } else {
            input.value
        };
        rows.push(super::mutation::MutationRow {
            fields: vec![
                ("key".to_string(), Value::text(input.key)),
                ("value".to_string(), value),
            ],
            metadata: input.metadata,
            node_links: Vec::new(),
            vector_links: Vec::new(),
        });
    }
    let apply = || {
        runtime
            .mutation_engine()
            .apply(collection.to_string(), rows)
    };
    let result = if !vault
        && runtime.current_xid().is_some()
        && !crate::storage::UnifiedStore::deferred_store_wal_capture_active()
    {
        runtime.with_deferred_store_wal_if_transaction(apply)?
    } else {
        apply()?
    };
    let store = db.store();
    Ok(result
        .ids
        .into_iter()
        .map(|id| CreateEntityOutput {
            id,
            entity: if need_entities {
                store.get(collection, id)
            } else {
                None
            },
        })
        .collect())
}

/// Store a new row for the key. The caller has checked that it may write the
/// key, before removing the row that this one replaces.
pub(super) fn create_returning_id(
    runtime: &RedDBRuntime,
    input: CreateKvInput,
    previous: Option<EntityId>,
) -> RedDBResult<EntityId> {
    super::impl_kv::reject_red_config_kv(&input.collection)?;
    let db = runtime.db();
    let contract = CollectionContractWriteEnforcer::new(runtime, &db, &input.collection);
    let vault = db
        .collection_contract_arc(&input.collection)
        .is_some_and(|contract| contract.declared_model == CollectionModel::VAULT);
    let value = if vault {
        contract.ensure_model(CollectionModel::VAULT)?;
        runtime.seal_vault_value(&input.collection, input.value)?
    } else {
        contract.ensure_model(CollectionModel::KV)?;
        input.value
    };
    let fields = vec![
        ("key".to_string(), Value::text(input.key)),
        ("value".to_string(), value),
    ];
    let collection = input.collection;
    let mut engine = runtime.mutation_engine();
    if !vault && atomic_available(runtime, &collection)? {
        engine = engine.for_keyed_write(previous);
    } else if previous.is_some() {
        return Err(RedDBError::InvalidOperation(
            "collection contract changed during keyed replacement; retry the write".into(),
        ));
    }
    let (result, pending) = engine.apply_with_deferred_wal(
        collection,
        vec![super::mutation::MutationRow {
            fields,
            metadata: input.metadata,
            node_links: Vec::new(),
            vector_links: Vec::new(),
        }],
    )?;
    if let Some(pending) = pending {
        runtime.complete_pending_keyed_commit(pending)?;
    }
    Ok(result.ids[0])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::ports::RuntimeEntityPort;

    #[test]
    fn replacement_refuses_changed_contract_without_deleting_previous() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("KV PUT changed.item = 'original'")
            .expect("seed");
        let (_, previous) = runtime
            .get_kv("changed", "item")
            .expect("read")
            .expect("previous");
        let mut contract = runtime
            .db()
            .collection_contract("changed")
            .expect("contract");
        contract.declared_model = CollectionModel::TABLE;
        runtime
            .db()
            .save_collection_contract(contract)
            .expect("change contract");
        let result = create(
            &runtime,
            CreateKvInput {
                collection: "changed".into(),
                key: "item".into(),
                value: Value::text("replacement"),
                metadata: Vec::new(),
            },
            Some(previous),
        );
        assert!(result.is_err());
        assert!(runtime.db().store().get("changed", previous).is_some());
        assert_eq!(
            runtime
                .db()
                .store()
                .get_collection("changed")
                .unwrap()
                .count(),
            1
        );
    }
}
