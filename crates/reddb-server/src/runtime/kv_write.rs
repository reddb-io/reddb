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
    let result = runtime
        .mutation_engine()
        .apply(collection.to_string(), rows)?;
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
