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

/// Whether the caller may write keys of `collection`. A write that `replaces`
/// the value of a key that is there also needs the right to update. Call it
/// before looking the key up: the answer must not tell whether the key exists.
/// Without a login nothing separates the two rights, and storing asks again.
pub(super) fn check_may_write_keys(
    runtime: &RedDBRuntime,
    collection: &str,
    replaces: bool,
) -> RedDBResult<()> {
    use reddb_rql::ast::PolicyAction;

    if super::execution_context::current_auth_identity().is_none() {
        return Ok(());
    }
    runtime.check_collection_privilege(PolicyAction::Insert, collection)?;
    if replaces {
        runtime.check_collection_privilege(PolicyAction::Update, collection)?;
    }
    Ok(())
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

/// `INSERT INTO <kv> KV` with one pair. Like `KV PUT`, it replaces the value of
/// a key that exists, so a key never has two rows.
pub(crate) fn create_or_replace(
    runtime: &RedDBRuntime,
    input: CreateKvInput,
) -> RedDBResult<CreateEntityOutput> {
    let db = runtime.db();
    super::impl_kv::reject_red_config_kv(&input.collection)?;
    if db
        .collection_contract_arc(&input.collection)
        .is_some_and(|contract| contract.declared_model == CollectionModel::VAULT)
    {
        return create(runtime, input, None);
    }
    // Before the collection is made for the first key.
    check_may_write_keys(runtime, &input.collection, true)?;
    CollectionContractWriteEnforcer::new(runtime, &db, &input.collection)
        .ensure_model(CollectionModel::KV)?;
    let (_, id) = super::impl_kv::KvAtomicOps::new(runtime).set_with_tags_and_metadata(
        &input.collection,
        &input.key,
        input.value,
        None,
        &[],
        false,
        input.metadata,
    )?;
    Ok(CreateEntityOutput {
        id,
        entity: db.store().get(&input.collection, id),
    })
}

/// Insert a multi-row `INSERT INTO <kv> KV (key, value) VALUES ...` batch in a
/// single `MutationEngine::apply` / `bulk_insert` WAL commit (`B-59`) instead
/// of issuing one WAL `fdatasync` per row.
///
/// The batch holds the locks of all its keys, as `KV PUT` holds the one of its
/// key, from the look for existing rows until its own rows are stored.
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
    let locks = runtime.locks_before_keys(collection);
    let _held = locks.lock();
    let mut _keys = Vec::new();
    let mut latest = None;
    if vault {
        contract.ensure_model(CollectionModel::VAULT)?;
    } else {
        check_may_write_keys(runtime, collection, true)?;
        contract.ensure_model(CollectionModel::KV)?;
        let ops = super::impl_kv::KvAtomicOps::new(runtime);
        _keys = runtime
            .inner
            .rmw_locks
            .lock_all(collection, inputs.iter().map(|input| input.key.as_str()));
        latest = ops.read_latest()?;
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
            // Each pair takes its own view, to see the pairs before it.
            drop(latest.take());
            let store = db.store();
            let mut outputs = Vec::with_capacity(inputs.len());
            for input in inputs {
                runtime.checkpoint_before_statement_for(
                    super::memory_admission::WritePaceScope::Collection(collection),
                )?;
                let (_, id) = ops.set_holding_key(
                    CollectionModel::KV,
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
    if !vault {
        runtime.record_pending_kv_keys(collection, inputs.iter().map(|input| input.key.as_str()));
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
    drop(latest);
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

    use crate::runtime::execution_context::set_current_connection_id;
    use crate::runtime::impl_kv::KvAtomicOps;
    use std::sync::Arc;

    fn servers() -> Vec<(&'static str, RedDBRuntime)> {
        let primary = crate::replication::ReplicationConfig::primary();
        [
            ("alone", crate::RedDBOptions::in_memory()),
            (
                "primary",
                crate::RedDBOptions::in_memory().with_replication(primary),
            ),
        ]
        .into_iter()
        .map(|(name, options)| {
            let runtime = RedDBRuntime::with_options(options).expect("open");
            runtime.execute_query("CREATE KV pairs").expect("catalog");
            (name, runtime)
        })
        .collect()
    }

    fn run_as(connection: u64, runtime: &RedDBRuntime, sql: &str) -> RedDBResult<()> {
        set_current_connection_id(connection);
        runtime.execute_query(sql).map(|_| ())
    }

    /// The rows of a key, in no order.
    fn rows_of(runtime: &RedDBRuntime, key: &str) -> Vec<Value> {
        runtime
            .execute_query(&format!("SELECT value FROM pairs WHERE key = '{key}'"))
            .expect("rows")
            .result
            .records
            .iter()
            .map(|record| record.get("value").expect("value").clone())
            .collect()
    }

    fn value_of(runtime: &RedDBRuntime, key: &str) -> Option<Value> {
        KvAtomicOps::new(runtime)
            .get(CollectionModel::KV, "pairs", key)
            .expect("read")
    }

    /// As an older server could leave it: every value has its own row.
    fn store_rows(runtime: &RedDBRuntime, key: &str, values: &[i64]) {
        for value in values {
            runtime
                .mutation_engine()
                .apply(
                    "pairs".into(),
                    vec![crate::runtime::mutation::MutationRow {
                        fields: vec![
                            ("key".into(), Value::text(key)),
                            ("value".into(), Value::Integer(*value)),
                        ],
                        metadata: Vec::new(),
                        node_links: Vec::new(),
                        vector_links: Vec::new(),
                    }],
                )
                .expect("a row of its own");
        }
        assert_eq!(rows_of(runtime, key).len(), values.len());
    }

    #[test]
    fn an_insert_waits_for_its_keys_and_replaces_what_was_stored_meanwhile() {
        let inserts = [
            "INSERT INTO pairs KV (key, value) VALUES ('b', 5)",
            "INSERT INTO pairs KV (key, value) VALUES ('c', 5), ('b', 5), ('a', 5)",
        ];
        for (server, runtime) in servers() {
            let mut round = 0;
            for sql in inserts {
                // An idle transaction keeps the view from before the wait.
                for idle in [false, true] {
                    round += 1;
                    let place = format!("{server}, {sql}, idle transaction {idle}");
                    run_as(1, &runtime, "DELETE FROM pairs").expect("start empty");
                    if idle {
                        run_as(2, &runtime, "BEGIN").expect("idle transaction");
                    }
                    let lock = runtime.inner.rmw_locks.lock_for("pairs", "b");
                    let gate = lock.lock();
                    let alone = Arc::strong_count(&lock);
                    let waiter = {
                        let runtime = runtime.clone();
                        std::thread::spawn(move || run_as(10 + round, &runtime, sql))
                    };
                    while Arc::strong_count(&lock) == alone && !waiter.is_finished() {
                        std::thread::yield_now();
                    }
                    // Not a part of the idle transaction.
                    set_current_connection_id(1);
                    KvAtomicOps::new(&runtime)
                        .incr_locked(CollectionModel::KV, "pairs", "b", 70, None)
                        .expect("the writer in front");
                    drop(gate);
                    waiter.join().expect("thread").expect(sql);
                    if idle {
                        run_as(2, &runtime, "COMMIT").expect("end");
                    }
                    assert_eq!(rows_of(&runtime, "b"), [Value::Integer(5)], "{place}");
                    assert_eq!(value_of(&runtime, "b"), Some(Value::Integer(5)), "{place}");
                }
            }
        }
    }

    #[test]
    fn batches_with_the_same_keys_in_any_order_store_each_key_once() {
        // The last three names share one lock.
        let keys = [
            "a", "b", "c", "row:10", "row:9", "row:7", "row:07", "row:+7",
        ];
        for (server, runtime) in servers() {
            let writers: Vec<_> = (0..8_usize)
                .map(|writer| {
                    let runtime = runtime.clone();
                    std::thread::spawn(move || {
                        for round in 0..40_usize {
                            let step = [1, 3, 5, 7][(writer + round) % 4];
                            let pairs: Vec<_> = (0..keys.len())
                                .map(|at| keys[(writer + at * step) % keys.len()])
                                .take(2 + round % 7)
                                .map(|key| format!("('{key}', {writer})"))
                                .collect();
                            let connection = 100 + writer as u64;
                            let sql = if round % 5 == 4 {
                                format!("KV PUT pairs.{} = {writer}", ["a", "b", "c"][round % 3])
                            } else {
                                format!(
                                    "INSERT INTO pairs KV (key, value) VALUES {}",
                                    pairs.join(", ")
                                )
                            };
                            run_as(connection, &runtime, &sql).expect(&sql);
                        }
                    })
                })
                .collect();
            for writer in writers {
                writer.join().expect("writer");
            }
            for key in keys {
                let rows = rows_of(&runtime, key);
                assert_eq!(rows.len(), 1, "{server}: rows of {key}: {rows:?}");
                assert_eq!(value_of(&runtime, key).as_ref(), rows.first(), "{server}");
            }
        }
    }

    #[test]
    fn a_batch_keeps_the_last_value_of_a_key_that_it_names_twice() {
        for (server, runtime) in servers() {
            let sql = "INSERT INTO pairs KV (key, value) VALUES ('a', 1), ('b', 2), ('a', 3)";
            for turn in 1..=2 {
                run_as(1, &runtime, sql).expect(sql);
                assert_eq!(
                    rows_of(&runtime, "a"),
                    [Value::Integer(3)],
                    "{server} {turn}"
                );
                assert_eq!(
                    rows_of(&runtime, "b"),
                    [Value::Integer(2)],
                    "{server} {turn}"
                );
            }
        }
    }

    #[test]
    fn a_write_removes_every_row_of_a_key_that_was_stored_twice() {
        let put = "KV PUT pairs.one = 9";
        let insert = "INSERT INTO pairs KV (key, value) VALUES ('one', 9)";
        let batch = "INSERT INTO pairs KV (key, value) VALUES ('new', 9), ('one', 9)";
        for (server, runtime) in servers() {
            for in_transaction in [false, true] {
                for sql in [put, insert, batch, "KV DELETE pairs.one"] {
                    let place = format!("{server}, {sql}, in a transaction: {in_transaction}");
                    run_as(1, &runtime, "DELETE FROM pairs").expect("start empty");
                    store_rows(&runtime, "one", &[1, 2, 3]);
                    store_rows(&runtime, "other", &[4]);
                    if in_transaction {
                        run_as(1, &runtime, "BEGIN").expect("begin");
                        run_as(1, &runtime, sql).expect(sql);
                        run_as(1, &runtime, "ROLLBACK").expect("rollback");
                        assert_eq!(rows_of(&runtime, "one").len(), 3, "{place}, undone");
                        run_as(1, &runtime, "BEGIN").expect("begin");
                    }
                    run_as(1, &runtime, sql).expect(sql);
                    if in_transaction {
                        run_as(1, &runtime, "COMMIT").expect("commit");
                    }
                    let left = (sql != "KV DELETE pairs.one").then_some(Value::Integer(9));
                    assert_eq!(value_of(&runtime, "one"), left, "{place}");
                    assert_eq!(rows_of(&runtime, "one"), Vec::from_iter(left), "{place}");
                    assert_eq!(rows_of(&runtime, "other"), [Value::Integer(4)], "{place}");
                }
            }
        }
    }

    #[test]
    fn a_key_that_was_stored_twice_is_cleaned_after_a_restart_too() {
        let dir = tempfile::tempdir().expect("directory");
        let options = crate::RedDBOptions::persistent(dir.path().join("twice.rdb"))
            .with_memory_budget(128 * 1024 * 1024);
        let keys = ["put", "insert", "gone"];
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("open");
            runtime.execute_query("CREATE KV pairs").expect("catalog");
            for key in keys {
                store_rows(&runtime, key, &[1, 2]);
            }
            runtime.checkpoint().expect("checkpoint");
        }
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("open again");
            for key in keys {
                assert_eq!(rows_of(&runtime, key).len(), 2, "{key}");
            }
            for sql in [
                "KV PUT pairs.put = 9",
                "INSERT INTO pairs KV (key, value) VALUES ('insert', 9), ('new', 9)",
                "KV DELETE pairs.gone",
            ] {
                run_as(1, &runtime, sql).expect(sql);
            }
        }
        for checkpoint in [false, true] {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("after a restart");
            for key in ["put", "insert", "new"] {
                assert_eq!(rows_of(&runtime, key), [Value::Integer(9)], "{key}");
            }
            assert!(rows_of(&runtime, "gone").is_empty());
            assert_eq!(value_of(&runtime, "gone"), None);
            if !checkpoint {
                runtime.checkpoint().expect("checkpoint");
            }
        }
    }

    #[test]
    fn a_commit_is_refused_when_another_writer_stored_the_same_key() {
        let put = "KV PUT pairs.one = 1";
        let batch = "INSERT INTO pairs KV (key, value) VALUES ('one', 1), ('m', 1)";
        let insert = "INSERT INTO pairs KV (key, value) VALUES ('one', 1)";
        for (server, runtime) in servers() {
            for exists in [false, true] {
                for mine in [put, batch, insert] {
                    for other in ["KV PUT pairs.one = 2", "KV INCR pairs.one BY 7"] {
                        for other_in_transaction in [false, true] {
                            let place = format!(
                                "{server}, key exists: {exists}, {mine}, {other}, in a transaction: {other_in_transaction}"
                            );
                            run_as(1, &runtime, "DELETE FROM pairs").expect("start empty");
                            if exists {
                                run_as(1, &runtime, "KV PUT pairs.one = 0").expect("known key");
                            }
                            run_as(1, &runtime, "BEGIN").expect("begin");
                            run_as(1, &runtime, mine).expect(mine);
                            if other_in_transaction {
                                run_as(2, &runtime, "BEGIN").expect("begin");
                            }
                            run_as(2, &runtime, other).expect(other);
                            if other_in_transaction {
                                run_as(2, &runtime, "COMMIT").expect("the first commit");
                            }
                            let stored = value_of(&runtime, "one");
                            let error = run_as(1, &runtime, "COMMIT").expect_err(&place);
                            assert!(error.to_string().contains("conflict"), "{place}: {error}");
                            assert_eq!(value_of(&runtime, "one"), stored, "{place}");
                            assert_eq!(rows_of(&runtime, "one"), Vec::from_iter(stored), "{place}");
                            assert!(rows_of(&runtime, "m").is_empty(), "{place}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_commit_ignores_other_keys_and_writes_that_were_undone() {
        for (server, runtime) in servers() {
            for sql in [
                "BEGIN",
                "KV PUT pairs.mine = 1",
                "INSERT INTO pairs KV (key, value) VALUES ('mine', 2), ('mine2', 2)",
                "SAVEPOINT s",
                "KV PUT pairs.shared = 1",
                "ROLLBACK TO SAVEPOINT s",
            ] {
                run_as(1, &runtime, sql).expect(sql);
            }
            run_as(2, &runtime, "KV PUT pairs.shared = 5").expect("another writer");
            run_as(2, &runtime, "BEGIN").expect("begin");
            run_as(2, &runtime, "KV PUT pairs.mine = 6").expect("another transaction");
            run_as(2, &runtime, "ROLLBACK").expect("undone");
            run_as(1, &runtime, "COMMIT").expect("no conflict");
            for (key, value) in [("mine", 2), ("mine2", 2), ("shared", 5)] {
                assert_eq!(rows_of(&runtime, key), [Value::Integer(value)], "{server}");
            }
        }
    }

    /// `COMMIT` and `KV PUT` of the same new key at the same moment.
    #[test]
    fn commits_and_puts_of_a_new_key_leave_one_row() {
        for (server, runtime) in servers() {
            for round in 0..60 {
                let gate = Arc::new(std::sync::Barrier::new(3));
                let writers: Vec<_> = (0..3_u64)
                    .map(|writer| {
                        let (runtime, gate) = (runtime.clone(), Arc::clone(&gate));
                        std::thread::spawn(move || {
                            let put = format!("KV PUT pairs.k{round} = {writer}");
                            if writer == 0 {
                                gate.wait();
                                run_as(10, &runtime, &put).expect(&put);
                                return;
                            }
                            run_as(10 + writer, &runtime, "BEGIN").expect("begin");
                            run_as(10 + writer, &runtime, &put).expect(&put);
                            gate.wait();
                            // Refused or not: both are right.
                            let _ = run_as(10 + writer, &runtime, "COMMIT");
                        })
                    })
                    .collect();
                for writer in writers {
                    writer.join().expect("writer");
                }
                let rows = rows_of(&runtime, &format!("k{round}"));
                assert_eq!(rows.len(), 1, "{server}, round {round}: {rows:?}");
            }
        }
    }
}
