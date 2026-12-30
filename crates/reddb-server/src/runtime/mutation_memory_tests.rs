use crate::application::entity::{
    PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
};
use crate::application::ports::RuntimeEntityPort;
use crate::{RedDBOptions, RedDBRuntime};

fn varied_payload(bytes: usize) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
    let mut state = 0x9e37_79b9u32;
    (0..bytes)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            ALPHABET[(state & 63) as usize] as char
        })
        .collect()
}

fn seeded_runtime(budget: u64, document: bool) -> RedDBRuntime {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget)).expect("");
    if document {
        runtime.exec("CREATE DOCUMENT growth");
        runtime.exec("INSERT INTO growth DOCUMENT VALUES ({\"payload\":\"small\"})");
    } else {
        runtime.exec("CREATE TABLE growth (payload TEXT)");
        runtime.exec("INSERT INTO growth (payload) VALUES ('small')");
    }
    runtime
}

#[test]
fn compressed_secret_expression_input_respects_the_decode_budget() {
    use reddb_types::Value;
    use std::sync::Arc;

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024))
            .expect("");
    let auth = Arc::new(crate::auth::AuthStore::new(
        crate::auth::AuthConfig::default(),
    ));
    auth.ensure_vault_secret_key();
    let key = auth.vault_secret_key().expect("");
    runtime.set_auth_store(auth.clone());
    let encoded = Value::text("x".repeat(512 * 1024)).to_bytes();
    assert!(encoded.len() < 1024);
    let nonce = [7u8; 12];
    let ciphertext =
        crate::crypto::aes_gcm::aes256_gcm_encrypt(&key, &nonce, b"reddb.secret.value", &encoded);
    let mut payload = nonce.to_vec();
    payload.extend_from_slice(&ciphertext);
    let secret = Value::Secret(payload);
    for query in [
        "SELECT CASE WHEN true THEN 7 ELSE LENGTH($1) END AS selected",
        "SELECT COALESCE(7, LENGTH($1)) AS selected",
    ] {
        let result = runtime.execute_query_with_params(query, std::slice::from_ref(&secret));
        assert!(result.is_ok());
        let result = result.unwrap();
        let selected = result.result.records[0].get("selected").expect("");
        assert_eq!(
            runtime.try_secret_query_input(selected.clone()).unwrap(),
            Some(Value::Integer(7))
        );
    }
    let result = runtime.execute_query_with_params(
        "SELECT LENGTH($1) AS expanded_length",
        std::slice::from_ref(&secret),
    );
    let error = result.expect_err("compressed secret input must not bypass memory admission");
    assert!(error.to_string().contains("read memory limit"));
    assert!(runtime.execute_query("SELECT 1 AS healthy").is_ok());

    runtime.exec("CREATE TABLE secret_inputs (id INTEGER, payload SECRET)");
    runtime.exec_params(
        "INSERT INTO secret_inputs (id,payload) VALUES (1,$1),(2,$1),(3,$1)",
        std::slice::from_ref(&secret),
    );
    for query in [
        "SELECT LENGTH(payload) AS size FROM secret_inputs",
        "SELECT id FROM secret_inputs WHERE LENGTH(payload) > 0",
        "SELECT MIN(LENGTH(payload)) OVER () AS size FROM secret_inputs",
        "SELECT id FROM secret_inputs ORDER BY LENGTH(payload)",
        "SELECT id FROM secret_inputs ORDER BY payload",
        "SELECT id FROM secret_inputs ORDER BY payload LIMIT 1",
        "SELECT id FROM secret_inputs ORDER BY payload DESC LIMIT 1",
        "SELECT id FROM secret_inputs WHERE payload IN ('x','y')",
        "SELECT MIN(payload) FROM secret_inputs",
        "SELECT COUNT(payload) FROM secret_inputs",
        "SELECT ARRAY_AGG(payload) FROM secret_inputs",
        "SELECT COUNT(DISTINCT payload) FROM secret_inputs",
        "SELECT payload, COUNT(*) FROM secret_inputs GROUP BY payload",
        "SELECT LENGTH(payload), COUNT(*) FROM secret_inputs GROUP BY LENGTH(payload)",
    ] {
        let result = runtime.execute_query(query);
        let error = result.expect_err(query);
        assert!(error.to_string().contains("read memory limit"));
        assert!(runtime.execute_query("SELECT 1 AS healthy").is_ok());
    }
    for query in [
        "SELECT id FROM secret_inputs WHERE payload = $1",
        "SELECT id, LENGTH('x') AS marker FROM secret_inputs WHERE payload = $1",
        "SELECT COUNT(*) FROM secret_inputs WHERE payload = $1",
        "SELECT id, COUNT(*) FROM secret_inputs WHERE payload = $1 GROUP BY id",
        "SELECT id, COUNT(*) FROM secret_inputs GROUP BY id HAVING LENGTH($1) > 0",
        "UPDATE secret_inputs SET id = 77 WHERE payload = $1",
        "DELETE FROM secret_inputs WHERE payload = $1",
    ] {
        let result = runtime.execute_query_with_params(query, std::slice::from_ref(&secret));
        let error = result.expect_err(query);
        assert!(error.to_string().contains("read memory limit"));
        assert!(runtime.execute_query("SELECT 1 AS healthy").is_ok());
        if query.starts_with("UPDATE") || query.starts_with("DELETE") {
            let rows = runtime.exec("SELECT id FROM secret_inputs ORDER BY id");
            assert_eq!(rows.result.records.len(), 3);
            for (row, expected) in rows.result.records.iter().zip(1..=3) {
                assert_eq!(row.get("id"), Some(&Value::Integer(expected)));
            }
        }
    }

    for query in [
        "SELECT COUNT(*) AS total FROM secret_inputs",
        "SELECT SUM(CASE WHEN id > 0 THEN 1 ELSE LENGTH(payload) END) AS total FROM secret_inputs",
        "SELECT SUM(COALESCE(1, LENGTH(payload))) AS total FROM secret_inputs",
    ] {
        let result = runtime.exec(query);
        let total = result.result.records[0].get("total").expect("");
        assert_eq!(
            runtime.try_secret_query_input(total.clone()).expect(""),
            Some(Value::Integer(3))
        );
    }

    runtime.exec("CREATE INDEX secret_inputs_id ON secret_inputs (id) USING BTREE");
    runtime.refresh_memory_accounting();
    assert!(
        runtime
            .memory_accounting()
            .total_used_bytes()
            .saturating_add(4096)
            < runtime.memory_budget().resolved_bytes
    );
    {
        let _scope = super::execution_context::SecretStoreGuard::install(&runtime);
        let response = crate::wire::query_direct::try_handle_query_binary_direct(
            &runtime,
            "SELECT id FROM secret_inputs WHERE id BETWEEN 1 AND 3 AND payload IS NOT NULL",
        )
        .expect("");
        assert_eq!(response.get(4), Some(&reddb_wire::legacy::MSG_ERROR));
        assert!(
            String::from_utf8_lossy(&response[5..]).contains("read memory limit"),
            "{} {} {}",
            String::from_utf8_lossy(&response[5..]),
            runtime.memory_accounting().total_used_bytes(),
            runtime.memory_budget().resolved_bytes,
        );
    }
    assert!(runtime.execute_query("SELECT 1 AS healthy").is_ok());

    let larger =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(4 * 1024 * 1024))
            .expect("");
    larger.set_auth_store(auth);
    larger.exec("CREATE TABLE secret_inputs (id INTEGER, payload SECRET)");
    larger.exec_params(
        "INSERT INTO secret_inputs (id,payload) VALUES (1,$1),(2,$1),(3,$1)",
        std::slice::from_ref(&secret),
    );
    for query in [
        "SELECT id FROM secret_inputs WHERE payload = $1",
        "SELECT id, LENGTH('x') AS marker FROM secret_inputs WHERE payload = $1",
        "SELECT id, COUNT(*) AS total FROM secret_inputs GROUP BY id HAVING LENGTH($1) > 0",
    ] {
        let result = larger.exec_params(query, std::slice::from_ref(&secret));
        assert_eq!(result.result.records.len(), 3);
    }
    let result = larger.exec("SELECT MIN(payload) AS minimum FROM secret_inputs");
    let minimum = result.result.records[0].get("minimum").expect("");
    assert_eq!(
        larger.try_secret_query_input(minimum.clone()).expect(""),
        Some(Value::text("x".repeat(512 * 1024)))
    );
}

#[test]
fn recovered_row_patch_preserves_fields_outside_the_patch() {
    use crate::storage::{EntityData, EntityId, UnifiedEntity};
    use reddb_types::Value;

    for document in [false, true] {
        let runtime = RedDBRuntime::in_memory().expect("");
        runtime.exec(if document {
            "CREATE DOCUMENT patch_recovery"
        } else {
            "CREATE TABLE patch_recovery (name TEXT, score INT)"
        });
        let fields = if document {
            let mut body = Vec::new();
            reddb_types::document_body_codec::encode(
                &[
                    ("name", &Value::text("alice")),
                    ("score", &Value::Integer(1)),
                ],
                &mut body,
            )
            .expect("");
            vec![("body".to_string(), Value::Json(body))]
        } else {
            vec![
                ("name".to_string(), Value::text("alice")),
                ("score".to_string(), Value::Integer(1)),
            ]
        };
        let mut entity =
            UnifiedEntity::table_row(EntityId::new(90001), "patch_recovery", 1, vec![]);
        entity.data = EntityData::Row(crate::storage::unified::entity::RowData {
            named: Some(Box::new(fields.into_iter().collect())),
            ..Default::default()
        });
        let manager = runtime
            .db()
            .store()
            .get_collection("patch_recovery")
            .expect("");
        manager.restore_snapshot_entity(entity).expect("");
        assert!(manager
            .get(EntityId::new(90001))
            .expect("")
            .data
            .as_row()
            .expect("")
            .named
            .is_none());
        runtime
            .patch_entity(PatchEntityInput {
                collection: "patch_recovery".to_string(),
                id: EntityId::new(90001),
                payload: crate::json::Value::Null,
                operations: vec![PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec!["fields".to_string(), "score".to_string()],
                    value: Some(crate::json::Value::Integer(2)),
                }],
            })
            .expect("");
        let result = runtime.exec("SELECT name, score FROM patch_recovery");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("name"),
            Some(&Value::text("alice"))
        );
        assert_eq!(
            result.result.records[0].get("score"),
            Some(&Value::Integer(2))
        );
    }
}

#[test]
fn mutation_memory_oversized_update_preserves_table_and_document() {
    for document in [false, true] {
        let runtime = seeded_runtime(128 * 1024, document);
        let before = runtime.exec("SELECT * FROM growth").result.records;
        let result = runtime.execute_query(&format!(
            "UPDATE growth SET payload = '{}'",
            varied_payload(512 * 1024)
        ));
        assert!(result.is_err());
        assert!(result
            .expect_err("denied")
            .to_string()
            .contains("over budget"));
        let after = runtime.exec("SELECT * FROM growth").result.records;
        assert_eq!(format!("{before:?}"), format!("{after:?}"));
    }
}

#[test]
fn mutation_memory_successful_update_accounts_for_payload_and_old_version() {
    for document in [false, true] {
        let runtime = seeded_runtime(4 * 1024 * 1024, document);
        runtime.refresh_memory_accounting();
        let before = runtime.memory_accounting().total_used_bytes();
        let bytes = 64 * 1024;
        let payload = varied_payload(bytes);
        runtime.exec(&format!("UPDATE growth SET payload = '{}'", payload));
        runtime.refresh_memory_accounting();
        let after = runtime.memory_accounting().total_used_bytes();
        let expected_minimum = if document { bytes / 2 } else { bytes } as u64;
        assert_eq!(
            runtime.exec("SELECT payload FROM growth").result.records[0].get("payload"),
            Some(&reddb_types::Value::text(payload))
        );
        assert!(after >= before + expected_minimum);
    }
}

#[test]
fn mutation_memory_native_patch_rejects_before_publication() {
    let runtime = seeded_runtime(128 * 1024, true);
    let manager = runtime.db().store().get_collection("growth").expect("");
    let before = manager.query_all(|_| true).remove(0);
    let result = runtime.patch_entity(PatchEntityInput {
        collection: "growth".to_string(),
        id: before.id,
        payload: crate::json::Value::Null,
        operations: vec![PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: vec!["body".to_string(), "payload".to_string()],
            value: Some(crate::json::json!(varied_payload(512 * 1024))),
        }],
    });
    assert!(result
        .expect_err("native PATCH must enforce the same budget")
        .to_string()
        .contains("over budget"));
    assert_eq!(
        format!("{:?}", before.data),
        format!("{:?}", manager.get(before.id).expect("").data)
    );
}

fn patch_payload(
    runtime: &RedDBRuntime,
    id: crate::storage::EntityId,
    payload: &str,
) -> crate::RedDBResult<()> {
    runtime
        .patch_entity(PatchEntityInput {
            collection: "growth".to_string(),
            id,
            payload: crate::json::Value::Null,
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["fields".to_string(), "payload".to_string()],
                value: Some(crate::json::json!(payload)),
            }],
        })
        .map(|_| ())
}

#[test]
fn mutation_memory_native_patch_updates_growing_and_sealed_counters() {
    for sealed in [false, true] {
        let runtime = seeded_runtime(4 * 1024 * 1024, false);
        runtime.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
        let manager = runtime.db().store().get_collection("growth").expect("");
        let id = manager.query_all(|_| true)[0].id;
        if sealed {
            manager.force_seal().expect("");
        }
        let before = manager.resident_bytes();
        patch_payload(&runtime, id, &"x".repeat(64 * 1024)).expect("");
        let grown = manager.resident_bytes();
        assert!(grown >= before + 64 * 1024);
        patch_payload(&runtime, id, "small").expect("");
        let shrunk = manager.resident_bytes();
        assert!(shrunk >= 64 * 1024);
        runtime.exec("VACUUM growth");
        assert!(manager.resident_bytes() < grown);
    }
}

#[test]
fn mutation_memory_late_budget_denial_does_not_publish_earlier_chunks() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024 * 1024))
            .expect("");
    runtime.exec("CREATE TABLE growth (id INT, payload TEXT)");
    for start in (0..3000).step_by(500) {
        let rows = (start..start + 500)
            .map(|id| format!("({id}, 'small')"))
            .collect::<Vec<_>>()
            .join(",");
        runtime.exec(&format!("INSERT INTO growth (id,payload) VALUES {rows}"));
    }
    runtime.refresh_memory_accounting();
    let fields = vec![
        ("id".to_string(), reddb_types::Value::Integer(0)),
        (
            "payload".to_string(),
            reddb_types::Value::text("x".repeat(3000)),
        ),
    ];
    let per_row = super::memory_admission::estimate_row_growth(&fields)
        + runtime.index_store_ref().estimate_insert_growth(
            "growth",
            std::iter::once(fields.as_slice()),
            false,
        );
    let headroom =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let _held = runtime
        .admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            "other work",
            headroom - per_row * 2100,
        )
        .expect("");
    let result = runtime.execute_query(&format!(
        "UPDATE growth SET payload = '{}'",
        "x".repeat(3000)
    ));
    assert!(result
        .expect_err("all replacement versions exceed the budget")
        .to_string()
        .contains("over budget"));
    assert_eq!(
        runtime
            .exec("SELECT id FROM growth WHERE payload = 'small'")
            .result
            .records
            .len(),
        3000
    );
}

#[test]
fn mutation_memory_index_growth_is_reserved_before_data_changes() {
    use crate::storage::memory_pools::MemoryPool;
    let runtime = seeded_runtime(256 * 1024, false);
    runtime.exec("CREATE INDEX payload_index ON growth (payload) USING BTREE");
    runtime.refresh_memory_accounting();
    let headroom =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let held = runtime
        .admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            "competing writer",
            headroom - 90 * 1024,
        )
        .expect("");
    let sql = format!("UPDATE growth SET payload = '{}'", "x".repeat(16 * 1024));
    assert!(runtime.exec_err(&sql).to_string().contains("over budget"));
    assert_eq!(
        runtime
            .exec("SELECT payload FROM growth WHERE payload = 'small'")
            .result
            .records
            .len(),
        1
    );
    drop(held);
    runtime.exec(&sql);
    assert_eq!(
        runtime
            .exec("SELECT payload FROM growth WHERE payload = 'small'")
            .result
            .records
            .len(),
        0
    );
}

#[test]
fn mutation_memory_reservation_survives_publication_until_indexes_finish() {
    use super::index_store::MutationTestPhase;
    use crate::storage::memory_pools::MemoryPool;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;
    let runtime = seeded_runtime(256 * 1024, false);
    let (published_send, published_receive) = mpsc::channel();
    let (resume_send, resume_receive) = mpsc::channel();
    let resume_receive = parking_lot::Mutex::new(resume_receive);
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == "growth" && phase == MutationTestPhase::StoragePublished {
            published_send.send(()).expect("");
            resume_receive
                .lock()
                .recv_timeout(Duration::from_secs(15))
                .expect("");
        }
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            runtime.execute_query(&format!(
                "UPDATE growth SET payload = '{}'",
                "x".repeat(32 * 1024)
            ))
        });
        published_receive
            .recv_timeout(Duration::from_secs(15))
            .expect("");
        runtime.refresh_memory_accounting();
        let reserved = runtime.inner.memory_reservations.lock().reserved_bytes;
        let headroom =
            runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
        let rejected = runtime
            .admit_non_evictable_growth(
                MemoryPool::IndexMemory,
                "concurrent index writer",
                headroom,
            )
            .is_err();
        resume_send.send(()).expect("");
        writer.join().expect("").expect("");
        assert!(reserved >= 32 * 1024);
        assert!(rejected);
    });
    *runtime.index_store_ref().mutation_hook.lock() = None;
    runtime.refresh_memory_accounting();
    assert_eq!(runtime.inner.memory_reservations.lock().reserved_bytes, 0);
}

#[test]
fn mutation_memory_wal_child() {
    let Some(path) = std::env::var_os("REDDB_MUTATION_MEMORY_WAL_TEST_PATH") else {
        return;
    };
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(4 * 1024 * 1024)
            .with_auto_checkpoint(0),
    )
    .expect("");
    runtime.exec("CREATE TABLE growth (payload TEXT)");
    runtime.exec("INSERT INTO growth (payload) VALUES ('small')");
    runtime.exec("UPDATE growth SET payload = 'committed'");
    let denied = runtime.exec_err(&format!(
        "UPDATE growth SET payload = '{}'",
        "x".repeat(900 * 1024)
    ));
    assert!(denied.to_string().contains("over budget"));
    std::process::exit(0);
}

#[test]
fn mutation_memory_wal_recovery_preserves_success_and_excludes_denied_update() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("growth.rdb");
    let output = std::process::Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "runtime::mutation_memory_tests::mutation_memory_wal_child",
            "--nocapture",
        ])
        .env("REDDB_MUTATION_MEMORY_WAL_TEST_PATH", &path)
        .output()
        .expect("");
    assert!(output.status.success());
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_memory_budget(4 * 1024 * 1024),
    )
    .expect("");
    assert_eq!(
        runtime
            .exec("SELECT payload FROM growth WHERE payload = 'committed'")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn mutation_memory_late_constraint_error_changes_no_row() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024 * 1024))
            .expect("");
    runtime.exec("CREATE TABLE growth (id INT, record_key INT UNIQUE)");
    runtime.exec("CREATE INDEX growth_lookup ON growth (record_key) USING BTREE");
    for start in (0..3000).step_by(500) {
        let rows = (start..start + 500)
            .map(|id| format!("({id}, {id})"))
            .collect::<Vec<_>>()
            .join(",");
        runtime.exec(&format!("INSERT INTO growth (id,record_key) VALUES {rows}"));
    }
    let error = runtime.exec_err(
        "UPDATE growth SET record_key = CASE WHEN id = 2999 THEN 10000 ELSE id + 10000 END",
    );
    assert!(error.to_string().to_lowercase().contains("unique"));
    let rows = runtime
        .exec("SELECT id FROM growth WHERE record_key = 0")
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&reddb_types::Value::Integer(0)));
    assert!(runtime
        .exec("SELECT id FROM growth WHERE record_key = 10000")
        .result
        .records
        .is_empty());
}

#[test]
fn mutation_memory_native_vector_content_and_graph_type_are_governed() {
    use crate::application::entity::{CreateNodeInput, CreateVectorInput};
    for graph in [false, true] {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(4 * 1024 * 1024),
        )
        .expect("");
        let (id, path) = if graph {
            runtime.exec("CREATE GRAPH growth");
            let id = runtime
                .create_node(CreateNodeInput {
                    collection: "growth".to_string(),
                    label: "seed".to_string(),
                    node_type: Some("small".to_string()),
                    ..Default::default()
                })
                .expect("")
                .id;
            (id, vec!["node_type".to_string()])
        } else {
            let id = runtime
                .create_vector(CreateVectorInput {
                    collection: "growth".to_string(),
                    dense: vec![1.0, 0.0, 0.0],
                    content: Some("small".to_string()),
                    ..Default::default()
                })
                .expect("")
                .id;
            (id, vec!["fields".to_string(), "content".to_string()])
        };
        let manager = runtime.db().store().get_collection("growth").expect("");
        let snapshot = manager.get(id).expect("");
        let patch = |payload: String| {
            runtime.patch_entity(PatchEntityInput {
                collection: "growth".to_string(),
                id,
                payload: crate::json::Value::Null,
                operations: vec![PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: path.clone(),
                    value: Some(crate::json::json!(payload)),
                }],
            })
        };
        let error =
            patch("x".repeat(8 * 1024 * 1024)).expect_err("variable payload exceeds budget");
        assert!(error.to_string().contains("over budget"));
        let unchanged = manager.get(id).expect("");
        assert_eq!(unchanged.kind, snapshot.kind);
        assert_eq!(
            format!("{:?}", unchanged.data),
            format!("{:?}", snapshot.data)
        );
        let before = manager.resident_bytes();
        patch("x".repeat(64 * 1024)).expect("");
        assert!(manager.resident_bytes() >= before + 64 * 1024 - 5);
    }
}

#[test]
fn mutation_memory_batch_amortizes_pool_sampling() {
    let runtime = seeded_runtime(4 * 1024 * 1024, false);
    for _ in 1..100 {
        runtime.exec("INSERT INTO growth (payload) VALUES ('small')");
    }
    let before = runtime.inner.memory_reservations.lock().samples;
    runtime.exec("UPDATE growth SET payload = 'updated'");
    let samples = runtime.inner.memory_reservations.lock().samples - before;
    assert!(samples < 10);
    assert_eq!(
        runtime
            .exec("SELECT payload FROM growth WHERE payload = 'updated'")
            .result
            .records
            .len(),
        100
    );
}

#[test]
fn mutation_memory_batch_optional_slack_cannot_deny_a_fitting_update() {
    let runtime = seeded_runtime(128 * 1024, false);
    runtime.refresh_memory_accounting();
    let headroom =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let _held = runtime
        .admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::IndexMemory,
            "competing writer",
            headroom - 8 * 1024,
        )
        .expect("");
    runtime.exec("UPDATE growth SET payload = 'updated'");
    assert_eq!(
        runtime
            .exec("SELECT payload FROM growth WHERE payload = 'updated'")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn bulk_update_wal_child() {
    let Some(path) = std::env::var_os("REDDB_BULK_UPDATE_WAL_TEST_PATH") else {
        return;
    };
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_bounded_disk_residency(false)
            .with_memory_budget(32 * 1024 * 1024)
            .with_auto_checkpoint(0),
    )
    .expect("");
    runtime.exec("CREATE TABLE batch_growth (id INT, payload TEXT)");
    for start in (0..2050).step_by(500) {
        let rows = (start..(start + 500).min(2050))
            .map(|id| format!("({id}, 'seed')"))
            .collect::<Vec<_>>()
            .join(",");
        runtime.exec(&format!(
            "INSERT INTO batch_growth (id,payload) VALUES {rows}"
        ));
    }
    let log_frames = || {
        let open = crate::storage::EmbeddedRdbArtifact::try_open(&path).expect("");
        crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&open)
            .expect("")
            .len()
    };
    let checkpoints = || {
        let store = runtime.inner.db.snapshot().store();
        store.embedded_wal_overflow_checkpoint_count()
    };
    let _no_removal = runtime.inner.mvcc_maintenance.lock();
    let (frames_before, checkpoints_before) = (log_frames(), checkpoints());
    runtime.exec("UPDATE batch_growth SET payload = 'committed'");
    assert_eq!(checkpoints(), checkpoints_before);
    let appended = log_frames() - frames_before;
    assert!((1..=2).contains(&appended));
    std::process::exit(0);
}

#[test]
fn bulk_update_wal_batches_and_recovers_every_key_after_process_exit() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("batch-growth.rdb");
    let output = std::process::Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "runtime::mutation_memory_tests::bulk_update_wal_child",
            "--nocapture",
        ])
        .env("REDDB_BULK_UPDATE_WAL_TEST_PATH", &path)
        .output()
        .expect("");
    assert!(output.status.success());
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("");
    let records = runtime
        .exec("SELECT id,payload FROM batch_growth ORDER BY id")
        .result
        .records;
    assert_eq!(records.len(), 2050);
    for (id, record) in records.iter().enumerate() {
        assert_eq!(
            record.get("id"),
            Some(&reddb_types::Value::Integer(i64::try_from(id).expect("")))
        );
        assert_eq!(
            record.get("payload"),
            Some(&reddb_types::Value::text("committed"))
        );
    }
}

#[test]
fn recovered_named_rows_share_declared_schema_before_serving_queries() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("recovery-memory.rdb");
    let options = RedDBOptions::persistent(&path).with_memory_budget(32 * 1024 * 1024);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.exec("CREATE TABLE recovery_memory (id INTEGER PRIMARY KEY, payload TEXT, dimension INTEGER)");
        for id in 0..128 {
            runtime.exec(&format!(
                "INSERT INTO recovery_memory (id,payload,dimension) VALUES ({id},'kept',{id})"
            ));
        }
    }
    for _ in 0..3 {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        let manager = runtime
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("recovery_memory")
            .expect("");
        let mut count = 0;
        manager.for_each_entity(|entity| {
            let row = entity.data.as_row().expect("");
            assert!(row.named.is_none());
            assert_eq!(
                row.get_field("payload"),
                Some(&reddb_types::Value::text("kept"))
            );
            count += 1;
            true
        });
        assert_eq!(count, 128);
        let result = runtime
            .exec("SELECT id,dimension FROM recovery_memory WHERE dimension >= 120 ORDER BY id");
        assert_eq!(result.result.records.len(), 8);
        for (index, row) in result.result.records.iter().enumerate() {
            assert_eq!(
                row.get("id"),
                Some(&reddb_types::Value::Integer(120 + index as i64))
            );
            assert_eq!(row.get("dimension"), row.get("id"));
        }
    }
}

#[test]
fn paged_recovery_compacts_named_rows_before_runtime_initialization() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("early-recovery-memory.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
        .expect("")
        .with_memory_budget(32 * 1024 * 1024);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.exec("CREATE TABLE early_recovery_memory (id INTEGER PRIMARY KEY, payload TEXT)");
        for id in 0..128 {
            runtime.exec(&format!(
                "INSERT INTO early_recovery_memory (id,payload) VALUES ({id},'kept')"
            ));
        }
    }
    let db = crate::storage::RedDB::open_with_options(&options).expect("");
    let manager = db
        .store()
        .get_collection("early_recovery_memory")
        .expect("");
    let mut count = 0;
    manager.for_each_entity(|entity| {
        let row = entity.data.as_row().expect("");
        assert!(row.named.is_none());
        assert_eq!(
            row.get_field("payload"),
            Some(&reddb_types::Value::text("kept"))
        );
        count += 1;
        true
    });
    assert_eq!(count, 128);
}

#[test]
fn paged_recovery_keeps_bootstrap_and_declared_schema_metadata_readable() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("bootstrap-recovery-memory.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
        .expect("")
        .with_memory_budget(32 * 1024 * 1024);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        assert_eq!(
            runtime.inner.db.snapshot().store().set_config_tree(
                "system.bootstrap",
                &crate::serde_json::json!({"completed": true, "preset": "production"}),
            ),
            2
        );
        runtime.exec("CREATE TABLE bootstrap_recovery (id INTEGER, payload TEXT)");
    }
    for _ in 0..3 {
        {
            let db = crate::storage::RedDB::open_with_options(&options).expect("");
            assert_eq!(
                db.store()
                    .get_config(crate::service_cli::BOOTSTRAP_COMPLETED_KEY),
                Some(reddb_types::Value::Boolean(true))
            );
        }
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        assert_eq!(
            runtime
                .inner
                .db
                .snapshot()
                .store()
                .get_config(crate::service_cli::BOOTSTRAP_PRESET_KEY),
            Some(reddb_types::Value::text("production"))
        );
        let manager = runtime
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("bootstrap_recovery")
            .expect("");
        assert_eq!(manager.column_schema().expect("").len(), 2);
    }
}

#[test]
fn metadata_publication_memory_does_not_copy_large_unrelated_payloads() {
    use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_types::Value;
    let observe = |payload_bytes| {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("ddl-memory.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .expect("")
            .with_memory_budget(32 * 1024 * 1024);
        let mut runtime = RedDBRuntime::with_options(options).expect("");
        runtime.stop_background_tasks_for_test();
        runtime.exec("CREATE TABLE source (id INTEGER, payload BLOB)");
        let manager = runtime.db().store().get_collection("source").expect("");
        for id in 1..=32 {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(1000 + id), "source", id, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![
                    Value::Integer(id as i64),
                    Value::Blob(vec![255; payload_bytes]),
                ],
                vec!["id".into(), "payload".into()],
            ));
            manager.insert(entity).expect("");
        }
        runtime.checkpoint().expect("");
        let (result, allocations) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query("CREATE TABLE unrelated_empty (id INTEGER)")
            });
        result.expect("");
        assert_eq!(manager.count(), 32);
        assert_eq!(
            manager
                .get(EntityId::new(1001))
                .expect("")
                .data
                .as_row()
                .expect("")
                .get_field("payload"),
            Some(&Value::Blob(vec![255; payload_bytes]))
        );
        allocations
    };
    let baseline = observe(0);
    let measured = observe(64 * 1024);
    eprintln!(
        "DDL allocation bytes: {} -> {}",
        baseline.allocated_bytes, measured.allocated_bytes
    );
    assert!(measured.allocated_bytes <= baseline.allocated_bytes + 1024 * 1024);
}

#[cfg(target_os = "linux")]
#[test]
fn reopened_catalog_ddl_does_not_rewrite_unrelated_collection_pages() {
    use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_types::Value;
    use std::os::unix::fs::MetadataExt;

    fn space(path: &std::path::Path) -> (u64, u64) {
        let metadata = std::fs::metadata(path).expect("");
        (metadata.len(), metadata.blocks() * 512)
    }

    const COLLECTIONS: u64 = 24;
    const ROWS_PER_COLLECTION: u64 = 512;

    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("ddl-reopen.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 * 1024 * 1024);

    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        for collection_index in 0..COLLECTIONS {
            let collection = format!("existing_{collection_index}");
            runtime.exec(&format!(
                "CREATE TABLE {collection} (id INTEGER, bucket INTEGER, payload BLOB)"
            ));
            let manager = runtime.db().store().get_collection(&collection).expect("");
            let rows = (0..ROWS_PER_COLLECTION)
                .map(|row| {
                    let id = collection_index * 1_000 + row + 1;
                    let mut entity = UnifiedEntity::table_row(
                        EntityId::new(id),
                        collection.as_str(),
                        row + 1,
                        vec![],
                    );
                    let mut payload = varied_payload(1024).into_bytes();
                    payload[..8].copy_from_slice(&id.to_le_bytes());
                    entity.data = EntityData::Row(RowData::with_names(
                        vec![
                            Value::Integer(id as i64),
                            Value::Integer((row % 32) as i64),
                            Value::Blob(payload),
                        ],
                        vec!["id".into(), "bucket".into(), "payload".into()],
                    ));
                    entity
                })
                .collect();
            manager.bulk_insert(rows).expect("");
            runtime.exec(&format!(
                "CREATE INDEX idx_{collection_index}_id ON {collection} (id) USING BTREE"
            ));
            runtime.exec(&format!(
                "CREATE INDEX idx_{collection_index}_bucket ON {collection} (bucket) USING BTREE"
            ));
        }
        runtime.checkpoint().expect("");
    }

    let compact_directory = directory.path().join("compact");
    let report = crate::storage::compact::compact_paged(&path, &compact_directory).expect("");
    let compacted_path = compact_directory.join("ddl-reopen.rdb");
    eprintln!(
        "compacted DDL fixture: {} -> {} bytes, records={}, trees={}",
        report.source_bytes, report.destination_bytes, report.records, report.trees
    );
    let compacted_options = RedDBOptions::persistent(&compacted_path)
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 * 1024 * 1024);
    let before_open = space(&compacted_path);
    let runtime = RedDBRuntime::with_options(compacted_options).expect("");
    let after_open = space(&compacted_path);
    eprintln!("cold open space: {before_open:?} -> {after_open:?}");
    let open_growth = after_open.1.saturating_sub(before_open.1);
    assert!(open_growth <= 1024 * 1024);
    let before = space(&compacted_path);
    runtime.exec(
        "CREATE TABLE IF NOT EXISTS database_engine_rollout_claims (\
                id TEXT, database_id TEXT, environment TEXT, operation_id TEXT, acquired_at TEXT\
            )",
    );
    runtime.checkpoint().expect("");
    let after = space(&compacted_path);
    eprintln!("reopened DDL space: {before:?} -> {after:?}");

    let growth = after.1.saturating_sub(before.1);
    assert!(growth <= 1024 * 1024);
    for collection_index in 0..COLLECTIONS {
        let collection = format!("existing_{collection_index}");
        assert_eq!(
            runtime
                .db()
                .store()
                .get_collection(&collection)
                .expect("")
                .count(),
            ROWS_PER_COLLECTION as usize
        );
    }
}

#[test]
fn native_artifact_budget_deferral_is_visible_recoverable_and_reversible() {
    let directory = tempfile::tempdir().expect("");
    let options = RedDBOptions::persistent(directory.path().join("artifact-budget.rdb"))
        .with_capability(crate::api::Capability::FullText)
        .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
        .expect("")
        .with_memory_budget(32 * 1024 * 1024);
    let payload = "alpha beta ".repeat(1024);
    let state = |runtime: &RedDBRuntime| {
        let metadata = runtime.db().physical_metadata().expect("");
        let index = metadata
            .indexes
            .iter()
            .find(|index| {
                index.collection.as_deref() == Some("artifact_budget")
                    && index.artifact_kind.as_deref() == Some("text.fulltext")
            })
            .expect("");
        index.build_state.clone()
    };
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.exec("CREATE DOCUMENT artifact_budget");
        let manager = runtime
            .db()
            .store()
            .get_collection("artifact_budget")
            .expect("");
        for id in 0..32 {
            let mut entity = crate::storage::UnifiedEntity::table_row(
                crate::storage::EntityId::new(1000 + id),
                "artifact_budget",
                id,
                vec![],
            );
            entity.data = crate::storage::EntityData::Row(
                crate::storage::unified::entity::RowData::with_names(
                    vec![
                        reddb_types::Value::Integer(id as i64),
                        reddb_types::Value::text(payload.as_str()),
                        reddb_types::Value::Json(br#"{"legacy":true}"#.to_vec()),
                    ],
                    vec!["id".into(), "payload".into(), "body".into()],
                ),
            );
            manager.insert(entity).expect("");
        }
        runtime.checkpoint().expect("");
        assert_eq!(state(&runtime), "deferred-memory-budget");
    }
    let runtime = RedDBRuntime::with_options(options).expect("");
    assert_eq!(state(&runtime), "deferred-memory-budget");
    let records = runtime
        .exec("SELECT id,payload FROM artifact_budget ORDER BY id")
        .result
        .records;
    assert_eq!(records.len(), 32);
    assert!(records
        .iter()
        .all(|row| row.get("payload") == Some(&reddb_types::Value::text(payload.as_str()))));
    runtime.exec("DELETE FROM artifact_budget WHERE id >= 1");
    runtime.exec("VACUUM artifact_budget");
    runtime.checkpoint().expect("");
    assert_ne!(state(&runtime), "deferred-memory-budget");
    let store = runtime.db().store();
    let header = store.physical_file_header().expect("");
    assert!(store
        .read_native_vector_artifact_blob(
            header.vector_artifact_page,
            "artifact_budget",
            Some("text.fulltext")
        )
        .expect("")
        .is_some());
}

#[test]
fn document_fulltext_index_is_listed_and_managed_by_name() {
    let directory = tempfile::tempdir().expect("");
    for bounded in [false, true] {
        let path = directory.path().join(format!("documents-{bounded}.rdb"));
        let open = || {
            let options =
                RedDBOptions::persistent(&path).with_capability(crate::api::Capability::FullText);
            let options = if bounded {
                options.with_bounded_disk_residency(true)
            } else {
                options
                    .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
                    .expect("")
            };
            RedDBRuntime::with_options(options).expect("")
        };
        let listed = |runtime: &RedDBRuntime| {
            let metadata = runtime.db().physical_metadata().expect("");
            let mut listed: Vec<_> = metadata
                .indexes
                .into_iter()
                .filter(|index| {
                    matches!(index.collection.as_deref(), Some("docs" | "plain"))
                        && index.kind != crate::index::IndexKind::BTree
                })
                .map(|index| (index.name, index.enabled, index.build_state))
                .collect();
            listed.sort();
            listed
        };
        let name = "docs::text-fulltext";
        let published = [(name.to_string(), true, "artifact-published".to_string())];
        {
            let runtime = open();
            for sql in [
                "CREATE DOCUMENT docs",
                "CREATE TABLE plain (id INT, note TEXT)",
                r#"INSERT INTO docs DOCUMENT VALUES ({"id": 1, "note": "alpha beta"})"#,
                "INSERT INTO plain (id, note) VALUES (1, 'alpha beta')",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            runtime.checkpoint().expect("");
            assert_eq!(listed(&runtime), published);
        }
        let runtime = open();
        assert_eq!(listed(&runtime), published);
        let disabled = runtime.set_index_enabled(name, false).expect("");
        assert!(!disabled.enabled);
        runtime.checkpoint().expect("");
        drop(runtime);
        let runtime = open();
        let disabled = listed(&runtime);
        assert_eq!(disabled.len(), 1);
        assert!(!disabled[0].1);
        runtime.exec("DROP DOCUMENT docs");
        runtime.checkpoint().expect("");
        assert_eq!(listed(&runtime), []);
    }
}

#[test]
fn native_kv_reads_recovered_shapes_without_copying_unrelated_payloads() {
    use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_types::Value;
    let runtime = RedDBRuntime::in_memory().expect("");
    runtime.exec("CREATE KV recovered_keys");
    let manager = runtime
        .db()
        .store()
        .get_collection("recovered_keys")
        .expect("");
    for id in 0..33 {
        let mut row =
            UnifiedEntity::table_row(EntityId::new(1000 + id), "recovered_keys", id, vec![]);
        row.data = EntityData::Row(RowData::with_names(
            vec![
                Value::text(if id == 0 {
                    "wanted".to_string()
                } else {
                    format!("other-{id}")
                }),
                if id == 0 {
                    Value::text("kept")
                } else {
                    Value::Blob(vec![255; 64 * 1024])
                },
            ],
            vec!["key".into(), "value".into()],
        ));
        manager.restore_snapshot_entity(row).expect("");
    }
    let (value, allocations) = crate::storage::no_malloc_hot_paths::measure_allocations(|| {
        runtime.db().get_kv("recovered_keys", "wanted")
    });
    assert_eq!(value, Some((Value::text("kept"), EntityId::new(1000))));
    assert!(allocations.allocated_bytes < 65536);
}

#[test]
fn dynamic_recovery_shape_preserves_compiled_filters_and_projections() {
    use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_types::Value;
    let runtime = RedDBRuntime::in_memory().expect("");
    runtime.exec("CREATE TABLE dynamic_recovery (id INTEGER)");
    let manager = runtime
        .inner
        .db
        .snapshot()
        .store()
        .get_collection("dynamic_recovery")
        .expect("");
    let mut entity = UnifiedEntity::table_row(EntityId::new(1000), "dynamic_recovery", 1, vec![]);
    entity.data = EntityData::Row(RowData {
        named: Some(Box::new(std::collections::HashMap::from([
            ("a_dimension".into(), Value::Integer(999)),
            ("id".into(), Value::Integer(7)),
            ("z_payload".into(), Value::Integer(42)),
        ]))),
        ..Default::default()
    });
    manager.restore_snapshot_entity(entity).expect("");
    let records = runtime
        .exec("SELECT id,z_payload FROM dynamic_recovery WHERE id = 7")
        .result
        .records;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].get("id"), Some(&Value::Integer(7)));
    assert_eq!(records[0].get("z_payload"), Some(&Value::Integer(42)));
}

#[test]
fn mutation_memory_event_outbox_rejects_growth_before_publishing_a_message() {
    use reddb_types::Value;
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(4 * 1024 * 1024))
            .expect("");
    runtime.exec("CREATE QUEUE admitted_events");
    let payload = varied_payload(256 * 1024);
    let queue = runtime
        .db()
        .store()
        .get_collection("admitted_events")
        .expect("");
    let mut admitted = 0;
    let mut denied = None;
    for _ in 0..64 {
        let before = queue.count();
        match runtime.enqueue_event_payload("admitted_events", Value::text(payload.clone())) {
            Ok(_) => admitted += 1,
            Err(error) => {
                assert_eq!(queue.count(), before);
                denied = Some(error);
                break;
            }
        }
    }
    assert!(admitted > 0);
    let error = denied.expect("");
    assert!(error.to_string().contains("over budget"));
    assert_eq!(queue.count(), admitted);
    let reservations = runtime.inner.memory_reservations.lock();
    assert_eq!(reservations.reserved_bytes, reservations.completed_bytes);
}

#[test]
fn mutation_memory_queue_push_rejects_growth_before_message_or_metadata_publication() {
    for metadata_suffix in ["", " KEY 'ordering'", " DELAY 5s"] {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(4 * 1024 * 1024),
        )
        .expect("");
        runtime.exec("CREATE QUEUE admitted_push");
        let queue = runtime
            .db()
            .store()
            .get_collection("admitted_push")
            .expect("");
        let payload = varied_payload(256 * 1024);
        let mut admitted = 0;
        let mut denied = None;
        for attempt in 0..64 {
            let metadata = runtime
                .db()
                .store()
                .get_collection(super::impl_queue::QUEUE_META_COLLECTION)
                .expect("");
            let metadata_before = metadata.count();
            let suffix = if !metadata_suffix.is_empty() {
                format!("{metadata_suffix} DEDUP 'attempt_{attempt}'")
            } else {
                String::new()
            };
            match runtime.execute_query(&format!("QUEUE PUSH admitted_push '{payload}'{suffix}")) {
                Ok(_) => admitted += 1,
                Err(error) => {
                    assert_eq!(queue.count(), admitted);
                    assert_eq!(metadata.count(), metadata_before);
                    denied = Some(error);
                    break;
                }
            }
        }
        assert!(admitted > 0);
        let error = denied.expect("");
        assert!(error.to_string().contains("over budget"));
        let reservations = runtime.inner.memory_reservations.lock();
        assert_eq!(reservations.reserved_bytes, reservations.completed_bytes);
    }
}
