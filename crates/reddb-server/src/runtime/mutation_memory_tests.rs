use crate::application::entity::{
    PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
};
use crate::application::ports::RuntimeEntityPort;
use crate::storage::memory_pools::MemoryPool;
use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::path::Path;

fn exec(rt: &RedDBRuntime, sql: &str) -> crate::RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn exec_p(rt: &RedDBRuntime, sql: &str, params: &[Value]) -> crate::RuntimeQueryResult {
    rt.execute_query_with_params(sql, params).expect(sql)
}

fn q_len(rt: &RedDBRuntime, sql: &str) -> usize {
    exec(rt, sql).result.records.len()
}

fn budget_rt(budget: u64) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
        .expect("runtime")
}

fn serverless_opts(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
        .expect("paged profile")
        .with_memory_budget(32 * 1024 * 1024)
}

fn headroom(rt: &RedDBRuntime) -> u64 {
    rt.refresh_memory_accounting();
    rt.memory_budget().resolved_bytes - rt.memory_accounting().total_used_bytes()
}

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
    let rt = budget_rt(budget);
    if document {
        exec(&rt, "CREATE DOCUMENT growth");
        exec(
            &rt,
            "INSERT INTO growth DOCUMENT VALUES ({\"payload\":\"small\"})",
        );
    } else {
        exec(&rt, "CREATE TABLE growth (payload TEXT)");
        exec(&rt, "INSERT INTO growth (payload) VALUES ('small')");
    }
    rt
}

fn set_patch(
    rt: &RedDBRuntime,
    collection: &str,
    id: EntityId,
    path: &[&str],
    val: crate::json::Value,
) -> crate::RedDBResult<()> {
    rt.patch_entity(PatchEntityInput {
        collection: collection.to_string(),
        id,
        payload: crate::json::Value::Null,
        operations: vec![PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: path.iter().map(|s| (*s).to_string()).collect(),
            value: Some(val),
        }],
    })
    .map(|_| ())
}

fn run_wal_child(test_name: &str, env_var: &str, path: &Path) {
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", test_name, "--nocapture"])
        .env(env_var, path)
        .output()
        .expect("child");
    assert!(
        output.status.success(),
        "child failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn assert_all_rows_compact(
    manager: &crate::storage::unified::SegmentManager,
    expected_count: usize,
) {
    let mut count = 0;
    manager.for_each_entity(|e| {
        let row = e.data.as_row().expect("row");
        assert!(
            row.named.is_none(),
            "recovery must compact the named hash map"
        );
        assert_eq!(row.get_field("payload"), Some(&Value::text("kept")));
        count += 1;
        true
    });
    assert_eq!(count, expected_count);
}

#[test]
fn compressed_secret_expression_input_respects_the_decode_budget() {
    use std::sync::Arc;
    let rt = budget_rt(128 * 1024);
    let auth = Arc::new(crate::auth::AuthStore::new(
        crate::auth::AuthConfig::default(),
    ));
    auth.ensure_vault_secret_key();
    let key = auth.vault_secret_key().expect("fixture key");
    rt.set_auth_store(auth.clone());

    let encoded = Value::text("x".repeat(512 * 1024)).to_bytes();
    assert!(encoded.len() < 1024, "fixture must actually be compressed");
    let nonce = [7u8; 12];
    let mut payload = nonce.to_vec();
    payload.extend_from_slice(&crate::crypto::aes_gcm::aes256_gcm_encrypt(
        &key,
        &nonce,
        b"reddb.secret.value",
        &encoded,
    ));
    let secret = Value::Secret(payload);

    for q in [
        "SELECT CASE WHEN true THEN 7 ELSE LENGTH($1) END AS selected",
        "SELECT COALESCE(7, LENGTH($1)) AS selected",
    ] {
        let res = exec_p(&rt, q, std::slice::from_ref(&secret));
        let sel = res.result.records[0].get("selected").expect("selected");
        assert_eq!(
            rt.try_secret_query_input(sel.clone()).unwrap(),
            Some(Value::Integer(7))
        );
    }
    let err = rt
        .execute_query_with_params(
            "SELECT LENGTH($1) AS expanded_length",
            std::slice::from_ref(&secret),
        )
        .expect_err("compressed secret input must not bypass memory admission");
    assert!(err.to_string().contains("read memory limit"), "{err}");
    assert!(rt.execute_query("SELECT 1 AS healthy").is_ok());

    exec(
        &rt,
        "CREATE TABLE secret_inputs (id INTEGER, payload SECRET)",
    );
    exec_p(
        &rt,
        "INSERT INTO secret_inputs (id,payload) VALUES (1,$1),(2,$1),(3,$1)",
        std::slice::from_ref(&secret),
    );
    for q in [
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
        let err = rt.execute_query(q).expect_err(q);
        assert!(err.to_string().contains("read memory limit"), "{q}: {err}");
        assert!(rt.execute_query("SELECT 1 AS healthy").is_ok());
    }
    for q in [
        "SELECT id FROM secret_inputs WHERE payload = $1",
        "SELECT id, LENGTH('x') AS marker FROM secret_inputs WHERE payload = $1",
        "SELECT COUNT(*) FROM secret_inputs WHERE payload = $1",
        "SELECT id, COUNT(*) FROM secret_inputs WHERE payload = $1 GROUP BY id",
        "SELECT id, COUNT(*) FROM secret_inputs GROUP BY id HAVING LENGTH($1) > 0",
        "UPDATE secret_inputs SET id = 77 WHERE payload = $1",
        "DELETE FROM secret_inputs WHERE payload = $1",
    ] {
        let err = rt
            .execute_query_with_params(q, std::slice::from_ref(&secret))
            .expect_err(q);
        assert!(err.to_string().contains("read memory limit"), "{q}: {err}");
        assert!(rt.execute_query("SELECT 1 AS healthy").is_ok());
        if q.starts_with("UPDATE") || q.starts_with("DELETE") {
            let rows = exec(&rt, "SELECT id FROM secret_inputs ORDER BY id")
                .result
                .records;
            assert_eq!(rows.len(), 3);
            for (row, exp) in rows.iter().zip(1..=3) {
                assert_eq!(row.get("id"), Some(&Value::Integer(exp)));
            }
        }
    }
    for q in [
        "SELECT COUNT(*) AS total FROM secret_inputs",
        "SELECT SUM(CASE WHEN id > 0 THEN 1 ELSE LENGTH(payload) END) AS total FROM secret_inputs",
        "SELECT SUM(COALESCE(1, LENGTH(payload))) AS total FROM secret_inputs",
    ] {
        let total = exec(&rt, q).result.records[0]
            .get("total")
            .expect("aggregate total")
            .clone();
        assert_eq!(
            rt.try_secret_query_input(total)
                .expect("small aggregate output"),
            Some(Value::Integer(3)),
            "{q}"
        );
    }
    exec(
        &rt,
        "CREATE INDEX secret_inputs_id ON secret_inputs (id) USING BTREE",
    );
    rt.refresh_memory_accounting();
    assert!(
        rt.memory_accounting()
            .total_used_bytes()
            .saturating_add(4096)
            < rt.memory_budget().resolved_bytes
    );
    {
        let _scope = super::execution_context::SecretStoreGuard::install(&rt);
        let resp = crate::wire::query_direct::try_handle_query_binary_direct(
            &rt,
            "SELECT id FROM secret_inputs WHERE id BETWEEN 1 AND 3 AND payload IS NOT NULL",
        )
        .expect("direct indexed scan is eligible");
        assert_eq!(resp.get(4), Some(&reddb_wire::legacy::MSG_ERROR));
        assert!(String::from_utf8_lossy(&resp[5..]).contains("read memory limit"));
    }
    assert!(rt.execute_query("SELECT 1 AS healthy").is_ok());

    let larger = budget_rt(4 * 1024 * 1024);
    larger.set_auth_store(auth);
    exec(
        &larger,
        "CREATE TABLE secret_inputs (id INTEGER, payload SECRET)",
    );
    exec_p(
        &larger,
        "INSERT INTO secret_inputs (id,payload) VALUES (1,$1),(2,$1),(3,$1)",
        std::slice::from_ref(&secret),
    );
    for q in [
        "SELECT id FROM secret_inputs WHERE payload = $1",
        "SELECT id, LENGTH('x') AS marker FROM secret_inputs WHERE payload = $1",
        "SELECT id, COUNT(*) AS total FROM secret_inputs GROUP BY id HAVING LENGTH($1) > 0",
    ] {
        assert_eq!(
            exec_p(&larger, q, std::slice::from_ref(&secret))
                .result
                .records
                .len(),
            3,
            "{q}"
        );
    }
    let min_val = exec(&larger, "SELECT MIN(payload) AS minimum FROM secret_inputs")
        .result
        .records[0]
        .get("minimum")
        .expect("min")
        .clone();
    assert_eq!(
        larger.try_secret_query_input(min_val).expect("decode"),
        Some(Value::text("x".repeat(512 * 1024)))
    );
}

#[test]
fn recovered_row_patch_preserves_fields_outside_the_patch() {
    for document in [false, true] {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        exec(
            &rt,
            if document {
                "CREATE DOCUMENT patch_recovery"
            } else {
                "CREATE TABLE patch_recovery (name TEXT, score INT)"
            },
        );
        let fields = if document {
            let mut body = Vec::new();
            reddb_types::document_body_codec::encode(
                &[
                    ("name", &Value::text("alice")),
                    ("score", &Value::Integer(1)),
                ],
                &mut body,
            )
            .expect("body");
            vec![("body".to_string(), Value::Json(body))]
        } else {
            vec![
                ("name".to_string(), Value::text("alice")),
                ("score".to_string(), Value::Integer(1)),
            ]
        };
        let mut entity =
            UnifiedEntity::table_row(EntityId::new(90001), "patch_recovery", 1, vec![]);
        entity.data = EntityData::Row(RowData {
            columns: vec![],
            named: Some(Box::new(fields.into_iter().collect())),
            schema: None,
        });
        let mgr = rt
            .db()
            .store()
            .get_collection("patch_recovery")
            .expect("manager");
        mgr.restore_snapshot_entity(entity).expect("recover row");
        assert!(mgr
            .get(EntityId::new(90001))
            .expect("row")
            .data
            .as_row()
            .expect("row data")
            .named
            .is_none());
        set_patch(
            &rt,
            "patch_recovery",
            EntityId::new(90001),
            &["fields", "score"],
            crate::json::Value::Integer(2),
        )
        .expect("patch recovered row");
        let rows = exec(&rt, "SELECT name, score FROM patch_recovery")
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].get("name"),
            Some(&Value::text("alice")),
            "document={document}"
        );
        assert_eq!(rows[0].get("score"), Some(&Value::Integer(2)));
    }
}

#[test]
fn mutation_memory_oversized_update_preserves_table_and_document() {
    for document in [false, true] {
        let rt = seeded_runtime(128 * 1024, document);
        let before = exec(&rt, "SELECT * FROM growth").result.records;
        let err = rt
            .execute_query(&format!(
                "UPDATE growth SET payload = '{}'",
                varied_payload(512 * 1024)
            ))
            .expect_err("denied");
        assert!(
            err.to_string().contains("over budget"),
            "document={document}: {err}"
        );
        let after = exec(&rt, "SELECT * FROM growth").result.records;
        assert_eq!(
            format!("{before:?}"),
            format!("{after:?}"),
            "denial cannot publish an update"
        );
    }
}

#[test]
fn mutation_memory_successful_update_accounts_for_payload_and_old_version() {
    for document in [false, true] {
        let rt = seeded_runtime(4 * 1024 * 1024, document);
        rt.refresh_memory_accounting();
        let before = rt.memory_accounting().total_used_bytes();
        let bytes = 64 * 1024;
        let payload = varied_payload(bytes);
        exec(&rt, &format!("UPDATE growth SET payload = '{payload}'"));
        rt.refresh_memory_accounting();
        let after = rt.memory_accounting().total_used_bytes();
        let expected_min = if document { bytes / 2 } else { bytes } as u64;
        assert_eq!(
            exec(&rt, "SELECT payload FROM growth").result.records[0].get("payload"),
            Some(&Value::text(payload))
        );
        assert!(
            after >= before + expected_min,
            "before={before}, after={after}, document={document}"
        );
    }
}

#[test]
fn mutation_memory_native_patch_rejects_before_publication() {
    let rt = seeded_runtime(128 * 1024, true);
    let mgr = rt
        .db()
        .store()
        .get_collection("growth")
        .expect("collection");
    let before = mgr.query_all(|_| true).remove(0);
    let err = set_patch(
        &rt,
        "growth",
        before.id,
        &["body", "payload"],
        crate::json::json!(varied_payload(512 * 1024)),
    )
    .expect_err("native PATCH must enforce the same budget");
    assert!(err.to_string().contains("over budget"));
    assert_eq!(
        format!("{:?}", before.data),
        format!("{:?}", mgr.get(before.id).expect("unchanged").data)
    );
}

#[test]
fn mutation_memory_native_patch_updates_growing_and_sealed_counters() {
    for sealed in [false, true] {
        let rt = seeded_runtime(4 * 1024 * 1024, false);
        let mgr = rt
            .db()
            .store()
            .get_collection("growth")
            .expect("collection");
        let id = mgr.query_all(|_| true)[0].id;
        if sealed {
            mgr.force_seal().expect("seal");
        }
        let before = mgr.resident_bytes();
        set_patch(
            &rt,
            "growth",
            id,
            &["fields", "payload"],
            crate::json::json!("x".repeat(64 * 1024)),
        )
        .expect("grow");
        let grown = mgr.resident_bytes();
        assert!(
            grown >= before + 64 * 1024,
            "sealed={sealed}: {before} -> {grown}"
        );
        set_patch(
            &rt,
            "growth",
            id,
            &["fields", "payload"],
            crate::json::json!("small"),
        )
        .expect("shrink");
        assert!(mgr.resident_bytes() < grown && mgr.resident_bytes() > before);
    }
}

#[test]
fn mutation_memory_late_budget_denial_does_not_publish_earlier_chunks() {
    let rt = budget_rt(128 * 1024 * 1024);
    exec(&rt, "CREATE TABLE growth (id INT, payload TEXT)");
    for start in (0..3000).step_by(500) {
        let rows = (start..start + 500)
            .map(|id| format!("({id}, 'small')"))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            &rt,
            &format!("INSERT INTO growth (id,payload) VALUES {rows}"),
        );
    }
    let fields = vec![
        ("id".to_string(), Value::Integer(0)),
        ("payload".to_string(), Value::text("x".repeat(3000))),
    ];
    let per_row = super::memory_admission::estimate_row_growth(&fields)
        + rt.index_store_ref().estimate_insert_growth(
            "growth",
            std::iter::once(fields.as_slice()),
            false,
        );
    let _held = rt
        .admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            "other work",
            headroom(&rt) - per_row * 2100,
        )
        .expect("reserve");
    let err = rt
        .execute_query(&format!(
            "UPDATE growth SET payload = '{}'",
            "x".repeat(3000)
        ))
        .expect_err("exceeds budget");
    assert!(err.to_string().contains("over budget"));
    assert_eq!(
        q_len(&rt, "SELECT id FROM growth WHERE payload = 'small'"),
        3000
    );
}

#[test]
fn mutation_memory_index_growth_is_reserved_before_data_changes() {
    let rt = seeded_runtime(256 * 1024, false);
    exec(
        &rt,
        "CREATE INDEX payload_index ON growth (payload) USING BTREE",
    );
    let held = rt
        .admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            "competing writer",
            headroom(&rt) - 90 * 1024,
        )
        .expect("reserve");
    let sql = format!("UPDATE growth SET payload = '{}'", "x".repeat(16 * 1024));
    assert!(rt
        .execute_query(&sql)
        .expect_err("index bytes must participate")
        .to_string()
        .contains("over budget"));
    assert_eq!(
        q_len(&rt, "SELECT payload FROM growth WHERE payload = 'small'"),
        1
    );
    drop(held);
    exec(&rt, &sql);
    assert_eq!(
        q_len(&rt, "SELECT payload FROM growth WHERE payload = 'small'"),
        0
    );
}

#[test]
fn mutation_memory_reservation_survives_publication_until_indexes_finish() {
    use super::index_store::MutationTestPhase;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;
    let rt = seeded_runtime(256 * 1024, false);
    let (pub_tx, pub_rx) = mpsc::channel();
    let (res_tx, res_rx) = mpsc::channel();
    let res_rx = parking_lot::Mutex::new(res_rx);
    *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |coll, phase| {
        if coll == "growth" && phase == MutationTestPhase::StoragePublished {
            pub_tx.send(()).expect("notify publication");
            res_rx
                .lock()
                .recv_timeout(Duration::from_secs(15))
                .expect("resume writer");
        }
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            rt.execute_query(&format!(
                "UPDATE growth SET payload = '{}'",
                "x".repeat(32 * 1024)
            ))
        });
        pub_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("storage publication");
        let h = headroom(&rt);
        let reserved = rt.inner.memory_reservations.lock().reserved_bytes;
        let rejected = rt
            .admit_non_evictable_growth(MemoryPool::IndexMemory, "concurrent index writer", h)
            .is_err();
        res_tx.send(()).expect("resume writer");
        writer
            .join()
            .expect("writer thread")
            .expect("writer succeeds");
        assert!(
            reserved >= 32 * 1024,
            "reservation must outlive storage publication"
        );
        assert!(
            rejected,
            "concurrent writer cannot spend in-flight index headroom"
        );
    });
    *rt.index_store_ref().mutation_hook.lock() = None;
    rt.refresh_memory_accounting();
    assert_eq!(rt.inner.memory_reservations.lock().reserved_bytes, 0);
}

#[test]
fn mutation_memory_wal_child() {
    let Some(path) = std::env::var_os("REDDB_MUTATION_MEMORY_WAL_TEST_PATH") else {
        return;
    };
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(4 * 1024 * 1024)
            .with_auto_checkpoint(0),
    )
    .expect("persistent runtime");
    for sql in [
        "CREATE TABLE growth (payload TEXT)",
        "INSERT INTO growth (payload) VALUES ('small')",
        "UPDATE growth SET payload = 'committed'",
    ] {
        exec(&rt, sql);
    }
    let denied = rt
        .execute_query(&format!(
            "UPDATE growth SET payload = '{}'",
            "x".repeat(900 * 1024)
        ))
        .expect_err("denied");
    assert!(denied.to_string().contains("over budget"), "{denied}");
    std::process::exit(0);
}

#[test]
fn mutation_memory_wal_recovery_preserves_success_and_excludes_denied_update() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("growth.rdb");
    run_wal_child(
        "runtime::mutation_memory_tests::mutation_memory_wal_child",
        "REDDB_MUTATION_MEMORY_WAL_TEST_PATH",
        &path,
    );
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_memory_budget(4 * 1024 * 1024),
    )
    .expect("reopen");
    assert_eq!(
        q_len(
            &rt,
            "SELECT payload FROM growth WHERE payload = 'committed'"
        ),
        1
    );
}

#[test]
fn mutation_memory_late_constraint_error_finishes_published_indexes() {
    let rt = budget_rt(128 * 1024 * 1024);
    exec(&rt, "CREATE TABLE growth (id INT, record_key INT UNIQUE)");
    exec(
        &rt,
        "CREATE INDEX growth_lookup ON growth (record_key) USING BTREE",
    );
    for start in (0..3000).step_by(500) {
        let rows = (start..start + 500)
            .map(|id| format!("({id}, {id})"))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            &rt,
            &format!("INSERT INTO growth (id,record_key) VALUES {rows}"),
        );
    }
    let err = rt
        .execute_query(
            "UPDATE growth SET record_key = CASE WHEN id = 2999 THEN 10000 ELSE id + 10000 END",
        )
        .expect_err("cross-chunk collision");
    assert!(err.to_string().to_lowercase().contains("unique"), "{err}");
    let rows = exec(&rt, "SELECT id FROM growth WHERE record_key = 10000")
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(0)));
    assert_eq!(q_len(&rt, "SELECT id FROM growth WHERE record_key = 0"), 0);
}

#[test]
fn mutation_memory_native_vector_content_and_graph_type_are_governed() {
    use crate::application::entity::{CreateNodeInput, CreateVectorInput};
    for graph in [false, true] {
        let rt = budget_rt(4 * 1024 * 1024);
        let (id, path): (EntityId, &[&str]) = if graph {
            exec(&rt, "CREATE GRAPH growth");
            let id = rt
                .create_node(CreateNodeInput {
                    collection: "growth".to_string(),
                    label: "seed".to_string(),
                    node_type: Some("small".to_string()),
                    properties: Vec::new(),
                    metadata: Vec::new(),
                    embeddings: Vec::new(),
                    table_links: Vec::new(),
                    node_links: Vec::new(),
                })
                .expect("node")
                .id;
            (id, &["node_type"])
        } else {
            let id = rt
                .create_vector(CreateVectorInput {
                    collection: "growth".to_string(),
                    dense: vec![1.0, 0.0, 0.0],
                    content: Some("small".to_string()),
                    metadata: Vec::new(),
                    link_row: None,
                    link_node: None,
                })
                .expect("vector")
                .id;
            (id, &["fields", "content"])
        };
        let mgr = rt
            .db()
            .store()
            .get_collection("growth")
            .expect("collection");
        let snapshot = mgr.get(id).expect("before");
        let err = set_patch(
            &rt,
            "growth",
            id,
            path,
            crate::json::json!("x".repeat(8 * 1024 * 1024)),
        )
        .expect_err("exceeds budget");
        assert!(
            err.to_string().contains("over budget"),
            "graph={graph}: {err}"
        );
        let unchanged = mgr.get(id).expect("unchanged");
        assert_eq!(unchanged.kind, snapshot.kind);
        assert_eq!(
            format!("{:?}", unchanged.data),
            format!("{:?}", snapshot.data)
        );
        let before = mgr.resident_bytes();
        set_patch(
            &rt,
            "growth",
            id,
            path,
            crate::json::json!("x".repeat(64 * 1024)),
        )
        .expect("admitted payload");
        assert!(
            mgr.resident_bytes() >= before + 64 * 1024 - 5,
            "graph={graph}"
        );
    }
}

#[test]
fn mutation_memory_batch_amortizes_pool_sampling() {
    let rt = seeded_runtime(4 * 1024 * 1024, false);
    for _ in 1..100 {
        exec(&rt, "INSERT INTO growth (payload) VALUES ('small')");
    }
    let before = rt.inner.memory_reservations.lock().samples;
    exec(&rt, "UPDATE growth SET payload = 'updated'");
    let samples = rt.inner.memory_reservations.lock().samples - before;
    assert!(
        samples < 10,
        "100 small mutations must not sample every pool per row: {samples}"
    );
    assert_eq!(
        q_len(&rt, "SELECT payload FROM growth WHERE payload = 'updated'"),
        100
    );
}

#[test]
fn mutation_memory_batch_optional_slack_cannot_deny_a_fitting_update() {
    let rt = seeded_runtime(128 * 1024, false);
    let _held = rt
        .admit_non_evictable_growth(
            MemoryPool::IndexMemory,
            "competing writer",
            headroom(&rt) - 8 * 1024,
        )
        .expect("reserve");
    exec(&rt, "UPDATE growth SET payload = 'updated'");
    assert_eq!(
        q_len(&rt, "SELECT payload FROM growth WHERE payload = 'updated'"),
        1
    );
}

#[test]
fn bulk_update_wal_child() {
    let Some(path) = std::env::var_os("REDDB_BULK_UPDATE_WAL_TEST_PATH") else {
        return;
    };
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_memory_budget(32 * 1024 * 1024)
            .with_auto_checkpoint(0),
    )
    .expect("persistent runtime");
    exec(&rt, "CREATE TABLE batch_growth (id INT, payload TEXT)");
    for start in (0..2050).step_by(500) {
        let rows = (start..(start + 500).min(2050))
            .map(|id| format!("({id}, 'seed')"))
            .collect::<Vec<_>>()
            .join(",");
        exec(
            &rt,
            &format!("INSERT INTO batch_growth (id,payload) VALUES {rows}"),
        );
    }
    let gen_before = crate::storage::EmbeddedRdbArtifact::open(&path)
        .expect("before")
        .selected_superblock
        .generation;
    exec(&rt, "UPDATE batch_growth SET payload = 'committed'");
    let gen_after = crate::storage::EmbeddedRdbArtifact::open(&path)
        .expect("after")
        .selected_superblock
        .generation;
    let pubs = gen_after - gen_before;
    assert!(
        (2..=4).contains(&pubs),
        "expected 2..=4 publications, got {pubs}"
    );
    std::process::exit(0);
}

#[test]
fn bulk_update_wal_batches_and_recovers_every_key_after_process_exit() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("batch-growth.rdb");
    run_wal_child(
        "runtime::mutation_memory_tests::bulk_update_wal_child",
        "REDDB_BULK_UPDATE_WAL_TEST_PATH",
        &path,
    );
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
        .expect("reopen after process loss");
    let records = exec(&rt, "SELECT id,payload FROM batch_growth ORDER BY id")
        .result
        .records;
    assert_eq!(records.len(), 2050);
    for (id, record) in records.iter().enumerate() {
        assert_eq!(
            record.get("id"),
            Some(&Value::Integer(i64::try_from(id).expect("small")))
        );
        assert_eq!(
            record.get("payload"),
            Some(&Value::text("committed")),
            "id={id}"
        );
    }
}

#[test]
fn recovered_named_rows_share_declared_schema_before_serving_queries() {
    let dir = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(dir.path().join("recovery-memory.rdb"))
        .with_memory_budget(32 * 1024 * 1024);
    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("create");
        exec(&rt, "CREATE TABLE recovery_memory (id INTEGER PRIMARY KEY, payload TEXT, dimension INTEGER)");
        for id in 0..128 {
            exec(
                &rt,
                &format!(
                    "INSERT INTO recovery_memory (id,payload,dimension) VALUES ({id},'kept',{id})"
                ),
            );
        }
    }
    for _ in 0..3 {
        let rt = RedDBRuntime::with_options(options.clone()).expect("reopen");
        assert_all_rows_compact(
            &rt.inner
                .db
                .snapshot()
                .store()
                .get_collection("recovery_memory")
                .expect("coll"),
            128,
        );
        let rows = exec(
            &rt,
            "SELECT id,dimension FROM recovery_memory WHERE dimension >= 120 ORDER BY id",
        )
        .result
        .records;
        assert_eq!(rows.len(), 8);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.get("id"), Some(&Value::Integer(120 + i as i64)));
            assert_eq!(row.get("dimension"), row.get("id"));
        }
    }
}

#[test]
fn paged_recovery_compacts_named_rows_before_runtime_initialization() {
    let dir = tempfile::tempdir().expect("directory");
    let options = serverless_opts(&dir.path().join("early-recovery-memory.rdb"));
    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("create");
        exec(
            &rt,
            "CREATE TABLE early_recovery_memory (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        for id in 0..128 {
            exec(
                &rt,
                &format!("INSERT INTO early_recovery_memory (id,payload) VALUES ({id},'kept')"),
            );
        }
    }
    let db = crate::storage::RedDB::open_with_options(&options).expect("cold storage open");
    assert_all_rows_compact(
        &db.store()
            .get_collection("early_recovery_memory")
            .expect("coll"),
        128,
    );
}

#[test]
fn paged_recovery_keeps_bootstrap_and_declared_schema_metadata_readable() {
    let dir = tempfile::tempdir().expect("directory");
    let options = serverless_opts(&dir.path().join("bootstrap-recovery-memory.rdb"));
    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("create");
        assert_eq!(
            rt.inner.db.snapshot().store().set_config_tree(
                "system.bootstrap",
                &crate::serde_json::json!({"completed": true, "preset": "production"})
            ),
            2
        );
        exec(
            &rt,
            "CREATE TABLE bootstrap_recovery (id INTEGER, payload TEXT)",
        );
    }
    for _ in 0..3 {
        {
            let db = crate::storage::RedDB::open_with_options(&options).expect("cold storage open");
            assert_eq!(
                db.store()
                    .get_config(crate::service_cli::BOOTSTRAP_COMPLETED_KEY),
                Some(Value::Boolean(true))
            );
        }
        let rt = RedDBRuntime::with_options(options.clone()).expect("runtime reopen");
        assert_eq!(
            rt.inner
                .db
                .snapshot()
                .store()
                .get_config(crate::service_cli::BOOTSTRAP_PRESET_KEY),
            Some(Value::text("production"))
        );
        let mgr = rt
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("bootstrap_recovery")
            .expect("table");
        assert_eq!(
            mgr.column_schema()
                .expect("rehydrated declared columns")
                .len(),
            2
        );
    }
}

#[test]
fn metadata_publication_memory_does_not_copy_large_unrelated_payloads() {
    let observe = |payload_bytes| {
        let dir = tempfile::tempdir().expect("directory");
        let rt = RedDBRuntime::with_options(serverless_opts(&dir.path().join("ddl-memory.rdb")))
            .expect("runtime");
        exec(&rt, "CREATE TABLE source (id INTEGER, payload BLOB)");
        let mgr = rt
            .db()
            .store()
            .get_collection("source")
            .expect("source manager");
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
            mgr.insert(entity).expect("source row");
        }
        rt.checkpoint()
            .expect("publish source before unrelated DDL");
        let (result, allocs) = crate::storage::no_malloc_hot_paths::measure_allocations(|| {
            rt.execute_query("CREATE TABLE unrelated_empty (id INTEGER)")
        });
        result.expect("DDL succeeds");
        assert_eq!(mgr.count(), 32);
        assert_eq!(
            mgr.get(EntityId::new(1001))
                .expect("survives")
                .data
                .as_row()
                .expect("row")
                .get_field("payload"),
            Some(&Value::Blob(vec![255; payload_bytes]))
        );
        allocs
    };
    let baseline = observe(0);
    let measured = observe(64 * 1024);
    eprintln!(
        "DDL allocation bytes: {} -> {}",
        baseline.allocated_bytes, measured.allocated_bytes
    );
    assert!(
        measured.allocated_bytes <= baseline.allocated_bytes + 1024 * 1024,
        "{baseline:?} -> {measured:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn reopened_catalog_ddl_does_not_rewrite_unrelated_collection_pages() {
    use std::os::unix::fs::MetadataExt;
    fn space(path: &Path) -> (u64, u64) {
        let m = std::fs::metadata(path).expect("database metadata");
        (m.len(), m.blocks() * 512)
    }
    const COLLECTIONS: u64 = 24;
    const ROWS_PER_COLLECTION: u64 = 512;
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("ddl-reopen.rdb");
    let make_opts = |p: &Path| {
        RedDBOptions::persistent(p)
            .with_bounded_disk_residency(true)
            .with_memory_budget(64 * 1024 * 1024)
    };
    {
        let rt = RedDBRuntime::with_options(make_opts(&path)).expect("seed runtime");
        for ci in 0..COLLECTIONS {
            let coll = format!("existing_{ci}");
            exec(
                &rt,
                &format!("CREATE TABLE {coll} (id INTEGER, bucket INTEGER, payload BLOB)"),
            );
            let mgr = rt
                .db()
                .store()
                .get_collection(&coll)
                .expect("source manager");
            let rows = (0..ROWS_PER_COLLECTION)
                .map(|row| {
                    let id = ci * 1_000 + row + 1;
                    let mut e =
                        UnifiedEntity::table_row(EntityId::new(id), coll.as_str(), row + 1, vec![]);
                    let mut payload = varied_payload(1024).into_bytes();
                    payload[..8].copy_from_slice(&id.to_le_bytes());
                    e.data = EntityData::Row(RowData::with_names(
                        vec![
                            Value::Integer(id as i64),
                            Value::Integer((row % 32) as i64),
                            Value::Blob(payload),
                        ],
                        vec!["id".into(), "bucket".into(), "payload".into()],
                    ));
                    e
                })
                .collect();
            mgr.bulk_insert(rows).expect("source rows");
            exec(
                &rt,
                &format!("CREATE INDEX idx_{ci}_id ON {coll} (id) USING BTREE"),
            );
            exec(
                &rt,
                &format!("CREATE INDEX idx_{ci}_bucket ON {coll} (bucket) USING BTREE"),
            );
        }
        rt.checkpoint().expect("publish source generations");
    }
    let compact_dir = dir.path().join("compact");
    let report = crate::storage::compact::compact_paged(&path, &compact_dir)
        .expect("offline physical rewrite");
    let compacted_path = compact_dir.join("ddl-reopen.rdb");
    eprintln!(
        "compacted DDL fixture: {} -> {} bytes, records={}, trees={}",
        report.source_bytes, report.destination_bytes, report.records, report.trees
    );
    let before_open = space(&compacted_path);
    let rt =
        RedDBRuntime::with_options(make_opts(&compacted_path)).expect("reopen compacted runtime");
    let after_open = space(&compacted_path);
    eprintln!("cold open space: {before_open:?} -> {after_open:?}");
    assert!(
        after_open.1.saturating_sub(before_open.1) <= 1024 * 1024,
        "before={before_open:?} after={after_open:?}"
    );
    let before = space(&compacted_path);
    exec(&rt, "CREATE TABLE IF NOT EXISTS database_engine_rollout_claims (id TEXT, database_id TEXT, environment TEXT, operation_id TEXT, acquired_at TEXT)");
    rt.checkpoint().expect("publish small unrelated DDL");
    let after = space(&compacted_path);
    eprintln!("reopened DDL space: {before:?} -> {after:?}");
    assert!(
        after.1.saturating_sub(before.1) <= 1024 * 1024,
        "before={before:?} after={after:?}"
    );
    for ci in 0..COLLECTIONS {
        assert_eq!(
            rt.db()
                .store()
                .get_collection(&format!("existing_{ci}"))
                .expect("survives")
                .count(),
            ROWS_PER_COLLECTION as usize
        );
    }
}

#[test]
fn native_artifact_budget_deferral_is_visible_recoverable_and_reversible() {
    let dir = tempfile::tempdir().expect("directory");
    let options = serverless_opts(&dir.path().join("artifact-budget.rdb"))
        .with_capability(crate::api::Capability::FullText);
    let payload = "alpha beta ".repeat(1024);
    let state = |rt: &RedDBRuntime| {
        rt.db()
            .physical_metadata()
            .expect("metadata")
            .indexes
            .iter()
            .find(|i| {
                i.collection.as_deref() == Some("artifact_budget")
                    && i.artifact_kind.as_deref() == Some("text.fulltext")
            })
            .expect("fulltext index state")
            .build_state
            .clone()
    };
    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("runtime");
        exec(&rt, "CREATE DOCUMENT artifact_budget");
        let mgr = rt
            .db()
            .store()
            .get_collection("artifact_budget")
            .expect("manager");
        for id in 0..32 {
            let mut e =
                UnifiedEntity::table_row(EntityId::new(1000 + id), "artifact_budget", id, vec![]);
            e.data = EntityData::Row(RowData::with_names(
                vec![
                    Value::Integer(id as i64),
                    Value::text(payload.as_str()),
                    Value::Json(br#"{"legacy":true}"#.to_vec()),
                ],
                vec!["id".into(), "payload".into(), "body".into()],
            ));
            mgr.insert(e).expect("legacy source row");
        }
        rt.checkpoint().expect("bounded publication");
        assert_eq!(state(&rt), "deferred-memory-budget");
    }
    let rt = RedDBRuntime::with_options(options).expect("cold reopen");
    assert_eq!(state(&rt), "deferred-memory-budget");
    let records = exec(&rt, "SELECT id,payload FROM artifact_budget ORDER BY id")
        .result
        .records;
    assert_eq!(records.len(), 32);
    assert!(records
        .iter()
        .all(|r| r.get("payload") == Some(&Value::text(payload.as_str()))));
    exec(&rt, "DELETE FROM artifact_budget WHERE id >= 1");
    exec(&rt, "VACUUM artifact_budget");
    rt.checkpoint().expect("publish smaller artifact");
    assert_ne!(state(&rt), "deferred-memory-budget");
    let store = rt.db().store();
    let header = store.physical_file_header().expect("header");
    assert!(store
        .read_native_vector_artifact_blob(
            header.vector_artifact_page,
            "artifact_budget",
            Some("text.fulltext")
        )
        .expect("artifact read")
        .is_some());
}

#[test]
fn native_kv_reads_recovered_shapes_without_copying_unrelated_payloads() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    exec(&rt, "CREATE KV recovered_keys");
    let mgr = rt
        .db()
        .store()
        .get_collection("recovered_keys")
        .expect("manager");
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
        mgr.restore_snapshot_entity(row)
            .expect("recover named record");
    }
    let (value, allocs) = crate::storage::no_malloc_hot_paths::measure_allocations(|| {
        rt.db().get_kv("recovered_keys", "wanted")
    });
    assert_eq!(value, Some((Value::text("kept"), EntityId::new(1000))));
    assert!(
        allocs.allocated_bytes < 65536,
        "native KV get copied unrelated values: {allocs:?}"
    );
}

#[test]
fn dynamic_recovery_shape_preserves_compiled_filters_and_projections() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    exec(&rt, "CREATE TABLE dynamic_recovery (id INTEGER)");
    let mgr = rt
        .inner
        .db
        .snapshot()
        .store()
        .get_collection("dynamic_recovery")
        .expect("manager");
    let mut entity = UnifiedEntity::table_row(EntityId::new(1000), "dynamic_recovery", 1, vec![]);
    entity.data = EntityData::Row(RowData {
        columns: vec![],
        named: Some(Box::new(std::collections::HashMap::from([
            ("a_dimension".into(), Value::Integer(999)),
            ("id".into(), Value::Integer(7)),
            ("z_payload".into(), Value::Integer(42)),
        ]))),
        schema: None,
    });
    mgr.restore_snapshot_entity(entity)
        .expect("recover dynamic row");
    let records = exec(
        &rt,
        "SELECT id,z_payload FROM dynamic_recovery WHERE id = 7",
    )
    .result
    .records;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].get("id"), Some(&Value::Integer(7)));
    assert_eq!(records[0].get("z_payload"), Some(&Value::Integer(42)));
}

#[test]
fn mutation_memory_event_outbox_rejects_growth_before_publishing_a_message() {
    let rt = budget_rt(4 * 1024 * 1024);
    exec(&rt, "CREATE QUEUE admitted_events");
    let payload = varied_payload(256 * 1024);
    let queue = rt
        .db()
        .store()
        .get_collection("admitted_events")
        .expect("event collection");
    let (mut admitted, mut denied) = (0, None);
    for _ in 0..64 {
        let before = queue.count();
        match rt.enqueue_event_payload("admitted_events", Value::text(payload.clone())) {
            Ok(_) => admitted += 1,
            Err(err) => {
                assert_eq!(queue.count(), before, "denied enqueue published");
                denied = Some(err);
                break;
            }
        }
    }
    assert!(admitted > 0);
    assert!(denied
        .expect("budget enforced")
        .to_string()
        .contains("over budget"));
    assert_eq!(queue.count(), admitted);
    let res = rt.inner.memory_reservations.lock();
    assert_eq!(
        res.reserved_bytes, res.completed_bytes,
        "admission failure leaked a credit"
    );
}

#[test]
fn mutation_memory_queue_push_rejects_growth_before_message_or_metadata_publication() {
    for metadata_suffix in ["", " KEY 'ordering'", " DELAY 5s"] {
        let rt = budget_rt(4 * 1024 * 1024);
        exec(&rt, "CREATE QUEUE admitted_push");
        let queue = rt
            .db()
            .store()
            .get_collection("admitted_push")
            .expect("queue collection");
        let payload = varied_payload(256 * 1024);
        let (mut admitted, mut denied) = (0, None);
        for attempt in 0..64 {
            let meta = rt
                .db()
                .store()
                .get_collection(super::impl_queue::QUEUE_META_COLLECTION)
                .expect("queue metadata");
            let meta_before = meta.count();
            let suffix = if !metadata_suffix.is_empty() {
                format!("{metadata_suffix} DEDUP 'attempt_{attempt}'")
            } else {
                String::new()
            };
            match rt.execute_query(&format!("QUEUE PUSH admitted_push '{payload}'{suffix}")) {
                Ok(_) => admitted += 1,
                Err(err) => {
                    assert_eq!(queue.count(), admitted, "denied push inserted a message");
                    assert_eq!(meta.count(), meta_before, "denied push inserted metadata");
                    denied = Some(err);
                    break;
                }
            }
        }
        assert!(admitted > 0, "{metadata_suffix}: {denied:?}");
        assert!(denied
            .expect("QUEUE PUSH budget")
            .to_string()
            .contains("over budget"));
        let res = rt.inner.memory_reservations.lock();
        assert_eq!(res.reserved_bytes, res.completed_bytes);
    }
}
