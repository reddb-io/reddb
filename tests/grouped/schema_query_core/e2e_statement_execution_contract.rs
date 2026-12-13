//! Public contract coverage for statement execution context and DML
//! routing. These tests intentionally drive `execute_query` and the
//! application use case surface instead of private frame modules.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use reddb::application::ExecuteQueryInput;
use reddb::auth::Role;
use reddb::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{self, exec, in_memory_runtime as runtime};

fn persistent(path: &support::TempDbFile) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("persistent runtime")
}

fn wait_for_blob_insertions(rt: &RedDBRuntime, before: u64, added: u64, message: &str) {
    let expected = before + added;
    let deadline = Instant::now() + Duration::from_secs(5);
    while rt.result_blob_cache().stats().insertions() < expected && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        rt.result_blob_cache().stats().insertions(),
        expected,
        "{message}"
    );
}

fn row_count(rt: &RedDBRuntime, sql: &str) -> usize {
    exec(rt, sql).result.records.len()
}

fn selected_ids(rt: &RedDBRuntime, sql: &str) -> Vec<i64> {
    exec(rt, sql)
        .result
        .records
        .iter()
        .map(|rec| {
            match rec
                .get("id")
                .or_else(|| rec.get("docs.id"))
                .or_else(|| rec.get("items.id"))
                .or_else(|| rec.get("c0"))
            {
                Some(Value::Integer(id)) => *id,
                other => panic!("expected integer id, got {other:?} in {rec:?}"),
            }
        })
        .collect()
}

fn selected_text(rt: &RedDBRuntime, sql: &str) -> String {
    let rec = exec(rt, sql)
        .result
        .records
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("{sql}: expected row"));
    for key in [
        "c0",
        "tenant",
        "CURRENT_TENANT",
        "CURRENT_TENANT()",
        "CURRENT_USER",
        "CURRENT_USER()",
    ] {
        if let Some(Value::Text(t)) = rec.get(key) {
            return t.to_string();
        }
    }
    panic!("expected text scalar in {rec:?}");
}

fn text_values(rt: &RedDBRuntime, sql: &str, col: &str) -> Vec<String> {
    exec(rt, sql)
        .result
        .records
        .iter()
        .map(|rec| match rec.get(col) {
            Some(Value::Text(t)) => t.to_string(),
            other => panic!("expected text col {col}, got {other:?} in {rec:?}"),
        })
        .collect()
}

fn uint_value(rt: &RedDBRuntime, sql: &str, col: &str) -> u64 {
    let rec = exec(rt, sql)
        .result
        .records
        .into_iter()
        .next()
        .expect("row");
    match rec.get(col) {
        Some(Value::UnsignedInteger(v)) => *v,
        Some(Value::Integer(v)) if *v >= 0 => *v as u64,
        other => panic!("expected uint col {col}, got {other:?}"),
    }
}

fn bool_value(rt: &RedDBRuntime, sql: &str, col: &str) -> bool {
    let rec = exec(rt, sql)
        .result
        .records
        .into_iter()
        .next()
        .expect("row");
    match rec.get(col) {
        Some(Value::Boolean(v)) => *v,
        other => panic!("expected bool col {col}, got {other:?}"),
    }
}

fn seed_target_scan_fixture(rt: &RedDBRuntime) {
    exec(rt, "CREATE TABLE items (id INT, score INT, touched INT)");
    for id in 0..5 {
        exec(
            rt,
            &format!(
                "INSERT INTO items (id, score, touched) VALUES ({id}, {}, 0)",
                id * 10
            ),
        );
    }
    exec(rt, "CREATE INDEX idx_items_id ON items (id) USING HASH");
}

fn assert_update_and_delete_target_same_rows(predicate: &str, expected_ids: &[i64]) {
    let (update_rt, delete_rt) = (runtime(), runtime());
    seed_target_scan_fixture(&update_rt);
    seed_target_scan_fixture(&delete_rt);
    let updated = exec(
        &update_rt,
        &format!("UPDATE items SET touched = 1 WHERE {predicate}"),
    );
    let deleted = exec(&delete_rt, &format!("DELETE FROM items WHERE {predicate}"));
    assert_eq!(updated.affected_rows, expected_ids.len() as u64);
    assert_eq!(deleted.affected_rows, expected_ids.len() as u64);
    assert_eq!(
        selected_ids(
            &update_rt,
            "SELECT id FROM items WHERE touched = 1 ORDER BY id"
        ),
        expected_ids
    );
    assert_eq!(
        selected_ids(&delete_rt, "SELECT id FROM items ORDER BY id"),
        (0..5)
            .filter(|id| !expected_ids.contains(id))
            .collect::<Vec<_>>()
    );
}

#[test]
fn table_command_matrix_executes_ddl_dml_index_alter_truncate_and_drop() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE TABLE table_matrix (id INT, status TEXT, score INT)",
    );
    exec(&rt, "INSERT INTO table_matrix (id, status, score) VALUES (1, 'new', 10), (2, 'new', 20), (3, 'stale', 30)");
    assert_eq!(
        selected_ids(
            &rt,
            "SELECT id FROM table_matrix WHERE status = 'new' ORDER BY id"
        ),
        vec![1, 2]
    );

    exec(
        &rt,
        "CREATE INDEX idx_table_matrix_status ON table_matrix (status) USING HASH",
    );
    assert_eq!(
        uint_value(
            &rt,
            "SHOW INDEXES ON table_matrix WHERE name = 'idx_table_matrix_status'",
            "entries_indexed"
        ),
        3
    );
    let ops = text_values(
        &rt,
        "EXPLAIN SELECT id FROM table_matrix WHERE status = 'new'",
        "op",
    );
    assert!(
        ops.iter().any(|op| op == "index_seek"),
        "expected index_seek, got {ops:?}"
    );

    exec(
        &rt,
        "UPDATE table_matrix SET status = 'done', score = 25 WHERE id = 2",
    );
    assert_eq!(
        selected_ids(
            &rt,
            "SELECT id FROM table_matrix WHERE status = 'done' ORDER BY id"
        ),
        vec![2]
    );
    exec(&rt, "DELETE FROM table_matrix WHERE status = 'stale'");
    assert_eq!(
        selected_ids(&rt, "SELECT id FROM table_matrix ORDER BY id"),
        vec![1, 2]
    );

    let columns = || {
        text_values(
            &rt,
            "SELECT name FROM red.columns WHERE collection = 'table_matrix' ORDER BY name",
            "name",
        )
    };
    exec(&rt, "ALTER TABLE table_matrix ADD COLUMN urgency INT");
    assert!(columns().contains(&"urgency".to_string()));
    exec(
        &rt,
        "ALTER TABLE table_matrix RENAME COLUMN urgency TO rank",
    );
    let renamed = columns();
    assert!(renamed.contains(&"rank".to_string()) && !renamed.contains(&"urgency".to_string()));
    exec(&rt, "ALTER TABLE table_matrix DROP COLUMN rank");
    assert!(!columns().contains(&"rank".to_string()));

    exec(&rt, "DROP INDEX idx_table_matrix_status ON table_matrix");
    assert!(!text_values(&rt, "SHOW INDEXES ON table_matrix", "name")
        .contains(&"idx_table_matrix_status".to_string()));
    exec(&rt, "TRUNCATE TABLE table_matrix");
    assert_eq!(
        selected_ids(&rt, "SELECT id FROM table_matrix ORDER BY id"),
        Vec::<i64>::new()
    );
    exec(&rt, "DROP TABLE table_matrix");
    assert_eq!(
        row_count(
            &rt,
            "SELECT name FROM red.collections WHERE name = 'table_matrix'"
        ),
        0
    );
}

#[test]
fn graph_command_matrix_executes_core_runtime_surface() {
    let rt = runtime();
    exec(&rt, "CREATE GRAPH graph_matrix");
    assert_eq!(
        row_count(
            &rt,
            "SELECT name FROM red.graphs WHERE name = 'graph_matrix'"
        ),
        1
    );
    for sql in [
        "INSERT INTO graph_matrix NODE (label, node_type, name) VALUES ('alpha', 'Service', 'Alpha')",
        "INSERT INTO graph_matrix NODE (label, node_type, name) VALUES ('beta', 'Service', 'Beta')",
        "INSERT INTO graph_matrix NODE (label, node_type, name) VALUES ('gamma', 'Database', 'Gamma')",
        "INSERT INTO graph_matrix EDGE (label, from_rid, to_rid, weight) VALUES ('CONNECTS', 'alpha', 'beta', 1.0)",
        "INSERT INTO graph_matrix EDGE (label, from_rid, to_rid, weight) VALUES ('CONNECTS', 'beta', 'gamma', 1.0)",
    ] {
        exec(&rt, sql);
    }

    assert_eq!(
        text_values(
            &rt,
            "MATCH (a)-[r:CONNECTS]->(b) WHERE a.label = 'alpha' RETURN a.name, b.name, r.label",
            "b.name"
        ),
        vec!["Beta".to_string()]
    );
    assert_eq!(
        text_values(&rt, "GRAPH PROPERTIES 'alpha'", "label"),
        vec!["alpha".to_string()]
    );
    assert!(text_values(
        &rt,
        "GRAPH NEIGHBORHOOD 'alpha' DEPTH 2 EDGES IN ('CONNECTS')",
        "label"
    )
    .contains(&"gamma".to_string()));
    assert!(text_values(&rt, "GRAPH TRAVERSE FROM 'alpha' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 2 EDGES IN ('CONNECTS')", "label").contains(&"gamma".to_string()));
    assert!(bool_value(
        &rt,
        "GRAPH SHORTEST_PATH FROM 'alpha' TO 'gamma' ALGORITHM dijkstra",
        "path_found"
    ));
    assert_eq!(
        row_count(&rt, "GRAPH CENTRALITY ALGORITHM degree LIMIT 3"),
        3
    );
    for sql in [
        "GRAPH COMMUNITY ALGORITHM label_propagation LIMIT 5",
        "GRAPH COMPONENTS MODE connected LIMIT 5",
        "GRAPH CLUSTERING",
        "GRAPH TOPOLOGICAL_SORT",
    ] {
        assert!(row_count(&rt, sql) >= 1, "{sql}");
    }
    exec(&rt, "INSERT INTO graph_matrix EDGE (label, from_rid, to_rid, weight) VALUES ('CONNECTS', 'gamma', 'alpha', 1.0)");
    assert!(row_count(&rt, "GRAPH CYCLES MAX_LENGTH 4") >= 1);
    exec(&rt, "DROP GRAPH graph_matrix");
    assert_eq!(
        row_count(
            &rt,
            "SELECT name FROM red.graphs WHERE name = 'graph_matrix'"
        ),
        0
    );
}

#[test]
fn read_statement_context_observes_tenant_config_auth_and_policy_state() {
    clear_current_tenant();
    clear_current_auth_identity();
    let rt = runtime();
    exec(&rt, "CREATE TABLE docs (id INT, tenant_id TEXT, body TEXT)");
    exec(&rt, "INSERT INTO docs (id, tenant_id, body) VALUES (1, 'acme', 'a'), (2, 'acme', 'b'), (3, 'globex', 'g')");
    exec(&rt, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY");

    assert_eq!(row_count(&rt, "SELECT * FROM docs"), 0);
    assert_eq!(row_count(&rt, "WITHIN TENANT 'acme' SELECT * FROM docs"), 0);

    exec(
        &rt,
        "CREATE POLICY scoped_read ON docs FOR SELECT USING (tenant_id = CURRENT_TENANT())",
    );
    assert_eq!(row_count(&rt, "WITHIN TENANT 'acme' SELECT * FROM docs"), 2);
    assert_eq!(
        row_count(&rt, "WITHIN TENANT 'globex' SELECT * FROM docs"),
        1
    );
    assert_eq!(row_count(&rt, "WITHIN TENANT 'acme' SELECT id FROM docs WHERE id = 1 UNION ALL SELECT id FROM docs WHERE id >= 2"), 2);

    set_current_auth_identity("reader".to_string(), Role::Read);
    assert!(rt.execute_query("SELECT 1").is_ok());
    let err = rt
        .execute_query("INSERT INTO docs (id, tenant_id, body) VALUES (4, 'acme', 'x')")
        .expect_err("Role::Read must not INSERT");
    clear_current_auth_identity();
    assert!(
        err.to_string().contains("permission denied") && err.to_string().contains("Write"),
        "{err:?}"
    );
}

#[test]
fn show_config_as_json_reconstructs_config_subtree() {
    let rt = runtime();
    exec(
        &rt,
        "SET CONFIG runtime.result_cache.capacity_entries = 128",
    );
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = true");
    let res = exec(&rt, "SHOW CONFIG runtime.result_cache AS JSON");
    assert_eq!(res.result.columns, vec!["key", "value"]);
    let rec = res.result.records.first().expect("config json row");
    assert!(matches!(rec.get("key"), Some(Value::Text(k)) if k.as_ref() == "runtime.result_cache"));
    let Some(Value::Json(bytes)) = rec.get("value") else {
        panic!("expected JSON, got {rec:?}")
    };
    let json: reddb::json::Value = reddb::json::from_slice(bytes).expect("valid config json");
    assert_eq!(json["capacity_entries"].as_u64(), Some(128));
    assert_eq!(json["enabled"].as_bool(), Some(true));
}

#[test]
fn blob_result_cache_rehydrates_after_restart_with_tenant_and_auth_isolation() {
    clear_current_tenant();
    clear_current_auth_identity();
    let path = support::temp_db_file("result-cache-warm-restart");
    {
        let rt = persistent(&path);
        let before = rt.result_blob_cache().stats().insertions();
        set_current_auth_identity("alice".to_string(), Role::Read);
        set_current_tenant("acme".to_string());
        assert_eq!(selected_text(&rt, "SELECT CURRENT_TENANT()"), "acme");
        set_current_tenant("globex".to_string());
        assert_eq!(selected_text(&rt, "SELECT CURRENT_TENANT()"), "globex");
        clear_current_tenant();
        assert_eq!(selected_text(&rt, "SELECT CURRENT_USER()"), "alice");
        clear_current_auth_identity();
        wait_for_blob_insertions(&rt, before, 3, "isolated scalar results should reach L2");
        rt.checkpoint().expect("checkpoint");
    }
    {
        let rt = persistent(&path);
        set_current_auth_identity("alice".to_string(), Role::Read);
        set_current_tenant("acme".to_string());
        assert_eq!(selected_text(&rt, "SELECT CURRENT_TENANT()"), "acme");
        set_current_tenant("globex".to_string());
        assert_eq!(selected_text(&rt, "SELECT CURRENT_TENANT()"), "globex");
        clear_current_tenant();
        set_current_auth_identity("bob".to_string(), Role::Read);
        assert_eq!(selected_text(&rt, "SELECT CURRENT_USER()"), "bob");
        set_current_auth_identity("alice".to_string(), Role::Read);
        assert_eq!(selected_text(&rt, "SELECT CURRENT_USER()"), "alice");

        let stats = rt.stats().result_blob_cache;
        assert_eq!(
            stats.hits(),
            3,
            "alice entries should be served from durable L2"
        );
        assert_eq!(
            stats.misses(),
            1,
            "bob must not reuse alice's result-cache entry"
        );
    }
    clear_current_tenant();
    clear_current_auth_identity();
}

#[test]
fn blob_result_cache_write_after_restart_invalidates_unrehydrated_l2_entries() {
    clear_current_tenant();
    clear_current_auth_identity();
    let path = support::temp_db_file("result-cache-restart-invalidation");
    {
        let rt = persistent(&path);
        exec(&rt, "CREATE TABLE items (id INT)");
        exec(&rt, "INSERT INTO items (id) VALUES (1)");
        let before = rt.result_blob_cache().stats().insertions();
        assert_eq!(
            selected_ids(&rt, "SELECT id FROM items ORDER BY id"),
            vec![1]
        );
        wait_for_blob_insertions(
            &rt,
            before,
            1,
            "table result should reach L2 before restart",
        );
        rt.checkpoint().expect("checkpoint");
    }
    {
        let rt = persistent(&path);
        exec(&rt, "INSERT INTO items (id) VALUES (2)");
        assert_eq!(
            selected_ids(&rt, "SELECT id FROM items ORDER BY id"),
            vec![1, 2]
        );
        assert_eq!(rt.stats().result_blob_cache.hits(), 0);
    }
}

#[test]
fn blob_result_cache_recovers_table_result_after_restart() {
    let path = support::temp_db_file("result-cache-table-rehydrate");
    let query = "SELECT id FROM items ORDER BY id";
    let expected = {
        let rt = persistent(&path);
        exec(&rt, "CREATE TABLE items (id INT)");
        exec(&rt, "INSERT INTO items (id) VALUES (1)");
        let before = rt.result_blob_cache().stats().insertions();
        assert_eq!(selected_ids(&rt, query), vec![1]);
        let fields: BTreeMap<_, _> = exec(&rt, query).result.records[0]
            .iter_fields()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        wait_for_blob_insertions(&rt, before, 1, "table result should reach L2");
        rt.checkpoint().expect("checkpoint");
        fields
    };
    let rt = persistent(&path);
    let before = rt.result_cache_metrics();
    let fields: BTreeMap<_, _> = exec(&rt, query).result.records[0]
        .iter_fields()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    assert_eq!(fields, expected);
    let after = rt.result_cache_metrics();
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 0));
}

#[test]
fn blob_result_cache_recovers_join_result_after_restart() {
    let path = support::temp_db_file("result-cache-join-rehydrate");
    let query = "SELECT a.id AS id FROM items a JOIN items b ON a.id = b.id";
    {
        let rt = persistent(&path);
        exec(&rt, "CREATE TABLE items (id INT)");
        exec(&rt, "INSERT INTO items (id) VALUES (1)");
        let insertions = rt.result_blob_cache().stats().insertions();
        assert_eq!(selected_ids(&rt, query), vec![1]);
        let before = rt.result_cache_metrics();
        assert_eq!(selected_ids(&rt, query), vec![1]);
        assert_eq!(rt.result_cache_metrics().0 - before.0, 1);
        wait_for_blob_insertions(&rt, insertions, 1, "join result should reach L2");
        rt.checkpoint().expect("checkpoint");
    }
    let rt = persistent(&path);
    let before = rt.result_cache_metrics();
    assert_eq!(selected_ids(&rt, query), vec![1]);
    assert_eq!(rt.result_cache_metrics().0 - before.0, 1);
}

#[test]
fn blob_cache_recovers_new_entry_after_namespace_flush() {
    use reddb::storage::cache::{BlobCachePolicy, BlobCachePut, L1Admission};
    let path = support::temp_db_file("blob-cache-flush-rehydrate");
    {
        let rt = persistent(&path);
        let cache = rt.result_blob_cache();
        let put = || {
            BlobCachePut::new(b"new value".to_vec())
                .with_policy(BlobCachePolicy::default().l1_admission(L1Admission::Never))
        };
        cache.put("ns", "old", put()).expect("old");
        cache.put("ns", "key", put()).expect("initial");
        assert!(cache.invalidate_namespace("ns"));
        cache.put("ns", "key", put()).expect("replacement");
        assert_eq!(
            cache.get("ns", "key").expect("before restart").value(),
            b"new value"
        );
        assert!(cache.get("ns", "old").is_none());
        rt.checkpoint().expect("checkpoint");
    }
    let rt = persistent(&path);
    assert_eq!(
        rt.result_blob_cache()
            .get("ns", "key")
            .expect("after restart")
            .value(),
        b"new value"
    );
    assert!(rt.result_blob_cache().get("ns", "old").is_none());
}

#[test]
fn blob_cache_standalone_l2_recovers_after_namespace_flush() {
    use reddb::storage::cache::{BlobCache, BlobCacheConfig, BlobCachePut};
    let path = support::temp_db_file("blob-cache-standalone-flush");
    let open = || {
        BlobCache::open_with_l2(BlobCacheConfig::default().with_l2_path(path.path()))
            .expect("standalone cache")
    };
    {
        let cache = open();
        cache
            .put("ns", "old", BlobCachePut::new(b"old".to_vec()))
            .expect("old");
        assert!(cache.invalidate_namespace("ns"));
        cache
            .put("ns", "new", BlobCachePut::new(b"new".to_vec()))
            .expect("new");
    }
    let cache = open();
    assert!(cache.get("ns", "old").is_none());
    assert_eq!(
        cache.get("ns", "new").expect("after restart").value(),
        b"new"
    );
}

#[test]
fn range_cache_survives_disjoint_updates_and_reloads_on_row_entry() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("range-cache.rdb"))
            .with_durability_mode(reddb::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0)
            .with_bounded_disk_residency(true)
            .with_memory_budget(1 << 30),
    )
    .expect("file-backed runtime");
    for sql in [
        "CREATE TABLE range_orders (id INTEGER PRIMARY KEY, store_id INTEGER, amount INTEGER)",
        "CREATE INDEX range_orders_store ON range_orders (store_id) USING BTREE",
        "INSERT INTO range_orders (id, store_id, amount) VALUES (1, 10, 100), (2, 20, 200)",
    ] {
        exec(&rt, sql);
    }
    rt.checkpoint().expect("checkpoint");
    let (low, empty) = (
        "SELECT id, amount FROM range_orders WHERE store_id < 15 ORDER BY id",
        "SELECT id FROM range_orders WHERE store_id = 30",
    );
    assert_eq!(row_count(&rt, low), 1);
    assert_eq!(row_count(&rt, empty), 0);
    let warm_hits = rt.result_cache_metrics().0;
    assert_eq!((row_count(&rt, low), row_count(&rt, empty)), (1, 0));
    assert_eq!(rt.result_cache_metrics().0 - warm_hits, 2);

    exec(&rt, "UPDATE range_orders SET amount = 250 WHERE id = 2");
    let hits = rt.result_cache_metrics().0;
    assert_eq!((row_count(&rt, low), row_count(&rt, empty)), (1, 0));
    assert_eq!(rt.result_cache_metrics().0 - hits, 2);

    exec(&rt, "UPDATE range_orders SET store_id = 30 WHERE id = 1");
    assert_eq!(row_count(&rt, low), 0);
    assert_eq!(
        exec(&rt, empty).result.records[0].get("id"),
        Some(&Value::Integer(1))
    );

    exec(
        &rt,
        "INSERT INTO range_orders (id, store_id, amount) VALUES (3, 3, 300)",
    );
    assert_eq!(
        exec(&rt, low).result.records[0].get("id"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn blob_result_cache_keeps_unrelated_entries_after_table_write() {
    let rt = runtime();
    for sql in [
        "CREATE TABLE items (id INT)",
        "CREATE TABLE noise (id INT)",
        "INSERT INTO items (id) VALUES (1)",
        "INSERT INTO noise (id) VALUES (1)",
    ] {
        exec(&rt, sql);
    }
    let query = "SELECT id FROM items ORDER BY id";
    let insertions = rt.result_blob_cache().stats().insertions();
    assert_eq!(selected_ids(&rt, query), vec![1]);
    wait_for_blob_insertions(&rt, insertions, 1, "items result should reach L2");
    exec(&rt, "UPDATE noise SET id = 2 WHERE id = 1");
    let before = rt.result_cache_metrics();
    let blob_hits = rt.result_blob_cache().stats().hits();
    assert_eq!(selected_ids(&rt, query), vec![1]);
    let after = rt.result_cache_metrics();
    assert_eq!((after.0 - before.0, after.1 - before.1), (1, 0));
    assert_eq!(rt.result_blob_cache().stats().hits() - blob_hits, 1);
    exec(&rt, "INSERT INTO items (id) VALUES (2)");
    assert_eq!(selected_ids(&rt, query), vec![1, 2]);
}

#[test]
fn blob_result_cache_defers_l2_for_frequently_written_tables() {
    let path = support::temp_db_file("result-cache-changing-table");
    let query = "SELECT id FROM items ORDER BY id";
    {
        let rt = persistent(&path);
        exec(&rt, "CREATE TABLE items (id INT)");
        exec(&rt, "INSERT INTO items (id) VALUES (1)");
        assert_eq!(selected_ids(&rt, query), vec![1]);
        exec(&rt, "INSERT INTO items (id) VALUES (2)");
        let stats = rt.result_blob_cache().stats();
        assert_eq!(selected_ids(&rt, query), vec![1, 2]);
        assert_eq!(
            rt.result_blob_cache().stats().insertions(),
            stats.insertions()
        );
        exec(&rt, "INSERT INTO items (id) VALUES (3)");
        assert_eq!(
            rt.result_blob_cache().stats().namespace_flushes(),
            stats.namespace_flushes()
        );
        assert_eq!(selected_ids(&rt, query), vec![1, 2, 3]);
        rt.checkpoint().expect("checkpoint while volatile");
    }
    let rt = persistent(&path);
    let before = rt.result_cache_metrics();
    assert_eq!(selected_ids(&rt, query), vec![1, 2, 3]);
    assert_eq!(rt.result_cache_metrics().1 - before.1, 1);
}

#[test]
fn blob_result_cache_promotes_volatile_result_after_writes_stop() {
    let path = support::temp_db_file("result-cache-quiet-table");
    let query = "SELECT id FROM items ORDER BY id";
    {
        let rt = persistent(&path);
        exec(&rt, "CREATE TABLE items (id INT)");
        exec(&rt, "INSERT INTO items (id) VALUES (1)");
        assert_eq!(selected_ids(&rt, query), vec![1]);
        exec(&rt, "INSERT INTO items (id) VALUES (2)");
        assert_eq!(selected_ids(&rt, query), vec![1, 2]);
        let before = rt.result_blob_cache().stats().insertions();
        wait_for_blob_insertions(
            &rt,
            before,
            1,
            "background worker should publish after quiet period",
        );
        assert_eq!(selected_ids(&rt, query), vec![1, 2]);
        rt.checkpoint().expect("checkpoint");
    }
    let rt = persistent(&path);
    let before = rt.result_cache_metrics();
    assert_eq!(selected_ids(&rt, query), vec![1, 2]);
    assert_eq!(rt.result_cache_metrics().0 - before.0, 1);
}

#[test]
fn blob_result_cache_promotion_preserves_remaining_ttl() {
    let rt = runtime();
    exec(&rt, "SET CONFIG runtime.result_cache.ttl_seconds = 5");
    exec(&rt, "CREATE TABLE items (id INT)");
    exec(&rt, "INSERT INTO items (id) VALUES (1)");
    let query = "SELECT id FROM items ORDER BY id";
    assert_eq!(selected_ids(&rt, query), vec![1]);
    exec(&rt, "INSERT INTO items (id) VALUES (2)");
    assert_eq!(selected_ids(&rt, query), vec![1, 2]);
    let started = Instant::now();
    let before = rt.result_blob_cache().stats().insertions();
    let deadline = started + Duration::from_secs(4);
    while rt.result_blob_cache().stats().insertions() == before && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(rt.result_blob_cache().stats().insertions(), before + 1);
    std::thread::sleep(Duration::from_millis(5300).saturating_sub(started.elapsed()));
    let before = rt.result_cache_metrics();
    assert_eq!(selected_ids(&rt, query), vec![1, 2]);
    assert_eq!(rt.result_cache_metrics().1 - before.1, 1);
}

#[test]
fn blob_result_cache_invalidates_entries_evicted_from_tracking() {
    let rt = runtime();
    for sql in [
        "SET CONFIG runtime.result_cache.capacity_entries = 1",
        "CREATE TABLE items (id INT)",
        "CREATE TABLE other (id INT)",
        "INSERT INTO items (id) VALUES (1)",
        "INSERT INTO other (id) VALUES (1)",
    ] {
        exec(&rt, sql);
    }
    let query = "SELECT id FROM items ORDER BY id";
    assert_eq!(selected_ids(&rt, query), vec![1]);
    assert_eq!(
        selected_ids(&rt, "SELECT id FROM other ORDER BY id"),
        vec![1]
    );
    exec(&rt, "INSERT INTO items (id) VALUES (2)");
    assert_eq!(selected_ids(&rt, query), vec![1, 2]);
}

#[test]
fn collection_contract_enforces_insert_and_mutation_paths_through_application_api() {
    let rt = runtime();
    let run = |sql: &str| rt.execute(ExecuteQueryInput { query: sql.into() });
    run("CREATE TABLE audit_log (id INT, body TEXT) APPEND ONLY").expect("create");
    assert_eq!(
        run("INSERT INTO audit_log (id, body) VALUES (1, 'created')")
            .expect("insert")
            .affected_rows,
        1
    );
    assert!(run("UPDATE audit_log SET body = 'mutated' WHERE id = 1")
        .expect_err("APPEND ONLY UPDATE")
        .to_string()
        .contains("APPEND ONLY"));
    assert!(run("DELETE FROM audit_log WHERE id = 1")
        .expect_err("APPEND ONLY DELETE")
        .to_string()
        .contains("APPEND ONLY"));
    assert_eq!(
        run("SELECT id FROM audit_log")
            .expect("select")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn update_and_delete_share_observable_target_scan_semantics() {
    assert_update_and_delete_target_same_rows("id = 3", &[3]);
    assert_update_and_delete_target_same_rows("score > 25", &[3, 4]);
}
