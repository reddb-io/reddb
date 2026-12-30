//! Regression suite for multi-predicate secondary index selection, selectivity-first
//! ranking, paged hash intersection, and 3-way nested `AND` execution (Bug #2).
//!
//! Exercises 10,000-row skewed datasets across:
//! - Resident (in-memory) and paged (checkpointed + reopened) tables
//! - BTREE, pure HASH, and mixed PRIMARY KEY (HASH) + BTREE schemas
//! - Both without `ANALYZE` and after `ANALYZE`
//! - Exact result parity against unindexed twin tables
//! - Zero full-table scans (`NoScan`) and tight primary-row fetch counts on paged tables

use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;

use reddb_engine::storage::collection_read::{
    CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
};
use reddb_server::storage::engine::BTree;
use reddb_server::storage::{EntityId, StoreError};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const SKEWED_ROWS: usize = 10_000;
const HOT_THREAD_ROWS: usize = 2_000;

thread_local! {
    static PAGED_POINT_FETCHES: Cell<usize> = const { Cell::new(0) };
}

struct CountingNoScan(Arc<dyn CollectionRead + Send + Sync>);

impl CollectionRead for CountingNoScan {
    fn as_paged_source(&self) -> Option<&dyn std::any::Any> {
        self.0.as_paged_source()
    }

    fn get_record(&self, id: EntityId, limit: usize) -> Result<Option<EncodedRecord>, StoreError> {
        PAGED_POINT_FETCHES.set(PAGED_POINT_FETCHES.get() + 1);
        self.0.get_record(id, limit)
    }

    fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
        Err(StoreError::Serialization(
            "unexpected full table scan on indexed skewed query".into(),
        ))
    }

    fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
        Err(StoreError::Serialization(
            "unexpected full table scan on indexed skewed query".into(),
        ))
    }
}

fn open_runtime(path: &Path, paged: bool) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_memory_budget(128 * 1024 * 1024)
        .with_bounded_disk_residency(paged);
    let runtime = RedDBRuntime::with_options(options).expect("open runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn deny_scan_and_count(runtime: &RedDBRuntime, table: &str) {
    let store = runtime.db().store();
    let manager = store.get_collection(table).expect("collection exists");
    let root = manager.backing_root_page().expect("backing root page");
    let count = manager.backing_count_at_root(root).expect("backing count");
    let inner = manager.backing_source().unwrap_or_else(|| {
        Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().expect("pager")),
            root,
        ))))
    });
    manager.install_backing(
        Arc::new(CountingNoScan(inner)),
        root,
        store.format_version(),
        1024 * 1024,
        count,
    );
}

fn query_text_col(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<String> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut values: Vec<String> = result
        .result
        .records
        .iter()
        .map(
            |record| match record.get(column).expect("projected column") {
                Value::Text(s) => s.to_string(),
                Value::Integer(n) => n.to_string(),
                other => format!("{other:?}"),
            },
        )
        .collect();
    values.sort();
    values
}

fn query_ordered_i64_col(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<i64> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    result
        .result
        .records
        .iter()
        .map(
            |record| match record.get(column).expect("projected column") {
                Value::Integer(n) => *n,
                other => panic!("expected integer in {column}, got {other:?}"),
            },
        )
        .collect()
}

/// Seed 10,000-row skewed `turn_items` (and unindexed twin `plain_turn_items`) plus
/// 10,000-row skewed `orchestration_events` (and unindexed twin `plain_events`).
///
/// Cardinality profile:
/// - `turn_item_id`: PK / unique (1 row)
/// - `thread_id`: hot thread `'thread-hot'` has 2,000 rows; cold threads have 5 rows each
/// - `type`: NDV=5, heavily skewed (`'run_interrupt_request'` = 5 rows total; `'user_message'` ~ 3,000 rows)
/// - `run_id`: 5 rows per `run_id` (NDV=2,000)
/// - `node_id`: 1 row per `node_id` (NDV=10,000)
/// - `status`: NDV=3 (`'completed'`, `'running'`, `'cancelled'`)
/// - `aggregate_kind`: NDV=2 (`'thread'` = 5,000 rows, `'run'` = 5,000 rows)
/// - `stream_id`: 5 rows per `stream_id` (NDV=2,000)
fn seed_skewed_tables(runtime: &RedDBRuntime, index_ddl: &[&str]) {
    for table in ["turn_items", "plain_turn_items"] {
        let pk_clause = if table == "turn_items" {
            "PRIMARY KEY"
        } else {
            ""
        };
        run(
            runtime,
            &format!(
                "CREATE TABLE {table} (
                    turn_item_id TEXT {pk_clause},
                    thread_id TEXT,
                    run_id TEXT,
                    node_id TEXT,
                    type TEXT,
                    status TEXT
                )"
            ),
        );
    }
    for table in ["orchestration_events", "plain_events"] {
        let pk_clause = if table == "orchestration_events" {
            "PRIMARY KEY"
        } else {
            ""
        };
        run(
            runtime,
            &format!(
                "CREATE TABLE {table} (
                    event_id INTEGER {pk_clause},
                    aggregate_kind TEXT,
                    stream_id TEXT,
                    stream_version INTEGER
                )"
            ),
        );
    }
    for ddl in index_ddl {
        run(runtime, ddl);
    }

    for chunk_start in (0..SKEWED_ROWS).step_by(500) {
        let item_rows = (chunk_start..chunk_start + 500)
            .map(|i| {
                let thread = if i < HOT_THREAD_ROWS {
                    "thread-hot".to_string()
                } else {
                    format!("thread-{}", i / 5)
                };
                let item_type = if i < 5 {
                    "run_interrupt_request"
                } else if i % 10 < 3 {
                    "user_message"
                } else if i % 10 < 6 {
                    "text_delta"
                } else if i % 10 < 8 {
                    "tool_call"
                } else {
                    "assistant_message"
                };
                let status = match i % 3 {
                    0 => "cancelled",
                    1 => "running",
                    _ => "completed",
                };
                format!(
                    "('item-{i}', '{thread}', 'run-{}', 'node-{i}', '{item_type}', '{status}')",
                    i / 5
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        for table in ["turn_items", "plain_turn_items"] {
            run(
                runtime,
                &format!(
                    "INSERT INTO {table} (turn_item_id, thread_id, run_id, node_id, type, status) VALUES {item_rows}"
                ),
            );
        }

        let event_rows = (chunk_start..chunk_start + 500)
            .map(|i| {
                let kind = if i % 2 == 0 { "thread" } else { "run" };
                format!("({i}, '{kind}', 'stream-{}', {})", i / 5, (i % 5) + 1)
            })
            .collect::<Vec<_>>()
            .join(", ");
        for table in ["orchestration_events", "plain_events"] {
            run(
                runtime,
                &format!(
                    "INSERT INTO {table} (event_id, aggregate_kind, stream_id, stream_version) VALUES {event_rows}"
                ),
            );
        }
    }
}

fn verify_all_five_patterns(runtime: &RedDBRuntime, paged: bool, label: &str) {
    // Pattern 1: hot thread (2,000 rows) AND rare type (5 rows) AND inequality residual.
    let p1_sql = "SELECT turn_item_id FROM {t}
                  WHERE thread_id = 'thread-hot'
                    AND type = 'run_interrupt_request'
                    AND status <> 'cancelled'";
    let expected_p1 = query_text_col(
        runtime,
        &p1_sql.replace("{t}", "plain_turn_items"),
        "turn_item_id",
    );
    PAGED_POINT_FETCHES.set(0);
    let actual_p1 = query_text_col(
        runtime,
        &p1_sql.replace("{t}", "turn_items"),
        "turn_item_id",
    );
    assert_eq!(actual_p1, expected_p1, "{label}: pattern 1 parity");
    assert_eq!(actual_p1.len(), 3, "{label}: pattern 1 expected 3 rows");
    if paged {
        assert!(
            PAGED_POINT_FETCHES.get() <= 25,
            "{label}: pattern 1 fetched {} rows (must use rare type=5, not hot thread=2,000)",
            PAGED_POINT_FETCHES.get()
        );
    }

    // Pattern 2: selective 20-element run_id IN (...) AND hot thread_id AND broad type.
    let run_list = (10..30)
        .map(|r| format!("'run-{r}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let p2_sql = format!(
        "SELECT turn_item_id FROM {{t}}
         WHERE run_id IN ({run_list})
           AND thread_id = 'thread-hot'
           AND type = 'user_message'"
    );
    let expected_p2 = query_text_col(
        runtime,
        &p2_sql.replace("{t}", "plain_turn_items"),
        "turn_item_id",
    );
    PAGED_POINT_FETCHES.set(0);
    let actual_p2 = query_text_col(
        runtime,
        &p2_sql.replace("{t}", "turn_items"),
        "turn_item_id",
    );
    assert_eq!(actual_p2, expected_p2, "{label}: pattern 2 parity");
    assert!(!actual_p2.is_empty(), "{label}: pattern 2 non-empty");
    if paged {
        // 20 run_ids × 5 rows = 100 candidate rows; even with hash verify + fetch <= 250.
        assert!(
            PAGED_POINT_FETCHES.get() <= 260,
            "{label}: pattern 2 fetched {} rows (must use run_id IN, not hot thread=2,000 or type=3,000)",
            PAGED_POINT_FETCHES.get()
        );
    }

    // Pattern 3: 1-element node_id IN ($1) (1 row) AND hot thread_id (2,000 rows).
    let p3_sql = "SELECT turn_item_id FROM {t}
                  WHERE node_id IN ('node-123') AND thread_id = 'thread-hot'";
    let expected_p3 = query_text_col(
        runtime,
        &p3_sql.replace("{t}", "plain_turn_items"),
        "turn_item_id",
    );
    PAGED_POINT_FETCHES.set(0);
    let actual_p3 = query_text_col(
        runtime,
        &p3_sql.replace("{t}", "turn_items"),
        "turn_item_id",
    );
    assert_eq!(actual_p3, expected_p3, "{label}: pattern 3 parity");
    assert_eq!(actual_p3, vec!["item-123"]);
    if paged {
        assert!(
            PAGED_POINT_FETCHES.get() <= 6,
            "{label}: pattern 3 fetched {} rows (must use node_id=1, not hot thread=2,000)",
            PAGED_POINT_FETCHES.get()
        );
    }

    // Pattern 4: low-cardinality aggregate_kind (5,000 rows) AND selective stream_id (5 rows)
    // with ORDER BY stream_version DESC LIMIT 1.
    let p4_sql = "SELECT event_id FROM {t}
                  WHERE aggregate_kind = 'thread' AND stream_id = 'stream-42'
                  ORDER BY stream_version DESC LIMIT 1";
    let expected_p4 =
        query_ordered_i64_col(runtime, &p4_sql.replace("{t}", "plain_events"), "event_id");
    PAGED_POINT_FETCHES.set(0);
    let actual_p4 = query_ordered_i64_col(
        runtime,
        &p4_sql.replace("{t}", "orchestration_events"),
        "event_id",
    );
    assert_eq!(actual_p4, expected_p4, "{label}: pattern 4 parity");
    assert_eq!(actual_p4.len(), 1);
    if paged {
        assert!(
            PAGED_POINT_FETCHES.get() <= 25,
            "{label}: pattern 4 fetched {} rows (must use stream_id=5, not aggregate_kind=5,000)",
            PAGED_POINT_FETCHES.get()
        );
    }

    // Pattern 5: hot thread_id (2,000 rows) first in AST AND unique PK turn_item_id (1 row) second.
    let p5_sql = "SELECT turn_item_id FROM {t}
                  WHERE thread_id = 'thread-hot' AND turn_item_id = 'item-777'
                  LIMIT 1";
    let expected_p5 = query_text_col(
        runtime,
        &p5_sql.replace("{t}", "plain_turn_items"),
        "turn_item_id",
    );
    PAGED_POINT_FETCHES.set(0);
    let actual_p5 = query_text_col(
        runtime,
        &p5_sql.replace("{t}", "turn_items"),
        "turn_item_id",
    );
    assert_eq!(actual_p5, expected_p5, "{label}: pattern 5 parity");
    assert_eq!(actual_p5, vec!["item-777"]);
    if paged {
        assert!(
            PAGED_POINT_FETCHES.get() <= 6,
            "{label}: pattern 5 fetched {} rows (must use PK turn_item_id=1, not hot thread=2,000)",
            PAGED_POINT_FETCHES.get()
        );
    }

    // Pattern 6: unindexed first Eq conjunct AND selective later Eq conjunct, plus
    // inequality first AND IN second inside Filter::And.
    let p6_sql = "SELECT turn_item_id FROM {t}
                  WHERE status = 'running' AND node_id = 'node-121'";
    let expected_p6 = query_text_col(
        runtime,
        &p6_sql.replace("{t}", "plain_turn_items"),
        "turn_item_id",
    );
    PAGED_POINT_FETCHES.set(0);
    let actual_p6 = query_text_col(
        runtime,
        &p6_sql.replace("{t}", "turn_items"),
        "turn_item_id",
    );
    assert_eq!(actual_p6, expected_p6, "{label}: pattern 6a parity");
    if paged {
        assert!(
            PAGED_POINT_FETCHES.get() <= 6,
            "{label}: pattern 6a fetched {} rows (must skip unindexed status and use node_id)",
            PAGED_POINT_FETCHES.get()
        );
    }

    let p6b_sql = "SELECT turn_item_id FROM {t}
                   WHERE status <> 'cancelled' AND run_id IN ('run-7', 'run-8')";
    let expected_p6b = query_text_col(
        runtime,
        &p6b_sql.replace("{t}", "plain_turn_items"),
        "turn_item_id",
    );
    PAGED_POINT_FETCHES.set(0);
    let actual_p6b = query_text_col(
        runtime,
        &p6b_sql.replace("{t}", "turn_items"),
        "turn_item_id",
    );
    assert_eq!(actual_p6b, expected_p6b, "{label}: pattern 6b parity");
    if paged {
        assert!(
            PAGED_POINT_FETCHES.get() <= 30,
            "{label}: pattern 6b fetched {} rows (must use IN inside AND)",
            PAGED_POINT_FETCHES.get()
        );
    }
}

#[test]
fn skewed_multi_predicate_btree_resident_and_paged_without_and_with_analyze() {
    let index_ddl = [
        // Deliberately adverse alphabetical names on low-cardinality columns.
        "CREATE INDEX idx_a_thread ON turn_items (thread_id) USING BTREE",
        "CREATE INDEX idx_b_type ON turn_items (type) USING BTREE",
        "CREATE INDEX idx_c_run ON turn_items (run_id) USING BTREE",
        "CREATE INDEX idx_z_node ON turn_items (node_id) USING BTREE",
        "CREATE INDEX idx_a_kind ON orchestration_events (aggregate_kind) USING BTREE",
        "CREATE INDEX idx_z_stream ON orchestration_events (stream_id) USING BTREE",
        "CREATE INDEX idx_z_version ON orchestration_events (stream_version) USING BTREE",
    ];

    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("skewed_btree.rdb");
        {
            let seed = open_runtime(&path, paged);
            seed_skewed_tables(&seed, &index_ddl);
            if paged {
                seed.checkpoint().expect("checkpoint paged btree");
            } else {
                verify_all_five_patterns(&seed, false, "btree-resident-no-analyze");
                run(&seed, "ANALYZE turn_items");
                run(&seed, "ANALYZE orchestration_events");
                verify_all_five_patterns(&seed, false, "btree-resident-with-analyze");
                continue;
            }
        }
        // Reopen cold paged store so every index and base table is disk-backed.
        {
            let runtime = open_runtime(&path, true);
            deny_scan_and_count(&runtime, "turn_items");
            deny_scan_and_count(&runtime, "orchestration_events");
            verify_all_five_patterns(&runtime, true, "btree-paged-no-analyze");
        }
        // Reopen without NoScan so ANALYZE can scan disk pages and persist stats,
        // then enforce NoScan again for all indexed queries.
        {
            let runtime = open_runtime(&path, true);
            run(&runtime, "ANALYZE turn_items");
            run(&runtime, "ANALYZE orchestration_events");
            deny_scan_and_count(&runtime, "turn_items");
            deny_scan_and_count(&runtime, "orchestration_events");
            verify_all_five_patterns(&runtime, true, "btree-paged-with-analyze");
        }
    }
}

#[test]
fn skewed_multi_predicate_hash_resident_and_paged_without_and_with_analyze() {
    let index_ddl = [
        "CREATE INDEX idx_a_thread ON turn_items (thread_id) USING HASH",
        "CREATE INDEX idx_b_type ON turn_items (type) USING HASH",
        "CREATE INDEX idx_c_run ON turn_items (run_id) USING HASH",
        "CREATE INDEX idx_z_node ON turn_items (node_id) USING HASH",
        "CREATE INDEX idx_a_kind ON orchestration_events (aggregate_kind) USING HASH",
        "CREATE INDEX idx_z_stream ON orchestration_events (stream_id) USING HASH",
    ];

    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("skewed_hash.rdb");
        {
            let seed = open_runtime(&path, paged);
            seed_skewed_tables(&seed, &index_ddl);
            if paged {
                seed.checkpoint().expect("checkpoint paged hash");
            } else {
                verify_all_five_patterns(&seed, false, "hash-resident-no-analyze");
                run(&seed, "ANALYZE turn_items");
                run(&seed, "ANALYZE orchestration_events");
                verify_all_five_patterns(&seed, false, "hash-resident-with-analyze");
                continue;
            }
        }
        {
            let runtime = open_runtime(&path, true);
            deny_scan_and_count(&runtime, "turn_items");
            deny_scan_and_count(&runtime, "orchestration_events");
            verify_all_five_patterns(&runtime, true, "hash-paged-no-analyze");
        }
        {
            let runtime = open_runtime(&path, true);
            run(&runtime, "ANALYZE turn_items");
            run(&runtime, "ANALYZE orchestration_events");
            deny_scan_and_count(&runtime, "turn_items");
            deny_scan_and_count(&runtime, "orchestration_events");
            verify_all_five_patterns(&runtime, true, "hash-paged-with-analyze");
        }
    }
}

#[test]
fn mixed_pk_hash_and_btree_prefers_unique_pk_and_selective_hash() {
    // Models the exact real-world schema where PRIMARY KEY creates a HASH index
    // (`__pk_idx_*`) while secondary indexes mix BTREE (on hot `thread_id`) and
    // HASH (on selective `node_id` / `run_id`).
    let index_ddl = [
        "CREATE INDEX idx_a_thread ON turn_items (thread_id) USING BTREE",
        "CREATE INDEX idx_b_type ON turn_items (type) USING BTREE",
        "CREATE INDEX idx_c_run ON turn_items (run_id) USING HASH",
        "CREATE INDEX idx_z_node ON turn_items (node_id) USING HASH",
        "CREATE INDEX idx_a_kind ON orchestration_events (aggregate_kind) USING BTREE",
        "CREATE INDEX idx_z_stream ON orchestration_events (stream_id) USING HASH",
    ];

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("mixed_pk_btree_hash.rdb");
    {
        let seed = open_runtime(&path, true);
        seed_skewed_tables(&seed, &index_ddl);
        seed.checkpoint().expect("checkpoint mixed");
    }
    {
        let runtime = open_runtime(&path, true);
        deny_scan_and_count(&runtime, "turn_items");
        deny_scan_and_count(&runtime, "orchestration_events");
        verify_all_five_patterns(&runtime, true, "mixed-paged-no-analyze");
    }
    {
        let runtime = open_runtime(&path, true);
        run(&runtime, "ANALYZE turn_items");
        run(&runtime, "ANALYZE orchestration_events");
        deny_scan_and_count(&runtime, "turn_items");
        deny_scan_and_count(&runtime, "orchestration_events");
        verify_all_five_patterns(&runtime, true, "mixed-paged-with-analyze");
    }
}

#[test]
fn resident_three_way_and_btree_preserves_all_conjuncts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("resident_three_way.rdb");
    let runtime = open_runtime(&path, false);

    for table in ["items", "plain_items"] {
        run(
            &runtime,
            &format!(
                "CREATE TABLE {table} (id INTEGER, a INTEGER, b INTEGER, c INTEGER, tag TEXT)"
            ),
        );
    }
    run(&runtime, "CREATE INDEX idx_a ON items (a) USING BTREE");
    run(&runtime, "CREATE INDEX idx_b ON items (b) USING BTREE");
    run(&runtime, "CREATE INDEX idx_c ON items (c) USING BTREE");
    run(&runtime, "CREATE INDEX idx_tag ON items (tag) USING BTREE");

    for start in (0..2_000i64).step_by(250) {
        let rows = (start..start + 250)
            .map(|i| {
                let tag = if i % 500 == 0 { "rare" } else { "common" };
                format!("({i}, {i}, {}, {}, '{tag}')", i % 50, i % 4)
            })
            .collect::<Vec<_>>()
            .join(", ");
        for table in ["items", "plain_items"] {
            run(
                &runtime,
                &format!("INSERT INTO {table} (id, a, b, c, tag) VALUES {rows}"),
            );
        }
    }

    for condition in [
        "a > 1950 AND b < 10 AND c >= 0",
        "c >= 0 AND a > 1950 AND b < 10",
        "tag = 'rare' AND a >= 0 AND b = 0",
        "b = 0 AND tag <> 'missing' AND tag = 'rare'",
        "a IN (0, 500, 1000, 1500) AND b = 0 AND tag = 'common'",
        "a BETWEEN 100 AND 1900 AND b BETWEEN 0 AND 2 AND c = 2 AND tag = 'common'",
    ] {
        let sql = format!("SELECT id FROM {{t}} WHERE {condition} ORDER BY id");
        let expected = query_ordered_i64_col(&runtime, &sql.replace("{t}", "plain_items"), "id");
        let actual = query_ordered_i64_col(&runtime, &sql.replace("{t}", "items"), "id");
        assert_eq!(actual, expected, "3-way AND parity failed for: {condition}");
    }
}
