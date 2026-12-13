#[path = "../../support/mod.rs"]
mod support;

use reddb::api::DurabilityMode;
use reddb::runtime::RedDBRuntime;
use reddb::storage::wal::{WalReader, WalRecord};
use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb::{RedDBOptions, StorageDeployPreset};
use reddb_types::Value;
use serde_json::{json, Value as JsonValue};
use std::path::Path;
use support::{
    boolean as bool_value, checkpoint_and_reopen, exec, in_memory_runtime as runtime, only_record,
    post_query_json as post_query, spawn_persistent_http_server, uint as uint_value,
    PersistentDbPath,
};

const PROB_HLL_STATE_PREFIX: &str = "probabilistic.hll.";
const PROB_SKETCH_STATE_PREFIX: &str = "probabilistic.sketch.";
const PROB_FILTER_STATE_PREFIX: &str = "probabilistic.filter.";
const PROB_ENCODING_MARKER_KEY: &str = "probabilistic.state_encoding";

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn state_key(prefix: &str, name: &str) -> String {
    format!("{prefix}{}", hex_encode(name.as_bytes()))
}

fn config_rows(rt: &RedDBRuntime, key: &str) -> Vec<(EntityId, Value)> {
    let Some(mgr) = rt.db().store().get_collection("red.config") else {
        return Vec::new();
    };
    mgr.query_all(|_| true)
        .into_iter()
        .filter_map(|e| {
            let EntityData::Row(row) = e.data else {
                return None;
            };
            let named = row.named?;
            matches!(named.get("key"), Some(Value::Text(k)) if k.as_ref() == key)
                .then(|| Some((e.id, named.get("value")?.clone())))
                .flatten()
        })
        .collect()
}

fn config_values(rt: &RedDBRuntime, key: &str) -> Vec<Value> {
    config_rows(rt, key).into_iter().map(|(_, v)| v).collect()
}

fn delete_config_key(rt: &RedDBRuntime, key: &str) {
    let store = rt.db().store();
    for (id, _) in config_rows(rt, key) {
        store
            .delete("red.config", id)
            .expect("delete seeded config row");
    }
}

fn insert_config_value(rt: &RedDBRuntime, key: &str, value: Value) {
    let store = rt.db().store();
    let _ = store.get_or_create_collection("red.config");
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: std::sync::Arc::from("red.config"),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(
                [("key".into(), Value::text(key)), ("value".into(), value)]
                    .into_iter()
                    .collect(),
            )),
            schema: None,
        }),
    );
    store
        .insert_auto("red.config", entity)
        .expect("insert seeded config row");
}

fn open_persistent_runtime(path: &Path) -> Result<RedDBRuntime, String> {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())?;
    RedDBRuntime::with_options(options).map_err(|err| format!("{err:?}"))
}

fn open_wal_durable_runtime(path: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("primary-replica operational profile");
    RedDBRuntime::with_options(options).expect("open WAL-durable runtime")
}

fn wal_file_len(path: &Path) -> u64 {
    std::fs::metadata(reddb_file::unified_wal_path(path))
        .expect("WAL metadata")
        .len()
}

fn assert_err_contains(rt: &RedDBRuntime, sql: &str, needle: &str) {
    let err = rt
        .execute_query(sql)
        .expect_err(&format!("expected failure for {sql}"));
    let msg = format!("{err:?}");
    assert!(msg.contains(needle), "expected `{needle}` in `{msg}`");
}

fn http_val<'a>(response: &'a JsonValue, column: &str) -> &'a JsonValue {
    let records = response["result"]["records"]
        .as_array()
        .expect("result.records array");
    assert_eq!(records.len(), 1, "expected one record in {response}");
    &records[0]["values"][column]
}

fn hll_raw_blob(rt: &RedDBRuntime, key: &str) -> Vec<u8> {
    match config_values(rt, key).pop() {
        Some(Value::Blob(bytes)) => bytes,
        other => panic!("expected raw HLL blob for {key}, got {other:?}"),
    }
}

#[test]
fn probabilistic_sql_read_forms_have_default_columns_and_star_guidance() {
    let rt = runtime();
    exec(&rt, "CREATE HLL visitors");
    exec(&rt, "HLL ADD visitors 'alice' 'bob' 'alice'");
    let hll = exec(&rt, "SELECT CARDINALITY FROM visitors");
    assert_eq!(hll.result.columns, vec!["cardinality"]);
    assert_eq!(uint_value(only_record(&hll), "cardinality"), 2);

    exec(&rt, "CREATE SKETCH clicks");
    exec(&rt, "SKETCH ADD clicks 'signup' 5");
    let sketch = exec(&rt, "SELECT FREQ('signup') FROM clicks");
    assert_eq!(sketch.result.columns, vec!["freq"]);
    assert_eq!(uint_value(only_record(&sketch), "freq"), 5);

    exec(&rt, "CREATE FILTER sessions");
    exec(&rt, "FILTER ADD sessions 'sess:abc'");
    let filter = exec(&rt, "SELECT CONTAINS('sess:abc') FROM sessions");
    assert_eq!(filter.result.columns, vec!["contains"]);
    assert!(bool_value(only_record(&filter), "contains"));

    assert_err_contains(
        &rt,
        "SELECT * FROM visitors",
        "SELECT CARDINALITY, FREQ(...), or CONTAINS(...) read forms",
    );
}

#[test]
fn probabilistic_state_survives_reopen_for_commands_and_sql_read_forms() {
    let path = PersistentDbPath::new("probabilistic_public_contract");
    let rt = path.open_runtime();
    for sql in [
        "CREATE HLL visitors",
        "HLL ADD visitors 'alice' 'bob' 'alice'",
        "CREATE SKETCH clicks",
        "SKETCH ADD clicks 'signup' 5",
        "SKETCH ADD clicks 'login' 2",
        "CREATE FILTER sessions",
        "FILTER ADD sessions 'sess:abc'",
        "FILTER ADD sessions 'sess:def'",
    ] {
        exec(&rt, sql);
    }

    let reopened = checkpoint_and_reopen(&path, rt);
    assert_eq!(
        uint_value(only_record(&exec(&reopened, "HLL COUNT visitors")), "count"),
        2
    );
    let hll_sql = exec(
        &reopened,
        "SELECT CARDINALITY AS unique_count FROM visitors",
    );
    assert_eq!(hll_sql.result.columns, vec!["unique_count"]);
    assert_eq!(uint_value(only_record(&hll_sql), "unique_count"), 2);

    assert_eq!(
        uint_value(
            only_record(&exec(&reopened, "SKETCH COUNT clicks 'signup'")),
            "estimate"
        ),
        5
    );
    assert_eq!(
        uint_value(only_record(&exec(&reopened, "SKETCH INFO clicks")), "total"),
        7
    );
    let sketch_sql = exec(&reopened, "SELECT FREQ('signup') AS freq FROM clicks");
    assert_eq!(sketch_sql.result.columns, vec!["freq"]);
    assert_eq!(uint_value(only_record(&sketch_sql), "freq"), 5);

    assert!(bool_value(
        only_record(&exec(&reopened, "FILTER CHECK sessions 'sess:abc'")),
        "exists"
    ));
    assert_eq!(
        uint_value(
            only_record(&exec(&reopened, "FILTER INFO sessions")),
            "count"
        ),
        2
    );
    let filter_sql = exec(
        &reopened,
        "SELECT CONTAINS('sess:abc') AS hit FROM sessions",
    );
    assert_eq!(filter_sql.result.columns, vec!["hit"]);
    assert!(bool_value(only_record(&filter_sql), "hit"));
}

#[test]
fn probabilistic_state_writes_raw_blobs_and_compacts_superseded_rows() {
    let rt = runtime();
    exec(&rt, "CREATE HLL visitors");
    exec(&rt, "CREATE SKETCH clicks WIDTH 16 DEPTH 3");
    exec(&rt, "CREATE FILTER sessions CAPACITY 100");
    for i in 0..8 {
        exec(&rt, &format!("HLL ADD visitors 'user-{i}'"));
        exec(&rt, &format!("SKETCH ADD clicks 'button-{i}' {}", i + 1));
        exec(&rt, &format!("FILTER ADD sessions 'sess-{i}'"));
    }

    for key in [
        state_key(PROB_HLL_STATE_PREFIX, "visitors"),
        state_key(PROB_SKETCH_STATE_PREFIX, "clicks"),
        state_key(PROB_FILTER_STATE_PREFIX, "sessions"),
    ] {
        let values = config_values(&rt, &key);
        assert_eq!(
            values.len(),
            1,
            "expected compacted single state row for {key}"
        );
        assert!(
            matches!(values.first(), Some(Value::Blob(_))),
            "expected raw Blob for {key}, got {values:?}"
        );
    }
}

#[test]
fn hll_add_persists_delta_bytes_and_recovers_from_wal_tail() {
    let db = support::temp_db_file("probabilistic-hll-delta-wal");
    let rt = open_wal_durable_runtime(db.path());
    exec(&rt, "CREATE HLL visitors");
    let before = wal_file_len(db.path());
    exec(&rt, "HLL ADD visitors 'alice'");
    let add_bytes = wal_file_len(db.path()) - before;
    assert!(add_bytes < 4096, "single HLL ADD wrote {add_bytes} bytes");

    drop(rt);
    let reopened = open_wal_durable_runtime(db.path());
    assert_eq!(
        uint_value(only_record(&exec(&reopened, "HLL COUNT visitors")), "count"),
        1
    );

    let records: Vec<_> = WalReader::open(reddb_file::unified_wal_path(db.path()))
        .expect("open WAL")
        .iter()
        .map(|r| r.expect("valid WAL record").1)
        .collect();
    assert!(records
        .iter()
        .any(|r| matches!(r, WalRecord::ProbabilisticDelta { .. })));
}

#[test]
fn probabilistic_legacy_hex_state_migrates_once_to_raw_blob() {
    let path = PersistentDbPath::new("probabilistic_legacy_migration");
    let rt = path.open_runtime();
    exec(&rt, "CREATE HLL visitors");
    exec(&rt, "HLL ADD visitors 'alice' 'bob'");
    rt.checkpoint().expect("checkpoint full HLL snapshot");
    let key = state_key(PROB_HLL_STATE_PREFIX, "visitors");
    let raw = hll_raw_blob(&rt, &key);
    delete_config_key(&rt, PROB_ENCODING_MARKER_KEY);
    delete_config_key(&rt, &key);
    insert_config_value(&rt, &key, Value::text(hex_encode(&raw)));

    drop(rt);
    let reopened = path.open_runtime();
    assert_eq!(
        uint_value(only_record(&exec(&reopened, "HLL COUNT visitors")), "count"),
        2
    );
    let values = config_values(&reopened, &key);
    assert_eq!(values.len(), 1);
    assert!(matches!(values.first(), Some(Value::Blob(bytes)) if bytes == &raw));
    assert!(matches!(
        config_values(&reopened, PROB_ENCODING_MARKER_KEY).last(),
        Some(Value::Text(v)) if v.as_ref() == "raw-v1"
    ));
}

#[test]
fn probabilistic_legacy_hex_state_is_rejected_after_raw_marker() {
    let dir = tempfile::Builder::new()
        .prefix("reddb-probabilistic-legacy-reject-")
        .tempdir()
        .expect("temp dir");
    let path = dir.path().join("data.rdb");
    let rt = open_persistent_runtime(&path).expect("open runtime");
    exec(&rt, "CREATE HLL visitors");
    exec(&rt, "HLL ADD visitors 'alice'");
    rt.checkpoint().expect("checkpoint full HLL snapshot");
    let key = state_key(PROB_HLL_STATE_PREFIX, "visitors");
    let raw = hll_raw_blob(&rt, &key);
    insert_config_value(&rt, &key, Value::text(hex_encode(&raw)));
    drop(rt);

    let msg = open_persistent_runtime(&path)
        .err()
        .expect("raw-marked legacy state should fail");
    assert!(
        msg.contains("legacy hex-encoded HLL state for 'visitors' is rejected"),
        "{msg}"
    );
}

#[test]
fn hll_union_preserves_non_default_precision() {
    let rt = runtime();
    for sql in [
        "CREATE HLL visitors_a PRECISION 12",
        "CREATE HLL visitors_b PRECISION 12",
        "HLL ADD visitors_a 'alice' 'bob'",
        "HLL ADD visitors_b 'carol' 'dave'",
    ] {
        exec(&rt, sql);
    }
    assert_eq!(
        uint_value(
            only_record(&exec(&rt, "HLL COUNT visitors_a visitors_b")),
            "count"
        ),
        4
    );
    exec(&rt, "HLL MERGE visitors_all visitors_a visitors_b");
    let info = exec(&rt, "HLL INFO visitors_all");
    let row = only_record(&info);
    assert_eq!(uint_value(row, "precision"), 12);
    assert_eq!(uint_value(row, "count"), 4);
}

#[test]
fn hll_union_rejects_precision_mismatch() {
    let rt = runtime();
    exec(&rt, "CREATE HLL visitors_a PRECISION 12");
    exec(&rt, "CREATE HLL visitors_b PRECISION 14");
    assert_err_contains(
        &rt,
        "HLL COUNT visitors_a visitors_b",
        "HLL COUNT requires matching precision",
    );
    assert_err_contains(
        &rt,
        "HLL MERGE visitors_all visitors_a visitors_b",
        "HLL MERGE requires matching precision",
    );
}

#[test]
fn hll_count_and_merge_require_operands() {
    let rt = runtime();
    assert_err_contains(&rt, "HLL COUNT", "HLL COUNT requires at least one HLL name");
    assert_err_contains(
        &rt,
        "HLL MERGE visitors_all",
        "HLL MERGE requires at least one source HLL",
    );
}

#[test]
fn http_query_covers_probabilistic_commands_and_sql_read_forms() {
    let (_db, _rt, addr) = spawn_persistent_http_server("probabilistic-http");
    for sql in [
        "CREATE HLL visitors",
        "HLL ADD visitors 'alice' 'bob' 'alice'",
        "CREATE SKETCH clicks",
        "SKETCH ADD clicks 'signup' 5",
        "CREATE FILTER sessions",
        "FILTER ADD sessions 'sess:abc'",
    ] {
        post_query(&addr, sql);
    }
    for (sql, col, expected) in [
        ("HLL COUNT visitors", "count", json!(2)),
        (
            "SELECT CARDINALITY AS unique_count FROM visitors",
            "unique_count",
            json!(2),
        ),
        ("SKETCH COUNT clicks 'signup'", "estimate", json!(5)),
        (
            "SELECT FREQ('signup') AS freq FROM clicks",
            "freq",
            json!(5),
        ),
        ("FILTER CHECK sessions 'sess:abc'", "exists", json!(true)),
        (
            "SELECT CONTAINS('sess:abc') AS hit FROM sessions",
            "hit",
            json!(true),
        ),
    ] {
        assert_eq!(http_val(&post_query(&addr, sql), col), &expected, "{sql}");
    }
}
