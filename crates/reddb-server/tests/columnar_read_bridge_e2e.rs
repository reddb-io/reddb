#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::catalog::AnalyticalStorageConfig;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use runtime_ext::RuntimeTestExt;

const HOUR_NS: u64 = 3_600 * 1_000_000_000;
const GRANULE_ROWS_PLUS_ONE: u64 = 8_193;

const OLD_ROW: &[(u64, i64)] = &[
    (1_000_000_000, 10),
    (2_000_000_000, 20),
    (3_000_000_000, 30),
];

const NEW_PROJECTED: &[(u64, i64)] = &[
    (HOUR_NS + 1_000_000_000, 40),
    (HOUR_NS + 2_000_000_000, 50),
    (HOUR_NS + 3_000_000_000, 60),
    (HOUR_NS + 4_000_000_000, 70),
];

fn insert(rt: &RedDBRuntime, collection: &str, rows: &[(u64, i64)]) {
    for (ts, value) in rows {
        rt.exec(&format!(
            "INSERT INTO {collection} (ts, value) VALUES ({ts}, {value})"
        ));
    }
}

fn insert_many(rt: &RedDBRuntime, collection: &str, row_count: u64) {
    for batch_start in (0..row_count).step_by(500) {
        let batch_end = (batch_start + 500).min(row_count);
        let values = (batch_start..batch_end)
            .map(|i| format!("({}, {})", i + 1, i as i64))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!(
            "INSERT INTO {collection} (ts, value) VALUES {values}"
        ))
        .unwrap_or_else(|e| panic!("{batch_start} {batch_end} {e}"));
    }
}

fn insert_chunk_rows(
    rt: &RedDBRuntime,
    collection: &str,
    chunk_index: u64,
    row_count: u64,
) -> Vec<(u64, i64)> {
    let start = chunk_index * HOUR_NS;
    let rows = (0..row_count)
        .map(|i| (start + i + 1, (chunk_index * 100 + i) as i64))
        .collect::<Vec<_>>();
    insert(rt, collection, &rows);
    rows
}

fn open_paged_runtime(path: &std::path::Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("");
    RedDBRuntime::with_options(options).expect("")
}

fn enable_columnar(rt: &RedDBRuntime, collection: &str, time_key: &str) {
    let db = rt.db();
    let mut contract = db.collection_contract(collection).expect("");
    contract.analytical_storage = Some(AnalyticalStorageConfig {
        columnar: true,
        time_key: time_key.to_string(),
        order_by_key: None,
    });
    db.save_collection_contract(contract).expect("");
}

fn want(rows: &[(u64, i64)]) -> Vec<(u64, f64)> {
    rows.iter().map(|(ts, v)| (*ts, *v as f64)).collect()
}

fn assert_recent_sql_rows(rt: &RedDBRuntime, collection: &str, start_ns: u64, want_rows: usize) {
    let result = rt.exec(&format!(
        "SELECT ts, value FROM {collection} WHERE ts >= {start_ns} ORDER BY ts ASC"
    ));
    assert_eq!(result.result.records.len(), want_rows);
    if let Some(row) = result.result.records.first() {
        let ts = match row.get("ts") {
            Some(Value::Integer(n)) if *n >= 0 => *n as u64,
            other => panic!("{other:?}"),
        };
        assert!(ts >= start_ns);
    }
}

#[test]
fn read_bridge_serves_row_and_columnar_chunks_after_enabling_columnar() {
    let rt = RedDBRuntime::in_memory().expect("");
    rt.exec("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h' NO COLUMNAR");
    insert(&rt, "cpu", OLD_ROW);
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect(""), 0);
    assert_eq!(rt.columnar_chunk_count("cpu"), 0);
    enable_columnar(&rt, "cpu", "ts");
    insert(&rt, "cpu", NEW_PROJECTED);
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect(""), 1);
    let chunks = rt.db().hypertables().show_chunks("cpu");
    assert_eq!(chunks.len(), 2);
    let row_chunks = chunks.iter().filter(|c| !c.is_columnar()).count();
    let col_chunks = chunks.iter().filter(|c| c.is_columnar()).count();
    assert_eq!(row_chunks, 1);
    assert_eq!(col_chunks, 1);
    assert_eq!(rt.columnar_chunk_count("cpu"), 1);
    let old = chunks.iter().find(|c| c.id.start_ns == 0).unwrap();
    assert!(old.columnar_page.is_none());
    let all = rt.read_bridge_points("cpu", 0, u64::MAX).expect("");
    let mut expected = want(OLD_ROW);
    expected.extend(want(NEW_PROJECTED));
    assert_eq!(all, expected);
}

#[test]
fn read_bridge_prunes_chunks_outside_the_query_range() {
    let rt = RedDBRuntime::in_memory().expect("");
    rt.exec("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h' NO COLUMNAR");

    insert(&rt, "cpu", OLD_ROW);
    rt.seal_hypertable_chunks("cpu").expect("");
    enable_columnar(&rt, "cpu", "ts");
    insert(&rt, "cpu", NEW_PROJECTED);
    rt.seal_hypertable_chunks("cpu").expect("");
    let only_row = rt.read_bridge_points("cpu", 0, HOUR_NS - 1).expect("");
    assert_eq!(only_row, want(OLD_ROW));
    let only_col = rt.read_bridge_points("cpu", HOUR_NS, u64::MAX).expect("");
    assert_eq!(only_col, want(NEW_PROJECTED));
}

#[test]
fn durable_columnar_blocks_survive_restart_and_keep_pruning() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("columnar.rdb");

    let before_range;
    let before_eq;
    {
        let rt = open_paged_runtime(&path);
        rt.exec("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'");
        insert_many(&rt, "cpu", GRANULE_ROWS_PLUS_ONE);
        insert(&rt, "cpu", &[(HOUR_NS + 1, 99)]);

        rt.checkpoint().expect("");
        assert_eq!(rt.columnar_chunk_count("cpu"), 1);
        let chunks = rt.db().hypertables().show_chunks("cpu");
        assert_eq!(chunks.len(), 2);
        let chunk = chunks
            .iter()
            .find(|chunk| chunk.id.start_ns == 0)
            .expect("")
            .clone();
        assert!(chunk.columnar_page.is_some_and(|loc| loc.page_id != 0));
        let tail = chunks
            .iter()
            .find(|chunk| chunk.id.start_ns == HOUR_NS)
            .expect("");
        assert!(!tail.sealed && tail.columnar_page.is_none());
        let metadata = rt.db().physical_metadata().expect("");
        let persisted_chunk = metadata.hypertables[0]
            .chunks
            .iter()
            .find(|chunk| chunk.start_ns == 0)
            .expect("");
        assert!(persisted_chunk.columnar_derived);

        before_range = rt.columnar_chunk_range_scan("cpu", 0, 100, 120).expect("");
        assert!(before_range.granules_scanned < before_range.granules_total);
        before_eq = rt.columnar_chunk_value_eq_scan("cpu", 0, 42.0).expect("");

        assert_recent_sql_rows(&rt, "cpu", HOUR_NS, 1);
    }

    let rt = open_paged_runtime(&path);
    let after_range = rt.columnar_chunk_range_scan("cpu", 0, 100, 120).expect("");
    assert_eq!(after_range.points, before_range.points);
    assert_eq!(after_range.granules_total, before_range.granules_total);
    assert_eq!(after_range.granules_scanned, before_range.granules_scanned);
    assert!(after_range.granules_scanned < after_range.granules_total);

    let after_eq = rt.columnar_chunk_value_eq_scan("cpu", 0, 42.0).expect("");
    assert_eq!(after_eq.points, before_eq.points);
    assert_eq!(after_eq.granules_total, before_eq.granules_total);
    assert_eq!(after_eq.granules_scanned, before_eq.granules_scanned);
}

#[test]
fn checkpoint_columnar_budget_defers_closed_chunks_and_keeps_row_tail_fresh() {
    let options = RedDBOptions::in_memory().with_checkpoint_columnar_emission_budget_chunks(1);
    let rt = RedDBRuntime::with_options(options).expect("");
    rt.exec("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'");

    let mut expected = Vec::new();
    for chunk_index in 0..4 {
        expected.extend(insert_chunk_rows(&rt, "cpu", chunk_index, 4));
    }
    expected.extend(insert_chunk_rows(&rt, "cpu", 4, 1));

    rt.checkpoint().expect("");
    assert_eq!(rt.columnar_chunk_count("cpu"), 1);
    assert_eq!(
        rt.read_bridge_points("cpu", 0, u64::MAX).unwrap(),
        want(&expected)
    );

    rt.checkpoint().expect("");
    assert_eq!(rt.columnar_chunk_count("cpu"), 2);

    rt.checkpoint().expect("");
    rt.checkpoint().expect("");
    assert_eq!(rt.columnar_chunk_count("cpu"), 4);

    let tail = rt
        .db()
        .hypertables()
        .show_chunks("cpu")
        .into_iter()
        .find(|chunk| chunk.id.start_ns == 4 * HOUR_NS)
        .expect("");
    assert!(!tail.sealed && tail.columnar_page.is_none());
    assert_recent_sql_rows(&rt, "cpu", 4 * HOUR_NS, 1);
}
