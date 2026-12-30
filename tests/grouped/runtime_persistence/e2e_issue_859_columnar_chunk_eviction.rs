use crate::runtime_ext::{rt, RuntimeTestExt};
use reddb::application::ExecuteQueryInput;
use reddb::storage::engine::PageLocation;
use reddb::storage::timeseries::{ChunkId, ChunkMeta};
use reddb_types::Value;

const HOUR_NS: u64 = 3_600_000_000_000;

fn columnar_chunk(hypertable: &str, start_ns: u64, max_ts_ns: u64) -> ChunkMeta {
    let mut meta = ChunkMeta::new(
        ChunkId {
            hypertable: hypertable.into(),
            start_ns,
        },
        start_ns + HOUR_NS,
    );
    meta.row_count = 1;
    meta.min_ts_ns = max_ts_ns;
    meta.max_ts_ns = max_ts_ns;
    meta.sealed = true;
    meta.columnar_page = Some(PageLocation::new(7, 0, 1234));
    meta
}

#[test]
fn columnar_chunk_evicts_via_sweep_expired_over_sql() {
    let rt = rt();
    let q = &rt;
    q.exec("CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1h'");
    rt.db()
        .hypertables()
        .restore_chunk(columnar_chunk("metrics", 0, 0));
    assert!(rt.db().hypertables().show_chunks("metrics")[0]
        .columnar_page
        .is_some());
    let now_ns = 3 * HOUR_NS;
    let r = q.exec(&format!(
        "SELECT HYPERTABLE_SWEEP_EXPIRED('metrics', {now_ns}) AS n"
    ));
    let n = r.result.records[0].get("n").expect("");
    assert!(matches!(n, Value::Integer(1)));
    assert!(rt.db().hypertables().show_chunks("metrics").is_empty());
}

#[test]
fn columnar_chunk_drops_via_drop_chunks_before_over_sql() {
    let rt = rt();
    let q = &rt;
    q.exec("CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'");
    rt.db()
        .hypertables()
        .restore_chunk(columnar_chunk("metrics", 0, 0));

    let r = q.exec(&format!(
        "SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', {HOUR_NS}) AS n"
    ));
    let n = r.result.records[0].get("n").expect("");
    assert!(matches!(n, Value::Integer(1)));
    assert!(rt.db().hypertables().show_chunks("metrics").is_empty());
}

#[test]
fn columnar_chunk_is_pruned_outside_time_range_over_sql() {
    let rt = rt();
    let q = &rt;
    q.exec("CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'");
    let db = rt.db();
    let reg = db.hypertables();
    reg.restore_chunk(columnar_chunk("metrics", 0, 0));
    reg.restore_chunk(columnar_chunk("metrics", HOUR_NS, HOUR_NS));
    reg.restore_chunk(columnar_chunk("metrics", 2 * HOUR_NS, 2 * HOUR_NS));
    let r = q
        .execute(ExecuteQueryInput {
            query: format!(
                "SELECT HYPERTABLE_PRUNE_CHUNKS('metrics', {lo}, {hi}) AS kept",
                lo = HOUR_NS,
                hi = 2 * HOUR_NS,
            ),
        })
        .expect("");
    let kept = r.result.records[0].get("kept").expect("");
    match kept {
        Value::Array(v) => assert_eq!(v.len(), 1),
        other => panic!("{other:?}"),
    }
}
