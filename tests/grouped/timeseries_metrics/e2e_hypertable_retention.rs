use reddb::application::ExecuteQueryInput;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

const HOUR_NS: u64 = 3_600_000_000_000;

#[test]
fn show_chunks_lists_every_allocated_chunk() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'".into(),
    })
    .expect("create ok");
    for h in 0..3 {
        q.execute(ExecuteQueryInput {
            query: format!(
                "INSERT INTO metrics (ts, load) VALUES ({}, {}.0)",
                h * HOUR_NS,
                h + 1
            ),
        })
        .expect("insert");
    }
    let r = q
        .execute(ExecuteQueryInput {
            query: "SELECT HYPERTABLE_SHOW_CHUNKS('metrics') AS chunks".into(),
        })
        .expect("show ok");
    let chunks = r.result.records[0].get("chunks").expect("chunks");
    match chunks {
        Value::Array(v) => assert_eq!(v.len(), 3),
        other => panic!("expected Array, got {other:?}"),
    }
}

#[test]
fn drop_chunks_before_cutoff_removes_stale() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'".into(),
    })
    .expect("create ok");
    for h in 0..3 {
        q.execute(ExecuteQueryInput {
            query: format!(
                "INSERT INTO metrics (ts, load) VALUES ({}, 1.0)",
                h * HOUR_NS
            ),
        })
        .expect("ins");
    }
    let r = q
        .execute(ExecuteQueryInput {
            query: format!("SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', {HOUR_NS}) AS n"),
        })
        .expect("drop ok");
    let n = r.result.records[0].get("n").expect("n");
    assert!(
        matches!(n, Value::Integer(n) if *n >= 1),
        "expected at least 1 dropped, got {n:?}"
    );

    let db = rt.db();
    let remaining = db.hypertables().show_chunks("metrics").len();
    assert!(remaining <= 2, "got {remaining} remaining after drop");
}

#[test]
fn sweep_expired_respects_ttl() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1h'".into(),
    })
    .expect("create ok");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO metrics (ts, load) VALUES (0, 1.0)".into(),
    })
    .expect("ins");

    let now_ns = 3 * HOUR_NS;
    let r = q
        .execute(ExecuteQueryInput {
            query: format!("SELECT HYPERTABLE_SWEEP_EXPIRED('metrics', {now_ns}) AS n"),
        })
        .expect("sweep ok");
    let n = r.result.records[0].get("n").expect("n");
    assert!(
        matches!(n, Value::Integer(1)),
        "expected 1 sweep, got {n:?}"
    );
}

#[test]
fn sweep_all_expired_crosses_every_hypertable() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE ht_a TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1h'".into(),
    })
    .expect("ht_a");
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE ht_b TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1h'".into(),
    })
    .expect("ht_b");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO ht_a (ts, v) VALUES (0, 1)".into(),
    })
    .expect("ins a");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO ht_b (ts, v) VALUES (0, 1)".into(),
    })
    .expect("ins b");
    let now_ns = 3 * HOUR_NS;
    let r = q
        .execute(ExecuteQueryInput {
            query: format!("SELECT HYPERTABLE_SWEEP_ALL_EXPIRED({now_ns}) AS n"),
        })
        .expect("sweep_all ok");
    let n = r.result.records[0].get("n").expect("n");
    assert!(
        matches!(n, Value::Integer(n) if *n == 2),
        "expected 2 chunks swept across both tables, got {n:?}"
    );
}

#[test]
fn set_and_get_ttl_roundtrip() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'".into(),
    })
    .expect("create ok");

    q.execute(ExecuteQueryInput {
        query: "SELECT HYPERTABLE_SET_TTL('metrics', '7d') AS ok".into(),
    })
    .expect("set ok");

    let db = rt.db();
    let spec = db.hypertables().get("metrics").expect("spec");
    assert_eq!(spec.default_ttl_ns, Some(7 * 86_400_000_000_000));

    q.execute(ExecuteQueryInput {
        query: "SELECT HYPERTABLE_SET_TTL('metrics', null) AS ok".into(),
    })
    .expect("clear ok");
    let db = rt.db();
    let spec = db.hypertables().get("metrics").expect("spec");
    assert_eq!(spec.default_ttl_ns, None);
}

#[test]
fn chunks_expiring_within_horizon_previews_without_drop() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1h'".into(),
    })
    .expect("create ok");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO metrics (ts, v) VALUES (0, 1.0)".into(),
    })
    .expect("ins");

    let now_ns: i64 = 30 * 60 * 1_000_000_000;
    let horizon: i64 = 3_600_000_000_000;
    let r = q
        .execute(ExecuteQueryInput {
            query: format!(
                "SELECT HYPERTABLE_CHUNKS_EXPIRING_WITHIN('metrics', {now_ns}, {horizon}) AS c"
            ),
        })
        .expect("ok");
    let c = r.result.records[0].get("c").expect("c");
    match c {
        Value::Array(v) => assert_eq!(v.len(), 1, "one expiring chunk, got {v:?}"),
        other => panic!("expected Array, got {other:?}"),
    }

    let db = rt.db();
    assert_eq!(db.hypertables().show_chunks("metrics").len(), 1);
}

#[test]
fn sweep_without_ttl_is_noop() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'".into(),
    })
    .expect("create ok");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO metrics (ts, load) VALUES (0, 1.0)".into(),
    })
    .expect("ins");
    let r = q
        .execute(ExecuteQueryInput {
            query: format!(
                "SELECT HYPERTABLE_SWEEP_EXPIRED('metrics', {}) AS n",
                100 * HOUR_NS
            ),
        })
        .expect("sweep ok");
    let n = r.result.records[0].get("n").expect("n");
    assert!(matches!(n, Value::Integer(0)), "expected 0, got {n:?}");
}
