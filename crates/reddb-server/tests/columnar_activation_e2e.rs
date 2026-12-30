use reddb_server::{RedDBOptions, RedDBRuntime};

const POINTS: &[(u64, i64)] = &[
    (1_000_000_000, 10),
    (2_000_000_000, 20),
    (3_000_000_000, 30),
    (4_000_000_000, 40),
    (5_000_000_000, 50),
];

fn seed(rt: &RedDBRuntime, ddl: &str, collection: &str) {
    rt.execute_query(ddl).expect("");
    for (ts, value) in POINTS {
        rt.execute_query(&format!(
            "INSERT INTO {collection} (ts, value) VALUES ({ts}, {value})"
        ))
        .unwrap_or_else(|e| panic!("{ts} {value} {e}"));
    }
}

#[test]
fn columnar_hypertable_seals_through_columnar_arm_and_reads_back() {
    let rt = RedDBRuntime::in_memory().expect("");
    seed(
        &rt,
        "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "cpu",
    );
    let sealed = rt.seal_hypertable_chunks("cpu").expect("");
    assert_eq!(sealed, 1);
    assert_eq!(rt.columnar_chunk_count("cpu"), 1);
    let got = rt.columnar_chunk_points("cpu", 0, 0, u64::MAX).expect("");
    let want: Vec<(u64, f64)> = POINTS.iter().map(|(ts, v)| (*ts, *v as f64)).collect();
    assert_eq!(got, want);
}

#[test]
fn non_columnar_hypertable_seals_row_oriented() {
    let rt = RedDBRuntime::in_memory().expect("");
    seed(
        &rt,
        "CREATE HYPERTABLE mem TIME_COLUMN ts CHUNK_INTERVAL '1h' NO COLUMNAR",
        "mem",
    );
    let sealed = rt.seal_hypertable_chunks("mem").expect("");
    assert_eq!(sealed, 0);
    assert_eq!(rt.columnar_chunk_count("mem"), 0);
    assert!(rt.columnar_chunk_points("mem", 0, 0, u64::MAX).is_none());
    let got = rt.read_bridge_points("mem", 0, u64::MAX).expect("");
    let want: Vec<(u64, f64)> = POINTS.iter().map(|(ts, v)| (*ts, *v as f64)).collect();
    assert_eq!(got, want);
}

#[test]
fn automatic_columnar_skips_tiny_chunks_until_they_cross_the_floor() {
    let rt = RedDBRuntime::in_memory().expect("");
    rt.execute_query("CREATE HYPERTABLE tiny TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("");

    for (ts, value) in &POINTS[..3] {
        rt.execute_query(&format!(
            "INSERT INTO tiny (ts, value) VALUES ({ts}, {value})"
        ))
        .expect("");
    }
    assert_eq!(rt.seal_hypertable_chunks("tiny").expect(""), 0);
    assert_eq!(rt.columnar_chunk_count("tiny"), 0);

    for (ts, value) in &POINTS[3..4] {
        rt.execute_query(&format!(
            "INSERT INTO tiny (ts, value) VALUES ({ts}, {value})"
        ))
        .expect("");
    }
    assert_eq!(rt.seal_hypertable_chunks("tiny").expect(""), 1);
    assert_eq!(rt.columnar_chunk_count("tiny"), 1);
}

#[test]
fn automatic_columnar_uses_configured_projection_size_floor() {
    let options = RedDBOptions::in_memory().with_columnar_projection_size_floor_rows(5);
    let rt = RedDBRuntime::with_options(options).expect("");
    seed(
        &rt,
        "CREATE HYPERTABLE custom_floor TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "custom_floor",
    );

    assert_eq!(rt.seal_hypertable_chunks("custom_floor").expect(""), 1);
    assert_eq!(rt.columnar_chunk_count("custom_floor"), 1);
}
