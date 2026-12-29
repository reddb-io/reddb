use reddb_server::{RedDBOptions, RedDBRuntime};

const POINTS: &[(u64, i64)] = &[
    (1_000_000_000, 10),
    (2_000_000_000, 20),
    (3_000_000_000, 30),
    (4_000_000_000, 40),
    (5_000_000_000, 50),
];

fn seed(rt: &RedDBRuntime, ddl: &str, collection: &str) {
    rt.execute_query(ddl).expect("create hypertable");
    for (ts, value) in POINTS {
        rt.execute_query(&format!(
            "INSERT INTO {collection} (ts, value) VALUES ({ts}, {value})"
        ))
        .unwrap_or_else(|e| panic!("insert ({ts}, {value}): {e}"));
    }
}

#[test]
fn columnar_hypertable_seals_through_columnar_arm_and_reads_back() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed(
        &rt,
        "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "cpu",
    );

    let sealed = rt.seal_hypertable_chunks("cpu").expect("seal cpu");
    assert_eq!(sealed, 1, "the single chunk must seal columnar");

    assert_eq!(
        rt.columnar_chunk_count("cpu"),
        1,
        "columnar chunk must record ChunkMeta.columnar_page"
    );

    let got = rt
        .columnar_chunk_points("cpu", 0, 0, u64::MAX)
        .expect("columnar chunk decodes back to points");
    let want: Vec<(u64, f64)> = POINTS.iter().map(|(ts, v)| (*ts, *v as f64)).collect();
    assert_eq!(got, want, "read-back must return the ingested points");
}

#[test]
fn non_columnar_hypertable_seals_row_oriented() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    seed(
        &rt,
        "CREATE HYPERTABLE mem TIME_COLUMN ts CHUNK_INTERVAL '1h' NO COLUMNAR",
        "mem",
    );

    let sealed = rt.seal_hypertable_chunks("mem").expect("seal mem");
    assert_eq!(sealed, 0, "opted-out chunks must not seal columnar");
    assert_eq!(
        rt.columnar_chunk_count("mem"),
        0,
        "row-sealed chunk must NOT carry a columnar_page"
    );
    assert!(
        rt.columnar_chunk_points("mem", 0, 0, u64::MAX).is_none(),
        "row-sealed chunk exposes no columnar block"
    );
    let got = rt
        .read_bridge_points("mem", 0, u64::MAX)
        .expect("row bridge");
    let want: Vec<(u64, f64)> = POINTS.iter().map(|(ts, v)| (*ts, *v as f64)).collect();
    assert_eq!(got, want, "opted-out analytical reads fall back to rows");
}

#[test]
fn automatic_columnar_skips_tiny_chunks_until_they_cross_the_floor() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query("CREATE HYPERTABLE tiny TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("create hypertable");

    for (ts, value) in &POINTS[..3] {
        rt.execute_query(&format!(
            "INSERT INTO tiny (ts, value) VALUES ({ts}, {value})"
        ))
        .expect("insert under floor");
    }
    assert_eq!(
        rt.seal_hypertable_chunks("tiny").expect("seal under floor"),
        0,
        "under-floor chunks are skipped, not row-sealed"
    );
    assert_eq!(rt.columnar_chunk_count("tiny"), 0);

    for (ts, value) in &POINTS[3..4] {
        rt.execute_query(&format!(
            "INSERT INTO tiny (ts, value) VALUES ({ts}, {value})"
        ))
        .expect("insert crossing floor");
    }
    assert_eq!(
        rt.seal_hypertable_chunks("tiny")
            .expect("seal after crossing floor"),
        1,
        "the same collection is picked up once it crosses the floor"
    );
    assert_eq!(rt.columnar_chunk_count("tiny"), 1);
}

#[test]
fn automatic_columnar_uses_configured_projection_size_floor() {
    let options = RedDBOptions::in_memory().with_columnar_projection_size_floor_rows(5);
    let rt = RedDBRuntime::with_options(options).expect("runtime boots");
    seed(
        &rt,
        "CREATE HYPERTABLE custom_floor TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "custom_floor",
    );

    assert_eq!(
        rt.seal_hypertable_chunks("custom_floor")
            .expect("seal at configured floor"),
        1,
        "five rows should cross a configured five-row floor"
    );
    assert_eq!(rt.columnar_chunk_count("custom_floor"), 1);
}
