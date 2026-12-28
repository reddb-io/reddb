use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;

fn timestamp(i: u64) -> u64 {
    1_796_601_600_000_000_000 + i * 1_000_000_000
}

fn point(i: u64, host: u64, value: u64) -> String {
    format!(
        r#"('cpu',{value}.25,{{"host":"h{host}"}},{})"#,
        timestamp(i)
    )
}

fn run(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn check(rt: &RedDBRuntime, tail: &str, expected: &[u64]) {
    let sql = format!("SELECT timestamp,value,tags FROM ticks WHERE {tail}");
    let rows = run(rt, &sql).result.records;
    assert_eq!(rows.len(), expected.len(), "{sql}");
    for (row, value) in rows.iter().zip(expected) {
        assert_eq!(
            row.get("value"),
            Some(&Value::Float(*value as f64 + 0.25)),
            "{sql}"
        );
    }
}

fn reads(rt: &RedDBRuntime, tail: &str) -> u64 {
    let sql = format!("EXPLAIN ANALYZE SELECT timestamp,value,tags FROM ticks WHERE {tail}");
    match run(rt, &sql).result.records[0].get("logical_page_reads") {
        Some(Value::UnsignedInteger(n)) => *n,
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn tagged_latest_skips_older_pages_and_merges_late_samples() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("ticks.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    let insert = "INSERT INTO ticks (metric,value,tags,timestamp) VALUES";
    {
        let rt = RedDBRuntime::with_options(options.clone()).expect("create");
        run(&rt, "CREATE TIMESERIES ticks");
        for start in (0..4096).step_by(128) {
            let rows = (start..start + 128)
                .map(|i| point(i, if i == 1 { 100 } else { i % 16 }, i))
                .collect::<Vec<_>>();
            run(&rt, &format!("{insert} {}", rows.join(",")));
        }
        rt.flush().expect("checkpoint");
    }
    let rt = RedDBRuntime::with_options(options).expect("reopen");
    run(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    let latest = "tags.host='h0' ORDER BY timestamp DESC LIMIT 1";
    let bounded = format!(
        "tags.host='h0' AND timestamp >= {} AND timestamp < {} ORDER BY timestamp DESC LIMIT 1",
        timestamp(3500),
        timestamp(3800)
    );
    check(&rt, latest, &[4080]);
    check(&rt, &bounded, &[3792]);
    run(&rt, "SET CONFIG stream.executor.max_materialized_rows = 32");
    check(
        &rt,
        "tags.host='h0' AND value < 4040 ORDER BY timestamp DESC LIMIT 1",
        &[4032],
    );
    check(
        &rt,
        "tags.host='h0' AND value < 3800 ORDER BY timestamp DESC LIMIT 1",
        &[3792],
    );
    run(
        &rt,
        "SET CONFIG stream.executor.max_materialized_rows = 1000000",
    );
    let full = reads(&rt, "tags.host='h0' ORDER BY timestamp ASC LIMIT 1");
    for _ in 0..3 {
        check(
            &rt,
            "tags.host='h100' ORDER BY timestamp DESC LIMIT 1",
            &[1],
        );
    }
    assert!(reads(&rt, "timestamp >= 0 ORDER BY timestamp DESC LIMIT 1") * 2 < full);
    for tail in [latest, &bounded] {
        let pages = reads(&rt, tail);
        assert!(pages * 2 < full, "{tail} read {pages} pages of {full}");
    }
    check(
        &rt,
        "tags.host IN ('h0','h1') ORDER BY timestamp DESC LIMIT 3 OFFSET 1",
        &[4080, 4065, 4064],
    );
    check(
        &rt,
        "tags.host='absent' ORDER BY timestamp DESC LIMIT 1",
        &[],
    );
    run(
        &rt,
        &format!(
            "{insert} {},{},{}",
            point(3999, 0, 3999),
            point(4099, 0, 4099),
            point(4100, 15, 4100)
        ),
    );
    let top_three = "tags.host='h0' ORDER BY timestamp DESC LIMIT 3";
    check(&rt, top_three, &[4099, 4080, 4064]);
    check(
        &rt,
        &format!(
            "tags.host='h0' AND timestamp < {} ORDER BY timestamp DESC LIMIT 2",
            timestamp(4000)
        ),
        &[3999, 3984],
    );
    run(&rt, "ALTER TABLE ticks SET APPEND_ONLY = false");
    run(
        &rt,
        &format!("DELETE FROM ticks WHERE timestamp = {}", timestamp(4080)),
    );
    check(&rt, top_three, &[4099, 4064, 4048]);
    run(
        &rt,
        &format!(
            "{insert} ('z_cpu',5101.25,{{\"host\":\"h0\"}},{})",
            timestamp(4099)
        ),
    );
    check(
        &rt,
        "tags.host='h0' ORDER BY timestamp DESC,value DESC LIMIT 1",
        &[5101],
    );
}
