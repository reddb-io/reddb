use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn seed(rows: u64) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("create");
    for start in (0..rows).step_by(500) {
        let values = (start..rows.min(start + 500))
            .map(|i| format!("({}, {})", timestamp(i), (i * 17) % 1009))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO cpu (ts, value) VALUES {values}"))
            .expect("insert");
    }
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect("seal"), 1);
    rt
}

fn timestamp(i: u64) -> u64 {
    if i < 25_000 {
        i
    } else {
        i + 75_000
    }
}

#[test]
#[ignore = "release SQL latency comparison"]
fn sql_range_latency() {
    let rt = seed(50_000);
    let hits = rt.result_cache_metrics().0;
    for (window, lo, hi) in [
        ("empty", 25_000, 99_999),
        ("narrow", 12_345, 12_444),
        ("wide", 5_000, 119_999),
    ] {
        let selected = (0..50_000).filter(|&i| (lo..=hi).contains(&timestamp(i)));
        let count = selected.clone().count() as i64;
        let sum = if count == 0 {
            Value::Null
        } else {
            Value::Integer(selected.map(|i| ((i * 17) % 1009) as i64).sum())
        };
        for (name, projection, expected) in [
            ("count", "COUNT(*) AS n", vec![("n", Value::Integer(count))]),
            ("sum", "SUM(value) AS total", vec![("total", sum.clone())]),
            (
                "both",
                "COUNT(*) AS n, SUM(value) AS total",
                vec![("n", Value::Integer(count)), ("total", sum.clone())],
            ),
        ] {
            let sql = format!("SELECT {projection} FROM cpu WHERE ts BETWEEN {lo} AND {hi}");
            let mut times = Vec::new();
            for iteration in 0..36 {
                let start = std::time::Instant::now();
                let result = rt
                    .execute_query(std::hint::black_box(&sql))
                    .expect("execute SQL")
                    .result;
                let elapsed = start.elapsed().as_nanos();
                assert_eq!(result.records.len(), 1, "{sql}: {result:?}");
                for (key, value) in &expected {
                    assert_eq!(result.records[0].get(key), Some(value), "{sql}: {result:?}");
                }
                if iteration >= 5 {
                    times.push(elapsed);
                }
            }
            times.sort_unstable();
            println!("sql_ns,{window},{name},{},{}", times[15], times[29]);
        }
    }
    assert_eq!(hits, rt.result_cache_metrics().0);
}
