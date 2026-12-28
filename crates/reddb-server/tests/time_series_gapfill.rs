use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TIMESERIES series").unwrap();
    rt.execute_query(
        r#"INSERT INTO series (metric,value,tags,timestamp) VALUES
        ('cpu',12,{"host":"a"},180000000000),
        ('cpu',17,{"host":"b"},120000000000),
        ('cpu',2,{"host":"a"},60000000000),
        ('cpu',6,{"host":"a"},61000000000),
        ('cpu',99,{"host":"a"},300000000000)"#,
    )
    .unwrap();
    rt
}

const BY_HOST: &str = "SELECT tags.host AS host, time_bucket_gapfill(1m) AS bucket,
    AVG(value) AS raw, LOCF(AVG(value)) AS carried, INTERPOLATE(AVG(value)) AS linear
    FROM series WHERE timestamp >= 1000000000 AND timestamp < 300000000000
    GROUP BY tags.host, bucket";

#[test]
fn missing_buckets_are_filled_within_each_series_after_aggregation() {
    let rt = runtime();
    let result = rt
        .execute_query(&format!("{BY_HOST} ORDER BY host, bucket"))
        .unwrap()
        .result;
    assert_eq!(
        result.columns,
        ["host", "bucket", "raw", "carried", "linear"]
    );
    assert_eq!(result.records.len(), 10);
    let rows = &result.records;
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            row.get("host"),
            Some(&Value::text(if i < 5 { "a" } else { "b" }))
        );
        assert_eq!(
            row.get("bucket"),
            Some(&Value::UnsignedInteger((i % 5) as u64 * 60_000_000_000))
        );
    }
    assert_eq!(rows[0].get("carried"), Some(&Value::Null));
    assert_eq!(rows[1].get("raw"), Some(&Value::Float(4.0)));
    assert_eq!(rows[2].get("raw"), Some(&Value::Null));
    assert_eq!(rows[2].get("carried"), Some(&Value::Float(4.0)));
    assert_eq!(rows[2].get("linear"), Some(&Value::Float(8.0)));
    assert_eq!(rows[4].get("linear"), Some(&Value::Null));
    assert_eq!(rows[4].get("carried"), Some(&Value::Float(12.0)));
    assert_eq!(rows[6].get("carried"), Some(&Value::Null));
    assert_eq!(rows[8].get("carried"), Some(&Value::Float(17.0)));
    assert_eq!(rows[8].get("linear"), Some(&Value::Null));
    let page = rt
        .execute_query(&format!(
            "{BY_HOST} ORDER BY host, bucket DESC LIMIT 1 OFFSET 2"
        ))
        .unwrap()
        .result;
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].get("linear"), Some(&Value::Float(8.0)));
    assert_eq!(page.records[0].get("carried"), Some(&Value::Float(4.0)));
    rt.execute_query(
        r#"INSERT INTO series (metric,value,tags,timestamp) VALUES
        ('cpu',9,{"host":"a"},120000000000)"#,
    )
    .unwrap();
    let refreshed = rt
        .execute_query(&format!("{BY_HOST} ORDER BY host, bucket"))
        .unwrap()
        .result;
    for key in ["raw", "carried", "linear"] {
        assert_eq!(refreshed.records[2].get(key), Some(&Value::Float(9.0)));
    }
}

#[test]
fn an_empty_window_keeps_the_selected_schema_without_making_up_series() {
    let rt = runtime();
    let sql = "SELECT time_bucket_gapfill(1m) AS b, LOCF(AVG(value)) AS last_value
               FROM series WHERE timestamp >= 60000000001 AND timestamp < 180000000001
               AND metric = 'absent' GROUP BY time_bucket_gapfill(1m) ORDER BY b";
    let result = rt.execute_query(sql).unwrap().result;
    assert_eq!(result.columns, ["b", "last_value"]);
    assert_eq!(result.records.len(), 3);
    assert!(result
        .records
        .iter()
        .all(|r| r.get("last_value") == Some(&Value::Null)));
    let empty = BY_HOST.replace("GROUP BY", "AND metric = 'absent' GROUP BY");
    let result = rt.execute_query(&empty).unwrap().result;
    assert!(result.records.is_empty());
    assert_eq!(
        result.columns,
        ["host", "bucket", "raw", "carried", "linear"]
    );
}

#[test]
fn bounds_and_series_cardinality_are_checked_before_pagination() {
    let rt = runtime();
    for invalid in [
        BY_HOST.replace("timestamp >= 1000000000 AND ", ""),
        BY_HOST.replace(" AND timestamp < 300000000000", ""),
        BY_HOST.replace("AND timestamp <", "OR timestamp <"),
        BY_HOST.replace("1m", "0m"),
        BY_HOST.replace("AS linear", "AS carried"),
        BY_HOST.replace("tags.host, bucket", "tags.host, time_bucket_gapfill(2m)"),
        BY_HOST.replace("time_bucket_gapfill", "time_bucket"),
        format!("{BY_HOST} ORDER BY absent"),
        format!("{} LIMIT 1", BY_HOST.replace("1m", "1ms")),
    ] {
        assert!(rt.execute_query(&invalid).is_err(), "{invalid}");
    }
    rt.execute_query("SET CONFIG stream.executor.max_materialized_rows = 9")
        .unwrap();
    let error = rt
        .execute_query(&format!("{BY_HOST} LIMIT 1"))
        .err()
        .expect("ten output rows");
    assert!(error.to_string().contains("time_bucket_gapfill"), "{error}");
}

#[test]
fn a_tag_named_metric_and_the_sample_metric_partition_independently() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TIMESERIES readings").unwrap();
    rt.execute_query(
        r#"INSERT INTO readings (metric, value, tags, timestamp) VALUES
        ('cpu',1,{"metric":"edge"},1000000000),
        ('cpu',3,{},1000000000),
        ('ram',7,{"metric":"edge"},1000000000),
        ('cpu',6,{"metric":"core"},1000000000)"#,
    )
    .unwrap();
    let sql = "SELECT metric AS actual_metric, tags.metric AS tag_metric,
        time_bucket_gapfill(1m) AS bucket, LOCF(AVG(value)) AS carried
        FROM readings WHERE timestamp >= $1 AND timestamp < $2
        GROUP BY metric, tags.metric, bucket ORDER BY actual_metric, tag_metric, bucket";
    let bounds = [Value::Integer(0), Value::Integer(120_000_000_000)];
    let rows = rt
        .execute_query_with_params(sql, &bounds)
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 8);
    for (metric, tag, value) in [
        ("cpu", Value::text("core"), 6.0),
        ("cpu", Value::text("edge"), 1.0),
        ("cpu", Value::Null, 3.0),
        ("ram", Value::text("edge"), 7.0),
    ] {
        for bucket in [0, 60_000_000_000] {
            assert!(
                rows.iter()
                    .any(|row| row.get("actual_metric") == Some(&Value::text(metric))
                        && row.get("tag_metric") == Some(&tag)
                        && row.get("bucket") == Some(&Value::UnsignedInteger(bucket))
                        && row.get("carried") == Some(&Value::Float(value))),
                "{metric} {tag:?} {bucket}"
            );
        }
    }
    rt.execute_query("SET CONFIG stream.executor.max_materialized_rows = 2")
        .unwrap();
    let error = rt
        .execute_query_with_params(&format!("{sql} LIMIT 1"), &bounds)
        .err()
        .expect("third sparse group");
    assert!(
        error
            .to_string()
            .contains("executor=time_bucket_gapfill current=3 limit=2"),
        "{error}"
    );
}
