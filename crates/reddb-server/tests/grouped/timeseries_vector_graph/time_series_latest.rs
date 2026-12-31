use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn values(db: &RedDBRuntime, sql: &str, column: &str) -> Vec<Value> {
    db.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .result
        .records
        .iter()
        .map(|r| r.get(column).expect(column).clone())
        .collect()
}

fn check_latest(db: &RedDBRuntime) {
    let rows = |tail: &str| values(db, &format!("SELECT value FROM readings {tail}"), "value");
    assert_eq!(
        rows("LATEST ON timestamp PARTITION BY tags.host"),
        [Value::Float(3.25), Value::Float(5.25), Value::Float(6.25)]
    );
    assert_eq!(
        rows("WHERE metric='cpu' LATEST ON timestamp PARTITION BY tags.host LIMIT 1 OFFSET 1"),
        [Value::Float(4.25)]
    );
    assert_eq!(values(db, "SELECT value AS \"metric\" FROM readings r LATEST ON timestamp PARTITION BY metric, r.tags.host", "metric"),
        [Value::Float(3.25), Value::Float(4.25), Value::Float(6.25), Value::Float(5.25)]);
    assert!(rows("WHERE value < 0 LATEST ON timestamp PARTITION BY metric").is_empty());
    assert_eq!(
        rows("latest WHERE latest.value < 2.0"),
        [Value::Float(1.25)]
    );
}

#[test]
fn latest_per_partition_filters_before_ranking_and_paginates_afterward() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("series.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    let db = open();
    db.execute_query("CREATE TIMESERIES readings").unwrap();
    db.execute_query(
        r#"INSERT INTO readings (metric,value,tags,timestamp) VALUES
        ('cpu',3.25,{"host":"a"},1796601600000000003),
        ('cpu',4.25,{"host":"b"},1796601600000000004),
        ('cpu',2.25,{"host":"b"},1796601600000000002),
        ('cpu',1.25,{"host":"a"},1796601600000000001),
        ('ram',5.25,{"host":"b"},1796601600000000005),
        ('cpu',9.25,{"host":null},1796601600000000000),
        ('cpu',6.25,{},1796601600000000006)"#,
    )
    .unwrap();
    check_latest(&db);
    db.checkpoint().unwrap();
    drop(db);
    check_latest(&open());
}
