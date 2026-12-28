use reddb_server::runtime::{
    reset_timeseries_tag_index_observability, timeseries_tag_index_observed_points,
};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(db: &RedDBRuntime, sql: &str) {
    db.execute_query(sql).expect(sql);
}

fn sample(db: &RedDBRuntime, tail: &str) -> Value {
    let sql = format!("SELECT timestamp,value,tags FROM ticks WHERE {tail}");
    let rows = db.execute_query(&sql).expect(&sql).result.records;
    rows[0].get("value").unwrap().clone()
}

#[test]
fn latest_tagged_point_checks_revisions_visibility_and_ties() {
    let open = || {
        let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        run(&db, "SET CONFIG runtime.result_cache.enabled = false");
        run(&db, "CREATE TIMESERIES ticks");
        db
    };
    let db = open();
    let latest = "tags.host='a' ORDER BY timestamp DESC LIMIT 1";
    run(
        &db,
        r#"INSERT INTO ticks (metric,value,tags,timestamp) VALUES
        ('cpu', 1.25, {"host":"a"}, 1796601600000000000),
        ('cpu', 3.25, {"host":"a"}, 1796601602000000000),
        ('cpu', 2.25, {"host":"a"}, 1796601601000000000),
        ('cpu', 4.25, {"host":"b"}, 1796601603000000000)"#,
    );
    assert_eq!(sample(&db, latest), Value::Float(3.25));
    reset_timeseries_tag_index_observability();
    assert_eq!(sample(&db, latest), Value::Float(3.25));
    assert_eq!(timeseries_tag_index_observed_points(), 1);
    assert_eq!(
        sample(
            &db,
            "tags.host='a' AND timestamp < 1796601602000000000 ORDER BY timestamp DESC LIMIT 1"
        ),
        Value::Float(2.25)
    );
    assert_eq!(
        sample(
            &db,
            "tags.host='a' ORDER BY timestamp DESC LIMIT 1 OFFSET 1"
        ),
        Value::Float(2.25)
    );
    run(
        &db,
        "CREATE POLICY limited ON ticks FOR SELECT USING (value < 2)",
    );
    run(&db, "ALTER TABLE ticks ENABLE ROW LEVEL SECURITY");
    assert_eq!(sample(&db, latest), Value::Float(1.25));
    run(&db, "DROP POLICY limited ON ticks");
    run(&db, "ALTER TABLE ticks DISABLE ROW LEVEL SECURITY");
    run(
        &db,
        r#"INSERT INTO ticks (metric,value,tags,timestamp) VALUES
        ('cpu', 5.25, {"host":"a"}, 1796601604000000000)"#,
    );
    assert_eq!(sample(&db, latest), Value::Float(5.25));
    run(&db, "ALTER TABLE ticks SET APPEND_ONLY = false");
    run(
        &db,
        "DELETE FROM ticks WHERE timestamp = 1796601604000000000",
    );
    assert_eq!(sample(&db, latest), Value::Float(3.25));
    run(
        &db,
        r#"INSERT INTO ticks (metric,value,tags,timestamp) VALUES
        ('cpu', 6.25, {"host":"a"}, 1796601605000000000),
        ('cpu', 7.25, {"host":"a"}, 1796601605000000000)"#,
    );
    assert_eq!(
        sample(&db, latest),
        sample(&db, "tags.host='a' ORDER BY timestamp DESC LIMIT 2")
    );
    run(
        &db,
        r#"INSERT INTO ticks (metric,value,tags,timestamp) VALUES
        ('mem', 8.25, {"host":"a"}, 1796601606000000000)"#,
    );
    assert_eq!(sample(&db, latest), Value::Float(8.25));
    drop(db);
    let other = open();
    run(
        &other,
        r#"INSERT INTO ticks (metric,value,tags,timestamp) VALUES
        ('cpu', 9.25, {"host":"a"}, 1796601600000000000)"#,
    );
    assert_eq!(sample(&other, latest), Value::Float(9.25));
}
