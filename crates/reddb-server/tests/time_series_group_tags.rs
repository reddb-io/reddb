use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn seed(db: &RedDBRuntime) {
    db.execute_query("CREATE TIMESERIES ts").unwrap();
    db.execute_query(
        r#"INSERT INTO ts (metric, value, tags, timestamp) VALUES
            ('cpu', 1, {"host":"a","value":2,"kind":1},   1796601600000000000),
            ('cpu', 2, {"host":"b","value":5,"kind":"1"}, 1796601601000000000),
            ('cpu', 3, {"host":"a","kind":true},          1796601660000000000),
            ('cpu', 4, {},                                1796601661000000000)"#,
    )
    .unwrap();
}

fn check_groups(db: &RedDBRuntime) {
    for sql in [
        "SELECT tags.host AS host, COUNT(*) AS n FROM ts GROUP BY tags.host",
        "SELECT tags.host AS host, COUNT(*) AS n FROM ts GROUP BY host",
        "SELECT ts.tags.host AS host, COUNT(*) AS n FROM ts GROUP BY ts.tags.host",
        "SELECT t.tags.host AS host, COUNT(*) AS n FROM ts AS t WHERE metric = 'cpu' GROUP BY t.tags.host",
    ] {
        let rows = db.execute_query(sql).expect(sql).result.records;
        assert_eq!(rows.len(), 3, "{sql}");
        for (host, n) in [(Value::text("a"), 2), (Value::text("b"), 1), (Value::Null, 1)] {
            assert!(
                rows.iter().any(|row| row.get("host") == Some(&host)
                    && row.get("n") == Some(&Value::Integer(n))),
                "{sql} missing {host:?} with {n} rows"
            );
        }
    }
    let rows = db
        .execute_query(
            "SELECT tags.host AS host, time_bucket(1m) AS bucket, COUNT(*) AS n FROM ts
             GROUP BY tags.host, time_bucket(1m)",
        )
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 4);
    for (host, bucket) in [
        (Value::text("a"), 1_796_601_600_000_000_000),
        (Value::text("b"), 1_796_601_600_000_000_000),
        (Value::text("a"), 1_796_601_660_000_000_000),
        (Value::Null, 1_796_601_660_000_000_000),
    ] {
        assert!(rows.iter().any(|row| {
            row.get("host") == Some(&host)
                && row.get("bucket") == Some(&Value::UnsignedInteger(bucket))
                && row.get("n") == Some(&Value::Integer(1))
        }));
    }
}

#[test]
fn tag_groups_and_time_buckets_survive_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("groups.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    let db = open();
    seed(&db);
    check_groups(&db);
    db.checkpoint().unwrap();
    drop(db);
    check_groups(&open());
}

#[test]
fn tag_aggregates_keep_scalar_types_and_do_not_read_sample_fields() {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    seed(&db);
    let rows = db
        .execute_query("SELECT tags.kind AS kind, COUNT(*) AS n FROM ts GROUP BY tags.kind")
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 4);
    for kind in [
        Value::Integer(1),
        Value::text("1"),
        Value::Boolean(true),
        Value::Null,
    ] {
        assert!(
            rows.iter().any(|row| row.get("kind") == Some(&kind)),
            "{kind:?}"
        );
    }
    let rows = db
        .execute_query(
            "SELECT COUNT(tags.value) AS present, SUM(tags.value) AS total,
                    SUM(value) AS samples, COUNT(t.tags.host) AS hosts FROM ts AS t",
        )
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("present"), Some(&Value::Integer(2)));
    assert_eq!(rows[0].get("hosts"), Some(&Value::Integer(3)));
    assert!(matches!(
        rows[0].get("total"),
        Some(Value::Float(7.0) | Value::Integer(7))
    ));
    assert!(matches!(
        rows[0].get("samples"),
        Some(Value::Float(10.0) | Value::Integer(10))
    ));
    let rows = db
        .execute_query(
            "SELECT tags.value AS tag_value, COUNT(*) AS n FROM ts
             WHERE tags.host = 'a' GROUP BY tags.value",
        )
        .unwrap()
        .result
        .records;
    assert_eq!(rows.len(), 2);
    for tag in [Value::Integer(2), Value::Null] {
        assert!(rows.iter().any(|row| {
            row.get("tag_value") == Some(&tag) && row.get("n") == Some(&Value::Integer(1))
        }));
    }
}

#[test]
fn missing_series_is_an_error_but_empty_tags_form_a_null_group() {
    let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    db.execute_query("CREATE TIMESERIES ts").unwrap();
    db.execute_query("INSERT INTO ts (metric,value,tags) VALUES ('cpu',1,{})")
        .unwrap();
    let group = "SELECT tags.host AS host, COUNT(*) AS n FROM ts GROUP BY tags.host";
    db.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    let rows = db.execute_query(group).unwrap().result.records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("host"), Some(&Value::Null));
    assert_eq!(rows[0].get("n"), Some(&Value::Integer(1)));

    let dictionary = db
        .db()
        .store()
        .get_collection("red.timeseries.series")
        .unwrap();
    let mut entry = None;
    dictionary
        .try_for_each_entity(usize::MAX, |row| {
            entry = Some(row.id);
            false
        })
        .unwrap();
    assert!(dictionary.delete(entry.unwrap()).unwrap());
    for sql in [
        group,
        "SELECT COUNT(tags.value) AS n FROM ts WHERE metric = 'cpu'",
        "SELECT COUNT(*) AS n FROM ts WHERE tags.host IS NULL",
    ] {
        let error = db.execute_query(sql).err().expect(sql).to_string();
        assert!(
            error.contains("tags of series") && error.contains("missing"),
            "{sql}: {error}"
        );
    }
    let rows = db
        .execute_query("SELECT SUM(value) AS total FROM ts WHERE metric = 'cpu'")
        .unwrap()
        .result
        .records;
    assert!(matches!(
        rows[0].get("total"),
        Some(Value::Float(1.0) | Value::Integer(1))
    ));
}

#[test]
fn tag_grouping_bounds_dictionary_reads_by_scan_size() {
    use reddb_engine::storage::scan_metrics::capture;

    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("series.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    {
        let db = RedDBRuntime::with_options(options.clone()).unwrap();
        db.execute_query("CREATE TIMESERIES ts").unwrap();
        let points = (0..128)
            .map(|i| {
                format!(
                    r#"('cpu',1,{{"host":"h{i}"}},{})"#,
                    1_796_601_600_000_000_000u64 + i
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        db.execute_query(&format!(
            "INSERT INTO ts (metric,value,tags,timestamp) VALUES {points}"
        ))
        .unwrap();
        db.flush().unwrap();
    }
    let db = RedDBRuntime::with_options(options).unwrap();
    db.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    let store = db.db().store();
    let (_, baseline) = capture(|| {
        for name in ["ts", "red.timeseries.series"] {
            store
                .get_collection(name)
                .unwrap()
                .try_for_each_entity(usize::MAX, |_| true)
                .unwrap();
        }
    });
    assert!(baseline.logical_page_reads > 0);
    for sql in [
        "SELECT tags.host AS host, COUNT(*) AS n FROM ts GROUP BY tags.host",
        "SELECT tags.host AS host, COUNT(*) AS n FROM ts WHERE metric = 'cpu' GROUP BY tags.host",
    ] {
        let (result, work) = capture(|| db.execute_query(sql).expect(sql));
        assert_eq!(result.result.records.len(), 128, "{sql}");
        assert!(
            work.logical_page_reads <= 3 * baseline.logical_page_reads + 16,
            "{sql} read {} pages for {} pages of points and series",
            work.logical_page_reads,
            baseline.logical_page_reads,
        );
    }
}
