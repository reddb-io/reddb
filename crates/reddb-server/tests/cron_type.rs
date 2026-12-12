use reddb_file::{
    decode_published_database_header, FILE_CAPABILITY_CRON, PAGED_SUPERBLOCK_SLOT_SIZE,
};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::path::Path;

fn execute(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

fn execute_params(rt: &RedDBRuntime, sql: &str, params: &[Value]) -> RuntimeQueryResult {
    rt.execute_query_with_params(sql, params)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

fn open_paged(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("native paged profile"),
    )
    .expect("open database")
}

fn timestamp(iso: &str) -> Value {
    reddb_types::coerce::coerce(iso, reddb_types::DataType::TimestampMs, None)
        .expect("test timestamp")
}

#[test]
fn occurrences_expand_filtered_rules_before_order_offset_and_limit() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    execute(&rt, "CREATE TABLE bookings (id INTEGER PRIMARY KEY, room INTEGER, schedule CRON('America/New_York'))");
    execute(&rt, "INSERT INTO bookings (id, room, schedule) VALUES (1, 7, '30 1 * * *'), (2, 7, '45 1 * * *'), (3, 8, '* * * * *'), (4, 7, NULL)");
    execute(&rt, "CREATE INDEX by_room ON bookings (room)");
    let window = [
        timestamp("2026-11-01T05:30:00Z"),
        timestamp("2026-11-01T06:45:00Z"),
    ];

    let result = execute_params(
        &rt,
        "SELECT id, cron_occurrences(schedule, $1, $2) AS at_time FROM bookings WHERE room = 7 ORDER BY at_time OFFSET 1",
        &window,
    )
    .result;
    assert_eq!(result.columns, ["id", "at_time"]);
    let rows = result.records;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(2)));
    assert_eq!(
        rows[0].get("at_time"),
        Some(&timestamp("2026-11-01T05:45:00Z"))
    );
    assert_eq!(rows[1].get("id"), Some(&Value::Integer(1)));
    assert_eq!(
        rows[1].get("at_time"),
        Some(&timestamp("2026-11-01T06:30:00Z"))
    );

    let limited = execute_params(
        &rt,
        "SELECT cron_occurrences(CRON('* * * * *'), $1, $2) AS t LIMIT 1 OFFSET 2",
        &window,
    )
    .result
    .records;
    assert_eq!(limited.len(), 1);
    assert_eq!(
        limited[0].get("t"),
        Some(&timestamp("2026-11-01T05:32:00Z"))
    );

    let sql = "SELECT cron_occurrences(schedule, $1, $2) AS t FROM bookings WHERE id = 1";
    assert!(rt
        .execute_query_with_params(sql, &[window[1].clone(), window[0].clone()])
        .is_err());
    assert!(
        execute_params(&rt, sql, &[window[0].clone(), window[0].clone()])
            .result
            .records
            .is_empty()
    );

    execute(&rt, "SET CONFIG stream.executor.max_materialized_rows = 2");
    assert!(rt
        .execute_query_with_params("SELECT cron_occurrences(schedule, $1, $2) AS t FROM bookings WHERE room = 7 ORDER BY t", &window)
        .is_err());
    let first = execute_params(
        &rt,
        "SELECT cron_occurrences(schedule, $1, $2) AS t FROM bookings WHERE room = 8 ORDER BY t LIMIT 1",
        &window,
    );
    assert_eq!(first.result.records[0].get("t"), Some(&window[0]));
    let outer = execute_params(
        &rt,
        "SELECT t FROM (SELECT cron_occurrences(schedule, $1, $2) AS t FROM bookings WHERE id = 1) AS agenda ORDER BY t DESC LIMIT 1",
        &window,
    )
    .result
    .records;
    assert_eq!(outer.len(), 1);
    assert_eq!(outer[0].get("t"), Some(&timestamp("2026-11-01T06:30:00Z")));
}

#[test]
fn first_conflict_includes_carry_in_and_respects_visibility_and_updates() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    execute(&rt, "CREATE TABLE bookings (id INTEGER PRIMARY KEY, room INTEGER, schedule CRON, duration_ms INTEGER)");
    execute(&rt, "INSERT INTO bookings (id, room, schedule, duration_ms) VALUES (1,7,'30 23 * * *',1800000),(2,7,'45 23 * * *',3600000),(3,8,'0 23 * * *',7200000),(4,7,'30 0 * * *',900000)");
    execute(
        &rt,
        "CREATE POLICY visible ON bookings FOR SELECT USING (room = 7)",
    );
    execute(&rt, "ALTER TABLE bookings ENABLE ROW LEVEL SECURITY");
    execute(
        &rt,
        "CREATE INDEX calendar ON bookings (schedule) USING CRON",
    );

    let window = [
        timestamp("2026-11-27T00:00:00Z"),
        timestamp("2026-11-27T00:30:00Z"),
    ];
    let bounds = [
        window[0].clone(),
        window[1].clone(),
        timestamp("2026-11-26T22:00:00.001Z"),
    ];
    let indexed = execute_params(
        &rt,
        "SELECT id, cron_occurrences(schedule, $1 - duration_ms + 1, $2) AS begins_at FROM bookings WHERE cron_overlaps(schedule, $3, $2) ORDER BY begins_at, id LIMIT 1",
        &bounds,
    )
    .result
    .records;
    assert_eq!(indexed.len(), 1);
    assert_eq!(indexed[0].get("id"), Some(&Value::Integer(2)));

    let sql = "SELECT id, cron_occurrences(schedule, $1 - duration_ms + 1, $2) AS begins_at FROM bookings ORDER BY begins_at, id LIMIT 1";
    let rows = execute_params(&rt, sql, &window).result.records;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(2)));
    assert_eq!(
        rows[0].get("begins_at"),
        Some(&timestamp("2026-11-26T23:45:00Z"))
    );

    execute(
        &rt,
        "CREATE POLICY editable ON bookings FOR UPDATE USING (room = 7)",
    );
    execute(
        &rt,
        "UPDATE bookings SET schedule = '0 3 * * *' WHERE id = 2",
    );
    assert!(execute_params(&rt, sql, &window).result.records.is_empty());
}

#[test]
fn cron_type_uses_column_default_and_filters_prepared_windows_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cron.rdb");
    {
        let rt = open_paged(&path);
        execute(
            &rt,
            "CREATE TABLE jobs (id INTEGER PRIMARY KEY, schedule CRON('America/Sao_Paulo'))",
        );
        rt.checkpoint().unwrap();
    }
    let data = std::fs::read(&path).unwrap();
    for slot in data.chunks_exact(PAGED_SUPERBLOCK_SLOT_SIZE).take(2) {
        assert_ne!(
            decode_published_database_header(slot)
                .unwrap()
                .required_capabilities
                & FILE_CAPABILITY_CRON,
            0
        );
    }
    {
        let rt = open_paged(&path);
        execute(&rt, "INSERT INTO jobs (id, schedule) VALUES (1, '0 9 * * 1-5'), (2, CAST(CRON('0 9 * * 1-5', 'America/New_York') AS CRON)), (3, NULL)");
        assert!(rt
            .execute_query("INSERT INTO jobs (id, schedule) VALUES (4, '60 9 * * *')")
            .is_err());
        assert!(rt
            .execute_query("UPDATE jobs SET schedule = 'invalid' WHERE id = 1")
            .is_err());
        execute(
            &rt,
            "UPDATE jobs SET schedule = '15 9 * * 1-5' WHERE id = 1",
        );
        let rows = execute(&rt, "SELECT id, schedule FROM jobs ORDER BY id")
            .result
            .records;
        assert_eq!(
            rows[0].get("schedule").unwrap().display_string(),
            "15 9 * * 1-5 [America/Sao_Paulo]"
        );
    }

    let rt = open_paged(&path);
    let persisted = execute(&rt, "SELECT id, schedule FROM jobs ORDER BY id")
        .result
        .records;
    assert_eq!(persisted.len(), 3);
    assert_eq!(
        persisted[0].get("schedule").unwrap().display_string(),
        "15 9 * * 1-5 [America/Sao_Paulo]"
    );

    let (start, end) = (
        timestamp("2026-11-27T12:14:59.999Z"),
        timestamp("2026-11-27T12:15:00.001Z"),
    );
    let projected = execute_params(
        &rt,
        "SELECT id, cron_overlaps(schedule, $1, $2) AS in_window FROM jobs ORDER BY id",
        &[start.clone(), end.clone()],
    )
    .result
    .records;
    assert_eq!(projected[0].get("in_window"), Some(&Value::Boolean(true)));
    assert_eq!(projected[1].get("in_window"), Some(&Value::Boolean(false)));
    assert_eq!(projected[2].get("in_window"), Some(&Value::Null));

    let rows = execute_params(
        &rt,
        "SELECT id, schedule, cron_next(schedule, $1) AS first_occurrence FROM jobs WHERE cron_overlaps(schedule, $1, $2) ORDER BY id",
        &[start, end],
    )
    .result
    .records;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
    assert_eq!(
        rows[0].get("first_occurrence"),
        Some(&timestamp("2026-11-27T12:15:00Z"))
    );
    assert_eq!(
        rows[0].get("schedule").unwrap().display_string(),
        "15 9 * * 1-5 [America/Sao_Paulo]"
    );

    let rows = execute(
        &rt,
        "SELECT schedule, cron_next(schedule, CAST('2026-11-27T12:00:00Z' AS TIMESTAMPTZ)) AS first_occurrence FROM jobs WHERE id = 2",
    )
    .result
    .records;
    assert_eq!(
        rows[0].get("schedule").unwrap().display_string(),
        "0 9 * * 1-5 [America/New_York]"
    );
    assert_eq!(
        rows[0].get("first_occurrence"),
        Some(&timestamp("2026-11-27T14:00:00Z"))
    );
}

#[test]
fn cron_uses_utc_without_a_column_modifier_and_rejects_invalid_zones_and_windows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    for sql in [
        "CREATE TABLE bad (schedule CRON('America/Missing'))",
        "CREATE TABLE bad (schedule CRON(3))",
        "CREATE TABLE bad (schedule CRON('UTC', 'UTC'))",
    ] {
        assert!(rt.execute_query(sql).is_err(), "{sql}");
    }
    execute(
        &rt,
        "CREATE TABLE jobs (id BIGINT PRIMARY KEY, schedule CRON)",
    );
    execute(
        &rt,
        "INSERT INTO jobs (id, schedule) VALUES (1, '0 9 * * *')",
    );
    assert_eq!(
        execute(&rt, "SELECT schedule FROM jobs").result.records[0]
            .get("schedule")
            .unwrap()
            .display_string(),
        "0 9 * * * [UTC]"
    );
    assert!(matches!(
        execute(
            &rt,
            "SELECT cron_next(schedule, NOW()) AS next_run FROM jobs"
        )
        .result
        .records[0]
            .get("next_run"),
        Some(Value::TimestampMs(_))
    ));
    let args = [
        timestamp("2026-11-27T09:00:01Z"),
        timestamp("2026-11-27T09:00:00Z"),
    ];
    assert!(rt
        .execute_query_with_params(
            "SELECT id FROM jobs WHERE cron_overlaps(schedule, $1, $2)",
            &args
        )
        .is_err());
}

#[test]
fn cron_index_matches_the_scan_after_reopen_and_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indexed-cron.rdb");
    let rt = open_paged(&path);
    execute(
        &rt,
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY, schedule CRON('America/New_York'))",
    );
    execute(&rt, "INSERT INTO jobs (id, schedule) VALUES (1, '30 1 * * *'), (2, '45 1 * * *'), (3, NULL), (4, '30 5 * * * [UTC]'), (5, '30 1 5 * SUN')");
    let select = |rt: &RedDBRuntime, start: &str, end: &str| {
        execute_params(
            rt,
            "SELECT id FROM jobs WHERE cron_overlaps(schedule, $1, $2) ORDER BY id",
            &[timestamp(start), timestamp(end)],
        )
        .result
        .records
        .into_iter()
        .map(|r| r.get("id").cloned().unwrap())
        .collect::<Vec<_>>()
    };
    let windows = [
        ("2026-11-01T05:30:00Z", "2026-11-01T05:30:00.001Z"),
        ("2026-11-01T06:30:00Z", "2026-11-01T06:45:00Z"),
        ("2026-11-01T05:45:00.001Z", "2026-11-01T06:30:00Z"),
        ("2026-03-08T06:00:00Z", "2026-03-09T04:00:00Z"),
        ("2026-10-01T00:00:00Z", "2026-12-01T00:00:00Z"),
    ];
    let expected = windows.map(|(a, b)| select(&rt, a, b));
    assert_eq!(
        expected[0],
        [Value::Integer(1), Value::Integer(4), Value::Integer(5)]
    );
    assert_eq!(expected[1], [Value::Integer(1), Value::Integer(5)]);
    assert!(expected[2].is_empty());
    rt.checkpoint().unwrap();
    for ddl in [
        "CREATE UNIQUE INDEX bad ON jobs (schedule) USING CRON",
        "CREATE INDEX bad ON jobs (id) USING CRON",
        "CREATE INDEX bad ON jobs (schedule, id) USING CRON",
    ] {
        assert!(rt.execute_query(ddl).is_err(), "{ddl}");
    }
    execute(
        &rt,
        "CREATE INDEX schedule_calendar ON jobs (schedule) USING CRON",
    );
    for ((a, b), want) in windows.iter().zip(&expected) {
        assert_eq!(&select(&rt, a, b), want);
    }
    rt.checkpoint().unwrap();
    drop(rt);

    let rt = open_paged(&path);
    let index = rt
        .index_store_ref()
        .find_index_for_column("jobs", "schedule")
        .unwrap();
    assert_eq!(index.name, "schedule_calendar");
    assert_eq!(rt.index_store_ref().entries_indexed(&index), Some(4));
    for ((a, b), want) in windows.iter().zip(&expected) {
        assert_eq!(&select(&rt, a, b), want);
    }
    execute(&rt, "UPDATE jobs SET schedule = '0 0 * * *' WHERE id = 1");
    execute(&rt, "DELETE FROM jobs WHERE id = 4");
    execute(
        &rt,
        "INSERT INTO jobs (id, schedule) VALUES (6, '30 5 * * * [UTC]')",
    );
    let (a, b) = windows[0];
    let after = select(&rt, a, b);
    assert_eq!(after, [Value::Integer(5), Value::Integer(6)]);
    execute(&rt, "BEGIN");
    execute(&rt, "UPDATE jobs SET schedule = '5 5 * * *' WHERE id = 6");
    assert_eq!(select(&rt, a, b), [Value::Integer(5)]);
    execute(&rt, "ROLLBACK");
    assert_eq!(select(&rt, a, b), after);
    execute(&rt, "DROP INDEX schedule_calendar ON jobs");
    assert_eq!(select(&rt, a, b), after);
}

#[test]
fn cron_index_prunes_selective_minutes_and_rechecks_cross_hour_windows() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    execute(&rt, "CREATE TABLE clock_slots (id INTEGER, schedule CRON)");
    execute(
        &rt,
        "CREATE INDEX by_slot ON clock_slots (schedule) USING CRON",
    );
    let values = (0..240)
        .map(|id| format!("({id}, '{} {} * * *')", id % 60, id / 60))
        .collect::<Vec<_>>()
        .join(", ");
    execute(
        &rt,
        &format!("INSERT INTO clock_slots (id, schedule) VALUES {values}"),
    );
    let rid = execute(&rt, "SELECT rid FROM clock_slots WHERE id = 0")
        .result
        .records[0]
        .get("rid")
        .cloned()
        .unwrap();
    assert!(execute_params(
        &rt,
        "SELECT id FROM clock_slots WHERE rid = $3 AND cron_overlaps(schedule, $1, $2)",
        &[
            timestamp("2026-11-01T01:30:00Z"),
            timestamp("2026-11-01T01:31:00Z"),
            rid
        ],
    )
    .result
    .records
    .is_empty());
    let sql = "SELECT id FROM clock_slots WHERE cron_overlaps(schedule, $1, $2) ORDER BY id";
    for (a, b, expected) in [
        ("2026-11-01T01:30:00Z", "2026-11-01T01:31:00Z", vec![90]),
        (
            "2026-11-01T01:58:00Z",
            "2026-11-01T02:02:00Z",
            vec![118, 119, 120, 121],
        ),
    ] {
        let ids: Vec<_> = execute_params(&rt, sql, &[timestamp(a), timestamp(b)])
            .result
            .records
            .iter()
            .map(|r| r.get("id").cloned())
            .collect();
        assert_eq!(
            ids,
            expected
                .into_iter()
                .map(|i| Some(Value::Integer(i)))
                .collect::<Vec<_>>()
        );
    }
}
