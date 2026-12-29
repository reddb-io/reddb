#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::application::ExecuteQueryInput;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn unique_dir(prefix: &str) -> support::TempDataDir {
    support::temp_data_dir(prefix)
}

#[test]
fn sweeper_drains_expired_rows_in_batches_and_leaves_fresh_rows() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    rt.execute_query("SET CONFIG control_events.retention = 'off'")
        .expect("disable retention on the control-event ledger");
    let q = &rt;

    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE events (id INTEGER, msg TEXT) WITH timestamps = true".into(),
    })
    .expect("create events");

    for i in 0..5 {
        q.execute(ExecuteQueryInput {
            query: format!("INSERT INTO events (id, msg) VALUES ({i}, 'old-{i}')"),
        })
        .expect("insert old row");
    }

    q.execute(ExecuteQueryInput {
        query: "ALTER COLLECTION events SET RETENTION 1 s".into(),
    })
    .expect("set retention");

    std::thread::sleep(std::time::Duration::from_millis(1_200));

    q.execute(ExecuteQueryInput {
        query: "INSERT INTO events (id, msg) VALUES (99, 'fresh')".into(),
    })
    .expect("insert fresh row");

    rt.sweep_retention_tick(2);
    rt.sweep_retention_tick(2);
    rt.sweep_retention_tick(2);

    q.execute(ExecuteQueryInput {
        query: "ALTER COLLECTION events UNSET RETENTION".into(),
    })
    .expect("unset retention");

    let after = q
        .execute(ExecuteQueryInput {
            query: "SELECT id FROM events ORDER BY id".into(),
        })
        .expect("select after sweep");
    assert_eq!(
        after.result.records.len(),
        1,
        "sweeper must reclaim every expired row and leave fresh rows"
    );
    let surviving_id = after
        .result
        .records
        .first()
        .expect("one row remains")
        .get("id")
        .expect("id column");
    match surviving_id {
        Value::Integer(v) => assert_eq!(*v, 99),
        Value::BigInt(v) => assert_eq!(*v, 99),
        Value::UnsignedInteger(v) => assert_eq!(*v, 99),
        other => panic!("unexpected id type {other:?}"),
    }
}

#[test]
fn red_retention_exposes_sweeper_state_columns() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    let q = &rt;

    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE events (id INTEGER, msg TEXT) WITH timestamps = true".into(),
    })
    .expect("create events");

    for i in 0..3 {
        q.execute(ExecuteQueryInput {
            query: format!("INSERT INTO events (id, msg) VALUES ({i}, 'r-{i}')"),
        })
        .expect("insert");
    }

    q.execute(ExecuteQueryInput {
        query: "ALTER COLLECTION events SET RETENTION 1 s".into(),
    })
    .expect("set retention");
    std::thread::sleep(std::time::Duration::from_millis(1_200));

    rt.sweep_retention_tick(1_000);

    let result = q
        .execute(ExecuteQueryInput {
            query: "SELECT name, retention_duration, oldest_row_ts, \
                    expired_row_count_estimate, last_sweep_at, \
                    rows_swept_total, current_rows_pending_sweep_estimate \
                    FROM red.retention WHERE name = 'events'"
                .into(),
        })
        .expect("select red.retention");
    let row = result
        .result
        .records
        .first()
        .expect("events row in red.retention");

    assert!(
        row.get("last_sweep_at").is_some(),
        "last_sweep_at column missing"
    );
    assert!(
        row.get("rows_swept_total").is_some(),
        "rows_swept_total column missing"
    );
    assert!(
        row.get("current_rows_pending_sweep_estimate").is_some(),
        "current_rows_pending_sweep_estimate column missing"
    );

    match row.get("rows_swept_total").unwrap() {
        Value::UnsignedInteger(c) => assert!(*c >= 3, "expected ≥3 rows swept, got {c}"),
        Value::Integer(c) => assert!(*c >= 3, "expected ≥3 rows swept, got {c}"),
        other => panic!("rows_swept_total wrong type {other:?}"),
    }

    match row.get("last_sweep_at").unwrap() {
        Value::TimestampMs(t) => assert!(*t > 0, "last_sweep_at must be populated"),
        Value::BigInt(t) => assert!(*t > 0),
        Value::UnsignedInteger(t) => assert!(*t > 0),
        other => panic!("last_sweep_at wrong type {other:?}"),
    }
}

#[test]
fn sweeper_after_restart_continues_to_reclaim_via_wal() {
    let dir = unique_dir("retention-sweeper-restart");
    let data_path = dir.join("data.rdb");

    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("open primary");
        let q = &rt;
        q.execute(ExecuteQueryInput {
            query: "CREATE TABLE events (id INTEGER, msg TEXT) WITH timestamps = true".into(),
        })
        .expect("create events");
        for i in 0..4 {
            q.execute(ExecuteQueryInput {
                query: format!("INSERT INTO events (id, msg) VALUES ({i}, 'r-{i}')"),
            })
            .expect("insert");
        }
        q.execute(ExecuteQueryInput {
            query: "ALTER COLLECTION events SET RETENTION 1 s".into(),
        })
        .expect("set retention");
        std::thread::sleep(std::time::Duration::from_millis(1_200));
        rt.sweep_retention_tick(1_000);

        q.execute(ExecuteQueryInput {
            query: "ALTER COLLECTION events UNSET RETENTION".into(),
        })
        .expect("unset");
        let after = q
            .execute(ExecuteQueryInput {
                query: "SELECT id FROM events".into(),
            })
            .expect("select");
        assert_eq!(
            after.result.records.len(),
            0,
            "primary should have physically swept all expired rows"
        );
    }

    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("reopen");
        let q = &rt;
        let after = q
            .execute(ExecuteQueryInput {
                query: "SELECT id FROM events".into(),
            })
            .expect("select after replay");
        assert_eq!(
            after.result.records.len(),
            0,
            "WAL replay must reproduce the sweeper's physical deletes"
        );
    }
}

#[test]
fn create_materialized_view_with_retention_is_accepted() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE base (id INTEGER, msg TEXT)".into(),
    })
    .expect("create base");
    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW v_recent \
                WITH RETENTION 7 DAYS AS SELECT * FROM base"
            .into(),
    })
    .expect("create materialized view with retention");

    let err = q
        .execute(ExecuteQueryInput {
            query: "CREATE VIEW v_bad WITH RETENTION 7 DAYS AS SELECT * FROM base".into(),
        })
        .expect_err("non-materialised view must reject WITH RETENTION");
    assert!(
        err.to_string().to_ascii_lowercase().contains("retention"),
        "expected RETENTION error, got: {err}"
    );
}
