use crate::runtime_ext::RuntimeTestExt;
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
    let rt = RedDBRuntime::in_memory().expect("");
    rt.exec("SET CONFIG control_events.retention = 'off'");
    let q = &rt;

    q.exec("CREATE TABLE events (id INTEGER, msg TEXT) WITH timestamps = true");
    for i in 0..5 {
        q.exec(&format!(
            "INSERT INTO events (id, msg) VALUES ({i}, 'old-{i}')"
        ));
    }

    q.exec("ALTER COLLECTION events SET RETENTION 1 s");

    std::thread::sleep(std::time::Duration::from_millis(1_200));

    q.exec("INSERT INTO events (id, msg) VALUES (99, 'fresh')");
    rt.sweep_retention_tick(2);
    rt.sweep_retention_tick(2);
    rt.sweep_retention_tick(2);
    q.exec("ALTER COLLECTION events UNSET RETENTION");

    let after = q.exec("SELECT id FROM events ORDER BY id");
    assert_eq!(after.result.records.len(), 1);
    let surviving_id = after.result.records.first().expect("").get("id").expect("");
    match surviving_id {
        Value::Integer(v) => assert_eq!(*v, 99),
        Value::BigInt(v) => assert_eq!(*v, 99),
        Value::UnsignedInteger(v) => assert_eq!(*v, 99),
        other => panic!("{other:?}"),
    }
}

#[test]
fn red_retention_exposes_sweeper_state_columns() {
    let rt = RedDBRuntime::in_memory().expect("");
    let q = &rt;

    q.exec("CREATE TABLE events (id INTEGER, msg TEXT) WITH timestamps = true");

    for i in 0..3 {
        q.exec(&format!(
            "INSERT INTO events (id, msg) VALUES ({i}, 'r-{i}')"
        ));
    }

    q.exec("ALTER COLLECTION events SET RETENTION 1 s");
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
        .expect("");
    let row = result.result.records.first().expect("");
    assert!(row.get("last_sweep_at").is_some());
    assert!(row.get("rows_swept_total").is_some());
    assert!(row.get("current_rows_pending_sweep_estimate").is_some());

    match row.get("rows_swept_total").unwrap() {
        Value::UnsignedInteger(c) => assert!(*c >= 3),
        Value::Integer(c) => assert!(*c >= 3),
        other => panic!("{other:?}"),
    }

    match row.get("last_sweep_at").unwrap() {
        Value::TimestampMs(t) => assert!(*t > 0),
        Value::BigInt(t) => assert!(*t > 0),
        Value::UnsignedInteger(t) => assert!(*t > 0),
        other => panic!("{other:?}"),
    }
}

#[test]
fn sweeper_after_restart_continues_to_reclaim_via_wal() {
    let dir = unique_dir("retention-sweeper-restart");
    let data_path = dir.join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        let q = &rt;
        q.exec("CREATE TABLE events (id INTEGER, msg TEXT) WITH timestamps = true");
        for i in 0..4 {
            q.exec(&format!(
                "INSERT INTO events (id, msg) VALUES ({i}, 'r-{i}')"
            ));
        }
        q.exec("ALTER COLLECTION events SET RETENTION 1 s");
        std::thread::sleep(std::time::Duration::from_millis(1_200));
        rt.sweep_retention_tick(1_000);
        q.exec("ALTER COLLECTION events UNSET RETENTION");
        let after = q.exec("SELECT id FROM events");
        assert_eq!(after.result.records.len(), 0);
    }
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
        let q = &rt;
        let after = q.exec("SELECT id FROM events");
        assert_eq!(after.result.records.len(), 0);
    }
}

#[test]
fn create_materialized_view_with_retention_is_accepted() {
    let rt = RedDBRuntime::in_memory().expect("");
    let q = &rt;
    q.exec("CREATE TABLE base (id INTEGER, msg TEXT)");
    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW v_recent \
                WITH RETENTION 7 DAYS AS SELECT * FROM base"
            .into(),
    })
    .expect("");
    let err = q.exec_err("CREATE VIEW v_bad WITH RETENTION 7 DAYS AS SELECT * FROM base");
    assert!(err.to_string().to_ascii_lowercase().contains("retention"));
}
