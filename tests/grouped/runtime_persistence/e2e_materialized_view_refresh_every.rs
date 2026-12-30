use crate::runtime_ext::RuntimeTestExt;
use reddb::application::ExecuteQueryInput;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn wait_for_refresh(rt: &RedDBRuntime, name: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let metadata = rt.materialized_view_metadata();
        let view = metadata.iter().find(|view| view.name == name).expect("");
        assert_eq!(view.last_error, None);
        if view.last_refresh_at_ms > 0 {
            return;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn scheduled_refresh_ticks_view_and_updates_red_materialized_views() {
    let rt = RedDBRuntime::in_memory().expect("");
    let q = &rt;

    q.exec("CREATE TABLE signups (id INTEGER, name TEXT)");
    q.exec("INSERT INTO signups (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW daily_signups AS \
                SELECT id FROM signups REFRESH EVERY 150 ms"
            .into(),
    })
    .expect("");

    wait_for_refresh(&rt, "daily_signups");
    let result = q
        .execute(ExecuteQueryInput {
            query: "SELECT name, query_text, refresh_every_ms, last_refresh_at, \
                    last_refresh_duration_ms, last_error, current_row_count \
                    FROM red.materialized_views WHERE name = 'daily_signups'"
                .into(),
        })
        .expect("");
    let row = result.result.records.first().expect("");
    match row.get("refresh_every_ms").expect("") {
        Value::UnsignedInteger(ms) => assert_eq!(*ms, 150),
        other => panic!("{other:?}"),
    }
    match row.get("current_row_count").expect("") {
        Value::UnsignedInteger(c) => assert_eq!(*c, 3),
        other => panic!("{other:?}"),
    }
    assert!(matches!(row.get("last_error").expect(""), Value::Null));
}

#[test]
fn refresh_failure_preserves_prior_content_and_records_error() {
    let rt = RedDBRuntime::in_memory().expect("");
    let q = &rt;

    q.exec("CREATE TABLE t (id INTEGER)");
    q.exec("INSERT INTO t (id) VALUES (1), (2)");
    q.exec("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t");
    q.exec("REFRESH MATERIALIZED VIEW mv");

    let prior = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "mv")
        .expect("");
    assert_eq!(prior.current_row_count, 2);
    assert!(prior.last_error.is_none());
    q.exec("DROP TABLE t");
    let err = q.exec_err("REFRESH MATERIALIZED VIEW mv");
    let _ = err.to_string();

    let after = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "mv")
        .expect("");
    assert!(after.last_error.is_some());
    assert_eq!(after.current_row_count, 2);
}

#[test]
fn drop_materialized_view_cleans_up_scheduled_task() {
    let rt = RedDBRuntime::in_memory().expect("");
    let q = &rt;

    q.exec("CREATE TABLE t (id INTEGER)");
    q.exec("INSERT INTO t (id) VALUES (1)");
    q.exec("CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY 100 ms");

    wait_for_refresh(&rt, "mv");
    q.exec("DROP MATERIALIZED VIEW mv");
    let after = rt.materialized_view_metadata();
    assert!(after.iter().all(|m| m.name != "mv"));
    q.exec("CREATE MATERIALIZED VIEW next_mv AS SELECT id FROM t REFRESH EVERY 100 ms");
    wait_for_refresh(&rt, "next_mv");
    let still_gone = rt.materialized_view_metadata();
    assert!(still_gone.iter().all(|m| m.name != "mv"));
}
