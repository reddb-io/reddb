use reddb::application::ExecuteQueryInput;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn wait_for_refresh(rt: &RedDBRuntime, name: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let metadata = rt.materialized_view_metadata();
        let view = metadata
            .iter()
            .find(|view| view.name == name)
            .expect("scheduled view must stay registered");
        assert_eq!(view.last_error, None, "scheduled refresh failed for {name}");
        if view.last_refresh_at_ms > 0 {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "scheduler never refreshed {name}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn scheduled_refresh_ticks_view_and_updates_red_materialized_views() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    let q = &rt;

    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE signups (id INTEGER, name TEXT)".into(),
    })
    .expect("create table");

    q.execute(ExecuteQueryInput {
        query: "INSERT INTO signups (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')".into(),
    })
    .expect("insert source rows");

    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW daily_signups AS \
                SELECT id FROM signups REFRESH EVERY 150 ms"
            .into(),
    })
    .expect("create materialized view");

    wait_for_refresh(&rt, "daily_signups");

    let result = q
        .execute(ExecuteQueryInput {
            query: "SELECT name, query_text, refresh_every_ms, last_refresh_at, \
                    last_refresh_duration_ms, last_error, current_row_count \
                    FROM red.materialized_views WHERE name = 'daily_signups'"
                .into(),
        })
        .expect("select from red.materialized_views");
    let row = result
        .result
        .records
        .first()
        .expect("daily_signups row in red.materialized_views");
    match row.get("refresh_every_ms").expect("refresh_every_ms") {
        Value::UnsignedInteger(ms) => assert_eq!(*ms, 150),
        other => panic!("expected UnsignedInteger refresh_every_ms, got {other:?}"),
    }
    match row.get("current_row_count").expect("current_row_count") {
        Value::UnsignedInteger(c) => assert_eq!(*c, 3),
        other => panic!("expected UnsignedInteger current_row_count, got {other:?}"),
    }
    assert!(
        matches!(row.get("last_error").expect("last_error"), Value::Null),
        "scheduled refresh succeeded — last_error must be NULL"
    );
}

#[test]
fn refresh_failure_preserves_prior_content_and_records_error() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    let q = &rt;

    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE t (id INTEGER)".into(),
    })
    .expect("create source");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO t (id) VALUES (1), (2)".into(),
    })
    .expect("insert");

    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t".into(),
    })
    .expect("create mv");
    q.execute(ExecuteQueryInput {
        query: "REFRESH MATERIALIZED VIEW mv".into(),
    })
    .expect("initial refresh");

    let prior = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "mv")
        .expect("mv metadata");
    assert_eq!(prior.current_row_count, 2);
    assert!(prior.last_error.is_none());

    q.execute(ExecuteQueryInput {
        query: "DROP TABLE t".into(),
    })
    .expect("drop source");

    let err = q
        .execute(ExecuteQueryInput {
            query: "REFRESH MATERIALIZED VIEW mv".into(),
        })
        .expect_err("refresh against missing source must error");
    let _ = err.to_string();

    let after = rt
        .materialized_view_metadata()
        .into_iter()
        .find(|m| m.name == "mv")
        .expect("mv metadata after failure");
    assert!(
        after.last_error.is_some(),
        "failure must populate last_error"
    );
    assert_eq!(
        after.current_row_count, 2,
        "prior content must remain readable after refresh failure"
    );
}

#[test]
fn drop_materialized_view_cleans_up_scheduled_task() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    let q = &rt;

    q.execute(ExecuteQueryInput {
        query: "CREATE TABLE t (id INTEGER)".into(),
    })
    .expect("create");
    q.execute(ExecuteQueryInput {
        query: "INSERT INTO t (id) VALUES (1)".into(),
    })
    .expect("insert");
    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW mv AS SELECT id FROM t REFRESH EVERY 100 ms".into(),
    })
    .expect("create mv");

    wait_for_refresh(&rt, "mv");
    q.execute(ExecuteQueryInput {
        query: "DROP MATERIALIZED VIEW mv".into(),
    })
    .expect("drop mv");

    let after = rt.materialized_view_metadata();
    assert!(
        after.iter().all(|m| m.name != "mv"),
        "dropped view must not remain in red.materialized_views"
    );

    q.execute(ExecuteQueryInput {
        query: "CREATE MATERIALIZED VIEW next_mv AS SELECT id FROM t REFRESH EVERY 100 ms".into(),
    })
    .expect("create a second scheduled view");
    wait_for_refresh(&rt, "next_mv");
    let still_gone = rt.materialized_view_metadata();
    assert!(
        still_gone.iter().all(|m| m.name != "mv"),
        "dropped view must not be re-registered by the scheduler"
    );
}
