#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::application::ExecuteQueryInput;
use reddb::RedDBRuntime;

#[test]
fn session_clause_persists_across_restart() {
    let path = support::PersistentDbPath::new("timeseries-session");

    let rt = {
        let rt = path.open_runtime();
        let q = &rt;
        q.execute(ExecuteQueryInput {
            query: "CREATE TIMESERIES events WITH SESSION_KEY user_id SESSION_GAP 30 m".into(),
        })
        .expect("create timeseries with session clause");

        let snapshot = rt.db().catalog_model_snapshot();
        let descriptor = snapshot
            .collections
            .iter()
            .find(|c| c.name == "events")
            .expect("events descriptor present after create");
        assert_eq!(descriptor.session_key.as_deref(), Some("user_id"));
        assert_eq!(descriptor.session_gap_ms, Some(30 * 60_000));

        rt
    };

    {
        let rt = support::checkpoint_and_reopen(&path, rt);
        let snapshot = rt.db().catalog_model_snapshot();
        let descriptor = snapshot
            .collections
            .iter()
            .find(|c| c.name == "events")
            .expect("events descriptor present after restart");
        assert_eq!(descriptor.session_key.as_deref(), Some("user_id"));
        assert_eq!(descriptor.session_gap_ms, Some(30 * 60_000));

        let q = &rt;
        let result = q
            .execute(ExecuteQueryInput {
                query: "SELECT model, session_key, session_gap_ms \
                        FROM red.collections WHERE name = 'events'"
                    .into(),
            })
            .expect("select from red.collections");
        let row = result
            .result
            .records
            .first()
            .expect("at least one row for events");
        use reddb_types::Value;
        match row.get("session_key").expect("session_key column") {
            Value::Text(s) => assert_eq!(&**s, "user_id"),
            other => panic!("expected Text, got {other:?}"),
        }
        match row.get("session_gap_ms").expect("session_gap_ms column") {
            Value::UnsignedInteger(ms) => assert_eq!(*ms, 30 * 60_000),
            Value::Integer(ms) => assert_eq!(*ms, (30 * 60_000) as i64),
            other => panic!("expected integer, got {other:?}"),
        }
    }
}

#[test]
fn timeseries_without_clause_keeps_session_fields_null() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "CREATE TIMESERIES bare RETENTION 1 d".into(),
    })
    .expect("create plain timeseries");
    let snapshot = rt.db().catalog_model_snapshot();
    let descriptor = snapshot
        .collections
        .iter()
        .find(|c| c.name == "bare")
        .expect("descriptor present");
    assert!(descriptor.session_key.is_none());
    assert!(descriptor.session_gap_ms.is_none());
}
