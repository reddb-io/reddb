use crate::runtime_ext::RuntimeTestExt;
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
        q.exec("CREATE TIMESERIES events WITH SESSION_KEY user_id SESSION_GAP 30 m");

        let snapshot = rt.db().catalog_model_snapshot();
        let descriptor = snapshot
            .collections
            .iter()
            .find(|c| c.name == "events")
            .expect("");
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
            .expect("");
        assert_eq!(descriptor.session_key.as_deref(), Some("user_id"));
        assert_eq!(descriptor.session_gap_ms, Some(30 * 60_000));
        let q = &rt;
        let result = q
            .execute(ExecuteQueryInput {
                query: "SELECT model, session_key, session_gap_ms \
                        FROM red.collections WHERE name = 'events'"
                    .into(),
            })
            .expect("");
        let row = result.result.records.first().expect("");
        use reddb_types::Value;
        match row.get("session_key").expect("") {
            Value::Text(s) => assert_eq!(&**s, "user_id"),
            other => panic!("{other:?}"),
        }
        match row.get("session_gap_ms").expect("") {
            Value::UnsignedInteger(ms) => assert_eq!(*ms, 30 * 60_000),
            Value::Integer(ms) => assert_eq!(*ms, (30 * 60_000) as i64),
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn timeseries_without_clause_keeps_session_fields_null() {
    let rt = RedDBRuntime::in_memory().expect("");
    let q = &rt;
    q.exec("CREATE TIMESERIES bare RETENTION 1 d");
    let snapshot = rt.db().catalog_model_snapshot();
    let descriptor = snapshot
        .collections
        .iter()
        .find(|c| c.name == "bare")
        .expect("");
    assert!(descriptor.session_key.is_none());
    assert!(descriptor.session_gap_ms.is_none());
}
