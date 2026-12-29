use reddb::application::VcsUseCases;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    rt.execute_query(sql)
        .expect_err("query should fail")
        .to_string()
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

fn assert_conflict(message: &str) {
    assert!(
        message.contains("serialization conflict"),
        "expected serialization conflict, got {message}"
    );
}

fn live_values(rt: &RedDBRuntime, collection: &str, key: &str) -> Vec<String> {
    let result = rt
        .execute_query(&format!(
            "SELECT value FROM {collection} WHERE key = '{key}'"
        ))
        .expect("scan key");
    result
        .result
        .records
        .iter()
        .map(|record| match record.get("value") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("expected text value, got {other:?}"),
        })
        .collect()
}

#[test]
fn concurrent_versioned_kv_put_conflicts_on_second_commit() {
    let rt = rt();
    set_current_connection_id(51001);
    exec(&rt, "KV PUT wc.'k' = 'v0'");
    vcs(&rt).set_versioned("wc", true).unwrap();
    exec(&rt, "KV PUT wc.'k' = 'v0'");

    set_current_connection_id(51002);
    exec(&rt, "BEGIN");
    set_current_connection_id(51003);
    exec(&rt, "BEGIN");

    set_current_connection_id(51002);
    exec(&rt, "KV PUT wc.'k' = 'v1'");
    set_current_connection_id(51003);
    exec(&rt, "KV PUT wc.'k' = 'v1b'");

    set_current_connection_id(51002);
    exec(&rt, "COMMIT");
    set_current_connection_id(51003);
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(51004);
    let live = live_values(&rt, "wc", "k");
    assert_eq!(
        live,
        vec!["v1".to_string()],
        "exactly one live version (the first committer's) must survive"
    );
    clear_current_connection_id();
}

#[test]
fn serialized_versioned_kv_put_does_not_conflict() {
    let rt = rt();
    set_current_connection_id(52001);
    exec(&rt, "KV PUT wcs.'k' = 'v0'");
    vcs(&rt).set_versioned("wcs", true).unwrap();
    exec(&rt, "KV PUT wcs.'k' = 'v0'");

    set_current_connection_id(52002);
    exec(&rt, "BEGIN");
    exec(&rt, "KV PUT wcs.'k' = 'v1'");
    exec(&rt, "COMMIT");

    set_current_connection_id(52003);
    exec(&rt, "BEGIN");
    exec(&rt, "KV PUT wcs.'k' = 'v1b'");
    exec(&rt, "COMMIT");

    set_current_connection_id(52004);
    let live = live_values(&rt, "wcs", "k");
    assert_eq!(
        live,
        vec!["v1b".to_string()],
        "serialized writes both apply; latest wins, single live version"
    );
    clear_current_connection_id();
}

#[test]
fn concurrent_versioned_kv_delete_then_put_conflicts() {
    let rt = rt();
    set_current_connection_id(53001);
    exec(&rt, "KV PUT wcd.'k' = 'v0'");
    vcs(&rt).set_versioned("wcd", true).unwrap();
    exec(&rt, "KV PUT wcd.'k' = 'v0'");

    set_current_connection_id(53002);
    exec(&rt, "BEGIN");
    set_current_connection_id(53003);
    exec(&rt, "BEGIN");

    set_current_connection_id(53002);
    exec(&rt, "KV DELETE wcd.'k'");
    set_current_connection_id(53003);
    exec(&rt, "KV PUT wcd.'k' = 'v1'");

    set_current_connection_id(53002);
    exec(&rt, "COMMIT");
    set_current_connection_id(53003);
    assert_conflict(&exec_err(&rt, "COMMIT"));

    set_current_connection_id(53004);
    let live = live_values(&rt, "wcd", "k");
    assert!(
        live.is_empty(),
        "the committed DELETE wins; no live version survives, got {live:?}"
    );
    clear_current_connection_id();
}
