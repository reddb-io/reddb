use std::sync::Arc;

use reddb::application::{Author, CreateCommitInput, VcsUseCases};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn rt() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime"))
}

fn author() -> Author {
    Author {
        name: "test".to_string(),
        email: "test@reddb.io".to_string(),
    }
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

fn commit(rt: &RedDBRuntime, conn: u64, msg: &str) -> String {
    vcs(rt)
        .commit(CreateCommitInput {
            connection_id: conn,
            message: msg.to_string(),
            author: author(),
            committer: None,
            amend: false,
            allow_empty: true,
        })
        .expect("commit")
        .hash
}

fn as_of_value(
    rt: &RedDBRuntime,
    collection: &str,
    key: &str,
    commit_hash: &str,
) -> Option<String> {
    let sql =
        format!("SELECT value FROM {collection} AS OF COMMIT '{commit_hash}' WHERE key = '{key}'");
    let result = rt
        .execute_query(&sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    assert!(
        result.result.records.len() <= 1,
        "AS OF must resolve at most one visible version per key, got {} for `{sql}`",
        result.result.records.len()
    );
    result
        .result
        .records
        .first()
        .map(|record| match record.get("value") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("expected text value, got {other:?}"),
        })
}

fn live_value(rt: &RedDBRuntime, collection: &str, key: &str) -> Option<String> {
    let sql = format!("SELECT value FROM {collection} WHERE key = '{key}'");
    let result = rt
        .execute_query(&sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    assert!(
        result.result.records.len() <= 1,
        "live read must resolve at most one visible version per key, got {}",
        result.result.records.len()
    );
    result
        .result
        .records
        .first()
        .map(|record| match record.get("value") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("expected text value, got {other:?}"),
        })
}

#[test]
fn versioned_kv_as_of_returns_prior_version() {
    let rt = rt();
    rt.execute_query("KV PUT vkv.'config:host' = 'v0'").unwrap();
    vcs(&rt).set_versioned("vkv", true).unwrap();

    rt.execute_query("KV PUT vkv.'config:host' = 'v1'").unwrap();
    let p1 = commit(&rt, 1, "put v1");

    rt.execute_query("KV PUT vkv.'config:host' = 'v2'").unwrap();
    let _p2 = commit(&rt, 1, "put v2");

    assert_eq!(
        live_value(&rt, "vkv", "config:host"),
        Some("v2".to_string()),
        "live read must see latest version"
    );

    assert_eq!(
        as_of_value(&rt, "vkv", "config:host", &p1),
        Some("v1".to_string()),
        "AS OF P1 must return the prior version v1"
    );
}

#[test]
fn versioned_kv_delete_tombstones_and_keeps_history() {
    let rt = rt();
    rt.execute_query("KV PUT vkv2.'seed' = 'seed'").unwrap();
    vcs(&rt).set_versioned("vkv2", true).unwrap();

    rt.execute_query("KV PUT vkv2.'flag:beta' = 'v1'").unwrap();
    let p1 = commit(&rt, 1, "put v1");

    let deleted = rt.execute_query("KV DELETE vkv2.'flag:beta'").unwrap();
    assert_eq!(deleted.affected_rows, 1, "delete reports the key existed");
    let _p2 = commit(&rt, 1, "delete");

    assert_eq!(
        live_value(&rt, "vkv2", "flag:beta"),
        None,
        "current read of a deleted key must be ABSENT"
    );
    let dsl_get = rt.execute_query("KV GET vkv2.'flag:beta'").unwrap();
    assert_eq!(dsl_get.result.records.len(), 1, "KV GET envelope record");
    assert_eq!(
        dsl_get.result.records[0].get("value"),
        Some(&Value::Null),
        "KV GET of a deleted key must carry a Null value"
    );

    assert_eq!(
        as_of_value(&rt, "vkv2", "flag:beta", &p1),
        Some("v1".to_string()),
        "AS OF P1 must still return v1 after delete"
    );
}

#[test]
fn non_versioned_kv_keeps_last_writer_wins() {
    let rt = rt();
    rt.execute_query("KV PUT nvkv.'k' = 'v1'").unwrap();
    assert!(!vcs(&rt).is_versioned("nvkv").unwrap());

    rt.execute_query("KV PUT nvkv.'k' = 'v2'").unwrap();

    let all = rt
        .execute_query("SELECT key, value FROM nvkv WHERE key = 'k'")
        .unwrap();
    assert_eq!(
        all.result.records.len(),
        1,
        "non-versioned KV must keep a single physical row per key (last-writer-wins)"
    );
    match all.result.records[0].get("value") {
        Some(Value::Text(value)) => assert_eq!(&**value, "v2"),
        other => panic!("expected v2, got {other:?}"),
    }

    let deleted = rt.execute_query("KV DELETE nvkv.'k'").unwrap();
    assert_eq!(deleted.affected_rows, 1);
    let after = rt
        .execute_query("SELECT key, value FROM nvkv WHERE key = 'k'")
        .unwrap();
    assert_eq!(
        after.result.records.len(),
        0,
        "non-versioned DELETE physically removes the row"
    );
}

#[test]
fn versioned_kv_multi_version_chain_time_travel() {
    let rt = rt();
    rt.execute_query("KV PUT chain.'k' = 'seed'").unwrap();
    vcs(&rt).set_versioned("chain", true).unwrap();

    rt.execute_query("KV PUT chain.'k' = 'v1'").unwrap();
    let p1 = commit(&rt, 1, "v1");
    rt.execute_query("KV PUT chain.'k' = 'v2'").unwrap();
    let p2 = commit(&rt, 1, "v2");
    rt.execute_query("KV PUT chain.'k' = 'v3'").unwrap();
    let p3 = commit(&rt, 1, "v3");

    assert_eq!(live_value(&rt, "chain", "k"), Some("v3".to_string()));
    assert_eq!(as_of_value(&rt, "chain", "k", &p1), Some("v1".to_string()));
    assert_eq!(as_of_value(&rt, "chain", "k", &p2), Some("v2".to_string()));
    assert_eq!(as_of_value(&rt, "chain", "k", &p3), Some("v3".to_string()));
}

#[test]
fn versioned_kv_put_after_delete_resurrects_key() {
    let rt = rt();
    rt.execute_query("KV PUT res.'k' = 'seed'").unwrap();
    vcs(&rt).set_versioned("res", true).unwrap();

    rt.execute_query("KV PUT res.'k' = 'v1'").unwrap();
    let p1 = commit(&rt, 1, "v1");
    rt.execute_query("KV DELETE res.'k'").unwrap();
    let _pdel = commit(&rt, 1, "delete");
    assert_eq!(live_value(&rt, "res", "k"), None, "deleted: absent live");

    rt.execute_query("KV PUT res.'k' = 'v2'").unwrap();
    let p2 = commit(&rt, 1, "v2");

    assert_eq!(
        live_value(&rt, "res", "k"),
        Some("v2".to_string()),
        "re-PUT resurrects the key live"
    );
    assert_eq!(
        as_of_value(&rt, "res", "k", &p1),
        Some("v1".to_string()),
        "pre-delete history still reachable"
    );
    assert_eq!(as_of_value(&rt, "res", "k", &p2), Some("v2".to_string()));
}
