use crate::runtime_ext::{commit, RuntimeTestExt};
use std::sync::Arc;

use reddb::application::VcsUseCases;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn rt() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::in_memory().expect(""))
}

fn vcs(rt: &RedDBRuntime) -> VcsUseCases<'_, RedDBRuntime> {
    VcsUseCases::new(rt)
}

fn as_of_value(
    rt: &RedDBRuntime,
    collection: &str,
    key: &str,
    commit_hash: &str,
) -> Option<String> {
    let sql =
        format!("SELECT value FROM {collection} AS OF COMMIT '{commit_hash}' WHERE key = '{key}'");
    let result = rt.exec(&sql);
    assert!(result.result.records.len() <= 1);
    result
        .result
        .records
        .first()
        .map(|record| match record.get("value") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("{other:?}"),
        })
}

fn live_value(rt: &RedDBRuntime, collection: &str, key: &str) -> Option<String> {
    let sql = format!("SELECT value FROM {collection} WHERE key = '{key}'");
    let result = rt.exec(&sql);
    assert!(result.result.records.len() <= 1);
    result
        .result
        .records
        .first()
        .map(|record| match record.get("value") {
            Some(Value::Text(value)) => value.to_string(),
            other => panic!("{other:?}"),
        })
}

#[test]
fn versioned_kv_as_of_returns_prior_version() {
    let rt = rt();
    rt.exec("KV PUT vkv.'config:host' = 'v0'");
    vcs(&rt).set_versioned("vkv", true).unwrap();

    rt.exec("KV PUT vkv.'config:host' = 'v1'");
    let p1 = commit(&rt, 1, "put v1");

    rt.exec("KV PUT vkv.'config:host' = 'v2'");
    let _p2 = commit(&rt, 1, "put v2");
    assert_eq!(
        live_value(&rt, "vkv", "config:host"),
        Some("v2".to_string())
    );
    assert_eq!(
        as_of_value(&rt, "vkv", "config:host", &p1),
        Some("v1".to_string())
    );
}

#[test]
fn versioned_kv_delete_tombstones_and_keeps_history() {
    let rt = rt();
    rt.exec("KV PUT vkv2.'seed' = 'seed'");
    vcs(&rt).set_versioned("vkv2", true).unwrap();

    rt.exec("KV PUT vkv2.'flag:beta' = 'v1'");
    let p1 = commit(&rt, 1, "put v1");

    let deleted = rt.exec("KV DELETE vkv2.'flag:beta'");
    assert_eq!(deleted.affected_rows, 1);
    let _p2 = commit(&rt, 1, "delete");
    assert_eq!(live_value(&rt, "vkv2", "flag:beta"), None);
    let dsl_get = rt.exec("KV GET vkv2.'flag:beta'");
    assert_eq!(dsl_get.result.records.len(), 1);
    assert_eq!(dsl_get.result.records[0].get("value"), Some(&Value::Null));
    assert_eq!(
        as_of_value(&rt, "vkv2", "flag:beta", &p1),
        Some("v1".to_string())
    );
}

#[test]
fn non_versioned_kv_keeps_last_writer_wins() {
    let rt = rt();
    rt.exec("KV PUT nvkv.'k' = 'v1'");
    assert!(!vcs(&rt).is_versioned("nvkv").unwrap());

    rt.exec("KV PUT nvkv.'k' = 'v2'");
    let all = rt.exec("SELECT key, value FROM nvkv WHERE key = 'k'");
    assert_eq!(all.result.records.len(), 1);
    match all.result.records[0].get("value") {
        Some(Value::Text(value)) => assert_eq!(&**value, "v2"),
        other => panic!("{other:?}"),
    }
    let deleted = rt.exec("KV DELETE nvkv.'k'");
    assert_eq!(deleted.affected_rows, 1);
    let after = rt.exec("SELECT key, value FROM nvkv WHERE key = 'k'");
    assert_eq!(after.result.records.len(), 0);
}

#[test]
fn versioned_kv_multi_version_chain_time_travel() {
    let rt = rt();
    rt.exec("KV PUT chain.'k' = 'seed'");
    vcs(&rt).set_versioned("chain", true).unwrap();

    rt.exec("KV PUT chain.'k' = 'v1'");
    let p1 = commit(&rt, 1, "v1");
    rt.exec("KV PUT chain.'k' = 'v2'");
    let p2 = commit(&rt, 1, "v2");
    rt.exec("KV PUT chain.'k' = 'v3'");
    let p3 = commit(&rt, 1, "v3");

    assert_eq!(live_value(&rt, "chain", "k"), Some("v3".to_string()));
    assert_eq!(as_of_value(&rt, "chain", "k", &p1), Some("v1".to_string()));
    assert_eq!(as_of_value(&rt, "chain", "k", &p2), Some("v2".to_string()));
    assert_eq!(as_of_value(&rt, "chain", "k", &p3), Some("v3".to_string()));
}

#[test]
fn versioned_kv_put_after_delete_resurrects_key() {
    let rt = rt();
    rt.exec("KV PUT res.'k' = 'seed'");
    vcs(&rt).set_versioned("res", true).unwrap();

    rt.exec("KV PUT res.'k' = 'v1'");
    let p1 = commit(&rt, 1, "v1");
    rt.exec("KV DELETE res.'k'");
    let _pdel = commit(&rt, 1, "delete");
    assert_eq!(live_value(&rt, "res", "k"), None);

    rt.exec("KV PUT res.'k' = 'v2'");
    let p2 = commit(&rt, 1, "v2");

    assert_eq!(live_value(&rt, "res", "k"), Some("v2".to_string()));
    assert_eq!(as_of_value(&rt, "res", "k", &p1), Some("v1".to_string()));
    assert_eq!(as_of_value(&rt, "res", "k", &p2), Some("v2".to_string()));
}
