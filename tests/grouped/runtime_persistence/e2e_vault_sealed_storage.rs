#[path = "../../support/mod.rs"]
mod support;

use reddb::auth::{AuthConfig, AuthStore, Role};
use reddb::runtime::control_events::CONTROL_EVENTS_COLLECTION;
use reddb::runtime::RuntimeQueryResult;
use reddb::storage::query::unified::UnifiedRecord;
use reddb::storage::{EntityData, StorageDeployPreset};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use support::{as_user, attach_alice_policy, boolean, open_runtime_with_vault, text};

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn pager_backed_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless storage profile should expose pager")
}

fn read_related_bytes(path: &Path) -> Vec<u8> {
    let mut out = Vec::new();
    let (Some(parent), Some(stem)) = (path.parent(), path.file_name().and_then(|n| n.to_str()))
    else {
        return out;
    };
    if let Ok(entries) = std::fs::read_dir(parent) {
        for entry in entries.flatten() {
            let entry_path = entry.path();
            let Some(name) = entry_path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if (name == stem || name.starts_with(&format!("{stem}-"))) && entry_path.is_file() {
                if let Ok(bytes) = std::fs::read(&entry_path) {
                    out.extend_from_slice(&bytes);
                }
            }
        }
    }
    out
}

fn allow_alice(auth: &AuthStore, id: &str, actions: &str, resource: &str) {
    attach_alice_policy(
        auth,
        id,
        &format!(r#"[{{"effect":"allow","actions":[{actions}],"resources":["{resource}"]}}]"#),
    );
}

fn alice_exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    as_user("alice", Role::Write, || rt.execute_query(sql))
        .unwrap_or_else(|e| panic!("alice query `{sql}` failed: {e}"))
}

fn alice_err(rt: &RedDBRuntime, sql: &str) -> String {
    as_user("alice", Role::Write, || rt.execute_query(sql))
        .expect_err(&format!("alice query `{sql}` should fail"))
        .to_string()
}

fn sealed_secret_bytes(rt: &RedDBRuntime) -> Vec<u8> {
    let rows = rt
        .db()
        .store()
        .get_collection("secrets")
        .expect("vault collection")
        .query_all(|_| true);
    assert_eq!(rows.len(), 1);
    let EntityData::Row(row) = &rows[0].data else {
        panic!("vault entry should be a row")
    };
    match row
        .named
        .as_ref()
        .and_then(|n| n.get("value"))
        .expect("vault value")
    {
        Value::Secret(payload) => payload.clone(),
        other => panic!("vault value must be sealed before storage, got {other:?}"),
    }
}

fn integer(row: &UnifiedRecord, name: &str) -> i64 {
    match row.get(name) {
        Some(Value::Integer(v)) => *v,
        other => panic!("expected integer field {name}, got {other:?}"),
    }
}

fn control_event_rows(rt: &RedDBRuntime) -> Vec<HashMap<String, Value>> {
    rt.db()
        .store()
        .get_collection(CONTROL_EVENTS_COLLECTION)
        .expect("control events collection should exist")
        .query_all(|_| true)
        .into_iter()
        .filter_map(|e| match e.data {
            EntityData::Row(row) => row.named.map(|b| *b),
            _ => None,
        })
        .collect()
}

fn read_audit_body(rt: &RedDBRuntime) -> String {
    assert!(rt.audit_log().wait_idle(std::time::Duration::from_secs(2)));
    std::fs::read_to_string(rt.audit_log().path()).unwrap_or_default()
}

#[test]
fn vault_put_seals_payload_before_persistence() {
    let guard = support::temp_db_file("vault-sealed-storage");
    let path = guard.path();
    let secret = "vault_plaintext_probe_324";
    {
        let (rt, auth) = open_runtime_with_vault(path, TEST_CERTIFICATE);
        rt.execute_query("CREATE VAULT secrets WITH OWN MASTER KEY")
            .expect("create vault");
        assert!(auth.vault_kv_get("red.vault.secrets.master_key").is_some());
        rt.execute_query(&format!("VAULT PUT secrets.api_key = '{secret}'"))
            .expect("vault put");

        let payload = sealed_secret_bytes(&rt);
        assert!(!payload
            .windows(secret.len())
            .any(|w| w == secret.as_bytes()));

        let get = rt
            .execute_query("VAULT GET secrets.api_key")
            .expect("vault get");
        let rec = &get.result.records[0];
        assert_eq!(rec.get("value"), Some(&Value::text("***")));
        assert_eq!(rec.get("status"), Some(&Value::text("sealed")));
        assert_eq!(rec.get("key"), Some(&Value::text("api_key")));
        assert!(matches!(rec.get("version"), Some(Value::Integer(_))));
        assert!(matches!(rec.get("fingerprint"), Some(Value::Text(_))));
        assert!(matches!(rec.get("tags"), Some(Value::Array(tags)) if tags.is_empty()));
        assert!(matches!(rec.get("created_at"), Some(Value::TimestampMs(_))));
        assert!(matches!(rec.get("updated_at"), Some(Value::TimestampMs(_))));
        rt.checkpoint()
            .expect("checkpoint should flush sealed payload");
    }

    let persisted = read_related_bytes(path);
    assert!(
        !persisted
            .windows(secret.len())
            .any(|w| w == secret.as_bytes()),
        "persistent database artifacts must not contain vault plaintext"
    );

    {
        let rt = RedDBRuntime::with_options(pager_backed_options(path))
            .expect("runtime should reopen without key provider");
        let get = rt
            .execute_query("VAULT GET secrets.api_key")
            .expect("metadata read should not require key material");
        let rec = &get.result.records[0];
        assert_eq!(rec.get("value"), Some(&Value::text("***")));
        assert_eq!(rec.get("status"), Some(&Value::text("sealed_unavailable")));
        assert!(matches!(rec.get("fingerprint"), Some(Value::Text(_))));
    }
}

#[test]
fn vault_metadata_and_unseal_control_events_minimize_evidence() {
    let guard = support::temp_db_file("vault-control-events-unseal-653");
    let secret = "tok_live_653_probe BEGIN_PRIVATE_KEY_653 BEGIN_CERTIFICATE_653";
    let (rt, auth) = open_runtime_with_vault(guard.path(), TEST_CERTIFICATE);
    auth.create_user("alice", "p", Role::Write)
        .expect("create alice");
    rt.execute_query("CREATE VAULT secrets WITH OWN MASTER KEY")
        .expect("create vault");
    rt.execute_query(&format!("VAULT PUT secrets.api_key = '{secret}'"))
        .expect("vault put");

    allow_alice(
        &auth,
        "vault-control-events-unrelated",
        r#""vault:read_metadata""#,
        "vault:other.key",
    );
    assert!(alice_err(&rt, "VAULT GET secrets.api_key").contains("vault:read_metadata"));

    allow_alice(
        &auth,
        "vault-control-events-metadata",
        r#""vault:read_metadata""#,
        "vault:secrets.api_key",
    );
    alice_exec(&rt, "VAULT GET secrets.api_key");
    assert!(alice_err(&rt, "UNSEAL VAULT secrets.api_key").contains("vault:reveal"));

    allow_alice(
        &auth,
        "vault-control-events-unseal",
        r#""vault:reveal""#,
        "vault:secrets.api_key",
    );
    alice_exec(&rt, "UNSEAL VAULT secrets.api_key");

    let sealed_auth = Arc::new(AuthStore::new(AuthConfig::default()));
    sealed_auth
        .create_user("alice", "p", Role::Write)
        .expect("create alice");
    allow_alice(
        &sealed_auth,
        "vault-control-events-unseal-error",
        r#""vault:reveal""#,
        "vault:secrets.api_key",
    );
    rt.set_auth_store(sealed_auth);
    assert!(alice_err(&rt, "UNSEAL VAULT secrets.api_key").contains("vault sealed_unavailable"));

    let rows = control_event_rows(&rt);
    let ledger = format!("{rows:?}");
    for required in [
        "vault.metadata_read",
        "vault.reveal",
        "\"outcome\": Text(\"denied\")",
        "\"outcome\": Text(\"allowed\")",
        "\"outcome\": Text(\"error\")",
        "secrets.api_key",
        "fingerprint",
        "version",
    ] {
        assert!(ledger.contains(required), "missing {required}: {ledger}");
    }
    assert!(rows
        .iter()
        .any(|r| matches!(r.get("actor_user_id"), Some(Value::Text(v)) if v.as_ref() == "alice")));
    assert!(rows
        .iter()
        .all(|r| r.contains_key("scope") && r.contains_key("resource")));
    for forbidden in [
        secret,
        "tok_live_653_probe",
        "BEGIN_PRIVATE_KEY_653",
        "BEGIN_CERTIFICATE_653",
    ] {
        assert!(
            !ledger.contains(forbidden),
            "control events leaked `{forbidden}`: {ledger}"
        );
    }
}

#[test]
fn vault_rotation_and_purge_control_events_minimize_evidence() {
    let guard = support::temp_db_file("vault-control-events-lifecycle-653");
    let secret_v1 = "rotate_tok_live_653 BEGIN_PRIVATE_KEY_ROTATE_653";
    let secret_v2 = "purge_certificate_probe_653 BEGIN_CERTIFICATE_PURGE_653";
    let (rt, auth) = open_runtime_with_vault(guard.path(), TEST_CERTIFICATE);
    auth.create_user("alice", "p", Role::Write)
        .expect("create alice");
    rt.execute_query("CREATE VAULT secrets WITH OWN MASTER KEY")
        .expect("create vault");

    allow_alice(
        &auth,
        "vault-controls-write",
        r#""vault:write""#,
        "vault:secrets.api_key",
    );
    alice_exec(&rt, &format!("VAULT PUT secrets.api_key = '{secret_v1}'"));
    alice_exec(
        &rt,
        &format!("ROTATE VAULT secrets.api_key = '{secret_v2}'"),
    );

    allow_alice(
        &auth,
        "vault-control-events-purge-unrelated",
        r#""vault:read_metadata""#,
        "vault:secrets.api_key",
    );
    assert!(alice_err(&rt, "PURGE VAULT secrets.api_key").contains("vault:purge"));

    allow_alice(
        &auth,
        "vault-control-events-purge",
        r#""vault:purge""#,
        "vault:secrets.api_key",
    );
    alice_exec(&rt, "PURGE VAULT secrets.api_key");

    let ledger = format!("{:?}", control_event_rows(&rt));
    for required in [
        "vault.rotate",
        "vault.purge",
        "\"outcome\": Text(\"denied\")",
        "\"outcome\": Text(\"allowed\")",
        "secrets.api_key",
        "fingerprint",
        "version",
        "purged",
    ] {
        assert!(ledger.contains(required), "missing {required}: {ledger}");
    }
    for forbidden in [
        secret_v1,
        secret_v2,
        "rotate_tok_live_653",
        "BEGIN_PRIVATE_KEY_ROTATE_653",
        "purge_certificate_probe_653",
        "BEGIN_CERTIFICATE_PURGE_653",
    ] {
        assert!(
            !ledger.contains(forbidden),
            "control events leaked `{forbidden}`: {ledger}"
        );
    }
}

#[test]
fn vault_get_is_metadata_only_and_unseal_is_capability_gated_and_audited() {
    let guard = support::temp_db_file("vault-unseal-audit");
    let secret = "vault_plaintext_probe_330";
    let (rt, auth) = open_runtime_with_vault(guard.path(), TEST_CERTIFICATE);
    auth.create_user("alice", "p", Role::Write)
        .expect("create alice");
    rt.execute_query("CREATE VAULT secrets WITH OWN MASTER KEY")
        .expect("create vault");
    rt.execute_query(&format!("VAULT PUT secrets.api_key = '{secret}'"))
        .expect("vault put");
    let ciphertext_hex = reddb::utils::to_hex(&sealed_secret_bytes(&rt));

    allow_alice(
        &auth,
        "vault-metadata-only",
        r#""vault:read_metadata""#,
        "vault:secrets.api_key",
    );
    let get = alice_exec(&rt, "VAULT GET secrets.api_key");
    let get_debug = format!("{:?}", get.result.records);
    for col in ["fingerprint", "tags", "created_at", "updated_at"] {
        assert!(get.result.columns.iter().any(|c| c == col));
    }
    assert!(
        !get_debug.contains(secret),
        "metadata result must not include plaintext: {get_debug}"
    );
    assert!(
        !get_debug.contains(&ciphertext_hex),
        "metadata result must not include ciphertext: {get_debug}"
    );
    assert!(
        !get_debug.contains("Secret("),
        "metadata result must not expose Value::Secret: {get_debug}"
    );

    assert!(alice_err(&rt, "UNSEAL VAULT secrets.api_key").contains("vault:reveal"));
    allow_alice(
        &auth,
        "vault-unseal",
        r#""vault:reveal""#,
        "vault:secrets.api_key",
    );
    let unsealed = alice_exec(&rt, "UNSEAL VAULT secrets.api_key");
    assert_eq!(
        unsealed.result.records[0].get("value"),
        Some(&Value::text(secret))
    );

    let audit_body = read_audit_body(&rt);
    for required in [
        "vault/reveal",
        "\"outcome\":\"denied\"",
        "\"outcome\":\"success\"",
        "alice",
        "secrets.api_key",
        "request_id",
        "sequence_id",
    ] {
        assert!(
            audit_body.contains(required),
            "missing {required}: {audit_body}"
        );
    }
    assert!(
        !audit_body.contains(secret),
        "audit must not include plaintext: {audit_body}"
    );
    assert!(
        !audit_body.contains(&ciphertext_hex),
        "audit must not include ciphertext: {audit_body}"
    );
}

#[test]
fn vault_lifecycle_versions_history_purge_and_historical_unseal_are_audited() {
    let guard = support::temp_db_file("vault-lifecycle-325");
    let secret_v1 = "vault_plaintext_probe_325_v1";
    let secret_v2 = "vault_plaintext_probe_325_v2";
    let (rt, auth) = open_runtime_with_vault(guard.path(), TEST_CERTIFICATE);
    auth.create_user("alice", "p", Role::Write)
        .expect("create alice");
    rt.execute_query("CREATE VAULT secrets WITH OWN MASTER KEY")
        .expect("create vault");

    allow_alice(
        &auth,
        "vault-lifecycle-write",
        r#""vault:write""#,
        "vault:secrets.api_key",
    );
    alice_exec(&rt, &format!("VAULT PUT secrets.api_key = '{secret_v1}'"));
    alice_exec(
        &rt,
        &format!("ROTATE VAULT secrets.api_key = '{secret_v2}'"),
    );
    allow_alice(
        &auth,
        "vault-lifecycle-current",
        r#""vault:read_metadata","vault:write","vault:reveal""#,
        "vault:secrets.api_key",
    );

    let current = alice_exec(&rt, "VAULT GET secrets.api_key");
    let row = &current.result.records[0];
    assert_eq!(integer(row, "version"), 2);
    assert_eq!(text(row, "status"), "sealed");
    assert!(!boolean(row, "tombstone"));
    assert_eq!(text(row, "op"), "rotate");

    assert_eq!(
        alice_exec(&rt, "UNSEAL VAULT secrets.api_key")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text(secret_v2))
    );

    let history = alice_exec(&rt, "HISTORY VAULT secrets.api_key");
    assert_eq!(history.result.records.len(), 2);
    assert!(!history.result.columns.iter().any(|c| c == "value"));
    assert_eq!(
        (
            integer(&history.result.records[0], "version"),
            text(&history.result.records[0], "op")
        ),
        (1, "put".into())
    );
    assert_eq!(
        (
            integer(&history.result.records[1], "version"),
            text(&history.result.records[1], "op")
        ),
        (2, "rotate".into())
    );
    let history_debug = format!("{:?}", history.result.records);
    for forbidden in [secret_v1, secret_v2, "Secret("] {
        assert!(!history_debug.contains(forbidden));
    }

    assert!(
        alice_err(&rt, "UNSEAL VAULT secrets.api_key VERSION 1").contains("vault:reveal_history")
    );
    allow_alice(
        &auth,
        "vault-lifecycle-history",
        r#""vault:reveal_history""#,
        "vault:secrets.api_key",
    );
    assert_eq!(
        alice_exec(&rt, "UNSEAL VAULT secrets.api_key VERSION 1")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text(secret_v1))
    );

    alice_exec(&rt, "DELETE VAULT secrets.api_key");
    let deleted = alice_exec(&rt, "VAULT GET secrets.api_key");
    let row = &deleted.result.records[0];
    assert_eq!(integer(row, "version"), 3);
    assert_eq!(text(row, "status"), "deleted");
    assert!(boolean(row, "tombstone"));
    assert_eq!(text(row, "op"), "delete");

    assert!(alice_err(&rt, "PURGE VAULT secrets.api_key").contains("vault:purge"));
    allow_alice(
        &auth,
        "vault-lifecycle-purge",
        r#""vault:purge""#,
        "vault:secrets.api_key",
    );
    assert_eq!(
        integer(
            &alice_exec(&rt, "PURGE VAULT secrets.api_key")
                .result
                .records[0],
            "purged"
        ),
        3
    );
    assert!(alice_exec(&rt, "HISTORY VAULT secrets.api_key")
        .result
        .records
        .is_empty());

    let audit_body = read_audit_body(&rt);
    for required in [
        "vault/rotate",
        "vault/delete",
        "vault/purge",
        "\"outcome\":\"denied\"",
        "\"outcome\":\"success\"",
    ] {
        assert!(
            audit_body.contains(required),
            "missing {required}: {audit_body}"
        );
    }
    assert!(!audit_body.contains(secret_v1));
    assert!(!audit_body.contains(secret_v2));
}

#[test]
fn create_vault_requires_unsealed_key_provider() {
    let guard = support::temp_db_file("vault-create-requires-key");
    let rt = RedDBRuntime::with_options(pager_backed_options(guard.path()))
        .expect("runtime should open");
    let err = rt
        .execute_query("CREATE VAULT secrets")
        .expect_err("CREATE VAULT must not simulate key material");
    assert!(err.to_string().contains("enabled, unsealed vault"));
}
