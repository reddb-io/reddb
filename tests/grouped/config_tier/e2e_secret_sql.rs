use crate::support::{self, as_user, exec, TempDbFile};
use reddb::auth::enforcement_mode::PolicyEnforcementMode;
use reddb::auth::policies::Policy;
use reddb::auth::store::PrincipalRef;
use reddb::auth::vault::Vault;
use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::storage::StorageDeployPreset;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::path::Path;
use std::sync::Arc;

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
const CLI_CERTIFICATE: &str = "1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100";

fn pager_backed_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless storage profile should expose pager")
}

fn attach_vault(rt: &RedDBRuntime, certificate_hex: &str) -> Arc<AuthStore> {
    let db = rt.db();
    let pager = Arc::clone(
        db.store()
            .pager()
            .expect("persistent runtime should expose pager"),
    );
    let auth = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, certificate_hex)
            .expect("vault should open"),
    );
    rt.set_auth_store(Arc::clone(&auth));
    auth
}

fn open_runtime_with_vault(name: &str) -> (TempDbFile, RedDBRuntime, Arc<AuthStore>) {
    let path = support::temp_db_file(name);
    let rt = crate::config_tier_shared::open_runtime_with_options(
        pager_backed_options(path.path()),
        "runtime opens",
    );
    let auth = attach_vault(&rt, TEST_CERTIFICATE);
    (path, rt, auth)
}

fn attach_policy_to_user(
    auth: &AuthStore,
    user: &str,
    id: &str,
    actions: &[&str],
    resources: &[&str],
) {
    if auth.get_user(None, user).is_none() {
        auth.create_user(user, "p", Role::Write)
            .expect("create user");
    }
    let quote = |items: &[&str]| {
        items
            .iter()
            .map(|s| format!(r#""{s}""#))
            .collect::<Vec<_>>()
            .join(",")
    };
    let policy = format!(
        r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":[{}],"resources":[{}]}}]}}"#,
        quote(actions),
        quote(resources),
    );
    auth.put_policy(Policy::from_json_str(&policy).expect("valid policy"))
        .expect("put policy");
    auth.attach_policy(PrincipalRef::User(UserId::platform(user)), id)
        .expect("attach policy");
}

fn attach_secret_policy(auth: &AuthStore, id: &str, actions: &[&str], resources: &[&str]) {
    attach_policy_to_user(auth, "alice", id, actions, resources);
}

fn reveal_vault(rt: &RedDBRuntime, path: &str) -> Option<Value> {
    exec(rt, &format!("VAULT REVEAL {path}")).result.records[0]
        .get("value")
        .cloned()
}

fn seed_tokens(rt: &RedDBRuntime, values_sql: &str) {
    exec(rt, "CREATE TABLE tokens (id INT, token TEXT)");
    exec(
        rt,
        &format!("INSERT INTO tokens (id, token) VALUES {values_sql}"),
    );
}

#[test]
fn set_secret_persists_to_vault_and_show_masks_value() {
    let (_path, rt, auth) = open_runtime_with_vault("secret_sql_set_show");
    assert_eq!(
        exec(&rt, "SET SECRET mycompany.stripe.key = 'sk_live'").statement,
        "set_secret"
    );
    assert!(auth.vault_kv_get("mycompany.stripe.key").is_none());
    assert_eq!(
        reveal_vault(&rt, "red.vault.mycompany.stripe.key"),
        Some(Value::text("sk_live"))
    );

    for (k, v) in [
        ("red.secret.synthetic", "vault-internal-value"),
        ("red.config.ai.default.provider", "anthropic"),
    ] {
        auth.vault_kv_try_set(k.into(), v.into())
            .expect("seed internal key");
    }

    let result = exec(&rt, "SHOW SECRETS");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("key"),
        Some(&Value::Text("mycompany.stripe.key".into()))
    );
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::Text("***".into()))
    );

    exec(&rt, "DELETE SECRET mycompany.stripe.key");
    assert!(auth.vault_kv_get("mycompany.stripe.key").is_none());
}

#[test]
fn vault_kv_logical_export_is_encrypted_and_roundtrips() {
    let (_path, _rt, auth) = open_runtime_with_vault("secret_sql_logical_export");
    auth.vault_kv_try_set("mycompany.stripe.key".into(), "sk_live_export".into())
        .expect("legacy root KV export fixture");

    let blob = auth
        .vault_kv_export_encrypted()
        .expect("vault export should succeed")
        .expect("vault export should contain KV");
    assert!(
        !blob.contains("sk_live_export"),
        "logical export blob must not expose plaintext"
    );

    let state = Vault::unseal_logical_export_with_certificate(&blob, TEST_CERTIFICATE)
        .expect("export should decrypt with source vault certificate");
    assert_eq!(
        state.kv.get("mycompany.stripe.key").map(String::as_str),
        Some("sk_live_export")
    );

    let (_dest_path, _dest_rt, dest_auth) =
        open_runtime_with_vault("secret_sql_logical_export_dest");
    assert_eq!(
        dest_auth
            .vault_kv_try_import(state.kv)
            .expect("vault KV import should persist"),
        1
    );
    assert_eq!(
        dest_auth.vault_kv_get("mycompany.stripe.key").as_deref(),
        Some("sk_live_export")
    );
}

#[test]
fn vault_kv_logical_restore_placeholders_use_false() {
    let (_path, _rt, auth) = open_runtime_with_vault("secret_sql_logical_placeholder");
    let keys = vec![
        "mycompany.stripe.key".to_string(),
        "red.secret.ai.openai.default.api_key".to_string(),
    ];
    assert_eq!(
        auth.vault_kv_try_import_placeholders(&keys)
            .expect("placeholder import"),
        2
    );
    for key in &keys {
        assert_eq!(auth.vault_kv_get(key).as_deref(), Some("false"));
    }
}

#[test]
fn cli_dump_restore_includes_plaintext_config_and_encrypted_vault_kv() {
    let source_guard = support::temp_db_file("secret-cli-dump-source");
    let dest_guard = support::temp_db_file("secret-cli-dump-dest");
    let dump_guard = support::temp_db_file("secret-cli-dump-jsonl");

    {
        let rt = crate::config_tier_shared::open_runtime_with_options(
            pager_backed_options(source_guard.path()),
            "source runtime should open",
        );
        let _auth = attach_vault(&rt, CLI_CERTIFICATE);
        exec(&rt, "SET CONFIG demo.enabled = true");
        exec(&rt, "SET SECRET mycompany.payments.key = 'sk_cli_secret'");
        rt.checkpoint().expect("source checkpoint should succeed");
    }
    {
        let rt = crate::config_tier_shared::open_runtime_with_options(
            pager_backed_options(source_guard.path()),
            "source runtime should reopen",
        );
        let auth = attach_vault(&rt, CLI_CERTIFICATE);
        assert!(auth.vault_kv_get("mycompany.payments.key").is_none());
        assert_eq!(
            reveal_vault(&rt, "red.vault.mycompany.payments.key"),
            Some(Value::text("sk_cli_secret"))
        );
    }

    let red_bin = env!("CARGO_BIN_EXE_red");
    for (cmd, db_path, io_flag) in [
        ("dump", source_guard.path(), "--output"),
        ("restore", dest_guard.path(), "--input"),
    ] {
        let out = std::process::Command::new(red_bin)
            .env("REDDB_CERTIFICATE", CLI_CERTIFICATE)
            .args([cmd, "--path"])
            .arg(db_path)
            .args(["--storage-preset", "serverless", io_flag])
            .arg(dump_guard.path())
            .output()
            .expect("red cli should run");
        assert!(
            out.status.success(),
            "red {cmd} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        if cmd == "dump" {
            let dump_text = std::fs::read_to_string(dump_guard.path()).expect("dump readable");
            for needle in [
                "\"collection\":\"red.config\"",
                "\"key\":\"demo.enabled\"",
                "reddb.vault_kv.v1",
            ] {
                assert!(dump_text.contains(needle), "missing {needle}");
            }
            assert!(
                !dump_text.contains("sk_cli_secret"),
                "dump must not contain secret plaintext: {dump_text}"
            );
        }
    }

    let rt = crate::config_tier_shared::open_runtime_with_options(
        pager_backed_options(dest_guard.path()),
        "dest runtime should open",
    );
    let auth = attach_vault(&rt, CLI_CERTIFICATE);
    assert!(auth.vault_kv_get("mycompany.payments.key").is_none());
    assert_eq!(
        reveal_vault(&rt, "red.vault.mycompany.payments.key"),
        Some(Value::text("sk_cli_secret"))
    );
    assert_eq!(
        exec(&rt, "SELECT $red.config.demo.enabled")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn dollar_secret_reference_masks_projection_and_resolves_in_filter() {
    let (_path, rt, _auth) = open_runtime_with_vault("secret_sql_dollar_ref");
    seed_tokens(&rt, "(1, 'match-me'), (2, 'other')");
    exec(&rt, "SET SECRET mycompany.tokens.active = 'match-me'");

    let projected = exec(
        &rt,
        "SELECT $secret.mycompany.tokens.active AS secret_value FROM tokens LIMIT 1",
    );
    assert!(matches!(
        projected.result.records[0].get("secret_value"),
        Some(Value::Secret(_))
    ));

    let filtered = exec(
        &rt,
        "SELECT id FROM tokens WHERE token = $secret.mycompany.tokens.active",
    );
    assert_eq!(filtered.result.records.len(), 1);
    assert_eq!(
        filtered.result.records[0].get("id"),
        Some(&Value::Integer(1))
    );
}

#[test]
fn dollar_secret_reference_requires_secret_read_policy_in_policy_only_mode() {
    let (_path, rt, auth) = open_runtime_with_vault("secret_sql_iam_read_policy_only");
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    auth.vault_kv_try_set("acme.key".into(), "match-me".into())
        .expect("seed secret");
    seed_tokens(&rt, "(1, 'match-me')");
    attach_policy_to_user(
        &auth,
        "alice",
        "select-tokens",
        &["select"],
        &["table:tokens", "column:tokens.id", "column:tokens.token"],
    );

    let sql = "SELECT id FROM tokens WHERE token = $secret.acme.key";
    let denied = as_user("alice", Role::Write, || rt.execute_query(sql))
        .expect("denied secret reads resolve as missing values");
    assert!(denied.result.records.is_empty());

    attach_secret_policy(
        &auth,
        "secret-read-acme",
        &["secret:read"],
        &["secret:acme.*"],
    );
    let allowed = as_user("alice", Role::Write, || rt.execute_query(sql))
        .expect("secret:read policy should allow the secret reference");
    assert_eq!(allowed.result.records.len(), 1);
    assert_eq!(
        allowed.result.records[0].get("id"),
        Some(&Value::Integer(1))
    );
}

#[test]
fn secret_writes_require_secret_write_policy_in_policy_only_mode() {
    let (_path, rt, auth) = open_runtime_with_vault("secret_sql_iam_write_policy_only");
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);

    let denied_set = as_user("alice", Role::Write, || {
        rt.execute_query("SET SECRET acme.key = 'val'")
    })
    .expect_err("SET SECRET should require secret:write");
    assert!(denied_set.to_string().contains("vault:write"));
    assert!(auth.vault_kv_get("acme.key").is_none());

    attach_secret_policy(
        &auth,
        "secret-write-acme",
        &["secret:write"],
        &["secret:acme.key"],
    );
    as_user("alice", Role::Write, || {
        rt.execute_query("SET SECRET acme.key = 'val'")
    })
    .expect("secret:write should allow SET SECRET");
    assert!(auth.vault_kv_get("acme.key").is_none());
    assert!(rt
        .db()
        .store()
        .get_collection("red.vault")
        .expect("default vault")
        .query_all(|_| true)
        .iter()
        .any(|e| matches!(&e.data, reddb::storage::EntityData::Row(row) if matches!(row.get_field("value"), Some(Value::Secret(_))))));

    let denied_delete = as_user("bob", Role::Write, || {
        rt.execute_query("DELETE SECRET acme.key")
    })
    .expect_err("DELETE SECRET should require secret:write");
    assert!(denied_delete.to_string().contains("vault:write"));

    as_user("alice", Role::Write, || {
        rt.execute_query("DELETE SECRET acme.key")
    })
    .expect("secret:write should allow DELETE SECRET");
    assert!(auth.vault_kv_get("acme.key").is_none());
}

#[test]
fn legacy_rbac_admin_can_read_and_write_user_managed_secrets_without_policy() {
    let (_path, rt, auth) = open_runtime_with_vault("secret_sql_iam_legacy_admin");
    auth.set_enforcement_mode(PolicyEnforcementMode::LegacyRbac);

    as_user("admin", Role::Admin, || {
        rt.execute_query("SET SECRET acme.key = 'legacy'")
    })
    .expect("legacy admin should write user-managed secrets");
    seed_tokens(&rt, "(1, 'legacy')");
    auth.create_user("admin", "p", Role::Admin)
        .expect("create admin");
    attach_policy_to_user(&auth, "admin", "select-any", &["select"], &["table:any"]);

    let read = as_user("admin", Role::Admin, || {
        rt.execute_query("SELECT $secret.acme.key AS s")
    })
    .expect("legacy admin should read user-managed secrets");
    assert_eq!(read.result.records.len(), 1);
    assert!(matches!(
        read.result.records[0].get("s"),
        Some(Value::Secret(_))
    ));

    as_user("admin", Role::Admin, || {
        rt.execute_query("DELETE SECRET acme.key")
    })
    .expect("legacy admin should delete user-managed secrets");
    assert!(auth.vault_kv_get("acme.key").is_none());
}

#[test]
fn dollar_secret_reference_does_not_resolve_reserved_red_secret_namespace() {
    let (_path, rt, auth) = open_runtime_with_vault("secret_sql_dollar_reserved_red_ref");
    seed_tokens(&rt, "(1, 'user-match'), (2, 'other')");
    exec(&rt, "SET SECRET acme.key = 'user-match'");
    for (k, v) in [
        ("red.secret.synthetic", "vault-internal-value"),
        ("red.secret.ai.anthropic.default.api_key", "provider-key"),
    ] {
        auth.vault_kv_try_set(k.into(), v.into())
            .expect("seed internal key");
    }

    for sql in [
        "SELECT $secret.aes_key AS secret_value FROM tokens LIMIT 1",
        "SELECT $secret.red.secret.aes_key AS secret_value FROM tokens LIMIT 1",
        "SELECT $secret.ai.anthropic.default.api_key AS secret_value FROM tokens LIMIT 1",
    ] {
        assert_eq!(
            exec(&rt, sql).result.records[0].get("secret_value"),
            Some(&Value::Null),
            "{sql}"
        );
    }

    let filtered = exec(&rt, "SELECT id FROM tokens WHERE token = $secret.acme.key");
    assert_eq!(filtered.result.records.len(), 1);
    assert_eq!(
        filtered.result.records[0].get("id"),
        Some(&Value::Integer(1))
    );
}

#[test]
fn dollar_config_reference_resolves_plaintext_config() {
    let (_path, rt, _auth) = open_runtime_with_vault("secret_sql_dollar_config_ref");
    seed_tokens(&rt, "(1, 'cfg-match'), (2, 'other')");
    exec(&rt, "SET CONFIG tokens.active = 'cfg-match'");

    let projected = exec(
        &rt,
        "SELECT $red.config.tokens.active AS active FROM tokens LIMIT 1",
    );
    assert_eq!(
        projected.result.records[0].get("active"),
        Some(&Value::Text("cfg-match".into()))
    );

    let filtered = exec(
        &rt,
        "SELECT id FROM tokens WHERE token = $red.config.tokens.active",
    );
    assert_eq!(filtered.result.records.len(), 1);
    assert_eq!(
        filtered.result.records[0].get("id"),
        Some(&Value::Integer(1))
    );
}

#[test]
fn set_secret_requires_vault() {
    let rt =
        crate::config_tier_shared::open_runtime_with_options(RedDBOptions::in_memory(), "runtime");
    let err = rt
        .execute_query("SET SECRET mycompany.stripe.key = 'sk_live'")
        .expect_err("SET SECRET without vault should fail");
    assert!(err
        .to_string()
        .contains("requires an enabled, unsealed vault"));
}

#[test]
fn config_and_secret_reserved_prefixes_do_not_cross() {
    let (_path, rt, _auth) = open_runtime_with_vault("secret_sql_reserved_prefixes");
    for (sql, needle) in [
        (
            "SET SECRET red.config.foo = 'x'",
            "red.config.* is reserved",
        ),
        (
            "SET CONFIG red.secret.foo = 'x'",
            "red.secret.* is reserved",
        ),
        ("SET CONFIG red.secrets.foo = 'x'", "red.secrets.*"),
    ] {
        let err = rt
            .execute_query(sql)
            .expect_err("reserved prefix must fail");
        assert!(err.to_string().contains(needle), "{sql}: {err}");
    }
}
