#[path = "support/vault_test.rs"]
mod vault_test;

use std::path::Path;
use std::sync::Arc;

use reddb_server::auth::policies::Policy;
use reddb_server::auth::store::PrincipalRef;
use reddb_server::auth::vault::{Vault, VaultState};
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_connection_id, set_current_tenant,
};
use reddb_server::storage::{EntityData, StorageDeployPreset};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use vault_test::{exec, exec_all, open_vault_runtime, query_value as value, Scope, CERTIFICATE};

fn options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("paged storage profile")
}

fn scope(tenant: Option<&str>, username: Option<&str>, role: Role) -> Scope {
    clear_current_auth_identity();
    clear_current_tenant();
    if let Some(tenant) = tenant {
        set_current_tenant(tenant.into());
    }
    if let Some(username) = username {
        set_current_auth_identity(username.into(), role);
    }
    Scope
}

fn open(path: &Path) -> (RedDBRuntime, Arc<AuthStore>) {
    open_vault_runtime(options(path))
}

fn grant(auth: &AuthStore, user: UserId, id: &str, statements: &str) {
    let json = format!(r#"{{"id":"{id}","version":1,"statements":{statements}}}"#);
    auth.put_policy(Policy::from_json_str(&json).expect("policy"))
        .expect("store policy");
    auth.attach_policy(PrincipalRef::User(user), id)
        .expect("attach policy");
}

fn contains_plaintext(path: &Path, probe: &[u8]) -> bool {
    std::fs::read_dir(path).expect("directory").any(|entry| {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            contains_plaintext(&path, probe)
        } else {
            std::fs::read(path)
                .expect("file")
                .windows(probe.len())
                .any(|bytes| bytes == probe)
        }
    })
}

fn row_count(runtime: &RedDBRuntime, sql: &str) -> usize {
    exec(runtime, sql).result.records.len()
}

#[test]
fn window_outputs_remain_secret_when_the_destination_row_has_null_or_public_input() {
    let _scope = Scope::reset();
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("window-null.rdb"));
    exec(
        &runtime,
        "CREATE TABLE typed_windows (id INTEGER, token SECRET)",
    );
    runtime
        .db()
        .store()
        .create_collection("mixed_windows")
        .expect("untyped windows");
    for table in ["typed_windows", "mixed_windows"] {
        exec(
            &runtime,
            &format!(
                "INSERT INTO {table} (id, token) VALUES (1, SECRET('synthetic-window-value')), (2, NULL), (3, 'public')"
            ),
        );
        for expression in [
            "LAG(token) OVER (ORDER BY id)",
            "LEAD(token) OVER (ORDER BY id)",
            "MIN(token) OVER ()",
            "MAX(token) OVER ()",
            "LAG(CASE WHEN id = 1 THEN token ELSE 'public' END) OVER (ORDER BY id)",
        ] {
            let result = exec(
                &runtime,
                &format!("SELECT id, {expression} AS value FROM {table} ORDER BY id"),
            );
            assert_eq!(result.result.records.len(), 3);
            let mut has_secret_result = false;
            for record in &result.result.records {
                assert!(matches!(record.get("id"), Some(Value::Integer(_))));
                match record.get("value").expect("window result") {
                    Value::Secret(_) => has_secret_result = true,
                    Value::Null => {}
                    exposed => panic!("{table}: {expression} exposed {exposed:?}"),
                }
            }
            assert!(has_secret_result, "{table}: {expression}");
        }
        assert_eq!(
            row_count(
                &runtime,
                &format!(
                    "WITH w AS (SELECT id, LAG(token) OVER (ORDER BY id) AS prev FROM {table}) SELECT id FROM w WHERE prev = 'synthetic-window-value'"
                )
            ),
            1
        );
        let result = exec(
            &runtime,
            &format!(
                "WITH w AS (SELECT id, LAG((SELECT token FROM {table} WHERE id = 1), 0) OVER (ORDER BY id) AS value FROM {table}) SELECT id, value FROM w WHERE value = 'synthetic-window-value'"
            ),
        );
        assert_eq!(result.result.records.len(), 3);
        assert!(result.result.records.iter().all(|record| record
            .get("value")
            .expect("value")
            .display_string()
            == "***"));
    }
}

#[test]
fn sealed_large_tables_filter_secret_columns_in_the_statement_context() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("large.rdb"));
    exec_all(
        &runtime,
        &[
            "SET SECRET token = 'synthetic-large-filter'",
            "CREATE TABLE typed (id INTEGER, token SECRET)",
        ],
    );
    runtime
        .db()
        .store()
        .create_collection("untyped")
        .expect("untyped collection");
    for table in ["typed", "untyped"] {
        let collection = runtime.db().store().get_collection(table).expect("table");
        for batch in 0..20 {
            let rows = (batch * 512..(batch + 1) * 512)
                .map(|id| format!("({id}, SECRET('synthetic-large-filter'))"))
                .collect::<Vec<_>>()
                .join(", ");
            exec(
                &runtime,
                &format!("INSERT INTO {table} (id, token) VALUES {rows}"),
            );
            collection.force_seal().expect("seal segment");
        }
        assert_eq!(collection.count(), 10240);
        for predicate in [
            "token = 'synthetic-large-filter'",
            "token LIKE 'synthetic-large%'",
            "token = $secrets.default.token",
        ] {
            let result = exec(
                &runtime,
                &format!("SELECT id, token FROM {table} WHERE {predicate}"),
            );
            assert_eq!(result.result.records.len(), 10240, "{table}: {predicate}");
            assert!(result.result.records.iter().all(|record| record
                .get("token")
                .expect("token")
                .display_string()
                == "***"));
        }
        assert_eq!(
            value(
                &runtime,
                &format!("SELECT id FROM {table} WHERE token = 'synthetic-large-filter' ORDER BY id DESC LIMIT 1"),
                "id"
            ),
            Value::Integer(10239)
        );
    }
}

#[test]
fn references_and_vault_commands_share_default_and_named_entries() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("vault.rdb"));
    exec(&runtime, "SET SECRET acme.token = 'match-me'");
    assert_eq!(
        value(&runtime, "VAULT REVEAL red.vault.acme.token", "value"),
        Value::text("match-me")
    );
    exec_all(
        &runtime,
        &[
            "VAULT PUT red.vault.acme.token = 'new-value'",
            "CREATE VAULT app WITH OWN MASTER KEY",
            "VAULT PUT app.token = 'named-value'",
        ],
    );
    for sql in [
        "SELECT $secrets.default.acme.token AS value",
        "SELECT $secret.acme.token AS value",
        "SELECT $secrets.app.token AS value",
    ] {
        assert_eq!(
            value(&runtime, sql, "value").display_string(),
            "***",
            "{sql}"
        );
    }
    assert_eq!(row_count(&runtime, "SHOW SECRETS"), 2);
    exec(&runtime, "DELETE SECRET acme.token");
    assert_eq!(
        value(
            &runtime,
            "SELECT $secrets.default.acme.token AS value",
            "value"
        ),
        Value::Null
    );
    assert!(runtime
        .execute_query("VAULT REVEAL red.vault.acme.token")
        .is_err());
}

#[test]
fn secret_columns_filter_on_plaintext_and_reference_updates_stay_encrypted_after_restart() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("columns.rdb");
    let probe = "synthetic_reference_assignment_contract_20261003";
    {
        let (runtime, _) = open(&path);
        exec_all(
            &runtime,
            &[
                "CREATE TABLE accounts (id INTEGER, token SECRET)",
                "INSERT INTO accounts (id, token) VALUES (1, SECRET('original')), (2, 'plain-input')",
                &format!("SET SECRET replacement = '{probe}'"),
            ],
        );
        assert_eq!(
            row_count(&runtime, "SELECT id FROM accounts WHERE token = 'original'"),
            1
        );
        assert_eq!(
            exec(
                &runtime,
                "UPDATE accounts SET token = $secrets.default.replacement WHERE id = 1"
            )
            .affected_rows,
            1
        );
        assert_eq!(
            row_count(
                &runtime,
                "SELECT id FROM accounts WHERE token = $secrets.default.replacement"
            ),
            1
        );
        assert_eq!(
            value(
                &runtime,
                "SELECT token AS value FROM accounts WHERE id = 1",
                "value"
            )
            .display_string(),
            "***"
        );
        assert!(runtime
            .execute_query("SELECT CAST(token AS INTEGER) FROM accounts")
            .map_or_else(
                |error| !error.to_string().contains(probe),
                |result| !format!("{:?}", result.result).contains(probe)
            ));
        let collection = runtime
            .db()
            .store()
            .get_collection("accounts")
            .expect("accounts");
        for entity in collection.query_all(|_| true) {
            if let EntityData::Row(row) = entity.data {
                assert!(
                    matches!(row.get_field("token"), Some(Value::Secret(_))),
                    "plaintext secret in storage"
                );
            }
        }
        runtime.checkpoint().expect("checkpoint");
        assert!(!contains_plaintext(directory.path(), probe.as_bytes()));
    }
    let (runtime, _) = open(&path);
    assert_eq!(
        row_count(
            &runtime,
            "SELECT id FROM accounts WHERE token = $secrets.default.replacement"
        ),
        1
    );
    assert_eq!(
        value(&runtime, "VAULT REVEAL red.vault.replacement", "value"),
        Value::text(probe)
    );
}

#[test]
fn transformed_and_nested_secret_expressions_are_computed_but_masked() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("expressions.rdb"));
    exec_all(
        &runtime,
        &[
            "SET SECRET token = 'eight123'",
            "CREATE TABLE probes (id INTEGER, token SECRET)",
            "INSERT INTO probes (id, token) VALUES (1, SECRET('eight123'))",
        ],
    );
    for (sql, col) in [
        (
            "SELECT LENGTH($secrets.default.token) AS value FROM probes",
            "value",
        ),
        (
            "SELECT CONCAT('prefix-', $secrets.default.token) AS value FROM probes",
            "value",
        ),
        ("SELECT UPPER(token) AS value FROM probes", "value"),
        ("SELECT MIN(token) AS value FROM probes", "value"),
        ("SELECT ARRAY_AGG(token) AS value FROM probes", "value"),
        ("SELECT token AS value FROM probes GROUP BY token", "value"),
        (
            "SELECT LAG(token, 0) OVER (ORDER BY id) AS value FROM probes",
            "value",
        ),
        (
            "SELECT LAG(token, 0) OVER (ORDER BY id) AS token FROM probes",
            "token",
        ),
        (
            "SELECT ROW_NUMBER() OVER (ORDER BY token) AS value FROM probes",
            "value",
        ),
    ] {
        assert_eq!(value(&runtime, sql, col).display_string(), "***", "{sql}");
    }
    let cte = "WITH s AS (SELECT LENGTH($secrets.default.token) AS n FROM probes) SELECT n AS value FROM s WHERE n = 8";
    for sql in [
        "SELECT id FROM probes WHERE LENGTH($secrets.default.token) = 8",
        "SELECT COUNT(*) AS value FROM probes WHERE token = $secrets.default.token",
        cte,
    ] {
        assert_eq!(row_count(&runtime, sql), 1, "{sql}");
    }
    assert_eq!(value(&runtime, cte, "value").display_string(), "***");
    assert!(runtime
        .execute_query("UPDATE probes SET id = LENGTH($secrets.default.token)")
        .is_err());

    exec_all(
        &runtime,
        &[
            "CREATE TABLE matches (token TEXT)",
            "INSERT INTO matches (token) VALUES ('eight123')",
        ],
    );
    assert_eq!(
        row_count(
            &runtime,
            "SELECT p.id FROM probes p JOIN matches m ON p.token = m.token"
        ),
        1
    );
    for predicate in [
        "token LIKE 'eight%'",
        "token IN ('eight123')",
        "token BETWEEN 'eight000' AND 'eight999'",
    ] {
        assert_eq!(
            row_count(
                &runtime,
                &format!("SELECT id FROM probes WHERE {predicate}")
            ),
            1,
            "{predicate}"
        );
    }
}

#[test]
fn tenant_secret_values_versions_lists_and_watch_events_are_isolated() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("tenants.rdb"));
    exec_all(
        &runtime,
        &["CREATE VAULT app", "VAULT PUT app.token = 'platform'"],
    );
    for (tenant, token) in [("acme", "acme-only"), ("globex", "globex-only")] {
        let _scope = scope(Some(tenant), None, Role::Admin);
        exec_all(
            &runtime,
            &[
                &format!("VAULT PUT app.token = '{token}'"),
                &format!("SET SECRET token = '{token}'"),
            ],
        );
        assert_eq!(
            value(&runtime, "VAULT REVEAL app.token", "value"),
            Value::text(token)
        );
        assert_eq!(
            value(&runtime, "VAULT GET app.token", "version"),
            Value::Integer(1)
        );
        assert_eq!(row_count(&runtime, "VAULT HISTORY app.token"), 1);
        assert_eq!(
            runtime
                .vault_watch_events_since("app", "token", 0, 100)
                .len(),
            1
        );
        assert_eq!(row_count(&runtime, "SHOW SECRETS"), 2);
    }
    let _scope = scope(None, None, Role::Admin);
    assert_eq!(
        value(&runtime, "VAULT REVEAL app.token", "value"),
        Value::text("platform")
    );
    assert_eq!(
        value(&runtime, "SELECT $secrets.default.token AS value", "value"),
        Value::Null
    );
}

#[test]
fn use_and_reveal_are_separate_prefix_grants_can_be_revoked_and_deny_applies_to_admin() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, auth) = open(&directory.path().join("permissions.rdb"));
    exec_all(
        &runtime,
        &[
            "CREATE VAULT acme",
            "VAULT PUT acme.a.b.c.token = 'allowed'",
            "VAULT PUT acme.a.b.cx.token = 'outside'",
            "CREATE TABLE probes (id INTEGER, token TEXT)",
            "INSERT INTO probes (id, token) VALUES (1, 'allowed'), (2, 'outside')",
        ],
    );
    auth.create_user("reader", "synthetic-password", Role::Read)
        .expect("reader");
    {
        let _scope = scope(None, Some("reader"), Role::Read);
        assert!(runtime
            .execute_query("VAULT REVEAL acme.a.b.c.token")
            .expect_err("read role alone does not reveal")
            .to_string()
            .contains("vault:reveal"));
        assert_eq!(
            value(
                &runtime,
                "SELECT $secrets.acme.a.b.c.token AS value",
                "value"
            ),
            Value::Null
        );
    }
    auth.create_user("admin", "synthetic-password", Role::Admin)
        .expect("admin");
    grant(
        &auth,
        UserId::platform("reader"),
        "use-prefix",
        r#"[{"effect":"allow","actions":["select"],"resources":["*"]},
            {"effect":"allow","actions":["vault:use"],"resources":["vault:acme.a.b.c.*"]}]"#,
    );
    {
        let _scope = scope(None, Some("admin"), Role::Admin);
        exec(&runtime, "VAULT PUT acme.a.b.c.future = 'allowed'");
    }
    {
        let _scope = scope(None, Some("reader"), Role::Read);
        assert_eq!(row_count(&runtime, "SHOW SECRETS"), 0);
        assert_eq!(
            row_count(
                &runtime,
                "SELECT id FROM probes WHERE token = $secrets.acme.a.b.c.token"
            ),
            1
        );
        assert_eq!(
            row_count(
                &runtime,
                "SELECT id FROM probes WHERE token = $secrets.acme.a.b.c.future"
            ),
            1
        );
        assert!(runtime
            .execute_query("VAULT REVEAL acme.a.b.c.token")
            .expect_err("use does not reveal")
            .to_string()
            .contains("vault:reveal"));
        assert_eq!(
            value(
                &runtime,
                "SELECT $secrets.acme.a.b.cx.token AS value FROM probes LIMIT 1",
                "value"
            ),
            Value::Null
        );
    }
    auth.detach_policy(PrincipalRef::User(UserId::platform("reader")), "use-prefix")
        .expect("revoke");
    grant(
        &auth,
        UserId::platform("reader"),
        "select-only",
        r#"[{"effect":"allow","actions":["select"],"resources":["*"]}]"#,
    );
    {
        let _scope = scope(None, Some("reader"), Role::Read);
        assert_eq!(
            row_count(
                &runtime,
                "SELECT id FROM probes WHERE token = $secrets.acme.a.b.c.token"
            ),
            0
        );
    }
    grant(
        &auth,
        UserId::platform("admin"),
        "deny-reveal",
        r#"[{"effect":"allow","actions":["*"],"resources":["*"]},
            {"effect":"deny","actions":["vault:reveal"],"resources":["vault:acme.a.b.c.*"]}]"#,
    );
    let _scope = scope(None, Some("admin"), Role::Admin);
    assert!(runtime
        .execute_query("VAULT REVEAL acme.a.b.c.token")
        .is_err());
}

#[test]
fn tenant_user_grants_use_only_local_entries_and_platform_sharing_is_explicit() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, auth) = open(&directory.path().join("sharing.rdb"));
    exec_all(
        &runtime,
        &[
            "CREATE VAULT app",
            "VAULT PUT app.token = 'shared'",
            "CREATE TABLE probes (id INTEGER, token TEXT)",
            "INSERT INTO probes (id, token) VALUES (1, 'shared'), (2, 'local')",
        ],
    );
    {
        let _scope = scope(Some("acme"), None, Role::Admin);
        exec(&runtime, "VAULT PUT app.token = 'local'");
    }
    auth.create_user_in_tenant(Some("acme"), "a", "synthetic-password", Role::Read)
        .expect("tenant user");
    grant(
        &auth,
        UserId::from_parts(Some("acme"), "a"),
        "tenant-use",
        r#"[{"effect":"allow","actions":["select"],"resources":["*"]},
            {"effect":"allow","actions":["vault:use"],"resources":["vault:app.*"]}]"#,
    );
    {
        let _scope = scope(Some("acme"), Some("a"), Role::Read);
        assert_eq!(
            row_count(
                &runtime,
                "SELECT id FROM probes WHERE token = $secrets.app.token"
            ),
            1
        );
        assert_eq!(
            row_count(
                &runtime,
                "SELECT id FROM probes WHERE token = $secrets.platform.app.token"
            ),
            0
        );
        assert!(runtime
            .execute_query("ATTACH POLICY 'tenant-use' TO USER globex.a")
            .is_err());
    }
    grant(
        &auth,
        UserId::from_parts(Some("acme"), "a"),
        "shared-use",
        r#"[{"effect":"allow","actions":["vault:use"],"resources":["vault:tenant/platform/app.token"]}]"#,
    );
    let _scope = scope(Some("acme"), Some("a"), Role::Read);
    exec(&runtime, "SHOW POLICIES FOR USER a");
    assert_eq!(
        row_count(
            &runtime,
            "SELECT id FROM probes WHERE token = $secrets.platform.app.token"
        ),
        1
    );
    assert!(runtime.execute_query("VAULT REVEAL app.token").is_err());
}

#[test]
fn vault_administration_in_transactions_is_rejected_and_failed_creation_leaves_no_collection() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let runtime = RedDBRuntime::with_options(options(&directory.path().join("transactions.rdb")))
        .expect("runtime");
    assert!(runtime.execute_query("CREATE VAULT failed").is_err());
    assert!(runtime.db().store().get_collection("failed").is_none());
    let pager = runtime.db().store().pager().cloned().expect("pager");
    let auth = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, CERTIFICATE)
            .expect("vault"),
    );
    runtime.set_auth_store(auth);
    exec(&runtime, "CREATE VAULT failed");
    set_current_connection_id(777);
    exec(&runtime, "BEGIN");
    for sql in ["CREATE VAULT tx", "VAULT PURGE failed.token"] {
        assert!(runtime
            .execute_query(sql)
            .expect_err("transaction mutation rejected")
            .to_string()
            .contains("transaction"));
    }
    exec(&runtime, "ROLLBACK");
    assert_eq!(
        value(&runtime, "SELECT $secrets.default.token AS value", "value"),
        Value::Null
    );
    assert!(runtime.db().store().get_collection("tx").is_none());
}

#[test]
fn bootstrap_preserves_chosen_certificate_and_passphrase_survives_reopen_and_export() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let runtime = RedDBRuntime::with_options(options(&directory.path().join("certificate.rdb")))
        .expect("runtime");
    let pager = runtime.db().store().pager().cloned().expect("pager");
    let auth =
        AuthStore::with_vault_certificate(AuthConfig::default(), Arc::clone(&pager), CERTIFICATE)
            .expect("certificate");
    assert_eq!(
        auth.bootstrap("admin", "synthetic-login-password")
            .expect("bootstrap")
            .certificate
            .as_deref(),
        Some(CERTIFICATE)
    );
    assert!(AuthStore::with_vault_certificate(
        AuthConfig::default(),
        Arc::clone(&pager),
        CERTIFICATE
    )
    .expect("reopen")
    .is_bootstrapped());
    assert!(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, "human-password")
            .err()
            .expect("malformed certificate")
            .to_string()
            .contains("hexadecimal")
    );

    let runtime = RedDBRuntime::with_options(options(&directory.path().join("passphrase.rdb")))
        .expect("runtime");
    let pager = runtime.db().store().pager().cloned().expect("pager");
    let pass = "minha senha arbitraria";
    let auth = AuthStore::with_vault_passphrase(AuthConfig::default(), Arc::clone(&pager), pass)
        .expect("passphrase");
    assert!(auth
        .bootstrap("admin", "independent-login-password")
        .expect("bootstrap")
        .certificate
        .is_none());
    assert!(AuthStore::with_vault_passphrase(
        AuthConfig::default(),
        Arc::clone(&pager),
        "wrong-password"
    )
    .is_err());
    assert!(AuthStore::with_vault_certificate(
        AuthConfig::default(),
        Arc::clone(&pager),
        CERTIFICATE
    )
    .is_err());
    assert!(
        AuthStore::with_vault_passphrase(AuthConfig::default(), Arc::clone(&pager), pass)
            .expect("passphrase reopen")
            .is_bootstrapped()
    );
    let vault = Vault::with_passphrase(&pager, pass).expect("vault");
    let state = VaultState {
        kv: std::collections::HashMap::from([("probe".into(), "synthetic-secret".into())]),
        ..VaultState::default()
    };
    let exported = vault.seal_logical_export(&state).expect("export");
    assert_eq!(
        Vault::unseal_logical_export_with_passphrase(&exported, pass)
            .expect("import")
            .kv["probe"],
        "synthetic-secret"
    );
    assert!(Vault::unseal_logical_export_with_passphrase(&exported, "wrong-password").is_err());
}

#[test]
fn tenant_admin_policies_and_bare_users_are_scoped_to_the_session() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, auth) = open(&directory.path().join("policy-tenant.rdb"));
    exec_all(
        &runtime,
        &["CREATE VAULT app", "VAULT PUT app.token = 'platform-only'"],
    );
    auth.create_user("a", "synthetic-password", Role::Read)
        .expect("platform a");
    auth.create_user_in_tenant(Some("acme"), "a", "synthetic-password", Role::Read)
        .expect("tenant a");
    auth.create_user_in_tenant(Some("acme"), "owner", "synthetic-password", Role::Admin)
        .expect("tenant owner");
    {
        let _scope = scope(Some("acme"), None, Role::Admin);
        exec(&runtime, "VAULT PUT app.token = 'local-only'");
    }
    let mut policy = Policy::from_json_str(
        r#"{"id":"local-owner","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
    )
    .expect("policy");
    policy.tenant = Some("acme".into());
    auth.put_policy(policy).expect("owner policy");
    auth.attach_policy(
        PrincipalRef::User(UserId::from_parts(Some("acme"), "owner")),
        "local-owner",
    )
    .expect("attach");
    {
        let _scope = scope(Some("acme"), Some("owner"), Role::Admin);
        assert_eq!(
            value(
                &runtime,
                "SELECT $secrets.platform.app.token AS value",
                "value"
            ),
            Value::Null
        );
        exec_all(
            &runtime,
            &[
                r#"CREATE POLICY 'local-use' AS '{"id":"local-use","version":1,"statements":[{"effect":"allow","actions":["select","vault:use"],"resources":["*"]}]}'"#,
                "ATTACH POLICY 'local-use' TO USER a",
            ],
        );
        assert!(runtime
            .execute_query("ATTACH POLICY 'local-use' TO USER globex.a")
            .expect_err("cross tenant")
            .to_string()
            .contains("across tenants"));
    }
    assert!(auth.effective_policies(&UserId::platform("a")).is_empty());
    assert_eq!(
        auth.get_policy("local-use")
            .expect("policy")
            .tenant
            .as_deref(),
        Some("acme")
    );
    let _scope = scope(Some("acme"), Some("a"), Role::Read);
    assert_eq!(
        value(&runtime, "SELECT $secrets.app.token AS value", "value").display_string(),
        "***"
    );
    assert_eq!(
        value(
            &runtime,
            "SELECT $secrets.platform.app.token AS value",
            "value"
        ),
        Value::Null
    );
}

#[test]
fn untyped_secret_columns_preserve_encryption_and_aggregation_sensitivity() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("untyped.rdb"));
    runtime
        .db()
        .store()
        .create_collection("loose")
        .expect("untyped legacy collection");
    exec_all(
        &runtime,
        &[
            "INSERT INTO loose (id, token) VALUES (1, SECRET('original'))",
            "UPDATE loose SET token = 'replacement'",
        ],
    );
    for (sql, col) in [
        ("SELECT token AS value FROM loose", "value"),
        ("SELECT MIN(token) AS value FROM loose", "value"),
        ("SELECT token AS value FROM loose GROUP BY token", "value"),
        ("SELECT MIN(token) FROM loose", "min(token)"),
    ] {
        assert_eq!(value(&runtime, sql, col).display_string(), "***", "{sql}");
    }
    for sql in [
        "SELECT COUNT(*) AS count FROM loose GROUP BY id ORDER BY MIN(token)",
        "SELECT COUNT(*) AS count FROM loose GROUP BY id HAVING MIN(token) = 'replacement'",
    ] {
        let out = exec(&runtime, sql);
        assert!(
            !format!("{:?}", out.result.records).contains("replacement"),
            "{sql}: {:?}",
            out.result.records
        );
        assert_eq!(out.result.records.len(), 1);
    }
    assert_eq!(
        row_count(&runtime, "SELECT id FROM loose WHERE token = 'replacement'"),
        1
    );
}

#[test]
fn concurrent_vault_writes_allocate_unique_ordered_versions() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, _) = open(&directory.path().join("concurrent.rdb"));
    exec(&runtime, "CREATE VAULT app");
    let runtime = Arc::new(runtime);
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|writer| {
            let runtime = Arc::clone(&runtime);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for version in 0..4 {
                    exec(
                        &runtime,
                        &format!("VAULT PUT app.token = 'writer-{writer}-{version}'"),
                    );
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("writer");
    }
    let history = exec(&runtime, "VAULT HISTORY app.token");
    let versions: Vec<_> = history
        .result
        .records
        .iter()
        .map(|row| row.get("version").cloned().expect("version"))
        .collect();
    assert_eq!(versions, (1..=32).map(Value::Integer).collect::<Vec<_>>());
}

#[test]
fn legacy_platform_secrets_remain_usable_without_exposing_internal_keys_or_resurrecting_purged_values(
) {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (runtime, auth) = open(&directory.path().join("legacy.rdb"));
    auth.vault_kv_try_set("old.token".into(), "legacy-value".into())
        .expect("legacy fixture");
    auth.vault_kv_try_set("red.iam.synthetic".into(), "internal-value".into())
        .expect("internal fixture");
    assert_eq!(
        value(&runtime, "VAULT REVEAL red.vault.old.token", "value"),
        Value::text("legacy-value")
    );
    assert_eq!(
        value(&runtime, "SELECT $secret.old.token AS value", "value").display_string(),
        "***"
    );
    assert_eq!(
        value(
            &runtime,
            "SELECT $secrets.default.red.iam.synthetic AS value",
            "value"
        ),
        Value::Null
    );
    exec_all(
        &runtime,
        &[
            "SET SECRET old.token = 'new-value'",
            "VAULT PURGE red.vault.old.token",
            "CREATE TABLE public_probe (id INTEGER)",
        ],
    );
    assert_eq!(
        value(&runtime, "SELECT $secret.old.token AS value", "value"),
        Value::Null
    );
    assert!(auth.vault_kv_get("old.token").is_none());
    for sql in [
        "SELECT key FROM red.vault",
        "SELECT p.id FROM public_probe p JOIN red.vault v ON p.id = v.version",
        "SELECT id FROM public_probe WHERE id IN (SELECT version FROM red.vault)",
        "UPDATE red.vault SET value = 'plaintext'",
        "DELETE FROM red.vault",
    ] {
        assert!(runtime.execute_query(sql).is_err(), "{sql}");
    }
}

#[test]
fn native_vault_dump_restores_versions_tenants_and_metadata_with_imported_keys() {
    let _scope = scope(None, None, Role::Admin);
    let directory = tempfile::tempdir().expect("directory");
    let (source, source_auth) = open(&directory.path().join("source.rdb"));
    exec_all(
        &source,
        &[
            "CREATE VAULT app WITH OWN MASTER KEY",
            "VAULT PUT app.token = 'platform-v1' TAGS ['scope-tag']",
            "VAULT ROTATE app.token = 'platform-v2'",
        ],
    );
    {
        let _scope = scope(Some("acme"), None, Role::Admin);
        exec(&source, "VAULT PUT app.token = 'tenant-value'");
    }
    let records = source
        .export_vault_collection_records("app")
        .expect("native dump");
    assert_eq!(records.len(), 3);
    assert!(!records.join("").contains("platform-v1"));
    let (destination, destination_auth) = open(&directory.path().join("destination.rdb"));
    destination_auth
        .vault_kv_try_import(source_auth.vault_kv_snapshot())
        .expect("import source keys");
    let fmt = source.db().store().format_version();
    assert!(destination
        .import_vault_collection_records("invalid", &["00".into()], fmt)
        .is_err());
    assert!(destination.db().store().get_collection("invalid").is_none());
    assert_eq!(
        destination
            .import_vault_collection_records("app", &records, fmt)
            .expect("restore"),
        3
    );
    let restored_history = exec(&destination, "VAULT HISTORY app.token");
    assert!(format!("{:?}", restored_history.result.records[0].get("tags")).contains("scope-tag"));
    assert_eq!(restored_history.result.records.len(), 2);
    assert_eq!(
        value(&destination, "VAULT REVEAL app.token", "value"),
        Value::text("platform-v2")
    );
    assert_eq!(
        value(&destination, "VAULT REVEAL app.token VERSION 1", "value"),
        Value::text("platform-v1")
    );
    {
        let _scope = scope(Some("acme"), None, Role::Admin);
        assert_eq!(
            value(&destination, "VAULT REVEAL app.token", "value"),
            Value::text("tenant-value")
        );
    }
    assert!(destination
        .import_vault_collection_records("app", &records, fmt)
        .is_err());
    destination.checkpoint().expect("checkpoint");
}
