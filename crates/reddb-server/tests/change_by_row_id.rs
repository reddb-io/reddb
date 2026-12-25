//! A call that names a row by its id keeps the rules that SQL has for the same
//! change: rights on columns, identity columns, the key of a KV entry, and the
//! commands of CONFIG and VAULT.
use reddb_server::application::entity::{
    DeleteEntityInput, PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
};
use reddb_server::application::ports::RuntimeEntityPort;
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::json::Value as JsonValue;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::storage::{EntityId, StorageDeployPreset};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;

const CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn runtime(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in statements {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    runtime
}

/// `field` of the only row of `table`.
fn only(runtime: &RedDBRuntime, table: &str, field: &str) -> String {
    let answer = runtime
        .execute_query(&format!("SELECT * FROM {table}"))
        .expect("read");
    assert_eq!(answer.result.records.len(), 1, "{table}");
    answer.result.records[0]
        .get(field)
        .unwrap_or_else(|| panic!("{table} has no {field}"))
        .plain_text()
}

/// The id of the only current row of `table`. A change leaves the old version.
fn id(runtime: &RedDBRuntime, table: &str) -> EntityId {
    let store = runtime.db().store();
    let rows = store
        .get_collection(table)
        .expect("table")
        .query_all(|row| row.xmax == 0);
    assert_eq!(rows.len(), 1, "{table}");
    rows[0].logical_id()
}

/// Changes the only row of `table`, with `payload` or with one operation.
fn patch(runtime: &RedDBRuntime, table: &str, payload: &str, path: &str) -> Result<(), String> {
    let json = |text: &str| reddb_server::json::from_str::<JsonValue>(text).expect("json");
    let operations = match path {
        "" => Vec::new(),
        _ => vec![PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: path.split('/').map(str::to_string).collect(),
            value: Some(json(payload)),
        }],
    };
    runtime
        .patch_entity(PatchEntityInput {
            collection: table.to_string(),
            id: id(runtime, table),
            payload: json(if path.is_empty() { payload } else { "{}" }),
            operations,
        })
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[test]
fn a_column_the_caller_may_not_update_stays() {
    let rt = runtime(&[
        "CREATE TABLE pay (id INT PRIMARY KEY, salary INT, note TEXT)",
        "INSERT INTO pay (id, salary, note) VALUES (1, 10, 'a')",
        "CREATE DOCUMENT people",
        r#"INSERT INTO people DOCUMENT VALUES ({"salary": 10, "note": "a", "home": {"city": "x"}})"#,
    ]);
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("clerk", "p", Role::Write)
        .expect("create user");
    store
        .put_policy(
            Policy::from_json_str(
                r#"{"id":"clerk","version":1,"statements":[
                    {"effect":"allow","actions":["select","insert","update","delete"],
                     "resources":["database:*","table:*","collection:*"]},
                    {"effect":"deny","actions":["update"],
                     "resources":["column:pay.salary","column:people.salary",
                                  "column:people.home.city"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("store policy");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("clerk")), "clerk")
        .expect("attach policy");
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    rt.set_auth_store(store);

    set_current_auth_identity("clerk".to_string(), Role::Write);
    let refused = [
        ("pay", r#"{"fields":{"salary":99}}"#, ""),
        ("pay", r#"{"fields":{"note":"b","salary":99}}"#, ""),
        ("pay", "99", "fields/salary"),
        ("pay", "99", "named/salary"),
        ("people", r#"{"salary":99}"#, ""),
        ("people", r#"{"body":{"salary":99}}"#, ""),
        ("people", r#"{"fields":{"salary":99}}"#, ""),
        ("people", r#"{"home":{"city":"y"}}"#, ""),
        ("people", "99", "fields/salary"),
        ("people", "99", "body/salary"),
        ("people", r#""y""#, "body/home/city"),
        ("people", r#"{"city":"y"}"#, "body/home"),
        ("people", r#"{"salary":99}"#, "body"),
    ]
    .map(|(table, payload, path)| {
        let answer = patch(&rt, table, payload, path);
        (format!("{table} {payload} {path}"), answer)
    });
    // The refusal is the same for a row that does not exist.
    let unknown = rt.patch_entity(PatchEntityInput {
        collection: "pay".to_string(),
        id: EntityId::new(987_654),
        payload: reddb_server::json::from_str(r#"{"fields":{"salary":99}}"#).expect("json"),
        operations: Vec::new(),
    });
    let free = [
        patch(&rt, "pay", r#"{"fields":{"note":"b"}}"#, ""),
        patch(&rt, "people", r#"{"note":"b"}"#, ""),
    ];
    clear_current_auth_identity();

    for (what, answer) in refused {
        let error = answer.expect_err(&what);
        assert!(error.contains("denied by IAM"), "{what}: {error}");
    }
    let unknown = unknown.expect_err("a denied column").to_string();
    assert!(unknown.contains("denied by IAM"), "{unknown}");
    for answer in free {
        answer.expect("a free column");
    }
    for table in ["pay", "people"] {
        assert_eq!(only(&rt, table, "salary"), "10");
        assert_eq!(only(&rt, table, "note"), "b");
    }
    // A caller without a policy changes it.
    patch(&rt, "pay", r#"{"fields":{"salary":11}}"#, "").expect("no policy");
    assert_eq!(only(&rt, "pay", "salary"), "11");
}

#[test]
fn an_identity_column_and_a_key_stay() {
    let rt = runtime(&[
        "CREATE TABLE made (id INT GENERATED ALWAYS AS IDENTITY, note TEXT)",
        "INSERT INTO made (note) VALUES ('a')",
        "CREATE TABLE free (id INT GENERATED BY DEFAULT AS IDENTITY, note TEXT)",
        "INSERT INTO free (note) VALUES ('a')",
        "CREATE KV names",
        "KV PUT names.a = 'one'",
    ]);
    for (payload, path) in [(r#"{"fields":{"id":7}}"#, ""), ("7", "fields/id")] {
        let error = patch(&rt, "made", payload, path).expect_err("identity");
        assert!(
            error.contains("cannot update identity column 'id'"),
            "{error}"
        );
    }
    patch(&rt, "made", r#"{"fields":{"note":"b"}}"#, "").expect("another column");
    assert_eq!(only(&rt, "made", "id"), "1");
    assert_eq!(only(&rt, "made", "note"), "b");
    patch(&rt, "free", r#"{"fields":{"id":7}}"#, "").expect("by default");
    assert_eq!(only(&rt, "free", "id"), "7");

    let error = patch(&rt, "names", r#"{"fields":{"key":"b"}}"#, "").expect_err("key");
    assert!(error.contains("KV key cannot be updated"), "{error}");
    patch(&rt, "names", r#"{"fields":{"value":"two"}}"#, "").expect("value");
    assert_eq!(only(&rt, "names", "key"), "a");
    assert_eq!(only(&rt, "names", "value"), "two");
}

/// A server with a vault, and a user `clerk` with write rights whom no policy
/// limits.
fn with_vault(statements: &[&str]) -> (tempfile::TempDir, RedDBRuntime) {
    let dir = tempfile::tempdir().expect("folder");
    let options = RedDBOptions::persistent(dir.path().join("rows.rdb"))
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("profile");
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let pager = runtime.db().store().pager().cloned().expect("pager");
    let auth = AuthStore::with_vault_certificate(AuthConfig::default(), pager, CERTIFICATE)
        .expect("vault");
    auth.ensure_vault_secret_key();
    auth.create_user("clerk", "p", Role::Write)
        .expect("create user");
    runtime.set_auth_store(Arc::new(auth));
    for sql in statements {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    (dir, runtime)
}

fn remove(runtime: &RedDBRuntime, table: &str, id: EntityId) -> Result<bool, String> {
    runtime
        .delete_entity(DeleteEntityInput {
            collection: table.to_string(),
            id,
        })
        .map(|answer| answer.deleted)
        .map_err(|error| error.to_string())
}

#[test]
fn config_and_vault_entries_change_only_by_their_commands() {
    let (_dir, rt) = with_vault(&[
        "CREATE CONFIG app",
        "PUT CONFIG app size = 10",
        "CREATE VAULT safe",
        "VAULT PUT safe.token = 'first'",
    ]);
    for (table, kind) in [("app", "CONFIG"), ("safe", "VAULT")] {
        let row = id(&rt, table);
        let before = rt.db().store().get(table, row).expect("entry");
        set_current_auth_identity("clerk".to_string(), Role::Write);
        let changed = [
            patch(&rt, table, r#"{"fields":{"value":99}}"#, ""),
            patch(&rt, table, "99", "fields/value"),
            remove(&rt, table, row).map(|_| ()),
        ];
        clear_current_auth_identity();
        for answer in changed {
            let error = answer.expect_err(kind);
            assert!(error.contains(&format!("{kind} collection")), "{error}");
        }
        let after = rt.db().store().get(table, row).expect("entry stays");
        assert_eq!(after.data, before.data, "{table}");
        assert_eq!(after.xmax, 0, "{table}");
    }
}

/// What clients do every day.
#[test]
fn a_user_with_write_rights_changes_and_deletes_rows_by_id() {
    let (_dir, rt) = with_vault(&[
        "CREATE TABLE plain (id INT PRIMARY KEY, note TEXT)",
        "INSERT INTO plain (id, note) VALUES (1, 'a')",
        "CREATE DOCUMENT papers",
        r#"INSERT INTO papers DOCUMENT VALUES ({"note": "a", "home": {"city": "x"}})"#,
        "CREATE KV names",
        "KV PUT names.a = 'a'",
    ]);
    for (table, field, changes) in [
        (
            "plain",
            "note",
            [
                (r#"{"fields":{"note":"b"}}"#, ""),
                (r#""c""#, "fields/note"),
            ],
        ),
        (
            "papers",
            "note",
            [(r#"{"note":"b"}"#, ""), (r#""c""#, "body/note")],
        ),
        (
            "names",
            "value",
            [
                (r#"{"fields":{"value":"b"}}"#, ""),
                (r#""c""#, "fields/value"),
            ],
        ),
    ] {
        for ((payload, path), expected) in changes.into_iter().zip(["b", "c"]) {
            set_current_auth_identity("clerk".to_string(), Role::Write);
            let answer = patch(&rt, table, payload, path);
            clear_current_auth_identity();
            answer.unwrap_or_else(|error| panic!("{table} {payload} {path}: {error}"));
            assert_eq!(only(&rt, table, field), expected, "{table}");
        }
        let row = id(&rt, table);
        set_current_auth_identity("clerk".to_string(), Role::Write);
        let answer = remove(&rt, table, row);
        clear_current_auth_identity();
        assert_eq!(answer, Ok(true), "{table}");
        let left = rt
            .execute_query(&format!("SELECT * FROM {table}"))
            .expect("read");
        assert!(left.result.records.is_empty(), "{table}");
    }
}
