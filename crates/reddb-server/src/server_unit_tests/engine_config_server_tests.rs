use std::sync::Arc;

use reddb_types::Value;

use crate::auth::policies::Policy;
use crate::auth::store::{AuthStore, PrincipalRef};
use crate::auth::{AuthConfig, Role, UserId};
use crate::cli::bootstrap_manifest::{apply_manifest_file, rehydrate_manifest_registry};
use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::server::RedDBServer;

type User = (&'static str, Option<&'static str>, Role);

const ANN: User = ("ann", Some("acme"), Role::Write);
const VIC: User = ("vic", Some("victim"), Role::Write);
const CHIEF: User = ("chief", Some("acme"), Role::Admin);
const PLAIN: User = ("plain", None, Role::Write);
const ROOT: User = ("root", None, Role::Admin);

fn act<T>((user, tenant, role): User, work: impl FnOnce() -> T) -> T {
    let bundle = SnapshotBundle {
        auth: Some((user.to_string(), role)),
        auth_principal: Some(UserId::from_parts(tenant, user)),
        tenant: tenant.map(str::to_string),
        peer: crate::runtime::execution_context::RequestPeer::Unknown,
        ..Default::default()
    };
    with_snapshot_bundle(&bundle, work)
}

fn text(result: &RuntimeQueryResult) -> String {
    let mut values = Vec::new();
    for record in &result.result.records {
        for column in record.column_names() {
            match record.get(&column) {
                Some(Value::Json(json)) => values.push(String::from_utf8_lossy(json).into_owned()),
                Some(value) => values.push(value.to_string()),
                None => {}
            }
        }
    }
    values.join(" ")
}

fn run(runtime: &RedDBRuntime, user: User, statement: &str) -> Result<String, String> {
    act(user, || runtime.execute_query(statement))
        .map(|result| text(&result))
        .map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, user: User, statement: &str) -> String {
    run(runtime, user, statement).unwrap_or_else(|error| panic!("{}: {statement}: {error}", user.0))
}

fn install_auth(runtime: &RedDBRuntime, policies: bool) {
    let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
    for (user, tenant, role) in [ANN, VIC, CHIEF, PLAIN, ROOT] {
        auth.create_user_in_tenant(tenant, user, "pw", role)
            .expect("");
        if !policies {
            continue;
        }
        let policy = format!(
            r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#
        );
        auth.put_policy(Policy::from_json_str(&policy).expect(""))
            .expect("");
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(tenant, user)),
            &format!("p_{user}"),
        )
        .expect("");
    }
    runtime.set_auth_store(auth);
}

fn assert_http_writes_refused(runtime: &RedDBRuntime, user: User, key: &str) {
    let server = RedDBServer::new(runtime.clone());
    let (parent, field) = key.rsplit_once('.').expect("");
    for (path, body) in [
        (key, r#"{"value":null}"#.to_string()),
        (key, r#"{"value":9000000}"#.to_string()),
        (parent, format!(r#"{{"value":{{"{field}":false}}}}"#)),
        ("", format!(r#"{{"{key}":false}}"#)),
        (key, String::new()),
    ] {
        let response = act(user, || match (path, body.as_str()) {
            ("", _) => server.handle_config_import(body.clone().into_bytes()),
            (_, "") => server.handle_config_delete_key(path),
            _ => server.handle_config_set_key(path, body.clone().into_bytes()),
        });
        assert_ne!(
            response.status, 200,
            "expected refusal for {key} via {path}"
        );
        let body_text = String::from_utf8_lossy(&response.body);
        assert!(body_text.contains("engine state"), "{key}: {body_text}");
    }
}

#[test]
fn http_config_writes_leave_engine_state_alone() {
    let runtime = RedDBRuntime::mem();
    install_auth(&runtime, true);
    for statement in [
        "CREATE TABLE own_notes (id INTEGER, owner TEXT, body TEXT)",
        "CREATE POLICY own ON own_notes USING (owner = 'plain')",
        "ALTER TABLE own_notes ENABLE ROW LEVEL SECURITY",
        "CREATE TABLE own_bills (id INTEGER, org TEXT, body TEXT) TENANT BY (org)",
        "CREATE SCHEMA sales",
    ] {
        ok(&runtime, ROOT, statement);
    }
    let keys = [
        "rls.enabled.own_notes",
        "rls.required.own_notes",
        "tenant_tables.own_bills.column",
        "durability.collection.own_notes",
        "system.bootstrap.completed",
        "replication.last_applied_lsn",
        "schema.sales",
        "schema.free",
    ];
    let before: Vec<_> = keys
        .iter()
        .map(|key| runtime.db().store().get_config(key))
        .collect();
    for user in [ANN, CHIEF, PLAIN, ROOT] {
        for key in keys {
            assert_http_writes_refused(&runtime, user, key);
        }
    }
    let after: Vec<_> = keys
        .iter()
        .map(|key| runtime.db().store().get_config(key))
        .collect();
    assert_eq!(after, before);
}

#[test]
fn managed_settings_stay_managed_after_a_restart() {
    const LIST: &str = "system.bootstrap.manifest.registry_entries";
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("own_managed.rdb");
    let manifest = dir.path().join("manifest.json");
    std::fs::write(
        &manifest,
        r#"{
            "users": [{"username": "root", "password": "pw", "role": "admin"}],
            "policies": [
                {"id": "all", "version": 1, "statements": [
                    {"effect": "allow", "actions": ["*"], "resources": ["*"]}]},
                {"id": "config", "version": 1, "statements": [
                    {"effect": "allow", "actions": ["config:write"], "resources": ["config:*"]}]}
            ],
            "attachments": [{"user": "root", "policy": "all"}],
            "managed_config_namespaces": [{
                "id": "red.guard",
                "required_action": "guard:write",
                "required_resource": "guard:main",
                "evidence": "metadata"
            }]
        }"#,
    )
    .expect("");
    let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
    let open = || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).expect("");
    let runtime = open();
    apply_manifest_file(&runtime, &auth, &runtime.config_registry(), &manifest).expect("");
    auth.create_user("plain", "pw", Role::Write).expect("");
    auth.attach_policy(PrincipalRef::User(UserId::platform("plain")), "config")
        .expect("");
    runtime.set_auth_store(Arc::clone(&auth));
    let list = runtime.db().store().get_config(LIST);
    assert!(list.is_some());
    let assert_managed = |runtime: &RedDBRuntime| {
        ok(runtime, PLAIN, "SET CONFIG app.limit = 1");
        let error = run(runtime, PLAIN, "SET CONFIG guard.limit = 1").expect_err("managed");
        assert!(error.contains("managed config"));
    };
    assert_managed(&runtime);
    for user in [PLAIN, ROOT] {
        assert_http_writes_refused(&runtime, user, LIST);
        let error = run(&runtime, user, &format!("SET CONFIG {LIST} = '[]'"))
            .expect_err("the list is engine state");
        assert!(error.contains("engine state"));
    }
    runtime.checkpoint().expect("");
    drop(runtime);
    let runtime = open();
    assert_eq!(runtime.db().store().get_config(LIST), list);
    rehydrate_manifest_registry(&runtime, &runtime.config_registry()).expect("");
    runtime.set_auth_store(auth);
    assert_managed(&runtime);
}

#[test]
fn http_config_readers_do_not_describe_collections() {
    let runtime = RedDBRuntime::mem();
    install_auth(&runtime, true);
    for statement in [
        "CREATE TABLE zzhid_tab (id INTEGER PRIMARY KEY, score INTEGER)",
        "INSERT INTO zzhid_tab (id, score) VALUES (1, 9200001), (2, 9200002)",
        "CREATE RANKING zzhid_rank ON zzhid_tab (score)",
        "APPROX RANK OF 1 IN zzhid_rank",
        "ALTER TABLE zzhid_tab ENABLE ROW LEVEL SECURITY",
        "CREATE SEQUENCE zzhid_seq START WITH 9300001",
        "CREATE SCHEMA zzhid_schema",
        "CREATE TABLE zzhid_part (id INTEGER, at INTEGER) PARTITION BY RANGE (at)",
        "CREATE TABLE zzhid_part_a (id INTEGER, at INTEGER)",
        "ALTER TABLE zzhid_part ATTACH PARTITION zzhid_part_a FOR VALUES FROM (9400001) TO (9400009)",
        "CREATE TABLE zzhid_ten (id INTEGER, org TEXT) TENANT BY (org)",
        "ALTER TABLE zzhid_part_a ENABLE EVENTS TO zzhid_events",
        "CREATE METRICS zzhid_metrics RETENTION 7 d TENANT BY (tenant_id)",
        "CREATE METRIC infra.zzhid.ok TYPE ratio ROLE sli",
        "CREATE SLO zzhid.slo ON infra.zzhid.ok TARGET 0.95 WINDOW 7 DAYS",
        "CREATE ANALYTICS SOURCE zzhid_src ON zzhid_tab TIME FIELD id EVENT FIELD score ACTOR FIELD id",
        "CREATE COLLECTION zzhid_signed KIND blockchain SIGNED_BY ('abababababababababababababababababababababababababababababababab')",
        "SET CONFIG rest.resources = '{\"zzhid_tab\":{\"fields\":[\"score\"]}}'",
        "SET CONFIG ec.zzhid_tab.score.mode = 'sync'",
        "SET CONFIG app.flag = 'MARKSETTING'",
    ] {
        ok(&runtime, ROOT, statement);
    }
    for key in [
        "collection_tenants.zzhid_owned",
        "durability.collection.zzhid_async",
        "vault.zzhid_vault.status",
    ] {
        runtime
            .db()
            .store()
            .try_set_config_tree(key, &crate::json!("x"))
            .expect("");
    }
    let keys: Vec<String> = {
        let listing = act(ROOT, || runtime.execute_query("SHOW CONFIG")).expect("");
        listing
            .result
            .records
            .iter()
            .filter(|record| format!("{record:?}").contains("zzhid"))
            .filter_map(|record| match record.get("key") {
                Some(Value::Text(key)) => Some(key.to_string()),
                _ => None,
            })
            .collect()
    };
    let server = RedDBServer::new(runtime.clone());
    let root_export =
        String::from_utf8_lossy(&act(ROOT, || server.handle_config_export()).body).into_owned();
    assert!(root_export.contains("zzhid_tab"));
    for user in [ANN, CHIEF, PLAIN] {
        let export =
            String::from_utf8_lossy(&act(user, || server.handle_config_export()).body).into_owned();
        assert!(export.contains("MARKSETTING"));
        for mark in ["zzhid", "9200001", "9200002", "9300001", "9400001"] {
            assert!(!export.contains(mark));
        }
        for key in &keys {
            assert_eq!(act(user, || server.handle_config_get_key(key)).status, 404);
        }
    }
}
