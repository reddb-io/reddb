use super::*;
use crate::auth::{policies::Policy, store::PrincipalRef, AuthConfig, AuthStore, Role, UserId};

#[test]
fn read_session_uses_engine_policy_and_tenancy_on_native_rest() {
    let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::memory_only()).expect("runtime");
    for statement in [
        "CREATE TABLE projects (slug TEXT PRIMARY KEY, title TEXT, org TEXT)",
        "INSERT INTO projects (slug,title,org) VALUES ('a','Acme','acme'),('b','Orbit','orbit')",
        "ALTER TABLE projects ENABLE TENANCY ON (org)",
        r#"SET CONFIG rest.resources = '{"projects":{"fields":["slug","title"],"key":"slug","delete":true}}'"#,
    ] {
        rt.execute_query(statement).expect("fixture");
    }
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    let user = UserId::from_parts(Some("acme"), "reader");
    store
        .create_user_in_tenant(Some("acme"), "reader", "example-password", Role::Read)
        .expect("reader");
    let policy=Policy::from_json_str(r#"{"id":"projects","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:projects"],"condition":{"tenant_match":true}}]}"#).expect("policy");
    store.put_policy(policy).expect("install");
    store
        .attach_policy(PrincipalRef::User(user.clone()), "projects")
        .expect("attach");
    let token = store
        .authenticate_in_tenant(Some("acme"), "reader", "example-password")
        .expect("session")
        .token;
    let server = RedDBServer::new(rt.clone()).with_auth(store.clone());
    let call = |method: &str, path: &str, bearer: Option<&str>| {
        server.route(HttpRequest {
            method: method.into(),
            path: path.into(),
            query: Default::default(),
            body: vec![],
            headers: bearer
                .into_iter()
                .map(|t| ("authorization".into(), format!("Bearer {t}")))
                .collect(),
        })
    };
    assert_eq!(call("GET", "/rest/v1/projects", Some(&token)).status, 404);
    rt.execute_query("SET CONFIG rest.enabled = true")
        .expect("enable");
    assert_eq!(call("GET", "/rest/v1/projects", None).status, 401);
    let rows = call("GET", "/rest/v1/projects", Some(&token));
    assert_eq!(rows.status, 200);
    let body: serde_json::Value = serde_json::from_slice(&rows.body).expect("rows");
    assert_eq!(body, serde_json::json!([{"slug":"a","title":"Acme"}]));
    assert_eq!(call("GET", "/rest/v1/projects/b", Some(&token)).status, 404);
    assert_eq!(
        call("DELETE", "/rest/v1/projects/a", Some(&token)).status,
        403
    );
    // Any role may ask here; this request has no statement.
    assert_eq!(call("POST", "/query", Some(&token)).status, 400);
    rt.execute_query("SET CONFIG rest.cache.enabled = true")
        .expect("enable native REST result reuse");
    for expected in ["miss", "hit"] {
        let cached = call("GET", "/rest/v1/projects", Some(&token));
        assert_eq!(cached.body, rows.body);
        assert!(
            cached
                .extra_headers
                .iter()
                .any(|(k, v)| *k == "x-reddb-cache" && v == expected),
            "expected {expected}, got {:?}",
            cached.extra_headers
        );
    }
    store.put_policy(Policy::from_json_str(r#"{"id":"projects","version":2,"statements":[{"effect":"deny","actions":["select"],"resources":["table:projects"]}]}"#).expect("deny policy")).expect("revoke");
    assert_eq!(call("GET", "/rest/v1/projects", Some(&token)).status, 403);
}

#[test]
fn item_mutations_bind_the_declared_key_type() {
    let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::memory_only()).expect("runtime");
    let spec = Resource {
        fields: vec!["id".into(), "body".into()],
        key: Some("id".into()),
        update: vec!["body".into()],
        delete: true,
        ..Default::default()
    };
    for (table, kind, literal, path) in [
        ("notes", "INTEGER", "1", "1"),
        ("codes", "TEXT", "'001'", "001"),
    ] {
        rt.execute_query(&format!(
            "CREATE TABLE {table} (id {kind} PRIMARY KEY, body TEXT)"
        ))
        .expect("table");
        rt.execute_query(&format!(
            "INSERT INTO {table} (id, body) VALUES ({literal}, 'old')"
        ))
        .expect("row");
        let mutate = |method, id, body: &[u8], headers: &Args| {
            write::mutate(&rt, method, table, &spec, &[id], body, headers)
                .unwrap_or_else(|error| error)
        };
        let headers = Args::new();
        let other = if table == "notes" { "abc" } else { "1" };
        assert_eq!(mutate("DELETE", other, b"", &headers).status, 404);
        assert_eq!(
            mutate("PATCH", path, br#"{"body":"new"}"#, &headers).status,
            204
        );
        let prefer = Args::from([("prefer".into(), "return=representation".into())]);
        let deleted = mutate("DELETE", path, b"", &prefer);
        assert_eq!(deleted.status, 200);
        assert!(std::str::from_utf8(&deleted.body)
            .unwrap()
            .contains("\"new\""));
        assert_eq!(mutate("DELETE", path, b"", &headers).status, 404);
    }
}
