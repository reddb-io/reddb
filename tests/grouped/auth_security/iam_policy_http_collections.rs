//! E2E tests for policy-aware direct HTTP collection endpoints (#754).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use reddb::auth::policies::Policy;
use reddb::auth::store::PrincipalRef;
use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::server::RedDBServer;
use reddb::{RedDBOptions, RedDBRuntime};
use serde_json::{json, Value};

use crate::support::{self, exec_ok as exec};

struct Harness {
    _dir: support::TempDataDir,
    addr: String,
    token: String,
    store: Arc<AuthStore>,
    runtime: RedDBRuntime,
}

impl Harness {
    fn spawn(tag: &str) -> Self {
        std::env::remove_var("RED_ADMIN_TOKEN");
        let dir = support::temp_data_dir(&format!("iam-coll-http-{tag}"));
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_data_path(dir.join("data.rdb")),
        )
        .expect("runtime");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store.create_user("alice", "p", Role::Admin).expect("user");
        let key = store
            .create_api_key("alice", "ci", Role::Admin)
            .expect("api key");

        let server = RedDBServer::new(rt.clone()).with_auth(store.clone());
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        thread::spawn(move || {
            let _ = server.serve_on(listener);
        });
        thread::sleep(Duration::from_millis(80));
        Self {
            _dir: dir,
            addr,
            token: key.key,
            store,
            runtime: rt,
        }
    }

    fn http(
        &self,
        method: &str,
        path: &str,
        bearer: Option<&str>,
        body: Option<&str>,
    ) -> (u16, String) {
        let mut tcp = TcpStream::connect(&self.addr).expect("connect");
        let t = Some(Duration::from_secs(5));
        tcp.set_read_timeout(t).expect("read timeout");
        tcp.set_write_timeout(t).expect("write timeout");
        let mut req =
            format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
        if let Some(tok) = bearer {
            req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
        }
        if let Some(b) = body {
            req.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
                b.len()
            ));
        } else {
            req.push_str("\r\n");
        }
        tcp.write_all(req.as_bytes()).expect("write");
        tcp.flush().expect("flush");
        let mut buf = Vec::new();
        let _ = tcp.read_to_end(&mut buf);
        let resp = String::from_utf8_lossy(&buf);
        let status = resp
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        let body = resp
            .split_once("\r\n\r\n")
            .map(|(_, b)| b)
            .unwrap_or_default()
            .to_string();
        (status, body)
    }

    fn authed(&self, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
        self.http(method, path, Some(&self.token), body)
    }

    fn create_collection(&self, name: &str) {
        let body = format!(r#"{{"name":"{name}","model":"kv"}}"#);
        let (st, text) = self.authed("POST", "/collections", Some(&body));
        assert!(
            st == 200 || st == 201,
            "create {name}: status={st} body={text}"
        );
    }

    fn install_policy(&self, id: &str, effect: &str, actions: &[&str], collection: &str) {
        let acts = actions
            .iter()
            .map(|a| format!("\"{a}\""))
            .collect::<Vec<_>>()
            .join(",");
        let json = format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"{effect}","actions":[{acts}],"resources":["collection:{collection}"]}}]}}"#
        );
        self.store
            .put_policy(Policy::from_json_str(&json).expect("policy"))
            .expect("put");
        self.store
            .attach_policy(PrincipalRef::User(UserId::from_parts(None, "alice")), id)
            .expect("attach");
    }

    fn install_prefix_guard(&self) {
        let policy = Policy::from_json_str(
            r#"{"id":"security-prefix-guard","version":1,"statements":[
                {"effect":"deny","actions":["select","insert","update","delete"],"resources":["collection:private_*","table:private_*"]},
                {"effect":"deny","actions":["kv:read","kv:write"],"resources":["kv:private.*"]}
            ]}"#,
        )
        .expect("parse prefix guard");
        self.store.put_policy(policy).expect("store guard");
        self.store
            .attach_policy(
                PrincipalRef::User(UserId::platform("alice")),
                "security-prefix-guard",
            )
            .expect("attach guard");
    }
}

fn parse_json(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|e| panic!("invalid JSON: {e}; {body}"))
}

fn assert_no_internal_details(body: &str) {
    let lower = body.to_ascii_lowercase();
    for forbidden in [
        "security-prefix-guard",
        "alice-password",
        "password_hash",
        "argon2",
        "backtrace",
        "stack trace",
        "reddberror",
        "src/",
        "src\\",
        ".rs:",
        "target/debug",
        "target\\debug",
        "c:\\users\\",
        "/home/",
    ] {
        assert!(!lower.contains(forbidden), "leaked `{forbidden}`: {body}");
    }
}

fn assert_public_policy_deny(body: &str, action: &str, collection: &str) -> Value {
    let val = parse_json(body);
    assert_eq!(val["ok"], false, "body={body}");
    assert_eq!(val["error"], "forbidden", "body={body}");
    assert_eq!(val["action"], action, "body={body}");
    assert_eq!(val["reason"], "denied by IAM policy", "body={body}");
    assert_eq!(val["resource"]["kind"], "collection", "body={body}");
    assert_eq!(val["resource"]["name"], collection, "body={body}");
    let mut keys: Vec<&str> = val
        .as_object()
        .expect("obj")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["action", "error", "ok", "reason", "resource"]);
    val
}

fn assert_denied(
    h: &Harness,
    col: &str,
    pid: &str,
    action: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> String {
    h.create_collection(col);
    h.install_policy(pid, "deny", &[action], col);
    let (st, resp) = h.authed(method, path, body);
    assert_eq!(st, 403, "{method} {path}: {resp}");
    assert!(
        resp.contains(&format!("\"action\":\"{action}\"")),
        "resp={resp}"
    );
    assert!(resp.contains(&format!("\"name\":\"{col}\"")), "resp={resp}");
    resp
}

#[test]
fn no_policy_installed_legacy_behavior_preserved() {
    let h = Harness::spawn("legacy");
    h.create_collection("legacy_coll");
    let (st, body) = h.authed("GET", "/collections/legacy_coll/scan", None);
    assert_eq!(st, 200, "body={body}");
}

#[test]
fn allow_policy_grants_scan_and_metadata() {
    let h = Harness::spawn("allow_read");
    h.create_collection("orders");
    h.install_policy("p_read_orders", "allow", &["select"], "orders");
    for path in ["/collections/orders/scan", "/catalog/collections/orders"] {
        let (st, body) = h.authed("GET", path, None);
        assert_eq!(st, 200, "{path}: {body}");
    }
}

#[test]
fn explicit_deny_blocks_insert_with_structured_body() {
    let h = Harness::spawn("deny_insert");
    let body = assert_denied(
        &h,
        "audit",
        "p_deny_audit_insert",
        "insert",
        "POST",
        "/collections/audit/rows",
        Some(r#"{"fields":{"k":"v"}}"#),
    );
    assert!(body.contains("\"kind\":\"collection\""), "body={body}");
    assert!(body.contains("\"reason\""), "body={body}");
    assert!(body.contains("\"ok\":false"), "body={body}");
}

#[test]
fn explicit_deny_blocks_scan_with_structured_body() {
    let h = Harness::spawn("deny_scan");
    assert_denied(
        &h,
        "vault_logs",
        "p_deny_vault_logs_read",
        "select",
        "GET",
        "/collections/vault_logs/scan",
        None,
    );
}

#[test]
fn unknown_token_returns_401_when_iam_active() {
    let h = Harness::spawn("unknown_token");
    h.create_collection("orders2");
    h.install_policy("p_orders2_read", "allow", &["select"], "orders2");
    assert_eq!(
        h.http(
            "GET",
            "/collections/orders2/scan",
            Some("rk_not_a_real_token"),
            None
        )
        .0,
        401
    );
}

#[test]
fn kv_write_denied_when_policy_denies_insert() {
    let h = Harness::spawn("kv_deny");
    assert_denied(
        &h,
        "cache",
        "p_cache_deny_insert",
        "insert",
        "PUT",
        "/collections/cache/kvs/hello",
        Some(r#"{"value":"world"}"#),
    );
}

#[test]
fn kv_watch_denied_when_policy_denies_select() {
    let h = Harness::spawn("kv_watch_deny");
    assert_denied(
        &h,
        "watch_cache",
        "p_watch_cache_deny_select",
        "select",
        "GET",
        "/collections/watch_cache/kvs/hello/watch",
        None,
    );
}

#[test]
fn kv_tag_invalidation_denied_when_policy_denies_delete() {
    let h = Harness::spawn("kv_invalidate_deny");
    assert_denied(
        &h,
        "tagged_cache",
        "p_tagged_cache_deny_delete",
        "delete",
        "POST",
        "/collections/tagged_cache/kvs/invalidate_tags",
        Some(r#"{"tags":["customer:1"]}"#),
    );
}

#[test]
fn security_journey_login_failures_do_not_reveal_identity_state() {
    let h = Harness::spawn("login-enumeration");
    h.store
        .create_user_in_tenant(Some("acme"), "alice", "alice-password", Role::Read)
        .expect("create user");
    let login = |tenant: &str, username: &str, password: &str| {
        let payload =
            json!({"tenant_id": tenant, "username": username, "password": password}).to_string();
        h.http("POST", "/auth/login", None, Some(&payload))
    };
    let failures = [
        login("acme", "unknown-user", "alice-password"),
        login("globex", "alice", "alice-password"),
        login("acme", "alice", "wrong-password"),
    ];
    for (st, body) in &failures {
        assert_eq!(*st, 401, "body={body}");
        assert_eq!(
            parse_json(body),
            json!({"ok": false, "error": "invalid credentials"})
        );
        assert_no_internal_details(body);
    }
    assert_eq!(failures[0].1, failures[1].1);
    assert_eq!(failures[1].1, failures[2].1);

    let (st, body) = login("acme", "alice", "alice-password");
    assert_eq!(st, 200, "body={body}");
    let ok = parse_json(&body);
    assert_eq!(
        (&ok["username"], &ok["tenant_id"]),
        (&json!("alice"), &json!("acme"))
    );
    assert!(ok["token"].as_str().is_some_and(|t| !t.is_empty()));
    assert!(!body.contains("alice-password"));
}

#[test]
fn security_journey_prefix_policy_covers_table_document_and_kv() {
    let h = Harness::spawn("collection-prefix");
    for sql in [
        "CREATE TABLE public_orders (id INT)",
        "INSERT INTO public_orders (id) VALUES (1)",
        "CREATE TABLE private_orders (id INT)",
        "INSERT INTO private_orders (id) VALUES (2)",
        "CREATE DOCUMENT public_docs",
        "INSERT INTO public_docs DOCUMENT VALUES ({scope:'public'})",
        "CREATE DOCUMENT private_docs",
        "INSERT INTO private_docs DOCUMENT VALUES ({scope:'private'})",
        "CREATE KV public_cache",
        "KV PUT public_cache.seed = 'public'",
        "CREATE KV private_cache",
        "KV PUT private_cache.seed = 'private'",
    ] {
        exec(&h.runtime, sql);
    }
    h.install_prefix_guard();

    for col in ["public_orders", "public_docs", "public_cache"] {
        let (st, body) = h.authed("GET", &format!("/collections/{col}/scan"), None);
        assert_eq!(st, 200, "{col}: {body}");
    }
    for col in ["private_orders", "private_docs", "private_cache"] {
        let (st, body) = h.authed("GET", &format!("/collections/{col}/scan"), None);
        assert_eq!(st, 403, "{col}: {body}");
        assert_public_policy_deny(&body, "select", col);
        assert_no_internal_details(&body);
    }

    let (_, existing_body) = h.authed("GET", "/collections/private_orders/scan", None);
    let (missing_st, missing_body) = h.authed("GET", "/collections/private_missing/scan", None);
    assert_eq!(missing_st, 403);
    let mut existing = assert_public_policy_deny(&existing_body, "select", "private_orders");
    let mut missing = assert_public_policy_deny(&missing_body, "select", "private_missing");
    existing["resource"]["name"] = json!("<requested>");
    missing["resource"]["name"] = json!("<requested>");
    assert_eq!(existing, missing, "existence leaked through deny envelope");

    for (method, path, body) in [
        (
            "POST",
            "/collections/private_orders/rows",
            r#"{"fields":{"id":3}}"#,
        ),
        (
            "POST",
            "/collections/private_docs/documents",
            r#"{"body":{"scope":"private"}}"#,
        ),
        (
            "PUT",
            "/collections/private_cache/kvs/secret",
            r#"{"value":"hidden"}"#,
        ),
    ] {
        let (st, resp) = h.authed(method, path, Some(body));
        assert_eq!(st, 403, "{method} {path}: {resp}");
        assert_eq!(parse_json(&resp)["action"], "insert");
        assert_no_internal_details(&resp);
    }
}

#[test]
fn security_journey_kv_prefix_deny_is_403_and_does_not_mutate() {
    let h = Harness::spawn("kv-prefix");
    h.install_prefix_guard();

    let (st, body) = h.authed(
        "POST",
        "/query",
        Some(r#"{"query":"SET KV public.setting = 'visible'"}"#),
    );
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        h.store.plain_kv_get("public.setting").as_deref(),
        Some("visible")
    );

    let (st, body) = h.authed(
        "POST",
        "/query",
        Some(r#"{"query":"SET KV private.setting = 'hidden'"}"#),
    );
    assert_eq!(st, 403, "{body}");
    assert_eq!(h.store.plain_kv_get("private.setting"), None);
    assert_eq!(
        parse_json(&body),
        json!({"ok": false, "error": "forbidden"})
    );
    assert_no_internal_details(&body);
}
