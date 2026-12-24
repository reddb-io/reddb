//! Integration tests for the `AiProviderGate` (#711, S3).
//!
//! Acceptance criteria these tests pin:
//!
//! * `Deny ai:provider:openai` attached to a principal causes
//!   `ASK ... USING openai`, `INSERT ... WITH AUTO EMBED (...) USING
//!   openai`, and `SEARCH SIMILAR TEXT 'q' COLLECTION c USING openai`
//!   to fail at the planner with the typed policy error.
//! * The same principal can still run the same queries `USING
//!   huggingface` if no Deny matches huggingface (the gate lets the
//!   query through; downstream resolvers may then fail for other
//!   reasons like a missing API key — that's the back-compat shape).
//! * With no `ai:provider:*` policy attached, the gate is silent and
//!   the planner error (if any) comes from downstream layers, not
//!   from the gate.
//! * A planner-level `ai.provider.gate` audit event records the
//!   policy decision so operators can reconstruct both layers.
//! * No `ai.credential.resolve` audit event fires when the planner
//!   denied the query.

#[allow(dead_code)]
mod support;

use std::sync::Arc;

use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
    set_current_auth_identity, set_current_auth_principal, set_current_connection_id,
    set_current_tenant,
};
use reddb::{RedDBOptions, RedDBRuntime};

fn runtime_with_auth() -> (support::TempDataDir, RedDBRuntime, Arc<AuthStore>) {
    let dir = support::temp_data_dir("ai-provider-gate");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.join("data.rdb")))
        .expect("runtime");
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    // LegacyRbac (default) — Role::Admin grants the SQL surface so
    // statements reach the AI provider gate rather than failing at an
    // earlier RBAC check.
    store.create_user("alice", "p", Role::Admin).unwrap();
    store.create_user("bob", "p", Role::Admin).unwrap();
    rt.set_auth_store(Arc::clone(&store));
    (dir, rt, store)
}

fn attach_user_policy(store: &AuthStore, user: &str, policy_json: &str) {
    let policy = reddb::auth::policies::Policy::from_json_str(policy_json).unwrap();
    let id = policy.id.clone();
    store.put_policy(policy).unwrap();
    store
        .attach_policy(
            reddb::auth::store::PrincipalRef::User(UserId::platform(user)),
            &id,
        )
        .unwrap();
}

fn as_user<T>(name: &str, role: Role, f: impl FnOnce() -> T) -> T {
    set_current_auth_identity(name.to_string(), role);
    let out = f();
    clear_current_auth_identity();
    clear_current_tenant();
    out
}

fn err_text<T: std::fmt::Debug>(r: Result<T, reddb::RedDBError>) -> String {
    r.expect_err("expected error").to_string()
}

fn gate_error_msg(principal: &str, token: &str) -> String {
    format!("policy: principal '{principal}' is not allowed to use AI provider '{token}'")
}

// --- ASK ----------------------------------------------------------------

#[test]
fn ask_using_denied_provider_fails_at_planner() {
    let (_dir, rt, store) = runtime_with_auth();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-openai",
            "version":1,
            "statements":[
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    let err = err_text(as_user("alice", Role::Admin, || {
        rt.execute_query("ASK 'what is going on' USING openai")
    }));
    assert!(
        err.contains(&gate_error_msg("alice", "openai")),
        "expected gate error, got: {err}"
    );
}

#[test]
fn ask_using_allowed_provider_passes_the_gate() {
    let (_dir, rt, store) = runtime_with_auth();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-openai",
            "version":1,
            "statements":[
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    // huggingface is not denied — the gate must let the planner pass.
    // The query will still fail downstream (no API key, no data) but
    // the error must NOT be the gate's typed policy error.
    let err = err_text(as_user("alice", Role::Admin, || {
        rt.execute_query("ASK 'what is going on' USING huggingface")
    }));
    assert!(
        !err.contains("is not allowed to use AI provider"),
        "huggingface should pass the gate; got gate error: {err}"
    );
}

#[test]
fn ask_back_compat_no_policy_attached_passes_the_gate() {
    let (_dir, rt, _store) = runtime_with_auth();
    // bob has no `ai:provider:*` policy attached — default-allow.
    let err = err_text(as_user("bob", Role::Admin, || {
        rt.execute_query("ASK 'hello' USING openai")
    }));
    assert!(
        !err.contains("is not allowed to use AI provider"),
        "default-allow back-compat must not produce a gate error; got: {err}"
    );
}

#[test]
fn ask_gate_records_planner_audit_event_on_deny() {
    let (_dir, rt, store) = runtime_with_auth();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-openai",
            "version":1,
            "statements":[
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    let _ = as_user("alice", Role::Admin, || {
        rt.execute_query("ASK 'what is going on' USING openai")
    });
    assert!(rt.audit_log().wait_idle(std::time::Duration::from_secs(2)));

    let body = std::fs::read_to_string(rt.audit_log().path()).expect("read flushed audit log");
    assert!(
        body.contains("ai.provider.gate"),
        "expected ai.provider.gate audit event; audit:\n{body}"
    );
    assert!(
        body.contains("\"outcome\":\"denied\""),
        "expected deny outcome in audit; audit:\n{body}"
    );
    // The credential resolver must NOT have been reached — no
    // `ai.credential.resolve` audit event should be present.
    assert!(
        !body.contains("ai.credential.resolve"),
        "credential resolver must not run when the gate denied; audit:\n{body}"
    );
}

// --- EMBED() ------------------------------------------------------------

#[test]
fn embed_function_uses_the_same_gate() {
    let (_dir, rt, store) = runtime_with_auth();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-openai",
            "version":1,
            "statements":[
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    let err = err_text(as_user("alice", Role::Admin, || {
        rt.execute_query("SELECT EMBED('hello', 'openai') AS e")
    }));
    assert!(
        err.contains(&gate_error_msg("alice", "openai")),
        "expected gate error, got: {err}"
    );
}

/// Another tenant for the statement doesn't change who logged in.
#[test]
fn a_deny_also_counts_within_another_tenant() {
    let (_dir, rt, store) = runtime_with_auth();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-openai",
            "version":1,
            "statements":[
                {"effect":"allow","actions":["tenant:assume"],"resources":["*"]},
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    for statement in [
        "SELECT EMBED('hello', 'openai') AS e",
        "ASK 'what is going on' USING openai",
    ] {
        let within = as_user("alice", Role::Admin, || {
            rt.execute_query(&format!("WITHIN TENANT 'acme' {statement}"))
        });
        let local = as_user("alice", Role::Admin, || {
            set_current_connection_id(542);
            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("SET LOCAL TENANT 'acme'")
                .expect("set local tenant");
            let result = rt.execute_query(statement);
            rt.execute_query("ROLLBACK").expect("rollback");
            clear_current_connection_id();
            result
        });
        for (how, result) in [("WITHIN", within), ("SET LOCAL", local)] {
            let err = err_text(result);
            assert!(
                err.contains(&gate_error_msg("alice", "openai")),
                "{how} {statement}: {err}"
            );
        }
    }
}

/// A provider belongs to no tenant, so its name in a policy needs none.
#[test]
fn a_deny_counts_for_a_user_of_a_tenant() {
    let (_dir, rt, store) = runtime_with_auth();
    store
        .create_user_in_tenant(Some("acme"), "tina", "p", Role::Admin)
        .unwrap();
    let tina = UserId::from_parts(Some("acme"), "tina");
    for (id, resource) in [
        ("exact", "ai-provider:openai"),
        ("pattern", "ai-provider:open*"),
    ] {
        let policy = reddb::auth::policies::Policy::from_json_str(&format!(
            r#"{{"id":"{id}","version":1,"statements":[
                {{"effect":"deny","actions":["ai:provider:openai"],"resources":["{resource}"]}}
            ]}}"#
        ))
        .unwrap();
        store.put_policy(policy).unwrap();
        let user = reddb::auth::store::PrincipalRef::User(tina.clone());
        store.attach_policy(user.clone(), id).unwrap();
        set_current_auth_principal(tina.clone(), Role::Admin);
        set_current_tenant("acme".to_string());
        let result = rt.execute_query("SELECT EMBED('hello', 'openai') AS e");
        clear_current_auth_identity();
        clear_current_tenant();
        let err = err_text(result);
        assert!(
            err.contains(&gate_error_msg("tina", "openai")),
            "{id}: {err}"
        );
        store.detach_policy(user, id).unwrap();
    }
}

/// Only a denial refuses: a policy that allows one provider takes no other
/// provider away.
#[test]
fn an_allow_for_one_provider_refuses_no_other() {
    let (_dir, rt, store) = runtime_with_auth();
    store
        .create_user_in_tenant(Some("acme"), "tina", "p", Role::Admin)
        .unwrap();
    let tina = UserId::from_parts(Some("acme"), "tina");
    let policy = reddb::auth::policies::Policy::from_json_str(
        r#"{"id":"only-ollama","version":1,"statements":[
            {"effect":"allow","actions":["ai:provider:ollama"],"resources":["ai-provider:ollama"]}
        ]}"#,
    )
    .unwrap();
    store.put_policy(policy).unwrap();
    store
        .attach_policy(
            reddb::auth::store::PrincipalRef::User(tina.clone()),
            "only-ollama",
        )
        .unwrap();
    for provider in ["openai", "ollama"] {
        set_current_auth_principal(tina.clone(), Role::Admin);
        set_current_tenant("acme".to_string());
        let result = rt.execute_query(&format!("ASK 'hello' USING {provider}"));
        clear_current_auth_identity();
        clear_current_tenant();
        if let Err(error) = result {
            let error = error.to_string();
            assert!(
                !error.contains(&gate_error_msg("tina", provider)),
                "{provider}: {error}"
            );
        }
    }
}

// --- INSERT ... WITH AUTO EMBED USING -----------------------------------

#[test]
fn insert_auto_embed_using_denied_provider_fails_at_planner() {
    let (_dir, rt, store) = runtime_with_auth();
    rt.execute_query("CREATE TABLE notes (id INT, body TEXT)")
        .unwrap();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-insert-and-no-openai",
            "version":1,
            "statements":[
                {"effect":"allow","actions":["insert"],"resources":["table:notes"]},
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    let err = err_text(as_user("alice", Role::Admin, || {
        rt.execute_query(
            "INSERT INTO notes (id, body) VALUES (1, 'hello world') \
             WITH AUTO EMBED (body) USING openai",
        )
    }));
    assert!(
        err.contains(&gate_error_msg("alice", "openai")),
        "expected gate error, got: {err}"
    );
}

#[test]
fn insert_auto_embed_using_allowed_provider_passes_the_gate() {
    let (_dir, rt, store) = runtime_with_auth();
    rt.execute_query("CREATE TABLE notes (id INT, body TEXT)")
        .unwrap();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-insert-and-no-openai",
            "version":1,
            "statements":[
                {"effect":"allow","actions":["insert"],"resources":["table:notes"]},
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    let err = err_text(as_user("alice", Role::Admin, || {
        rt.execute_query(
            "INSERT INTO notes (id, body) VALUES (1, 'hello world') \
             WITH AUTO EMBED (body) USING huggingface",
        )
    }));
    assert!(
        !err.contains("is not allowed to use AI provider"),
        "huggingface should pass the gate; got gate error: {err}"
    );
}

// --- SEARCH SIMILAR ... USING -------------------------------------------

#[test]
fn search_similar_using_denied_provider_fails_at_planner() {
    let (_dir, rt, store) = runtime_with_auth();
    rt.execute_query("CREATE TABLE notes (id INT, body TEXT)")
        .unwrap();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-openai",
            "version":1,
            "statements":[
                {"effect":"deny","actions":["ai:provider:openai"],"resources":["ai-provider:openai"]}
            ]
        }"#,
    );

    let err = err_text(as_user("alice", Role::Admin, || {
        rt.execute_query("SEARCH SIMILAR TEXT 'hello world' COLLECTION notes USING openai")
    }));
    assert!(
        err.contains(&gate_error_msg("alice", "openai")),
        "expected gate error, got: {err}"
    );
}

// --- Wildcard coverage --------------------------------------------------

#[test]
fn wildcard_ai_provider_deny_blocks_all_providers() {
    let (_dir, rt, store) = runtime_with_auth();
    attach_user_policy(
        &store,
        "alice",
        r#"{
            "id":"alice-no-ai",
            "version":1,
            "statements":[
                {"effect":"deny","actions":["ai:provider:*"],"resources":["ai-provider:*"]}
            ]
        }"#,
    );

    for provider in ["openai", "huggingface", "anthropic", "groq"] {
        let err = err_text(as_user("alice", Role::Admin, || {
            rt.execute_query(&format!("ASK 'hello' USING {provider}"))
        }));
        assert!(
            err.contains(&gate_error_msg("alice", provider)),
            "expected gate error for {provider}, got: {err}"
        );
    }
}
