#[path = "support/control_events.rs"]
mod control_events_support;

use std::sync::Arc;

use control_events_support::{CapturingLedger, FailingLedger};
use reddb_server::auth::store::AuthStore;
use reddb_server::auth::{AuthConfig, Role, UserId};
use reddb_server::runtime::control_events::{
    ActorRef, ControlEventConfig, ControlEventCtx, EventKind, Outcome, Sensitivity,
};

fn actor_ctx<'a>(actor: &'a UserId) -> ControlEventCtx<'a> {
    ControlEventCtx {
        actor: ActorRef::User(actor),
        scope: None,
        request_id: None,
        trace_id: None,
    }
}

fn compliance_config() -> ControlEventConfig {
    ControlEventConfig {
        compliance_mode: true,
    }
}

fn seeded_store() -> AuthStore {
    let s = AuthStore::new(AuthConfig::default());
    s.create_user("alice", "secret", Role::Admin)
        .expect("seed user");
    s
}

#[test]
fn user_lifecycle_paths_emit_allowed_and_denied_events() {
    let store = AuthStore::new(AuthConfig::default());
    let actor = UserId::platform("admin");
    let ctx = actor_ctx(&actor);
    let ledger = CapturingLedger::default();
    let cfg = ControlEventConfig::default();

    store
        .create_user_with_control_events("alice", "secret", Role::Admin, &ctx, &ledger, cfg)
        .expect("create user");
    store
        .create_user_with_control_events("alice", "secret", Role::Read, &ctx, &ledger, cfg)
        .expect_err("duplicate user");
    store
        .change_role_in_tenant_with_control_events(None, "alice", Role::Read, &ctx, &ledger, cfg)
        .expect("update user");
    store
        .disable_user("alice", &ctx, &ledger, cfg)
        .expect("disable user");
    let api_key = store
        .create_api_key_with_control_events("alice", "ci", Role::Read, &ctx, &ledger, cfg)
        .expect("create api key");
    store
        .revoke_api_key_with_control_events(&api_key.key, &ctx, &ledger, cfg)
        .expect("revoke api key");
    store
        .delete_user_with_control_events("missing", &ctx, &ledger, cfg)
        .expect_err("missing user");
    store
        .delete_user_with_control_events("alice", &ctx, &ledger, cfg)
        .expect("delete user");

    let events = ledger.events.lock().unwrap();
    for (kind, outcome) in [
        (EventKind::UserCreate, Outcome::Allowed),
        (EventKind::UserCreate, Outcome::Denied),
        (EventKind::UserUpdate, Outcome::Allowed),
        (EventKind::UserDisable, Outcome::Allowed),
        (EventKind::ApiKeyCreate, Outcome::Allowed),
        (EventKind::ApiKeyRevoke, Outcome::Allowed),
        (EventKind::UserDelete, Outcome::Allowed),
        (EventKind::UserDelete, Outcome::Denied),
    ] {
        assert!(
            events
                .iter()
                .any(|(_, e)| e.kind == kind && e.outcome == outcome),
            "missing {kind:?}/{outcome:?}"
        );
    }
}

#[test]
fn bootstrap_emits_single_system_user_create_event() {
    let store = AuthStore::new(AuthConfig::default());
    let ledger = Arc::new(CapturingLedger::default());
    store.configure_control_events(ledger.clone(), ControlEventConfig::default());
    store.bootstrap("root", "secret").expect("bootstrap");

    let events = ledger.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(
        (events[0].0.as_str(), events[0].1.kind, events[0].1.outcome),
        ("system", EventKind::UserCreate, Outcome::Allowed)
    );
    assert!(matches!(
        events[0].1.fields.get("password"),
        Some(Sensitivity::Redacted)
    ));
}

#[test]
fn emitted_user_events_never_store_raw_password_or_plaintext_api_key() {
    let store = AuthStore::new(AuthConfig::default());
    let actor = UserId::platform("admin");
    let ctx = actor_ctx(&actor);
    let ledger = CapturingLedger::default();
    let cfg = ControlEventConfig::default();

    store
        .create_user_with_control_events(
            "alice",
            "super-secret-password",
            Role::Admin,
            &ctx,
            &ledger,
            cfg,
        )
        .expect("create user");
    store
        .change_password_with_control_events(
            "alice",
            "super-secret-password",
            "new-super-secret-password",
            &ctx,
            &ledger,
            cfg,
        )
        .expect("change password");
    let api_key = store
        .create_api_key_with_control_events("alice", "ci", Role::Read, &ctx, &ledger, cfg)
        .expect("create api key");

    let events = ledger.events.lock().unwrap();
    for (_, event) in events.iter() {
        if let Some(password) = event.fields.get("password") {
            assert!(
                !matches!(password, Sensitivity::Raw(_)),
                "password must not be raw"
            );
        }
        if let Some(api_key_field) = event.fields.get("api_key") {
            assert_eq!(api_key_field, &Sensitivity::Redacted);
        }
        for value in event.fields.values() {
            if let Sensitivity::Raw(raw) = value {
                assert_ne!(raw, "super-secret-password");
                assert_ne!(raw, "new-super-secret-password");
                assert_ne!(raw, &api_key.key);
            }
        }
    }
    let (_, api_event) = events
        .iter()
        .find(|(_, e)| e.kind == EventKind::ApiKeyCreate)
        .expect("api key event");
    assert!(matches!(
        api_event.fields.get("api_key_id"),
        Some(Sensitivity::Raw(_))
    ));
}

#[test]
fn compliance_mode_rolls_back_user_lifecycle_mutations_when_allowed_event_fails() {
    let actor = UserId::platform("admin");
    let ctx = actor_ctx(&actor);
    let ledger = FailingLedger;
    let cfg = compliance_config();

    let create_store = AuthStore::new(AuthConfig::default());
    create_store
        .create_user_with_control_events("alice", "secret", Role::Admin, &ctx, &ledger, cfg)
        .expect_err("create");
    assert!(create_store.get_user(None, "alice").is_none());

    let update_store = seeded_store();
    update_store
        .change_role_in_tenant_with_control_events(None, "alice", Role::Read, &ctx, &ledger, cfg)
        .expect_err("update");
    assert_eq!(
        update_store.get_user(None, "alice").expect("user").role,
        Role::Admin
    );

    let disable_store = seeded_store();
    disable_store
        .disable_user("alice", &ctx, &ledger, cfg)
        .expect_err("disable");
    assert!(disable_store.get_user(None, "alice").expect("user").enabled);

    let delete_store = seeded_store();
    delete_store
        .delete_user_with_control_events("alice", &ctx, &ledger, cfg)
        .expect_err("delete");
    assert!(delete_store.get_user(None, "alice").is_some());

    let api_create_store = seeded_store();
    api_create_store
        .create_api_key_with_control_events("alice", "ci", Role::Read, &ctx, &ledger, cfg)
        .expect_err("api key create");
    assert!(api_create_store
        .get_user(None, "alice")
        .expect("user")
        .api_keys
        .is_empty());

    let api_revoke_store = seeded_store();
    let key = api_revoke_store
        .create_api_key("alice", "ci", Role::Read)
        .expect("seed key");
    api_revoke_store
        .revoke_api_key_with_control_events(&key.key, &ctx, &ledger, cfg)
        .expect_err("api key revoke");
    assert!(api_revoke_store.validate_token_full(&key.key).is_some());

    let bootstrap_store = AuthStore::new(AuthConfig::default());
    bootstrap_store
        .bootstrap_with_control_events("root", "secret", &ctx, &ledger, cfg)
        .expect_err("bootstrap");
    assert!(bootstrap_store.needs_bootstrap() && bootstrap_store.list_users().is_empty());
}
