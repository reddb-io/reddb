#[path = "support/control_events.rs"]
mod control_events_support;

use std::borrow::Cow;
use std::sync::Arc;

use control_events_support::{CapturingLedger, FailingLedger};
use reddb_server::auth::policies::{EvalContext, Policy};
use reddb_server::auth::registry::{
    ConfigRegistry, ConfigRegistryControl, ConfigRegistryDraft, EvidenceRequirement, Mutability,
    Sensitivity as RegistrySensitivity,
};
use reddb_server::auth::store::{AuthStore, PrincipalRef};
use reddb_server::auth::{AuthConfig, Role, UserId};
use reddb_server::runtime::control_events::{
    ActorRef, ControlEvent, ControlEventCtx, ControlEventLedger, EventKind, Outcome, Sensitivity,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime_with_ledger(ledger: Arc<dyn ControlEventLedger>, compliance: bool) -> RedDBRuntime {
    let mut options = RedDBOptions::in_memory();
    options.control_events.compliance_mode = compliance;
    let rt = RedDBRuntime::with_options(options).expect("runtime");
    rt.replace_control_event_ledger_for_tests(ledger);
    rt
}

fn grant_registry_admin(auth: &AuthStore, user_name: &str) -> UserId {
    let user = UserId::platform(user_name);
    auth.create_admin_user(user_name, "p", Role::Admin, None)
        .unwrap();
    let policy = Policy::from_json_str(
        r#"{"id":"p-registry","version":1,"statements":[{"effect":"allow","actions":["red.registry:*"],"resources":["registry:*"]}]}"#,
    )
    .unwrap();
    auth.put_policy(policy).expect("put policy");
    auth.attach_policy(PrincipalRef::User(user.clone()), "p-registry")
        .expect("attach policy");
    user
}

fn registry_ctx() -> EvalContext {
    EvalContext {
        principal_is_admin_role: true,
        principal_is_platform_scoped: true,
        ..EvalContext::default()
    }
}

fn managed_config_draft(id: &str) -> ConfigRegistryDraft {
    ConfigRegistryDraft {
        id: id.to_string(),
        resource_type: reddb_server::auth::managed_config::RESOURCE_TYPE_CONFIG_KEY.to_string(),
        schema: "bool".to_string(),
        mutability: Mutability::MutableViaGovernance,
        sensitivity: RegistrySensitivity::Secret,
        managed: true,
        required_action: "config:write".to_string(),
        required_resource: format!("config:{id}"),
        evidence_requirement: EvidenceRequirement::Metadata,
    }
}

fn assert_raw_field(event: &ControlEvent, name: &str, expected: &str) {
    match event.fields.get(name) {
        Some(Sensitivity::Raw(value)) => assert_eq!(value, expected),
        other => panic!("expected raw {name}={expected}, got {other:?}"),
    }
}

#[test]
fn put_and_delete_config_emit_allowed_events_with_hashed_payload() {
    let ledger = Arc::new(CapturingLedger::default());
    let rt = runtime_with_ledger(ledger.clone(), false);

    rt.execute_query("PUT CONFIG app_settings api_key = 'hunter2'")
        .expect("put config");
    rt.execute_query("DELETE CONFIG app_settings api_key")
        .expect("delete config");

    let guard = ledger.events.lock().unwrap();
    let events: Vec<&ControlEvent> = guard
        .iter()
        .map(|(_, e)| e)
        .filter(|e| {
            e.action.starts_with("config:")
                && e.resource.as_deref() == Some("config:app_settings.api_key")
        })
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(
        (events[0].kind, events[0].outcome, events[0].action.as_ref()),
        (EventKind::ConfigWrite, Outcome::Allowed, "config:write")
    );
    assert_eq!(
        events[0].resource.as_deref(),
        Some("config:app_settings.api_key")
    );
    assert_raw_field(events[0], "resource_type", "config_key");
    assert_raw_field(events[0], "id", "api_key");
    assert_raw_field(events[0], "managed", "false");
    assert!(matches!(
        events[0].fields.get("payload"),
        Some(Sensitivity::Hashed { .. })
    ));

    assert_eq!(
        (events[1].kind, events[1].outcome, events[1].action.as_ref()),
        (EventKind::ConfigDelete, Outcome::Allowed, "config:delete")
    );
    assert!(matches!(
        events[1].fields.get("payload"),
        Some(Sensitivity::Hashed { .. })
    ));
}

#[test]
fn managed_config_gate_denial_emits_denied_event() {
    let ledger = Arc::new(CapturingLedger::default());
    let rt = runtime_with_ledger(ledger.clone(), false);
    let auth = Arc::new(AuthStore::new(AuthConfig::default()));
    let seeder = grant_registry_admin(&auth, "seeder");
    auth.create_user("alice", "p", Role::Admin).unwrap();
    rt.set_auth_store(auth.clone());
    rt.config_registry()
        .register(
            &auth,
            &seeder,
            &registry_ctx(),
            managed_config_draft("managed_flag"),
            1_000,
        )
        .expect("register managed config");

    set_current_auth_identity("alice".to_string(), Role::Admin);
    let err = rt
        .execute_query("PUT CONFIG app_settings managed_flag = true")
        .expect_err("managed config write must be denied");
    clear_current_auth_identity();
    assert!(
        err.to_string().contains("managed config mutation blocked"),
        "{err}"
    );

    let guard = ledger.events.lock().unwrap();
    let (_, event) = guard
        .iter()
        .find(|(_, e)| {
            e.action.starts_with("config:")
                && e.outcome == Outcome::Denied
                && e.reason
                    .as_deref()
                    .unwrap_or_default()
                    .contains("managed config mutation blocked")
        })
        .expect("managed denial event");
    assert_eq!(
        (event.kind, event.outcome),
        (EventKind::ConfigWrite, Outcome::Denied)
    );
    assert!(event
        .reason
        .as_ref()
        .unwrap()
        .contains("required policy permission was denied"));
    assert_raw_field(event, "id", "managed_flag");
    assert_raw_field(event, "managed", "true");
    assert!(matches!(
        event.fields.get("payload"),
        Some(Sensitivity::Hashed { .. })
    ));
}

#[test]
fn config_write_validation_error_emits_error_event() {
    let ledger = Arc::new(CapturingLedger::default());
    let rt = runtime_with_ledger(ledger.clone(), false);

    let err = rt
        .execute_query("PUT CONFIG app_settings callback = 'not-a-url' WITH TYPE url")
        .expect_err("invalid url should fail");
    assert!(err.to_string().contains("CONFIG value type mismatch"));

    let guard = ledger.events.lock().unwrap();
    let (_, event) = guard.last().unwrap();
    assert_eq!(
        (event.kind, event.outcome, event.action.as_ref()),
        (EventKind::ConfigWrite, Outcome::Error, "config:write")
    );
    assert!(event
        .reason
        .as_deref()
        .unwrap()
        .contains("CONFIG value type mismatch"));
}

#[test]
fn compliance_mode_rolls_back_config_write_when_allowed_event_fails() {
    let rt = runtime_with_ledger(Arc::new(FailingLedger), true);

    let err = rt
        .execute_query("PUT CONFIG app_settings api_key = 'hunter2'")
        .expect_err("failing ledger aborts write");
    assert!(err.to_string().contains("control-event persistence failed"));

    let missing = rt
        .execute_query("GET CONFIG app_settings api_key")
        .expect("empty config read should succeed");
    assert_eq!(
        missing.result.records[0].get("version"),
        Some(&Value::Null),
        "config write should roll back"
    );
}

#[test]
fn registry_supersede_emits_allowed_event_and_bootstrap_actor_is_system() {
    let store = AuthStore::new(AuthConfig::default());
    let registry = ConfigRegistry::new();
    let ledger = CapturingLedger::default();
    let actor = grant_registry_admin(&store, "bootstrap");
    let event_ctx = ControlEventCtx {
        actor: ActorRef::System("bootstrap"),
        scope: None,
        request_id: Some(Cow::Borrowed("bootstrap-request")),
        trace_id: None,
    };
    let control = ConfigRegistryControl {
        ctx: &event_ctx,
        ledger: &ledger,
        config: Default::default(),
    };

    registry
        .register_with_control_events(
            &store,
            &actor,
            &registry_ctx(),
            managed_config_draft("red.config.audit.enabled"),
            1_000,
            &control,
        )
        .expect("register");
    let mut next = managed_config_draft("red.config.audit.enabled");
    next.schema = "bool-v2".to_string();
    registry
        .supersede_with_control_events(
            &store,
            &actor,
            &registry_ctx(),
            next,
            "tighten config schema",
            2_000,
            &control,
        )
        .expect("supersede");

    let events = ledger.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(
        (
            events[0].0.as_str(),
            events[0].1.outcome,
            events[0].1.action.as_ref()
        ),
        ("system", Outcome::Allowed, "red.registry:register")
    );
    assert_eq!(
        (
            events[1].0.as_str(),
            events[1].1.outcome,
            events[1].1.action.as_ref()
        ),
        ("system", Outcome::Allowed, "red.registry:supersede")
    );
    assert!(matches!(
        events[1].1.fields.get("payload"),
        Some(Sensitivity::Hashed { .. })
    ));
}
