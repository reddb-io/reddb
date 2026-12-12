#[path = "support/control_events.rs"]
mod control_events_support;

use std::borrow::Cow;

use control_events_support::{CapturingLedger, FailingLedger};
use reddb_server::auth::policies::{
    ActionPattern, Effect, EvalContext, Policy, ResourcePattern, Statement,
};
use reddb_server::auth::registry::{
    ConfigRegistry, ConfigRegistryDraft, EvidenceRequirement, Mutability,
    Sensitivity as RegistrySensitivity,
};
use reddb_server::auth::store::{AuthStore, PolicyMutationControl, PrincipalRef};
use reddb_server::auth::{AuthConfig, UserId};
use reddb_server::runtime::control_events::{
    ActorRef, ControlEventConfig, ControlEventCtx, ControlEventLedger, EventKind, Outcome,
};

fn allow_policy(id: &str, action: &str, resource_kind: &str, resource_name: &str) -> Policy {
    Policy {
        id: id.to_string(),
        version: 1,
        statements: vec![Statement {
            sid: Some("allow".to_string()),
            effect: Effect::Allow,
            actions: vec![ActionPattern::Exact(action.to_string())],
            resources: vec![ResourcePattern::Exact {
                kind: resource_kind.to_string(),
                name: resource_name.to_string(),
            }],
            condition: None,
        }],
        tenant: None,
        created_at: 1_000,
        updated_at: 1_000,
    }
}

fn actor_ctx<'a>(actor: &'a UserId) -> ControlEventCtx<'a> {
    ControlEventCtx {
        actor: ActorRef::User(actor),
        scope: None,
        request_id: Some(Cow::Borrowed("test-request")),
        trace_id: None,
    }
}

struct PolicyEnv {
    store: AuthStore,
    registry: ConfigRegistry,
    ledger: CapturingLedger,
    actor: UserId,
    eval_ctx: EvalContext,
}

impl PolicyEnv {
    fn new(actor: &str) -> Self {
        Self {
            store: AuthStore::new(AuthConfig::default()),
            registry: ConfigRegistry::new(),
            ledger: CapturingLedger::default(),
            actor: UserId::platform(actor),
            eval_ctx: EvalContext::default(),
        }
    }

    fn seed(&self, id: &str) {
        self.store
            .put_policy(allow_policy(id, "select", "table", "orders"))
            .unwrap();
    }

    fn register_managed(&self, policy_id: &str) {
        let seeder = UserId::platform("seeder");
        self.store
            .put_policy(allow_policy(
                "p-registry-register",
                "red.registry:register",
                "registry",
                policy_id,
            ))
            .expect("registry allow policy");
        self.store
            .attach_policy(PrincipalRef::User(seeder.clone()), "p-registry-register")
            .expect("attach registry allow policy");
        let ctx = EvalContext {
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
            ..EvalContext::default()
        };
        self.registry
            .register(
                &self.store,
                &seeder,
                &ctx,
                ConfigRegistryDraft {
                    id: policy_id.to_string(),
                    resource_type: reddb_server::auth::managed_policy::RESOURCE_TYPE_POLICY
                        .to_string(),
                    schema: "iam-policy-v1".to_string(),
                    mutability: Mutability::MutableViaGovernance,
                    sensitivity: RegistrySensitivity::Internal,
                    managed: true,
                    required_action: "policy:put".to_string(),
                    required_resource: format!("policy:{policy_id}"),
                    evidence_requirement: EvidenceRequirement::Metadata,
                },
                1_000,
            )
            .expect("managed policy registry entry");
    }

    fn with_control<R>(&self, f: impl FnOnce(&PolicyMutationControl<'_>) -> R) -> R {
        let ctx = actor_ctx(&self.actor);
        let ctrl = PolicyMutationControl {
            ctx: &ctx,
            ledger: &self.ledger,
            config: Default::default(),
            registry: Some(&self.registry),
            actor: &self.actor,
            eval_ctx: &self.eval_ctx,
        };
        f(&ctrl)
    }

    fn assert_last(&self, kind: EventKind, outcome: Outcome, action: &str, policy_id: &str) {
        let guard = self.ledger.events.lock().unwrap();
        let (_, event) = guard.last().unwrap();
        assert_eq!(
            (event.kind, event.outcome, event.action.as_ref()),
            (kind, outcome, action)
        );
        assert_eq!(
            event.resource.as_deref(),
            Some(format!("policy:{policy_id}").as_str())
        );
    }
}

fn compliance_control<'a>(
    ctx: &'a ControlEventCtx<'a>,
    ledger: &'a dyn ControlEventLedger,
    registry: &'a ConfigRegistry,
    actor: &'a UserId,
    eval_ctx: &'a EvalContext,
) -> PolicyMutationControl<'a> {
    PolicyMutationControl {
        ctx,
        ledger,
        config: ControlEventConfig {
            compliance_mode: true,
        },
        registry: Some(registry),
        actor,
        eval_ctx,
    }
}

#[test]
fn create_policy_allowed_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.with_control(|c| {
        env.store
            .put_policy_with_control_events(allow_policy("p-read", "select", "table", "orders"), c)
    })
    .expect("policy create succeeds");
    assert!(env.store.get_policy("p-read").is_some());
    let guard = env.ledger.events.lock().unwrap();
    assert_eq!(guard.len(), 1);
    let (_, event) = &guard[0];
    assert_eq!(
        (event.kind, event.outcome, event.action.as_ref()),
        (EventKind::PolicyCreate, Outcome::Allowed, "policy:put")
    );
    assert_eq!(
        (
            event.resource.as_deref(),
            &event.reason,
            &event.matched_policy_id
        ),
        (Some("policy:p-read"), &None, &None)
    );
    for key in ["policy_id", "effect", "action", "resource"] {
        assert!(event.fields.contains_key(key), "missing field {key}");
    }
}

#[test]
fn create_policy_denied_emits_control_event() {
    let env = PolicyEnv::new("ordinary");
    env.register_managed("p-managed");
    let err = env
        .with_control(|c| {
            env.store.put_policy_with_control_events(
                allow_policy("p-managed", "select", "table", "orders"),
                c,
            )
        })
        .expect_err("managed create is denied");
    assert!(err.to_string().contains("managed policy mutation blocked"));
    assert!(env.store.get_policy("p-managed").is_none());
    env.assert_last(
        EventKind::PolicyCreate,
        Outcome::Denied,
        "policy:put",
        "p-managed",
    );
    let guard = env.ledger.events.lock().unwrap();
    let (_, event) = guard.last().unwrap();
    assert!(event
        .reason
        .as_deref()
        .unwrap()
        .contains("required IAM permission was denied"));
    assert_eq!(event.matched_policy_id.as_deref(), Some("p-managed"));
}

#[test]
fn create_policy_error_emits_control_event() {
    let env = PolicyEnv::new("operator");
    let err = env
        .with_control(|c| {
            env.store.put_policy_with_control_events(
                allow_policy("_grant_reserved", "select", "table", "orders"),
                c,
            )
        })
        .expect_err("reserved policy id is rejected");
    assert!(err.to_string().contains("reserved"));
    env.assert_last(
        EventKind::PolicyCreate,
        Outcome::Error,
        "policy:put",
        "_grant_reserved",
    );
}

#[test]
fn update_policy_allowed_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.seed("p-read");
    env.with_control(|c| {
        env.store
            .put_policy_with_control_events(allow_policy("p-read", "insert", "table", "orders"), c)
    })
    .expect("policy update succeeds");
    env.assert_last(
        EventKind::PolicyUpdate,
        Outcome::Allowed,
        "policy:put",
        "p-read",
    );
}

#[test]
fn update_policy_denied_emits_control_event() {
    let env = PolicyEnv::new("ordinary");
    env.seed("p-managed");
    env.register_managed("p-managed");
    env.with_control(|c| {
        env.store.put_policy_with_control_events(
            allow_policy("p-managed", "insert", "table", "orders"),
            c,
        )
    })
    .expect_err("managed update is denied");
    env.assert_last(
        EventKind::PolicyUpdate,
        Outcome::Denied,
        "policy:put",
        "p-managed",
    );
}

#[test]
fn update_policy_error_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.seed("p-read");
    env.with_control(|c| {
        env.store.put_policy_with_control_events(
            allow_policy("p-read", "not-an-action", "table", "orders"),
            c,
        )
    })
    .expect_err("invalid policy update is rejected");
    env.assert_last(
        EventKind::PolicyUpdate,
        Outcome::Error,
        "policy:put",
        "p-read",
    );
}

#[test]
fn delete_policy_allowed_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.seed("p-read");
    env.with_control(|c| env.store.delete_policy_with_control_events("p-read", c))
        .expect("policy delete succeeds");
    assert!(env.store.get_policy("p-read").is_none());
    env.assert_last(
        EventKind::PolicyDelete,
        Outcome::Allowed,
        "policy:drop",
        "p-read",
    );
}

#[test]
fn delete_policy_denied_emits_control_event() {
    let env = PolicyEnv::new("ordinary");
    env.seed("p-managed");
    env.register_managed("p-managed");
    env.with_control(|c| env.store.delete_policy_with_control_events("p-managed", c))
        .expect_err("managed delete is denied");
    assert!(env.store.get_policy("p-managed").is_some());
    env.assert_last(
        EventKind::PolicyDelete,
        Outcome::Denied,
        "policy:drop",
        "p-managed",
    );
}

#[test]
fn delete_policy_error_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.with_control(|c| env.store.delete_policy_with_control_events("missing", c))
        .expect_err("missing policy delete is rejected");
    env.assert_last(
        EventKind::PolicyDelete,
        Outcome::Error,
        "policy:drop",
        "missing",
    );
}

#[test]
fn attach_policy_allowed_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.seed("p-read");
    let target = UserId::platform("alice");
    env.with_control(|c| {
        env.store
            .attach_policy_with_control_events(PrincipalRef::User(target.clone()), "p-read", c)
    })
    .expect("policy attach succeeds");
    assert_eq!(env.store.effective_policies(&target).len(), 1);
    env.assert_last(
        EventKind::PolicyAttach,
        Outcome::Allowed,
        "policy:attach",
        "p-read",
    );
}

#[test]
fn attach_policy_denied_emits_control_event() {
    let env = PolicyEnv::new("ordinary");
    env.seed("p-managed");
    env.register_managed("p-managed");
    env.with_control(|c| {
        env.store.attach_policy_with_control_events(
            PrincipalRef::User(UserId::platform("alice")),
            "p-managed",
            c,
        )
    })
    .expect_err("managed attach is denied");
    env.assert_last(
        EventKind::PolicyAttach,
        Outcome::Denied,
        "policy:attach",
        "p-managed",
    );
}

#[test]
fn attach_policy_error_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.with_control(|c| {
        env.store.attach_policy_with_control_events(
            PrincipalRef::User(UserId::platform("alice")),
            "missing",
            c,
        )
    })
    .expect_err("missing policy attach is rejected");
    env.assert_last(
        EventKind::PolicyAttach,
        Outcome::Error,
        "policy:attach",
        "missing",
    );
}

#[test]
fn detach_policy_allowed_emits_control_event() {
    let env = PolicyEnv::new("operator");
    let target = UserId::platform("alice");
    env.seed("p-read");
    env.store
        .attach_policy(PrincipalRef::User(target.clone()), "p-read")
        .unwrap();
    env.with_control(|c| {
        env.store
            .detach_policy_with_control_events(PrincipalRef::User(target.clone()), "p-read", c)
    })
    .expect("policy detach succeeds");
    assert!(env.store.effective_policies(&target).is_empty());
    env.assert_last(
        EventKind::PolicyDetach,
        Outcome::Allowed,
        "policy:detach",
        "p-read",
    );
}

#[test]
fn detach_policy_denied_emits_control_event() {
    let env = PolicyEnv::new("ordinary");
    env.seed("p-managed");
    env.register_managed("p-managed");
    env.with_control(|c| {
        env.store.detach_policy_with_control_events(
            PrincipalRef::User(UserId::platform("alice")),
            "p-managed",
            c,
        )
    })
    .expect_err("managed detach is denied");
    env.assert_last(
        EventKind::PolicyDetach,
        Outcome::Denied,
        "policy:detach",
        "p-managed",
    );
}

#[test]
fn detach_policy_error_emits_control_event() {
    let env = PolicyEnv::new("operator");
    env.with_control(|c| {
        env.store.detach_policy_with_control_events(
            PrincipalRef::User(UserId::platform("alice")),
            "missing",
            c,
        )
    })
    .expect_err("missing policy detach is rejected");
    env.assert_last(
        EventKind::PolicyDetach,
        Outcome::Error,
        "policy:detach",
        "missing",
    );
}

#[test]
fn compliance_mode_rolls_back_policy_mutations_when_ledger_fails() {
    let store = AuthStore::new(AuthConfig::default());
    let registry = ConfigRegistry::new();
    let ledger = FailingLedger;
    let actor = UserId::platform("operator");
    let event_ctx = actor_ctx(&actor);
    let eval_ctx = EvalContext::default();
    let ctrl = compliance_control(&event_ctx, &ledger, &registry, &actor, &eval_ctx);

    store
        .put_policy_with_control_events(
            allow_policy("p-create", "select", "table", "orders"),
            &ctrl,
        )
        .expect_err("create");
    assert!(store.get_policy("p-create").is_none());

    store
        .put_policy(allow_policy("p-update", "select", "table", "orders"))
        .unwrap();
    store
        .put_policy_with_control_events(
            allow_policy("p-update", "insert", "table", "orders"),
            &ctrl,
        )
        .expect_err("update");
    assert_eq!(
        store.get_policy("p-update").unwrap().statements[0].actions[0],
        ActionPattern::Exact("select".to_string())
    );

    store
        .put_policy(allow_policy("p-delete", "select", "table", "orders"))
        .unwrap();
    store
        .delete_policy_with_control_events("p-delete", &ctrl)
        .expect_err("delete");
    assert!(store.get_policy("p-delete").is_some());

    store
        .put_policy(allow_policy("p-attach", "select", "table", "orders"))
        .unwrap();
    let target = UserId::platform("alice");
    store
        .attach_policy_with_control_events(PrincipalRef::User(target.clone()), "p-attach", &ctrl)
        .expect_err("attach");
    assert!(store.effective_policies(&target).is_empty());

    store
        .attach_policy(PrincipalRef::User(target.clone()), "p-attach")
        .unwrap();
    store
        .detach_policy_with_control_events(PrincipalRef::User(target.clone()), "p-attach", &ctrl)
        .expect_err("detach");
    assert_eq!(store.effective_policies(&target).len(), 1);
}
