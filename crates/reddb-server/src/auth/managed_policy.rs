//! Managed policy guardrail (#646).
//!
//! Companion to [`super::managed_config::ManagedConfigGate`]. Guards
//! mutations of IAM policy documents that the operator has marked
//! `managed=true` in [`super::registry::ConfigRegistry`] under a
//! `resource_type` of [`RESOURCE_TYPE_POLICY`].
//!
//! The gate sits in front of the four ordinary policy-mutation paths
//! (`put_policy`, `delete_policy`, `attach_policy`, `detach_policy`).
//! Given the policy id the caller is about to mutate, plus the
//! operation kind, it looks the id up in the registry and:
//!
//! * If no entry matches, or the matched entry is **not** managed,
//!   returns [`ManagedPolicyDecision::PassThrough`] — ordinary IAM
//!   rules govern the mutation (criterion #1 baseline: ordinary
//!   policies remain mutable per ordinary policy).
//!
//! * If the matched entry is managed, caller must satisfy
//!   [`AuthStore::check_policy_authz`] against the operation's action
//!   and the entry's `required_resource`. Otherwise
//!   [`ManagedPolicyDecision::Deny`] with [`DenyReason::PolicyDenied`].
//!
//! Because the `managed=true` bit lives in the registry — not in the
//! submitted Policy document — re-submitting a Policy JSON that omits
//! any "managed" hint cannot flip the entry off; the gate consults the
//! registry per call (criterion #3).
//!
//! Every Deny carries the matched entry id, version, op-derived action,
//! and required resource so the Control Event Ledger / audit hook can
//! persist the evidence (criterion #5). The matched action/resource
//! string mirrors what `check_policy_authz` would have evaluated, so an
//! investigator can replay the decision.

use super::policies::{EvalContext, ResourceRef};
use super::registry::{ConfigRegistry, ConfigRegistryEntry, EvidenceRequirement};
use super::store::AuthStore;
use super::UserId;

/// Resource-type tag a registry entry must carry to govern a policy id.
/// Entries of any other `resource_type` are ignored by this gate even if
/// their id collides with a policy id — those entries describe other
/// governance surfaces (config keys, vault paths, audit) and must not
/// silently gate policy mutations.
pub const RESOURCE_TYPE_POLICY: &str = "policy";

/// Which mutation the caller is attempting on a (possibly-managed)
/// policy id. The gate uses this to derive the policy action it asks
/// the IAM evaluator about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyOp {
    /// `put_policy` — install or replace the document.
    Put,
    /// `delete_policy` — remove the document and its attachments.
    Drop,
    /// `attach_policy` — bind the policy to a user or group.
    Attach,
    /// `detach_policy` — unbind the policy from a user or group.
    Detach,
}

impl PolicyOp {
    /// IAM action verb the gate evaluates for this op against the
    /// managed policy's `required_resource`. Matches the verbs already
    /// in `ACTION_ALLOWLIST` (see `policies.rs`).
    pub fn action(self) -> &'static str {
        match self {
            Self::Put => "policy:put",
            Self::Drop => "policy:drop",
            Self::Attach => "policy:attach",
            Self::Detach => "policy:detach",
        }
    }
}

/// Outcome of a managed-policy mutation check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedPolicyDecision {
    /// Policy id is not governed by a managed registry entry. Caller
    /// should proceed with ordinary IAM checks.
    PassThrough { policy_id: String, op: PolicyOp },
    /// Policy is managed and the caller satisfied the policy gate.
    /// Caller may proceed; the returned evidence requirement tells the
    /// Control Event Ledger how much detail to persist.
    Allow {
        entry_id: String,
        entry_version: u64,
        op: PolicyOp,
        matched_action: String,
        matched_resource: String,
        evidence: EvidenceRequirement,
    },
    /// Policy is managed and the caller failed one of the gates.
    /// Carries enough metadata for Control Event / audit emission.
    Deny {
        entry_id: String,
        entry_version: u64,
        op: PolicyOp,
        matched_action: String,
        matched_resource: String,
        reason: DenyReason,
    },
}

/// Why a managed policy mutation was denied. Designed for Control Event
/// payloads: the variant tells operators what *kind* of guard tripped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DenyReason {
    /// The policy evaluator rejected the op-derived action /
    /// required-resource pair (either explicit Deny or DefaultDeny).
    PolicyDenied,
}

impl std::fmt::Display for DenyReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PolicyDenied => {
                write!(f, "managed policy required IAM permission was denied")
            }
        }
    }
}

impl ManagedPolicyDecision {
    /// Convenience: did this decision permit the mutation (PassThrough
    /// or Allow)?
    pub fn permitted(&self) -> bool {
        matches!(self, Self::PassThrough { .. } | Self::Allow { .. })
    }
}

/// Stateless guard wrapping a [`ConfigRegistry`] reference.
pub struct ManagedPolicyGate<'a> {
    registry: &'a ConfigRegistry,
}

impl<'a> ManagedPolicyGate<'a> {
    pub fn new(registry: &'a ConfigRegistry) -> Self {
        Self { registry }
    }

    /// Evaluate `op` on `policy_id` for `actor`. Returns one of the
    /// three [`ManagedPolicyDecision`] variants — see the module docs
    /// for the decision rules.
    pub fn check_mutation(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        policy_id: &str,
        op: PolicyOp,
    ) -> ManagedPolicyDecision {
        let Some(entry) = self.lookup_governing_entry(policy_id).filter(|e| e.managed) else {
            return ManagedPolicyDecision::PassThrough {
                policy_id: policy_id.to_string(),
                op,
            };
        };

        let (kind, name) = split_required_resource(&entry.required_resource, policy_id);
        let matched_resource = format!("{kind}:{name}");
        let matched_action = op.action().to_string();

        let resource = ResourceRef::new(kind, name);
        if !auth.check_policy_authz(actor, op.action(), &resource, ctx) {
            return ManagedPolicyDecision::Deny {
                entry_id: entry.id.clone(),
                entry_version: entry.version,
                op,
                matched_action,
                matched_resource,
                reason: DenyReason::PolicyDenied,
            };
        }

        ManagedPolicyDecision::Allow {
            entry_id: entry.id,
            entry_version: entry.version,
            op,
            matched_action,
            matched_resource,
            evidence: entry.evidence_requirement,
        }
    }

    /// Registry entry governing `policy_id` — exact id match against an
    /// entry whose `resource_type` is [`RESOURCE_TYPE_POLICY`]. There is
    /// no namespace fallback for policies (unlike config keys): policy
    /// ids are flat, not dotted, so a "most-specific" walk has nothing
    /// to climb.
    fn lookup_governing_entry(&self, policy_id: &str) -> Option<ConfigRegistryEntry> {
        let e = self.registry.get_active(policy_id)?;
        if e.resource_type == RESOURCE_TYPE_POLICY {
            Some(e)
        } else {
            None
        }
    }
}

/// Split `"kind:name"` from a registry entry's `required_resource`.
/// Falls back to `("policy", policy_id)` when the colon is absent so
/// older entries that just stored a bare policy id still produce a
/// well-formed [`ResourceRef`] aligned with the policy id under
/// evaluation.
fn split_required_resource<'a>(s: &'a str, policy_id: &'a str) -> (&'a str, &'a str) {
    match s.split_once(':') {
        Some((k, n)) if !k.is_empty() => (k, n),
        _ => ("policy", policy_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::policies::Policy;
    use crate::auth::registry::{ConfigRegistryDraft, Mutability, Sensitivity};
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, Role};
    use std::sync::Arc;

    const ALL_OPS: [PolicyOp; 4] = [
        PolicyOp::Put,
        PolicyOp::Drop,
        PolicyOp::Attach,
        PolicyOp::Detach,
    ];

    fn platform_ctx(is_admin: bool, now_ms: u128) -> EvalContext {
        EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms,
            principal_is_admin_role: is_admin,
            principal_is_platform_scoped: true,
        }
    }

    fn policy(id: &str, effect: &str, action: &str, resource: &str) -> Policy {
        let json = format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"{effect}","actions":["{action}"],"resources":["{resource}"]}}]}}"#
        );
        Policy::from_json_str(&json).unwrap()
    }

    struct Fixture {
        store: Arc<AuthStore>,
        seeder: UserId,
        reg: ConfigRegistry,
    }

    impl Fixture {
        fn new() -> Self {
            let store = Arc::new(AuthStore::new(AuthConfig::default()));
            store.create_user("seeder", "p", Role::Admin).unwrap();
            let seeder = UserId::platform("seeder");
            let fx = Self {
                store,
                seeder,
                reg: ConfigRegistry::new(),
            };
            fx.attach(
                &fx.seeder,
                policy("p-reg-allow", "allow", "red.registry:*", "registry:*"),
            );
            fx
        }

        fn attach(&self, uid: &UserId, p: Policy) {
            let id = p.id.clone();
            self.store.put_policy(p).unwrap();
            self.store
                .attach_policy(PrincipalRef::User(uid.clone()), &id)
                .unwrap();
        }

        fn register(&self, draft: ConfigRegistryDraft) -> ConfigRegistryEntry {
            self.reg
                .register(
                    &self.store,
                    &self.seeder,
                    &platform_ctx(true, 1_700_000_000_000),
                    draft,
                    1_000,
                )
                .unwrap()
        }

        fn gate(&self) -> ManagedPolicyGate<'_> {
            ManagedPolicyGate::new(&self.reg)
        }
    }

    fn policy_draft(id: &str, managed: bool) -> ConfigRegistryDraft {
        ConfigRegistryDraft {
            id: id.to_string(),
            resource_type: RESOURCE_TYPE_POLICY.into(),
            schema: "iam-policy/v1".into(),
            mutability: Mutability::MutableViaGovernance,
            sensitivity: Sensitivity::Internal,
            managed,
            required_action: "policy:*".into(),
            required_resource: format!("policy:{id}"),
            evidence_requirement: EvidenceRequirement::Metadata,
        }
    }

    #[test]
    fn policy_can_be_installed_as_managed_through_registry() {
        let fx = Fixture::new();
        let entry = fx.register(policy_draft("p-baseline-readonly", true));
        assert!(entry.managed && entry.resource_type == RESOURCE_TYPE_POLICY);
        assert!(!fx.register(policy_draft("p-tenant-custom", false)).managed);
    }

    #[test]
    fn ordinary_allow_all_user_can_put_drop_attach_or_detach_managed_policy() {
        let fx = Fixture::new();
        fx.store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        fx.attach(&alice, policy("p-alice-allow", "allow", "policy:*", "*"));
        fx.register(policy_draft("p-baseline-readonly", true));
        let ctx = platform_ctx(true, 1_700_000_000_001);
        for op in ALL_OPS {
            let decision =
                fx.gate()
                    .check_mutation(&fx.store, &alice, &ctx, "p-baseline-readonly", op);
            assert!(
                matches!(decision, ManagedPolicyDecision::Allow { op: got_op, .. } if got_op == op),
                "op={op:?} got {decision:?}"
            );
        }
    }

    #[test]
    fn re_putting_managed_policy_without_managed_metadata_still_uses_registry_gate() {
        let fx = Fixture::new();
        fx.store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        fx.attach(&alice, policy("p-alice-allow", "allow", "policy:*", "*"));
        fx.register(policy_draft("p-baseline-readonly", true));
        let ctx = platform_ctx(true, 1_700_000_000_002);
        for _ in 0..2 {
            let d = fx.gate().check_mutation(
                &fx.store,
                &alice,
                &ctx,
                "p-baseline-readonly",
                PolicyOp::Put,
            );
            assert!(matches!(d, ManagedPolicyDecision::Allow { .. }), "{d:?}");
        }
        let active = fx.reg.get_active("p-baseline-readonly").unwrap();
        assert_eq!(active.version, 1);
        assert!(active.managed);
    }

    #[test]
    fn caller_with_matching_policy_is_allowed() {
        let fx = Fixture::new();
        fx.store
            .create_admin_user("ops", "p", Role::Admin, None)
            .expect("create user");
        let ops = UserId::platform("ops");
        fx.attach(
            &ops,
            policy(
                "p-ops-policy",
                "allow",
                "policy:*",
                "policy:p-baseline-readonly",
            ),
        );
        fx.register(policy_draft("p-baseline-readonly", true));
        let ctx = platform_ctx(true, 1_700_000_000_003);
        for op in ALL_OPS {
            let decision =
                fx.gate()
                    .check_mutation(&fx.store, &ops, &ctx, "p-baseline-readonly", op);
            assert!(
                matches!(decision, ManagedPolicyDecision::Allow { .. }) && decision.permitted(),
                "op={op:?} got {decision:?}"
            );
        }
    }

    #[test]
    fn caller_without_matching_policy_is_policy_denied() {
        let fx = Fixture::new();
        fx.store
            .create_admin_user("ops", "p", Role::Write, None)
            .unwrap();
        let ops = UserId::platform("ops");
        fx.attach(
            &ops,
            policy("p-unrelated", "allow", "select", "table:public.x"),
        );
        fx.register(policy_draft("p-baseline-readonly", true));
        let decision = fx.gate().check_mutation(
            &fx.store,
            &ops,
            &platform_ctx(false, 1_700_000_000_004),
            "p-baseline-readonly",
            PolicyOp::Put,
        );
        assert!(
            matches!(
                decision,
                ManagedPolicyDecision::Deny {
                    reason: DenyReason::PolicyDenied,
                    ..
                }
            ),
            "got {decision:?}"
        );
    }

    #[test]
    fn explicit_deny_overrides_allow() {
        let fx = Fixture::new();
        fx.store
            .create_admin_user("ops", "p", Role::Admin, None)
            .unwrap();
        let ops = UserId::platform("ops");
        fx.attach(&ops, policy("p-allow", "allow", "policy:*", "*"));
        fx.attach(
            &ops,
            policy("p-deny", "deny", "policy:put", "policy:p-baseline-readonly"),
        );
        fx.register(policy_draft("p-baseline-readonly", true));
        let ctx = platform_ctx(true, 1_700_000_000_005);
        let decision =
            fx.gate()
                .check_mutation(&fx.store, &ops, &ctx, "p-baseline-readonly", PolicyOp::Put);
        assert!(
            matches!(
                decision,
                ManagedPolicyDecision::Deny {
                    reason: DenyReason::PolicyDenied,
                    ..
                }
            ),
            "got {decision:?}"
        );
        let drop_decision =
            fx.gate()
                .check_mutation(&fx.store, &ops, &ctx, "p-baseline-readonly", PolicyOp::Drop);
        assert!(
            matches!(drop_decision, ManagedPolicyDecision::Allow { .. }),
            "got {drop_decision:?}"
        );
    }

    #[test]
    fn deny_carries_resource_and_reason_for_audit_hook() {
        let fx = Fixture::new();
        fx.store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        let mut draft = policy_draft("p-tenant-isolation", true);
        draft.evidence_requirement = EvidenceRequirement::Full;
        fx.register(draft);
        let decision = fx.gate().check_mutation(
            &fx.store,
            &alice,
            &platform_ctx(true, 1_700_000_000_006),
            "p-tenant-isolation",
            PolicyOp::Attach,
        );
        match decision {
            ManagedPolicyDecision::Deny {
                entry_id,
                entry_version,
                op,
                matched_action,
                matched_resource,
                reason,
            } => {
                assert_eq!(
                    (entry_id.as_str(), entry_version, op),
                    ("p-tenant-isolation", 1, PolicyOp::Attach)
                );
                assert_eq!(matched_action, "policy:attach");
                assert_eq!(matched_resource, "policy:p-tenant-isolation");
                let rendered = reason.to_string();
                assert!(
                    rendered.contains("IAM permission"),
                    "reason should be audit-renderable: {rendered}"
                );
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[test]
    fn unmanaged_policy_passes_through() {
        let fx = Fixture::new();
        fx.register(policy_draft("p-tenant-custom", false));
        let d = fx.gate().check_mutation(
            &fx.store,
            &UserId::platform("alice"),
            &EvalContext::default(),
            "p-tenant-custom",
            PolicyOp::Put,
        );
        assert!(matches!(d, ManagedPolicyDecision::PassThrough { .. }) && d.permitted());
    }

    #[test]
    fn unknown_policy_passes_through() {
        let fx = Fixture::new();
        let d = fx.gate().check_mutation(
            &fx.store,
            &UserId::platform("alice"),
            &EvalContext::default(),
            "p-anything",
            PolicyOp::Drop,
        );
        assert!(matches!(d, ManagedPolicyDecision::PassThrough { .. }));
    }

    #[test]
    fn entry_with_unrelated_resource_type_does_not_gate_policy_mutations() {
        let fx = Fixture::new();
        let mut d = policy_draft("p-baseline-readonly", true);
        d.resource_type = "config_key".into();
        fx.register(d);
        let dec = fx.gate().check_mutation(
            &fx.store,
            &UserId::platform("alice"),
            &EvalContext::default(),
            "p-baseline-readonly",
            PolicyOp::Put,
        );
        assert!(
            matches!(dec, ManagedPolicyDecision::PassThrough { .. }),
            "got {dec:?}"
        );
    }

    #[test]
    fn tenant_scoped_user_with_matching_policy_can_mutate_managed_policy() {
        let fx = Fixture::new();
        fx.store
            .create_admin_user("ops", "p", Role::Admin, Some("acme"))
            .expect("create tenant-scoped user");
        let ops_acme = UserId::scoped("acme", "ops");
        fx.attach(
            &ops_acme,
            policy("p-ops-acme-allow", "allow", "policy:*", "*"),
        );
        fx.register(policy_draft("p-baseline-readonly", true));
        let ctx = EvalContext {
            principal_tenant: Some("acme".into()),
            current_tenant: Some("acme".into()),
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_100,
            principal_is_admin_role: true,
            principal_is_platform_scoped: false,
        };
        for op in ALL_OPS {
            let decision =
                fx.gate()
                    .check_mutation(&fx.store, &ops_acme, &ctx, "p-baseline-readonly", op);
            assert!(
                matches!(decision, ManagedPolicyDecision::Allow { op: got_op, .. } if got_op == op),
                "op={op:?} got {decision:?}"
            );
        }
    }

    #[test]
    fn split_required_resource_handles_bare_string() {
        assert_eq!(
            split_required_resource("policy:p-baseline", "p-baseline"),
            ("policy", "p-baseline")
        );
        assert_eq!(
            split_required_resource("p-anything-else", "p-baseline"),
            ("policy", "p-baseline")
        );
    }
}
