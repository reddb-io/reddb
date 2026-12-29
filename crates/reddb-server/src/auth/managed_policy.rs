use super::policies::{EvalContext, ResourceRef};
use super::registry::{ConfigRegistry, ConfigRegistryEntry, EvidenceRequirement};
use super::store::AuthStore;
use super::UserId;

pub const RESOURCE_TYPE_POLICY: &str = "policy";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyOp {
    Put,
    Drop,
    Attach,
    Detach,
}

impl PolicyOp {
    pub fn action(self) -> &'static str {
        match self {
            Self::Put => "policy:put",
            Self::Drop => "policy:drop",
            Self::Attach => "policy:attach",
            Self::Detach => "policy:detach",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedPolicyDecision {
    PassThrough {
        policy_id: String,
        op: PolicyOp,
    },
    Allow {
        entry_id: String,
        entry_version: u64,
        op: PolicyOp,
        matched_action: String,
        matched_resource: String,
        evidence: EvidenceRequirement,
    },
    Deny {
        entry_id: String,
        entry_version: u64,
        op: PolicyOp,
        matched_action: String,
        matched_resource: String,
        reason: DenyReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DenyReason {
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
    pub fn permitted(&self) -> bool {
        matches!(self, Self::PassThrough { .. } | Self::Allow { .. })
    }
}

pub struct ManagedPolicyGate<'a> {
    registry: &'a ConfigRegistry,
}

impl<'a> ManagedPolicyGate<'a> {
    pub fn new(registry: &'a ConfigRegistry) -> Self {
        Self { registry }
    }

    pub fn check_mutation(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        policy_id: &str,
        op: PolicyOp,
    ) -> ManagedPolicyDecision {
        let Some(entry) = self.lookup_governing_entry(policy_id) else {
            return ManagedPolicyDecision::PassThrough {
                policy_id: policy_id.to_string(),
                op,
            };
        };
        if !entry.managed {
            return ManagedPolicyDecision::PassThrough {
                policy_id: policy_id.to_string(),
                op,
            };
        }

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

    fn lookup_governing_entry(&self, policy_id: &str) -> Option<ConfigRegistryEntry> {
        let e = self.registry.get_active(policy_id)?;
        if e.resource_type == RESOURCE_TYPE_POLICY {
            Some(e)
        } else {
            None
        }
    }
}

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

    fn store() -> Arc<AuthStore> {
        Arc::new(AuthStore::new(AuthConfig::default()))
    }

    fn registry_admin_ctx() -> EvalContext {
        EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        }
    }

    fn allow_all_registry(id: &str) -> Policy {
        Policy::from_json_str(&format!(
            r#"{{
                "id": "{id}",
                "version": 1,
                "statements": [{{
                    "effect": "allow",
                    "actions": ["red.registry:*"],
                    "resources": ["registry:*"]
                }}]
            }}"#
        ))
        .unwrap()
    }

    fn allow_all_policies(id: &str) -> Policy {
        Policy::from_json_str(&format!(
            r#"{{
                "id": "{id}",
                "version": 1,
                "statements": [{{
                    "effect": "allow",
                    "actions": ["policy:*"],
                    "resources": ["*"]
                }}]
            }}"#
        ))
        .unwrap()
    }

    fn allow_policy_action(id: &str, action: &str, resource_glob: &str) -> Policy {
        Policy::from_json_str(&format!(
            r#"{{
                "id": "{id}",
                "version": 1,
                "statements": [{{
                    "effect": "allow",
                    "actions": ["{action}"],
                    "resources": ["{resource_glob}"]
                }}]
            }}"#
        ))
        .unwrap()
    }

    fn deny_policy_action(id: &str, action: &str, resource_glob: &str) -> Policy {
        Policy::from_json_str(&format!(
            r#"{{
                "id": "{id}",
                "version": 1,
                "statements": [{{
                    "effect": "deny",
                    "actions": ["{action}"],
                    "resources": ["{resource_glob}"]
                }}]
            }}"#
        ))
        .unwrap()
    }

    fn seed_registry_admin(store: &Arc<AuthStore>) -> UserId {
        store.create_user("seeder", "p", Role::Admin).unwrap();
        let uid = UserId::platform("seeder");
        store.put_policy(allow_all_registry("p-reg-allow")).unwrap();
        store
            .attach_policy(PrincipalRef::User(uid.clone()), "p-reg-allow")
            .unwrap();
        uid
    }

    fn managed_policy_draft(id: &str) -> ConfigRegistryDraft {
        ConfigRegistryDraft {
            id: id.to_string(),
            resource_type: RESOURCE_TYPE_POLICY.into(),
            schema: "iam-policy/v1".into(),
            mutability: Mutability::MutableViaGovernance,
            sensitivity: Sensitivity::Internal,
            managed: true,
            required_action: "policy:*".into(),
            required_resource: format!("policy:{id}"),
            evidence_requirement: EvidenceRequirement::Metadata,
        }
    }

    fn unmanaged_policy_draft(id: &str) -> ConfigRegistryDraft {
        let mut d = managed_policy_draft(id);
        d.managed = false;
        d
    }

    #[test]
    fn policy_can_be_installed_as_managed_through_registry() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        let reg = ConfigRegistry::new();
        let entry = reg
            .register(
                &store,
                &seeder,
                &registry_admin_ctx(),
                managed_policy_draft("p-baseline-readonly"),
                1_000,
            )
            .expect("register");
        assert!(entry.managed);
        assert_eq!(entry.resource_type, RESOURCE_TYPE_POLICY);

        let other = reg
            .register(
                &store,
                &seeder,
                &registry_admin_ctx(),
                unmanaged_policy_draft("p-tenant-custom"),
                1_000,
            )
            .unwrap();
        assert!(!other.managed);
    }

    #[test]
    fn ordinary_allow_all_user_can_put_drop_attach_or_detach_managed_policy() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        store
            .put_policy(allow_all_policies("p-alice-allow"))
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(alice.clone()), "p-alice-allow")
            .unwrap();

        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            managed_policy_draft("p-baseline-readonly"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_001,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        for op in [
            PolicyOp::Put,
            PolicyOp::Drop,
            PolicyOp::Attach,
            PolicyOp::Detach,
        ] {
            let decision = gate.check_mutation(&store, &alice, &ctx, "p-baseline-readonly", op);
            assert!(
                matches!(decision, ManagedPolicyDecision::Allow { op: got_op, .. } if got_op == op),
                "op={op:?} got {decision:?}"
            );
        }
    }

    #[test]
    fn re_putting_managed_policy_without_managed_metadata_still_uses_registry_gate() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        store
            .put_policy(allow_all_policies("p-alice-allow"))
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(alice.clone()), "p-alice-allow")
            .unwrap();

        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            managed_policy_draft("p-baseline-readonly"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_002,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };

        let d1 = gate.check_mutation(&store, &alice, &ctx, "p-baseline-readonly", PolicyOp::Put);
        assert!(matches!(d1, ManagedPolicyDecision::Allow { .. }), "{d1:?}");

        let d2 = gate.check_mutation(&store, &alice, &ctx, "p-baseline-readonly", PolicyOp::Put);
        assert!(matches!(d2, ManagedPolicyDecision::Allow { .. }), "{d2:?}");

        assert_eq!(reg.get_active("p-baseline-readonly").unwrap().version, 1);
        assert!(reg.get_active("p-baseline-readonly").unwrap().managed);
    }

    #[test]
    fn caller_with_matching_policy_is_allowed() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        store
            .create_admin_user("ops", "p", Role::Admin, None)
            .expect("create user");
        let ops = UserId::platform("ops");
        store
            .put_policy(allow_policy_action(
                "p-ops-policy",
                "policy:*",
                "policy:p-baseline-readonly",
            ))
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(ops.clone()), "p-ops-policy")
            .unwrap();

        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            managed_policy_draft("p-baseline-readonly"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_003,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        for op in [
            PolicyOp::Put,
            PolicyOp::Drop,
            PolicyOp::Attach,
            PolicyOp::Detach,
        ] {
            let decision = gate.check_mutation(&store, &ops, &ctx, "p-baseline-readonly", op);
            assert!(
                matches!(decision, ManagedPolicyDecision::Allow { .. }),
                "op={op:?} got {decision:?}"
            );
            assert!(decision.permitted());
        }
    }

    #[test]
    fn caller_without_matching_policy_is_policy_denied() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        store
            .create_admin_user("ops", "p", Role::Write, None)
            .unwrap();
        let ops = UserId::platform("ops");
        store
            .put_policy(
                Policy::from_json_str(
                    r#"{"id":"p-unrelated","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:public.x"]}]}"#,
                )
                .unwrap(),
            )
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(ops.clone()), "p-unrelated")
            .unwrap();

        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            managed_policy_draft("p-baseline-readonly"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_004,
            principal_is_admin_role: false,
            principal_is_platform_scoped: true,
        };
        let decision =
            gate.check_mutation(&store, &ops, &ctx, "p-baseline-readonly", PolicyOp::Put);
        match decision {
            ManagedPolicyDecision::Deny { reason, .. } => {
                assert!(matches!(reason, DenyReason::PolicyDenied), "got {reason:?}");
            }
            other => panic!("expected Deny(PolicyDenied), got {other:?}"),
        }
    }

    #[test]
    fn explicit_deny_overrides_allow() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        store
            .create_admin_user("ops", "p", Role::Admin, None)
            .unwrap();
        let ops = UserId::platform("ops");
        store.put_policy(allow_all_policies("p-allow")).unwrap();
        store
            .put_policy(deny_policy_action(
                "p-deny",
                "policy:put",
                "policy:p-baseline-readonly",
            ))
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(ops.clone()), "p-allow")
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(ops.clone()), "p-deny")
            .unwrap();

        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            managed_policy_draft("p-baseline-readonly"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_005,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        let decision =
            gate.check_mutation(&store, &ops, &ctx, "p-baseline-readonly", PolicyOp::Put);
        match decision {
            ManagedPolicyDecision::Deny { reason, .. } => {
                assert!(matches!(reason, DenyReason::PolicyDenied), "got {reason:?}");
            }
            other => panic!("expected Deny(PolicyDenied), got {other:?}"),
        }
        let drop_decision =
            gate.check_mutation(&store, &ops, &ctx, "p-baseline-readonly", PolicyOp::Drop);
        assert!(
            matches!(drop_decision, ManagedPolicyDecision::Allow { .. }),
            "got {drop_decision:?}"
        );
    }

    #[test]
    fn deny_carries_resource_and_reason_for_audit_hook() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");

        let reg = ConfigRegistry::new();
        let mut draft = managed_policy_draft("p-tenant-isolation");
        draft.evidence_requirement = EvidenceRequirement::Full;
        reg.register(&store, &seeder, &registry_admin_ctx(), draft, 1_000)
            .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_006,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        let decision =
            gate.check_mutation(&store, &alice, &ctx, "p-tenant-isolation", PolicyOp::Attach);
        match decision {
            ManagedPolicyDecision::Deny {
                entry_id,
                entry_version,
                op,
                matched_action,
                matched_resource,
                reason,
            } => {
                assert_eq!(entry_id, "p-tenant-isolation");
                assert_eq!(entry_version, 1);
                assert_eq!(op, PolicyOp::Attach);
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
        let store = store();
        let seeder = seed_registry_admin(&store);
        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            unmanaged_policy_draft("p-tenant-custom"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let alice = UserId::platform("alice");
        let d = gate.check_mutation(
            &store,
            &alice,
            &EvalContext::default(),
            "p-tenant-custom",
            PolicyOp::Put,
        );
        assert!(matches!(d, ManagedPolicyDecision::PassThrough { .. }));
        assert!(d.permitted());
    }

    #[test]
    fn unknown_policy_passes_through() {
        let store = store();
        let _ = seed_registry_admin(&store);
        let reg = ConfigRegistry::new();
        let gate = ManagedPolicyGate::new(&reg);
        let alice = UserId::platform("alice");
        let d = gate.check_mutation(
            &store,
            &alice,
            &EvalContext::default(),
            "p-anything",
            PolicyOp::Drop,
        );
        assert!(matches!(d, ManagedPolicyDecision::PassThrough { .. }));
    }

    #[test]
    fn entry_with_unrelated_resource_type_does_not_gate_policy_mutations() {
        let store = store();
        let seeder = seed_registry_admin(&store);
        let reg = ConfigRegistry::new();
        let mut d = managed_policy_draft("p-baseline-readonly");
        d.resource_type = "config_key".into();
        reg.register(&store, &seeder, &registry_admin_ctx(), d, 1_000)
            .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let alice = UserId::platform("alice");
        let dec = gate.check_mutation(
            &store,
            &alice,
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
        let store = store();
        let seeder = seed_registry_admin(&store);
        store
            .create_admin_user("ops", "p", Role::Admin, Some("acme"))
            .expect("create tenant-scoped user");
        let ops_acme = UserId::scoped("acme", "ops");
        store
            .put_policy(allow_all_policies("p-ops-acme-allow"))
            .unwrap();
        store
            .attach_policy(PrincipalRef::User(ops_acme.clone()), "p-ops-acme-allow")
            .unwrap();

        let reg = ConfigRegistry::new();
        reg.register(
            &store,
            &seeder,
            &registry_admin_ctx(),
            managed_policy_draft("p-baseline-readonly"),
            1_000,
        )
        .unwrap();

        let gate = ManagedPolicyGate::new(&reg);
        let ctx = EvalContext {
            principal_tenant: Some("acme".into()),
            current_tenant: Some("acme".into()),
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_100,
            principal_is_admin_role: true,
            principal_is_platform_scoped: false,
        };

        for op in [
            PolicyOp::Put,
            PolicyOp::Drop,
            PolicyOp::Attach,
            PolicyOp::Detach,
        ] {
            let decision = gate.check_mutation(&store, &ops_acme, &ctx, "p-baseline-readonly", op);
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
