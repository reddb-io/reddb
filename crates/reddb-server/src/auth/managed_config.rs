//! Managed config namespace enforcement (#649).
//!
//! Guards mutations of config keys that the operator has marked
//! `managed=true` in [`super::registry::ConfigRegistry`]. The gate sits
//! in front of the ordinary config write path: given the config key the
//! caller is about to set, it looks the key up in the registry (by
//! exact id, then by parent-namespace fallback), and:
//!
//! * If no entry matches, or the matched entry is **not** managed,
//!   returns [`ManagedConfigDecision::PassThrough`] — ordinary policy
//!   rules govern the write (criterion #5: non-managed configs remain
//!   writable per ordinary policy).
//!
//! * If the matched entry is managed, caller must satisfy
//!   [`AuthStore::check_policy_authz`] against the entry's
//!   `required_action` / `required_resource`. Otherwise
//!   [`ManagedConfigDecision::Deny`] with [`DenyReason::PolicyDenied`].
//!
//! Every Deny carries the matched entry id, version, required action,
//! and required resource so the Control Event Ledger can persist the
//! evidence (criterion #4). The matched action/resource string mirrors
//! what `check_policy_authz` would have evaluated, so an investigator
//! can replay the decision.

use super::policies::{EvalContext, ResourceRef};
use super::registry::{ConfigRegistry, ConfigRegistryEntry, EvidenceRequirement, Mutability};
use super::store::AuthStore;
use super::UserId;

/// Outcome of a managed-config write check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedConfigDecision {
    /// Key is not governed by a managed registry entry. Caller should
    /// proceed with ordinary policy checks against `config:write` (etc.).
    PassThrough { key: String },
    /// Key is managed and the caller satisfied the policy gate. Caller
    /// may proceed; the returned evidence requirement tells the Control
    /// Event Ledger how much detail to persist.
    Allow {
        entry_id: String,
        entry_version: u64,
        resource_type: String,
        managed: bool,
        mutability: Mutability,
        matched_action: String,
        matched_resource: String,
        evidence: EvidenceRequirement,
    },
    /// Key is managed and the caller failed one of the gates. Carries
    /// enough metadata for Control Event emission.
    Deny {
        entry_id: String,
        entry_version: u64,
        resource_type: String,
        managed: bool,
        mutability: Mutability,
        matched_action: String,
        matched_resource: String,
        reason: DenyReason,
    },
}

/// Why a managed config write was denied. Designed for Control Event
/// payloads: the variant tells operators what *kind* of guard tripped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DenyReason {
    /// The policy evaluator rejected the action/resource pair (either
    /// explicit Deny or DefaultDeny).
    PolicyDenied,
}

impl std::fmt::Display for DenyReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PolicyDenied => write!(f, "managed config required policy permission was denied"),
        }
    }
}

impl ManagedConfigDecision {
    /// Convenience: did this decision permit the write (PassThrough or
    /// Allow)? Callers that just want a boolean gate use this; callers
    /// that need to emit Control Events match on the full variant.
    pub fn permitted(&self) -> bool {
        matches!(self, Self::PassThrough { .. } | Self::Allow { .. })
    }
}

/// Resource-type tag for entries that govern a single config key (e.g.
/// `red.config.audit.enabled`). The gate matches by exact id.
pub const RESOURCE_TYPE_CONFIG_KEY: &str = "config_key";
/// Resource-type tag for entries that govern an entire dotted namespace
/// (e.g. `red.config.audit`). The gate matches any descendant key under
/// the namespace.
pub const RESOURCE_TYPE_CONFIG_NAMESPACE: &str = "config_namespace";

/// Stateless guard wrapping a [`ConfigRegistry`] reference.
pub struct ManagedConfigGate<'a> {
    registry: &'a ConfigRegistry,
}

impl<'a> ManagedConfigGate<'a> {
    pub fn new(registry: &'a ConfigRegistry) -> Self {
        Self { registry }
    }

    /// Evaluate a write to `key` for `actor`. Returns one of the three
    /// [`ManagedConfigDecision`] variants — see the module docs for the
    /// decision rules.
    pub fn check_write(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        key: &str,
    ) -> ManagedConfigDecision {
        let Some(entry) = self.lookup_governing_entry(key).filter(|e| e.managed) else {
            return ManagedConfigDecision::PassThrough {
                key: key.to_string(),
            };
        };

        let (kind, name) = split_required_resource(&entry.required_resource);
        let matched_resource = format!("{kind}:{name}");

        let resource = ResourceRef::new(kind, name);
        if !auth.check_policy_authz(actor, &entry.required_action, &resource, ctx) {
            return ManagedConfigDecision::Deny {
                entry_id: entry.id.clone(),
                entry_version: entry.version,
                resource_type: entry.resource_type.clone(),
                managed: entry.managed,
                mutability: entry.mutability,
                matched_action: entry.required_action.clone(),
                matched_resource,
                reason: DenyReason::PolicyDenied,
            };
        }

        ManagedConfigDecision::Allow {
            entry_id: entry.id.clone(),
            entry_version: entry.version,
            resource_type: entry.resource_type.clone(),
            managed: entry.managed,
            mutability: entry.mutability,
            matched_action: entry.required_action.clone(),
            matched_resource,
            evidence: entry.evidence_requirement,
        }
    }

    /// Evaluate a canonical content key from the physical `red.config`
    /// collection against registry IDs used before content-key normalization.
    /// A deny from any matching managed entry wins; otherwise the first allow
    /// wins and a fully unmatched key passes through.
    pub fn check_red_config_write(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        content_key: &str,
    ) -> ManagedConfigDecision {
        let candidates = [
            content_key.to_string(),
            format!("red.{content_key}"),
            format!("red.config.{content_key}"),
        ];
        let mut allowed = None;
        for candidate in &candidates {
            match self.check_write(auth, actor, ctx, candidate) {
                denied @ ManagedConfigDecision::Deny { .. } => return denied,
                decision @ ManagedConfigDecision::Allow { .. } => {
                    if allowed.is_none() {
                        allowed = Some(decision);
                    }
                }
                ManagedConfigDecision::PassThrough { .. } => {}
            }
        }
        allowed.unwrap_or_else(|| ManagedConfigDecision::PassThrough {
            key: content_key.to_string(),
        })
    }

    /// Most-specific registry entry governing `key`: exact match first,
    /// then dotted-namespace ancestors (`a.b.c` → `a.b` → `a`). Only
    /// entries whose `resource_type` is `config_key` (for exact match)
    /// or `config_namespace` (for ancestor match) qualify; an entry of
    /// any other resource_type is ignored even if its id collides with
    /// the key — those entries describe other governance surfaces
    /// (vault paths, policies, audit) and must not silently gate config
    /// writes.
    fn lookup_governing_entry(&self, key: &str) -> Option<ConfigRegistryEntry> {
        if let Some(e) = self.registry.get_active(key) {
            if e.resource_type == RESOURCE_TYPE_CONFIG_KEY {
                return Some(e);
            }
        }
        let mut cursor = key;
        while let Some(idx) = cursor.rfind('.') {
            cursor = &cursor[..idx];
            if let Some(e) = self.registry.get_active(cursor) {
                if e.resource_type == RESOURCE_TYPE_CONFIG_NAMESPACE {
                    return Some(e);
                }
            }
        }
        None
    }
}

/// Split `"kind:name"` from a registry entry's `required_resource`.
/// Falls back to `("config", whole_string)` when the colon is absent so
/// older entries that just stored a bare config key still produce a
/// well-formed [`ResourceRef`].
fn split_required_resource(s: &str) -> (&str, &str) {
    match s.split_once(':') {
        Some((k, n)) if !k.is_empty() => (k, n),
        _ => ("config", s),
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

        fn gate(&self) -> ManagedConfigGate<'_> {
            ManagedConfigGate::new(&self.reg)
        }
    }

    fn key_draft(id: &str, managed: bool) -> ConfigRegistryDraft {
        ConfigRegistryDraft {
            id: id.to_string(),
            resource_type: RESOURCE_TYPE_CONFIG_KEY.into(),
            schema: "string".into(),
            mutability: Mutability::MutableViaGovernance,
            sensitivity: Sensitivity::Internal,
            managed,
            required_action: "config:write".into(),
            required_resource: format!("config:{id}"),
            evidence_requirement: EvidenceRequirement::Metadata,
        }
    }

    fn namespace_draft(id: &str, managed: bool) -> ConfigRegistryDraft {
        ConfigRegistryDraft {
            id: id.to_string(),
            resource_type: RESOURCE_TYPE_CONFIG_NAMESPACE.into(),
            schema: "namespace".into(),
            mutability: Mutability::MutableViaGovernance,
            sensitivity: Sensitivity::Internal,
            managed,
            required_action: "config:write".into(),
            required_resource: format!("config:{id}.*"),
            evidence_requirement: EvidenceRequirement::Metadata,
        }
    }

    #[test]
    fn registry_entry_can_mark_a_config_key_as_managed() {
        let fx = Fixture::new();
        assert!(
            fx.register(key_draft("red.config.audit.enabled", true))
                .managed
        );
        assert!(!fx.register(key_draft("app.feature_flag", false)).managed);
    }

    #[test]
    fn canonical_content_keys_match_both_legacy_registry_prefixes() {
        for (registry_id, content_key) in [
            ("red.ai", "ai.default.provider"),
            ("red.config.audit", "audit.enabled"),
        ] {
            let fx = Fixture::new();
            fx.store.create_user("alice", "p", Role::Read).unwrap();
            let alice = UserId::platform("alice");
            fx.register(namespace_draft(registry_id, true));
            let ctx = platform_ctx(false, 1_700_000_000_001);
            let decision = fx
                .gate()
                .check_red_config_write(&fx.store, &alice, &ctx, content_key);
            assert!(
                matches!(decision, ManagedConfigDecision::Deny { ref entry_id, .. } if entry_id == registry_id),
                "canonical key {content_key} bypassed managed registry {registry_id}: {decision:?}"
            );
        }
    }

    #[test]
    fn ordinary_allow_all_user_is_allowed_on_managed_key() {
        let fx = Fixture::new();
        fx.store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        fx.attach(&alice, policy("p-allow-cfg", "allow", "config:*", "*"));
        fx.register(key_draft("red.config.audit.enabled", true));
        let decision = fx.gate().check_write(
            &fx.store,
            &alice,
            &platform_ctx(true, 1_700_000_000_001),
            "red.config.audit.enabled",
        );
        assert!(
            matches!(decision, ManagedConfigDecision::Allow { .. }),
            "got {decision:?}"
        );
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
                "p-cfg-write",
                "allow",
                "config:write",
                "config:red.config.audit.*",
            ),
        );
        fx.register(key_draft("red.config.audit.enabled", true));
        let decision = fx.gate().check_write(
            &fx.store,
            &ops,
            &platform_ctx(true, 1_700_000_000_002),
            "red.config.audit.enabled",
        );
        assert!(
            matches!(decision, ManagedConfigDecision::Allow { .. }),
            "got {decision:?}"
        );
        assert!(decision.permitted());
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
        fx.register(key_draft("red.config.audit.enabled", true));
        let decision = fx.gate().check_write(
            &fx.store,
            &ops,
            &platform_ctx(false, 1_700_000_000_003),
            "red.config.audit.enabled",
        );
        assert!(
            matches!(
                decision,
                ManagedConfigDecision::Deny {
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
        fx.attach(&ops, policy("p-allow", "allow", "config:*", "*"));
        fx.attach(
            &ops,
            policy(
                "p-deny",
                "deny",
                "config:write",
                "config:red.config.audit.*",
            ),
        );
        fx.register(key_draft("red.config.audit.enabled", true));
        let decision = fx.gate().check_write(
            &fx.store,
            &ops,
            &platform_ctx(true, 1_700_000_000_004),
            "red.config.audit.enabled",
        );
        assert!(
            matches!(
                decision,
                ManagedConfigDecision::Deny {
                    reason: DenyReason::PolicyDenied,
                    ..
                }
            ),
            "got {decision:?}"
        );
    }

    #[test]
    fn deny_carries_resource_and_reason_for_control_event() {
        let fx = Fixture::new();
        fx.store.create_user("alice", "p", Role::Admin).unwrap();
        let alice = UserId::platform("alice");
        let mut draft = key_draft("red.config.backup.retention_days", true);
        draft.evidence_requirement = EvidenceRequirement::Full;
        fx.register(draft);
        let decision = fx.gate().check_write(
            &fx.store,
            &alice,
            &platform_ctx(true, 1_700_000_000_005),
            "red.config.backup.retention_days",
        );
        match decision {
            ManagedConfigDecision::Deny {
                entry_id,
                entry_version,
                matched_action,
                matched_resource,
                reason,
                ..
            } => {
                assert_eq!(entry_id, "red.config.backup.retention_days");
                assert_eq!(entry_version, 1);
                assert_eq!(matched_action, "config:write");
                assert_eq!(matched_resource, "config:red.config.backup.retention_days");
                let rendered = reason.to_string();
                assert!(
                    rendered.contains("policy permission"),
                    "reason should be Control-Event-renderable: {rendered}"
                );
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[test]
    fn non_managed_application_config_passes_through() {
        let fx = Fixture::new();
        let d = fx.gate().check_write(
            &fx.store,
            &UserId::platform("alice"),
            &EvalContext::default(),
            "app.feature_flag",
        );
        assert!(matches!(d, ManagedConfigDecision::PassThrough { .. }) && d.permitted());
    }

    #[test]
    fn unmanaged_registry_entry_also_passes_through() {
        let fx = Fixture::new();
        fx.register(key_draft("app.feature_flag", false));
        let d = fx.gate().check_write(
            &fx.store,
            &UserId::platform("alice"),
            &EvalContext::default(),
            "app.feature_flag",
        );
        assert!(matches!(d, ManagedConfigDecision::PassThrough { .. }));
    }

    #[test]
    fn namespace_entry_governs_descendant_keys() {
        let fx = Fixture::new();
        fx.register(namespace_draft("red.config.audit", true));
        let alice = UserId::platform("alice");
        let ctx = EvalContext {
            principal_is_platform_scoped: true,
            ..EvalContext::default()
        };
        for key in [
            "red.config.audit.enabled",
            "red.config.audit.sink.kafka.brokers",
        ] {
            match fx.gate().check_write(&fx.store, &alice, &ctx, key) {
                ManagedConfigDecision::Deny {
                    entry_id,
                    matched_resource,
                    ..
                } => {
                    assert_eq!(entry_id, "red.config.audit");
                    assert_eq!(matched_resource, "config:red.config.audit.*");
                }
                other => panic!("expected Deny for {key}, got {other:?}"),
            }
        }
        let d = fx
            .gate()
            .check_write(&fx.store, &alice, &ctx, "red.config.storage.tier");
        assert!(
            matches!(d, ManagedConfigDecision::PassThrough { .. }),
            "got {d:?}"
        );
    }

    #[test]
    fn exact_key_entry_wins_over_namespace_entry() {
        let fx = Fixture::new();
        fx.register(namespace_draft("red.config.audit", false));
        fx.register(key_draft("red.config.audit.enabled", true));
        let alice = UserId::platform("alice");
        let ctx = EvalContext {
            principal_is_platform_scoped: true,
            ..EvalContext::default()
        };
        let d = fx
            .gate()
            .check_write(&fx.store, &alice, &ctx, "red.config.audit.enabled");
        assert!(matches!(d, ManagedConfigDecision::Deny { .. }), "got {d:?}");
        let d = fx
            .gate()
            .check_write(&fx.store, &alice, &ctx, "red.config.audit.sink");
        assert!(
            matches!(d, ManagedConfigDecision::PassThrough { .. }),
            "got {d:?}"
        );
    }

    #[test]
    fn entry_with_unrelated_resource_type_does_not_gate_config_writes() {
        let fx = Fixture::new();
        let mut d = key_draft("red.config.audit.enabled", true);
        d.resource_type = "vault_path".into();
        fx.register(d);
        let dec = fx.gate().check_write(
            &fx.store,
            &UserId::platform("alice"),
            &EvalContext::default(),
            "red.config.audit.enabled",
        );
        assert!(
            matches!(dec, ManagedConfigDecision::PassThrough { .. }),
            "got {dec:?}"
        );
    }

    #[test]
    fn split_required_resource_handles_bare_string() {
        assert_eq!(
            split_required_resource("config:red.config.audit.enabled"),
            ("config", "red.config.audit.enabled")
        );
        assert_eq!(
            split_required_resource("red.config.audit.enabled"),
            ("config", "red.config.audit.enabled")
        );
        assert_eq!(
            split_required_resource(":only-name"),
            ("config", ":only-name")
        );
    }
}
