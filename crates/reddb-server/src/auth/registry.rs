//! `red.registry` — governance metadata surface for RedDB-owned resources.
//!
//! Tracer slice for #648. The registry governs metadata about config
//! resources (type/schema, mutability, sensitivity, managed status,
//! required action/resource, evidence requirement). Values themselves
//! live in their native stores — `red.config`, `red.vault`, the policy
//! store; the registry only describes how those values are validated
//! and authorized.
//!
//! Invariants:
//!
//! * The active surface returns the current version for any registered
//!   resource.
//! * History records every superseded version with actor, time, and a
//!   change reason.
//! * Entries are mutated only through this module's governance API
//!   ([`ConfigRegistry::register`] / [`ConfigRegistry::supersede`]),
//!   which calls into [`AuthStore::check_policy_authz`]. There is no
//!   SQL surface — ordinary DML cannot reach these entries by
//!   construction.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::RwLock;

use super::policies::{EvalContext, ResourceRef};
use super::store::AuthStore;
use super::UserId;
use crate::runtime::control_events::{
    ControlEvent, ControlEventConfig, ControlEventCtx, ControlEventLedger, EventKind, Outcome,
    Sensitivity as ControlSensitivity,
};

/// How a config resource may be changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutability {
    /// Fixed at registration — supersede is rejected.
    Immutable,
    /// Mutable only via governance commands (registry API), never via DML.
    MutableViaGovernance,
}

/// Data classification of the underlying value the entry governs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sensitivity {
    Public,
    Internal,
    Confidential,
    Secret,
}

/// Evidence the Control Event Ledger must capture for mutations of the
/// underlying resource. Metadata-only is the default; `Full` includes
/// the previous and next normalized value fingerprints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceRequirement {
    None,
    Metadata,
    Full,
}

/// A single registry entry — the governance metadata for one config
/// resource (a config key, a vault path, a policy id, an audit surface).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRegistryEntry {
    /// Canonical resource id (e.g. `"red.config.audit.enabled"`).
    pub id: String,
    /// Monotonically increasing version. Starts at 1 on register; each
    /// `supersede` increments by one.
    pub version: u64,
    /// Logical type of the resource — e.g. `"config_key"`, `"vault_path"`,
    /// `"policy"`, `"audit_surface"`.
    pub resource_type: String,
    /// Schema / value-shape description (free-form for the tracer; a
    /// future slice can promote this to a structured schema id).
    pub schema: String,
    pub mutability: Mutability,
    pub sensitivity: Sensitivity,
    /// `true` for operator-owned guardrail entries (managed-policy /
    /// managed-config namespace style). `false` for ordinary entries.
    pub managed: bool,
    /// Policy action a caller must satisfy to mutate the underlying
    /// resource (not the registry entry itself).
    pub required_action: String,
    /// Policy resource the action applies to.
    pub required_resource: String,
    pub evidence_requirement: EvidenceRequirement,
    /// Display form of the principal who last wrote this entry.
    pub updated_by: String,
    /// Unix ms when this version became active.
    pub updated_at_ms: u128,
}

/// One row of registry history — a superseded version plus the
/// who/when/why metadata for the change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRegistryHistoryRecord {
    pub entry: ConfigRegistryEntry,
    /// Unix ms when the entry was superseded (i.e. when the *next*
    /// version became active).
    pub superseded_at_ms: u128,
    /// Display form of the principal that wrote the superseding entry.
    pub superseded_by: String,
    pub change_reason: String,
}

/// Errors surfaced by the registry's governance API.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RegistryError {
    /// Caller failed the policy-first authorization check.
    #[error("registry mutation denied by policy: action={action} resource={resource}")]
    Unauthorized { action: String, resource: String },
    /// Lookup target does not exist.
    #[error("registry entry not found: {0}")]
    NotFound(String),
    /// Tried to supersede an `Immutable` entry.
    #[error("registry entry is immutable: {0}")]
    Immutable(String),
    /// Tried to register an id that already has an active entry.
    #[error("registry entry already exists: {0}")]
    AlreadyRegistered(String),
    /// The registry mutation succeeded locally, but compliance mode
    /// required durable control-event evidence and the ledger rejected it.
    #[error("{0}")]
    ControlEvent(String),
}

/// Draft used when calling [`ConfigRegistry::register`] or
/// [`ConfigRegistry::supersede`]. The registry stamps `version`,
/// `updated_by`, and `updated_at_ms` itself so callers can't forge them.
#[derive(Debug, Clone)]
pub struct ConfigRegistryDraft {
    pub id: String,
    pub resource_type: String,
    pub schema: String,
    pub mutability: Mutability,
    pub sensitivity: Sensitivity,
    pub managed: bool,
    pub required_action: String,
    pub required_resource: String,
    pub evidence_requirement: EvidenceRequirement,
}

/// Control-event dependencies for audited registry mutations.
pub struct ConfigRegistryControl<'a> {
    pub ctx: &'a ControlEventCtx<'a>,
    pub ledger: &'a dyn ControlEventLedger,
    pub config: ControlEventConfig,
}

/// In-process registry. Accessed only through governance methods; never
/// exposed as a SQL collection or wire surface.
#[derive(Default)]
pub struct ConfigRegistry {
    active: RwLock<HashMap<String, ConfigRegistryEntry>>,
    history: RwLock<HashMap<String, Vec<ConfigRegistryHistoryRecord>>>,
}

/// Policy action for creating a new registry entry.
pub const ACTION_REGISTER: &str = "red.registry:register";
/// Policy action for superseding (mutating) an existing registry entry.
pub const ACTION_SUPERSEDE: &str = "red.registry:supersede";
/// Resource kind used when building the [`ResourceRef`] for the
/// authorization check.
pub const RESOURCE_KIND: &str = "registry";

fn rw_write<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}

impl ConfigRegistryEntry {
    fn from_draft(draft: ConfigRegistryDraft, version: u64, actor: &UserId, now_ms: u128) -> Self {
        Self {
            id: draft.id,
            version,
            resource_type: draft.resource_type,
            schema: draft.schema,
            mutability: draft.mutability,
            sensitivity: draft.sensitivity,
            managed: draft.managed,
            required_action: draft.required_action,
            required_resource: draft.required_resource,
            evidence_requirement: draft.evidence_requirement,
            updated_by: actor.to_string(),
            updated_at_ms: now_ms,
        }
    }
}

impl ConfigRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn check_authz(
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        action: &'static str,
        id: &str,
    ) -> Result<(), RegistryError> {
        let resource = ResourceRef::new(RESOURCE_KIND, id.to_string());
        if !auth.check_policy_authz(actor, action, &resource, ctx) {
            return Err(RegistryError::Unauthorized {
                action: action.to_string(),
                resource: format!("{RESOURCE_KIND}:{id}"),
            });
        }
        Ok(())
    }

    /// Register a new entry. Returns `AlreadyRegistered` if an active
    /// version already exists; use [`Self::supersede`] in that case.
    ///
    /// Authorization: `auth.check_policy_authz(actor, "red.registry:register",
    /// registry:<id>, ctx)` must return `true`.
    pub fn register(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        draft: ConfigRegistryDraft,
        now_ms: u128,
    ) -> Result<ConfigRegistryEntry, RegistryError> {
        Self::check_authz(auth, actor, ctx, ACTION_REGISTER, &draft.id)?;
        let mut active = rw_write(&self.active);
        if active.contains_key(&draft.id) {
            return Err(RegistryError::AlreadyRegistered(draft.id));
        }
        let entry = ConfigRegistryEntry::from_draft(draft, 1, actor, now_ms);
        active.insert(entry.id.clone(), entry.clone());
        Ok(entry)
    }

    pub fn register_with_control_events(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        draft: ConfigRegistryDraft,
        now_ms: u128,
        control: &ConfigRegistryControl<'_>,
    ) -> Result<ConfigRegistryEntry, RegistryError> {
        let id = draft.id.clone();
        let draft_for_event = draft.clone();
        let result = self.register(auth, actor, ctx, draft, now_ms);
        self.finish_controlled(
            control,
            ACTION_REGISTER,
            &id,
            &draft_for_event,
            result,
            || {
                self.rollback_register(&id);
            },
        )
    }

    /// Supersede the active entry for `id`. The previous version is
    /// pushed into history with `superseded_at_ms == now_ms` and the
    /// caller-supplied `change_reason`. Rejected if the active entry is
    /// `Immutable`.
    ///
    /// Authorization: `auth.check_policy_authz(actor, "red.registry:supersede",
    /// registry:<id>, ctx)` must return `true`.
    pub fn supersede(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        draft: ConfigRegistryDraft,
        change_reason: impl Into<String>,
        now_ms: u128,
    ) -> Result<ConfigRegistryEntry, RegistryError> {
        Self::check_authz(auth, actor, ctx, ACTION_SUPERSEDE, &draft.id)?;
        let mut active = rw_write(&self.active);
        let prev = active
            .get(&draft.id)
            .cloned()
            .ok_or_else(|| RegistryError::NotFound(draft.id.clone()))?;
        if prev.mutability == Mutability::Immutable {
            return Err(RegistryError::Immutable(draft.id));
        }

        let next = ConfigRegistryEntry::from_draft(draft, prev.version + 1, actor, now_ms);
        active.insert(next.id.clone(), next.clone());
        let record = ConfigRegistryHistoryRecord {
            entry: prev,
            superseded_at_ms: now_ms,
            superseded_by: actor.to_string(),
            change_reason: change_reason.into(),
        };
        rw_write(&self.history)
            .entry(next.id.clone())
            .or_default()
            .push(record);
        Ok(next)
    }

    pub fn supersede_with_control_events(
        &self,
        auth: &AuthStore,
        actor: &UserId,
        ctx: &EvalContext,
        draft: ConfigRegistryDraft,
        change_reason: impl Into<String>,
        now_ms: u128,
        control: &ConfigRegistryControl<'_>,
    ) -> Result<ConfigRegistryEntry, RegistryError> {
        let id = draft.id.clone();
        let draft_for_event = draft.clone();
        let previous = self.get_active(&id);
        let history_len = self.history(&id).len();
        let result = self.supersede(auth, actor, ctx, draft, change_reason, now_ms);
        self.finish_controlled(
            control,
            ACTION_SUPERSEDE,
            &id,
            &draft_for_event,
            result,
            || {
                if let Some(previous) = previous {
                    self.rollback_supersede(previous, history_len);
                }
            },
        )
    }

    fn finish_controlled(
        &self,
        control: &ConfigRegistryControl<'_>,
        action: &'static str,
        id: &str,
        draft: &ConfigRegistryDraft,
        result: Result<ConfigRegistryEntry, RegistryError>,
        rollback: impl FnOnce(),
    ) -> Result<ConfigRegistryEntry, RegistryError> {
        match result {
            Ok(entry) => {
                let fields = registry_fields(
                    &entry.id,
                    &entry.resource_type,
                    entry.managed,
                    entry.mutability,
                    entry.schema.as_bytes(),
                    Some(entry.version),
                );
                match emit_registry_event(
                    control,
                    Outcome::Allowed,
                    action,
                    &entry.id,
                    None,
                    fields,
                ) {
                    Ok(()) => Ok(entry),
                    Err(err) => {
                        rollback();
                        Err(err)
                    }
                }
            }
            Err(err) => {
                let outcome = if matches!(err, RegistryError::Unauthorized { .. }) {
                    Outcome::Denied
                } else {
                    Outcome::Error
                };
                let fields = registry_fields(
                    &draft.id,
                    &draft.resource_type,
                    draft.managed,
                    draft.mutability,
                    draft.schema.as_bytes(),
                    None,
                );
                let _ = emit_registry_event(
                    control,
                    outcome,
                    action,
                    id,
                    Some(err.to_string()),
                    fields,
                );
                Err(err)
            }
        }
    }

    /// Active surface — current version for `id`, or `None`.
    pub fn get_active(&self, id: &str) -> Option<ConfigRegistryEntry> {
        self.active.read().ok().and_then(|m| m.get(id).cloned())
    }

    /// All currently-active entries (id-sorted for deterministic output).
    pub fn list_active(&self) -> Vec<ConfigRegistryEntry> {
        let Ok(map) = self.active.read() else {
            return Vec::new();
        };
        let mut out: Vec<ConfigRegistryEntry> = map.values().cloned().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// History for `id`, oldest first. Empty when the id never had a
    /// supersede (or never existed).
    pub fn history(&self, id: &str) -> Vec<ConfigRegistryHistoryRecord> {
        self.history
            .read()
            .ok()
            .and_then(|m| m.get(id).cloned())
            .unwrap_or_default()
    }

    /// Restore an active entry that was already accepted through a trusted
    /// bootstrap path and persisted in internal config state. This is not a
    /// governance mutation; it only rehydrates the process-local registry
    /// after `system.bootstrap.completed` makes the manifest file optional.
    pub(crate) fn restore_bootstrap_entry(
        &self,
        entry: ConfigRegistryEntry,
    ) -> Result<(), RegistryError> {
        let mut active = rw_write(&self.active);
        if let Some(existing) = active.get(&entry.id) {
            return if existing == &entry {
                Ok(())
            } else {
                Err(RegistryError::AlreadyRegistered(entry.id))
            };
        }
        active.insert(entry.id.clone(), entry);
        Ok(())
    }

    fn rollback_register(&self, id: &str) {
        rw_write(&self.active).remove(id);
    }

    fn rollback_supersede(&self, previous: ConfigRegistryEntry, history_len: usize) {
        let id = previous.id.clone();
        rw_write(&self.active).insert(id.clone(), previous);
        if let Some(records) = rw_write(&self.history).get_mut(&id) {
            records.truncate(history_len);
        }
    }
}

fn emit_registry_event(
    control: &ConfigRegistryControl<'_>,
    outcome: Outcome,
    action: &'static str,
    id: &str,
    reason: Option<String>,
    fields: HashMap<String, ControlSensitivity>,
) -> Result<(), RegistryError> {
    let event = ControlEvent {
        kind: EventKind::ConfigWrite,
        outcome,
        action: Cow::Borrowed(action),
        resource: Some(format!("{RESOURCE_KIND}:{id}")),
        reason,
        matched_policy_id: None,
        fields,
    };
    match control.ledger.emit(control.ctx, event) {
        Ok(_) => Ok(()),
        Err(err) if control.config.require_persistence() => {
            Err(RegistryError::ControlEvent(err.to_string()))
        }
        Err(_) => Ok(()),
    }
}

fn registry_fields(
    id: &str,
    resource_type: &str,
    managed: bool,
    mutability: Mutability,
    payload: &[u8],
    version: Option<u64>,
) -> HashMap<String, ControlSensitivity> {
    let mutability_str = match mutability {
        Mutability::Immutable => "immutable",
        Mutability::MutableViaGovernance => "mutable_via_governance",
    };
    let payload_val = if matches!(resource_type, "audit_surface") {
        ControlSensitivity::raw(String::from_utf8_lossy(payload).into_owned())
    } else {
        ControlSensitivity::hashed(payload)
    };
    let mut fields = HashMap::from([
        ("id".to_string(), ControlSensitivity::raw(id)),
        (
            "resource_type".to_string(),
            ControlSensitivity::raw(resource_type),
        ),
        (
            "managed".to_string(),
            ControlSensitivity::raw(managed.to_string()),
        ),
        (
            "mutability".to_string(),
            ControlSensitivity::raw(mutability_str),
        ),
        ("payload".to_string(), payload_val),
    ]);
    if let Some(v) = version {
        fields.insert(
            "version".to_string(),
            ControlSensitivity::raw(v.to_string()),
        );
    }
    fields
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, Role};

    struct Fixture {
        store: std::sync::Arc<AuthStore>,
        uid: UserId,
        reg: ConfigRegistry,
    }

    impl Fixture {
        fn allowed() -> Self {
            let store = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
            store.create_user("ops", "p", Role::Admin).unwrap();
            let uid = UserId::platform("ops");
            let f = Self {
                store,
                uid,
                reg: ConfigRegistry::new(),
            };
            f.attach_registry_policy("p-allow", "allow");
            f
        }

        fn attach_registry_policy(&self, id: &str, effect: &str) {
            let json = format!(
                r#"{{"id":"{id}","version":1,"statements":[{{"effect":"{effect}","actions":["red.registry:*"],"resources":["registry:*"]}}]}}"#
            );
            self.store
                .put_policy(Policy::from_json_str(&json).unwrap())
                .unwrap();
            self.store
                .attach_policy(PrincipalRef::User(self.uid.clone()), id)
                .unwrap();
        }
    }

    fn ctx() -> EvalContext {
        EvalContext {
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
            ..Default::default()
        }
    }

    fn sample_draft(id: &str) -> ConfigRegistryDraft {
        ConfigRegistryDraft {
            id: id.to_string(),
            resource_type: "config_key".into(),
            schema: "string".into(),
            mutability: Mutability::MutableViaGovernance,
            sensitivity: Sensitivity::Internal,
            managed: true,
            required_action: "config:write".into(),
            required_resource: format!("config:{id}"),
            evidence_requirement: EvidenceRequirement::Metadata,
        }
    }

    #[test]
    fn register_then_get_active_returns_v1() {
        let f = Fixture::allowed();
        let entry = f
            .reg
            .register(
                &f.store,
                &f.uid,
                &ctx(),
                sample_draft("red.config.audit.enabled"),
                1_000,
            )
            .expect("register");
        assert_eq!(entry.version, 1);
        assert_eq!(f.reg.get_active("red.config.audit.enabled").unwrap(), entry);
        assert!(f.reg.history("red.config.audit.enabled").is_empty());
    }

    #[test]
    fn supersede_promotes_v2_and_records_history() {
        let f = Fixture::allowed();
        let v1 = f
            .reg
            .register(&f.store, &f.uid, &ctx(), sample_draft("k"), 1_000)
            .unwrap();
        let mut next = sample_draft("k");
        next.schema = "string-v2".into();
        let v2 = f
            .reg
            .supersede(&f.store, &f.uid, &ctx(), next, "tightened schema", 2_000)
            .unwrap();
        assert_eq!(v2.version, 2);
        assert_eq!(f.reg.get_active("k").unwrap(), v2);

        let hist = f.reg.history("k");
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].entry, v1);
        assert_eq!(hist[0].superseded_at_ms, 2_000);
        assert_eq!(hist[0].superseded_by, f.uid.to_string());
        assert_eq!(hist[0].change_reason, "tightened schema");
    }

    #[test]
    fn explicit_deny_blocks_mutation_even_for_admin() {
        let f = Fixture::allowed();
        f.attach_registry_policy("p-deny", "deny");
        let err = f
            .reg
            .register(&f.store, &f.uid, &ctx(), sample_draft("k"), 1_000)
            .unwrap_err();
        assert!(
            matches!(err, RegistryError::Unauthorized { .. }),
            "got {err:?}"
        );
        assert!(f.reg.get_active("k").is_none());
    }

    #[test]
    fn ordinary_user_without_registry_policy_is_denied() {
        // Non-admin principal, no policy granting `red.registry:*` → policy-first DefaultDeny rejects the mutation.
        let store = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
        store.create_user("alice", "p", Role::Write).unwrap();
        let uid = UserId::platform("alice");
        // Insert any policy so IAM is the authoritative path.
        store
            .put_policy(
                Policy::from_json_str(
                    r#"{"id":"p-unrelated","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:public.x"]}]}"#,
                )
                .unwrap(),
            )
            .unwrap();
        let c = EvalContext {
            principal_is_admin_role: false,
            ..ctx()
        };
        let err = ConfigRegistry::new()
            .register(&store, &uid, &c, sample_draft("k"), 1_000)
            .unwrap_err();
        assert!(
            matches!(err, RegistryError::Unauthorized { .. }),
            "got {err:?}"
        );
    }

    #[test]
    fn immutable_entries_reject_supersede() {
        let f = Fixture::allowed();
        let mut draft = sample_draft("k");
        draft.mutability = Mutability::Immutable;
        f.reg
            .register(&f.store, &f.uid, &ctx(), draft, 1_000)
            .unwrap();

        let err = f
            .reg
            .supersede(
                &f.store,
                &f.uid,
                &ctx(),
                sample_draft("k"),
                "should fail",
                2_000,
            )
            .unwrap_err();
        assert!(matches!(err, RegistryError::Immutable(_)), "got {err:?}");
        assert_eq!(f.reg.get_active("k").unwrap().version, 1);
        assert!(f.reg.history("k").is_empty());
    }

    #[test]
    fn register_twice_is_already_registered() {
        let f = Fixture::allowed();
        f.reg
            .register(&f.store, &f.uid, &ctx(), sample_draft("k"), 1_000)
            .unwrap();
        let err = f
            .reg
            .register(&f.store, &f.uid, &ctx(), sample_draft("k"), 1_500)
            .unwrap_err();
        assert!(
            matches!(err, RegistryError::AlreadyRegistered(_)),
            "got {err:?}"
        );
    }
}
