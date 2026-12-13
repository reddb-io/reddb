//! First-boot bootstrap manifest support.
//!
//! The manifest is applied only before `system.bootstrap.completed` is
//! persisted by the server bootstrap path. It is intentionally a thin
//! translation layer over existing public surfaces: `AuthStore` for users
//! and IAM policies, `ConfigRegistry` for managed guardrails, and
//! `red.config` rows for config values.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use crate::auth::policies::{evaluate, Decision, EvalContext, Policy, ResourceRef};
use crate::auth::registry::{
    ConfigRegistry, ConfigRegistryDraft, ConfigRegistryEntry, EvidenceRequirement, Mutability,
    Sensitivity, ACTION_REGISTER, RESOURCE_KIND,
};
use crate::auth::store::{AuthStore, PrincipalRef};
use crate::auth::{Role, User, UserId};
use crate::presentation::json_obj;
use crate::runtime::RedDBRuntime;
use crate::serde_json::{Map as JsonMap, Value as JsonValue};
use crate::service_cli::BootstrapConfig;
use crate::storage::unified::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_types::Value;

pub const MANIFEST_ENV: &str = "REDDB_BOOTSTRAP_MANIFEST";
const REGISTRY_STATE_KEY: &str = "system.bootstrap.manifest.registry_entries";

pub fn apply_manifest_file(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    registry: &Arc<ConfigRegistry>,
    path: &Path,
) -> Result<String, String> {
    let raw = read_manifest_file(path)?;
    BootstrapManifest::parse(&raw)?.apply(runtime, auth_store, registry)
}

pub(crate) fn bootstrap_config_from_manifest_file(
    path: &Path,
) -> Result<Option<BootstrapConfig>, String> {
    bootstrap_config_from_manifest_json(&read_manifest_file(path)?)
}

fn read_manifest_file(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path)
        .map_err(|err| format!("read {MANIFEST_ENV} {}: {err}", path.display()))
}

pub fn rehydrate_manifest_registry(
    runtime: &RedDBRuntime,
    registry: &Arc<ConfigRegistry>,
) -> Result<(), String> {
    let Some(value) = runtime
        .db()
        .store()
        .try_get_config(REGISTRY_STATE_KEY)
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    let json = match value {
        Value::Json(bytes) => crate::serde_json::from_slice::<JsonValue>(&bytes)
            .map_err(|err| format!("parse persisted bootstrap registry: {err}"))?,
        Value::Text(s) => crate::serde_json::from_str::<JsonValue>(s.as_ref())
            .map_err(|err| format!("parse persisted bootstrap registry: {err}"))?,
        other => {
            return Err(format!(
                "persisted bootstrap registry must be JSON, got {other:?}"
            ));
        }
    };
    let entries = json
        .as_array()
        .ok_or_else(|| "persisted bootstrap registry must be an array".to_string())?;
    for (idx, value) in entries.iter().enumerate() {
        let entry = registry_entry_from_json(value, idx)?;
        registry
            .restore_bootstrap_entry(entry)
            .map_err(|err| format!("restore bootstrap registry entry {idx}: {err}"))?;
    }
    Ok(())
}

fn parse_manifest_root(raw: &str) -> Result<JsonMap<String, JsonValue>, String> {
    let root: JsonValue =
        crate::serde_json::from_str(raw).map_err(|err| format!("parse manifest JSON: {err}"))?;
    match root {
        JsonValue::Object(obj) => Ok(obj),
        _ => Err("bootstrap manifest must be a JSON object".to_string()),
    }
}

fn bootstrap_config_from_manifest_json(raw: &str) -> Result<Option<BootstrapConfig>, String> {
    let obj = parse_manifest_root(raw)?;
    let intent = obj
        .get("bootstrap")
        .and_then(JsonValue::as_object)
        .unwrap_or(&obj);

    let has_intent = [
        "preset",
        "bootstrap_preset",
        "admin",
        "bootstrap_admin",
        "cloud_head_admin",
        "customer_admin",
    ]
    .iter()
    .any(|key| intent.contains_key(*key));
    if !has_intent {
        return Ok(None);
    }

    let admin = parse_bootstrap_principal(intent, "admin", "bootstrap_admin")?;
    let cloud_head = parse_bootstrap_principal(intent, "cloud_head_admin", "cloud_head_admin")?;
    let customer = parse_bootstrap_principal(intent, "customer_admin", "customer_admin")?;

    Ok(Some(BootstrapConfig {
        preset: optional_string(intent, "preset")
            .or_else(|| optional_string(intent, "bootstrap_preset")),
        manifest: None,
        admin_username: admin.as_ref().map(|p| p.username.clone()),
        admin_password: admin.map(|p| p.password),
        cloud_head_admin: cloud_head.as_ref().map(|p| p.username.clone()),
        cloud_head_admin_password: cloud_head.map(|p| p.password),
        customer_admin: customer.as_ref().map(|p| p.username.clone()),
        customer_admin_password: customer.map(|p| p.password),
        ..BootstrapConfig::default()
    }))
}

struct BootstrapPrincipal {
    username: String,
    password: String,
}

fn parse_bootstrap_principal(
    obj: &JsonMap<String, JsonValue>,
    field: &str,
    alias: &str,
) -> Result<Option<BootstrapPrincipal>, String> {
    let Some(value) = obj.get(field).or_else(|| obj.get(alias)) else {
        return Ok(None);
    };
    let principal = value
        .as_object()
        .ok_or_else(|| format!("bootstrap manifest `{field}` must be an object"))?;
    if principal.contains_key("password") || principal.contains_key("secret") {
        return Err(format!(
            "bootstrap manifest `{field}` must use password_file, not inline plaintext"
        ));
    }
    let username = optional_string(principal, "username")
        .or_else(|| optional_string(principal, "name"))
        .ok_or_else(|| format!("bootstrap manifest `{field}` requires username"))?;
    let password_file = optional_string(principal, "password_file")
        .or_else(|| optional_string(principal, "password_path"))
        .ok_or_else(|| format!("bootstrap manifest `{field}` requires password_file"))?;
    let password = read_secret_file(&password_file, field)?;
    Ok(Some(BootstrapPrincipal { username, password }))
}

fn read_secret_file(path: &str, field: &str) -> Result<String, String> {
    let trimmed_path = path.trim();
    if trimmed_path.is_empty() {
        return Err(format!(
            "bootstrap manifest `{field}` password_file is empty"
        ));
    }
    let value = std::fs::read_to_string(trimmed_path)
        .map_err(|err| format!("read bootstrap manifest `{field}` password_file: {err}"))?
        .trim_end_matches(['\n', '\r'])
        .to_string();
    if value.is_empty() {
        return Err(format!(
            "bootstrap manifest `{field}` password_file produced an empty secret"
        ));
    }
    Ok(value)
}

struct BootstrapManifest {
    users: Vec<ManifestUser>,
    policies: Vec<Policy>,
    managed_policies: Vec<ManagedPolicy>,
    attachments: Vec<PolicyAttachment>,
    registry_entries: Vec<ManifestRegistryEntry>,
    managed_config_namespaces: Vec<ManifestRegistryEntry>,
    config: Vec<ManifestConfig>,
    actor: String,
}

struct ManifestUser {
    username: String,
    password: String,
    role: Role,
    tenant: Option<String>,
}

struct ManagedPolicy {
    policy: Policy,
    required_resource: String,
    evidence: EvidenceRequirement,
}

struct PolicyAttachment {
    user: Option<String>,
    group: Option<String>,
    policy: String,
}

struct ManifestRegistryEntry {
    id: String,
    resource_type: String,
    schema: String,
    mutability: Mutability,
    sensitivity: Sensitivity,
    managed: bool,
    required_action: String,
    required_resource: String,
    evidence: EvidenceRequirement,
}

struct ManifestConfig {
    key: String,
    value: Value,
}

impl BootstrapManifest {
    fn parse(raw: &str) -> Result<Self, String> {
        let obj = parse_manifest_root(raw)?;
        let users = parse_users(array_field(&obj, "users")?)?;
        let policies = parse_policies(array_field(&obj, "policies")?, "policies")?;
        let managed_policies = parse_managed_policies(array_field(&obj, "managed_policies")?)?;
        let attachments = parse_attachments(array_field(&obj, "attachments")?)?;
        let mut registry_values = Vec::new();
        registry_values.extend_from_slice(array_field(&obj, "registry_entries")?);
        registry_values.extend_from_slice(array_field(&obj, "registry")?);
        let registry_entries = parse_registry_entries(&registry_values)?;
        let managed_config_namespaces =
            parse_managed_config_namespaces(array_field(&obj, "managed_config_namespaces")?)?;
        let config = parse_config(array_field(&obj, "config")?)?;
        let actor = optional_string(&obj, "actor")
            .or_else(|| users.first().map(|u| u.username.clone()))
            .ok_or_else(|| "bootstrap manifest requires actor or at least one user".to_string())?;

        let mut user_ids = HashSet::new();
        for user in &users {
            if !user_ids.insert(UserId::from_parts(user.tenant.as_deref(), &user.username)) {
                return Err(format!("duplicate manifest user `{}`", user.username));
            }
        }
        let mut policy_ids = HashSet::new();
        for policy in policies
            .iter()
            .chain(managed_policies.iter().map(|p| &p.policy))
        {
            if !policy_ids.insert(policy.id.clone()) {
                return Err(format!("duplicate manifest policy `{}`", policy.id));
            }
        }
        for attachment in &attachments {
            if !policy_ids.contains(&attachment.policy) {
                return Err(format!(
                    "policy attachment references unknown manifest policy `{}`",
                    attachment.policy
                ));
            }
            if let Some(user) = attachment.user.as_ref() {
                if !user_ids.contains(&UserId::platform(user)) {
                    return Err(format!(
                        "policy attachment references unknown manifest user `{user}`"
                    ));
                }
            }
            if attachment.user.is_none() && attachment.group.is_none() {
                return Err("policy attachment requires user or group".to_string());
            }
        }

        validate_registry_authorization_plan(
            &users,
            &policies,
            &managed_policies,
            &attachments,
            &registry_entries,
            &managed_config_namespaces,
            &actor,
        )?;

        Ok(Self {
            users,
            policies,
            managed_policies,
            attachments,
            registry_entries,
            managed_config_namespaces,
            config,
            actor,
        })
    }

    fn apply(
        &self,
        runtime: &RedDBRuntime,
        auth_store: &Arc<AuthStore>,
        registry: &Arc<ConfigRegistry>,
    ) -> Result<String, String> {
        self.validate_against_current_state(auth_store, registry)?;

        for user in &self.users {
            auth_store
                .create_user_in_tenant(
                    user.tenant.as_deref(),
                    &user.username,
                    &user.password,
                    user.role,
                )
                .map_err(|err| format!("create user `{}`: {err}", user.username))?;
        }
        for policy in &self.policies {
            auth_store
                .put_policy(policy.clone())
                .map_err(|err| format!("install policy `{}`: {err}", policy.id))?;
        }
        for managed in &self.managed_policies {
            auth_store
                .put_policy(managed.policy.clone())
                .map_err(|err| format!("install managed policy `{}`: {err}", managed.policy.id))?;
        }
        for attachment in &self.attachments {
            let principal = match (&attachment.user, &attachment.group) {
                (Some(user), None) => PrincipalRef::User(UserId::platform(user)),
                (None, Some(group)) => PrincipalRef::Group(group.clone()),
                (Some(_), Some(_)) => {
                    return Err("policy attachment cannot specify both user and group".to_string());
                }
                (None, None) => return Err("policy attachment requires user or group".to_string()),
            };
            auth_store
                .attach_policy(principal, &attachment.policy)
                .map_err(|err| format!("attach policy `{}`: {err}", attachment.policy))?;
        }

        let (actor, actor_user) = self.actor(auth_store)?;
        let ctx = eval_context(actor_user.tenant_id.clone(), actor_user.role);
        let now_ms = crate::utils::now_unix_millis() as u128;

        let mut registered = Vec::new();
        for entry in self
            .registry_entries
            .iter()
            .chain(&self.managed_config_namespaces)
        {
            registered.push(register_entry(
                registry, auth_store, &actor, &ctx, entry, now_ms,
            )?);
        }
        for managed in &self.managed_policies {
            let entry = ManifestRegistryEntry {
                id: managed.policy.id.clone(),
                resource_type: crate::auth::managed_policy::RESOURCE_TYPE_POLICY.to_string(),
                schema: "iam_policy".to_string(),
                mutability: Mutability::Immutable,
                sensitivity: Sensitivity::Internal,
                managed: true,
                required_action: "policy:*".to_string(),
                required_resource: managed.required_resource.clone(),
                evidence: managed.evidence,
            };
            registered.push(register_entry(
                registry, auth_store, &actor, &ctx, &entry, now_ms,
            )?);
        }
        for config in &self.config {
            insert_config_value_if_absent(runtime, &config.key, config.value.clone())?;
        }
        if !registered.is_empty() {
            persist_registry_state(runtime, &registered)?;
        }
        Ok(actor.to_string())
    }

    fn validate_against_current_state(
        &self,
        auth_store: &AuthStore,
        registry: &ConfigRegistry,
    ) -> Result<(), String> {
        for user in &self.users {
            if auth_store
                .get_user(user.tenant.as_deref(), &user.username)
                .is_some()
            {
                return Err(format!("manifest user `{}` already exists", user.username));
            }
        }
        for policy in self
            .policies
            .iter()
            .chain(self.managed_policies.iter().map(|p| &p.policy))
        {
            if auth_store.get_policy(&policy.id).is_some() {
                return Err(format!("manifest policy `{}` already exists", policy.id));
            }
        }
        let all_registry_ids = self
            .registry_entries
            .iter()
            .chain(&self.managed_config_namespaces)
            .map(|e| e.id.as_str())
            .chain(self.managed_policies.iter().map(|m| m.policy.id.as_str()));
        for id in all_registry_ids {
            if registry.get_active(id).is_some() {
                return Err(format!("registry entry `{id}` already exists"));
            }
        }
        Ok(())
    }

    fn actor(&self, auth_store: &AuthStore) -> Result<(UserId, User), String> {
        let actor = UserId::platform(&self.actor);
        let user = auth_store
            .get_user(None, &self.actor)
            .ok_or_else(|| format!("manifest actor `{}` does not exist", self.actor))?;
        Ok((actor, user))
    }
}

fn parse_users(values: &[JsonValue]) -> Result<Vec<ManifestUser>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| {
            let obj = object_at(value, "users", idx)?;
            let username = required_string(obj, "username", "users", idx)?;
            if obj.contains_key("password") && obj.contains_key("password_file") {
                return Err(format!(
                    "users[{idx}] must specify only one of password or password_file"
                ));
            }
            let password = if let Some(path) = optional_string(obj, "password_file") {
                read_secret_file(&path, "users.password_file")?
            } else {
                required_string(obj, "password", "users", idx)?
            };
            if password.is_empty() {
                return Err(format!("users[{idx}].password is required"));
            }
            let role = Role::from_str(&required_string(obj, "role", "users", idx)?)
                .ok_or_else(|| format!("users[{idx}].role must be read, write, or admin"))?;
            if obj.contains_key("system_owned") {
                return Err(format!(
                    "users[{idx}].system_owned is no longer supported; use explicit policies"
                ));
            }
            Ok(ManifestUser {
                username,
                password,
                role,
                tenant: optional_string(obj, "tenant"),
            })
        })
        .collect()
}

fn parse_policies(values: &[JsonValue], field: &str) -> Result<Vec<Policy>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| {
            let document = value
                .as_object()
                .and_then(|obj| obj.get("document"))
                .unwrap_or(value);
            Policy::from_json_str(&document.to_string_compact())
                .map_err(|err| format!("{field}[{idx}] is not a valid policy: {err}"))
        })
        .collect()
}

fn parse_managed_policies(values: &[JsonValue]) -> Result<Vec<ManagedPolicy>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| {
            let obj = object_at(value, "managed_policies", idx)?;
            let document = obj.get("document").unwrap_or(value);
            let policy = Policy::from_json_str(&document.to_string_compact())
                .map_err(|err| format!("managed_policies[{idx}] is not a valid policy: {err}"))?;
            Ok(ManagedPolicy {
                required_resource: optional_string(obj, "required_resource")
                    .unwrap_or_else(|| format!("policy:{}", policy.id)),
                evidence: optional_enum(
                    obj,
                    "evidence",
                    parse_evidence,
                    EvidenceRequirement::Metadata,
                )?,
                policy,
            })
        })
        .collect()
}

fn parse_attachments(values: &[JsonValue]) -> Result<Vec<PolicyAttachment>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| {
            let obj = object_at(value, "attachments", idx)?;
            Ok(PolicyAttachment {
                user: optional_string(obj, "user"),
                group: optional_string(obj, "group"),
                policy: required_string(obj, "policy", "attachments", idx)?,
            })
        })
        .collect()
}

fn parse_registry_entries(values: &[JsonValue]) -> Result<Vec<ManifestRegistryEntry>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| parse_registry_entry(value, "registry_entries", idx, None))
        .collect()
}

fn parse_managed_config_namespaces(
    values: &[JsonValue],
) -> Result<Vec<ManifestRegistryEntry>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| {
            parse_registry_entry(
                value,
                "managed_config_namespaces",
                idx,
                Some(crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE),
            )
        })
        .collect()
}

fn parse_registry_entry(
    value: &JsonValue,
    field: &str,
    idx: usize,
    forced_type: Option<&str>,
) -> Result<ManifestRegistryEntry, String> {
    let obj = object_at(value, field, idx)?;
    let id = required_string(obj, "id", field, idx)?;
    Ok(ManifestRegistryEntry {
        resource_type: forced_type
            .map(str::to_string)
            .or_else(|| optional_string(obj, "resource_type"))
            .ok_or_else(|| format!("{field}[{idx}].resource_type is required"))?,
        schema: optional_string(obj, "schema").unwrap_or_else(|| "manifest".to_string()),
        mutability: optional_enum(obj, "mutability", parse_mutability, Mutability::Immutable)?,
        sensitivity: optional_enum(obj, "sensitivity", parse_sensitivity, Sensitivity::Internal)?,
        managed: obj
            .get("managed")
            .and_then(JsonValue::as_bool)
            .unwrap_or(true),
        required_action: optional_string(obj, "required_action")
            .unwrap_or_else(|| "config:write".to_string()),
        required_resource: optional_string(obj, "required_resource")
            .unwrap_or_else(|| format!("config:{id}")),
        evidence: optional_enum(
            obj,
            "evidence",
            parse_evidence,
            EvidenceRequirement::Metadata,
        )?,
        id,
    })
}

fn parse_config(values: &[JsonValue]) -> Result<Vec<ManifestConfig>, String> {
    values
        .iter()
        .enumerate()
        .map(|(idx, value)| {
            let obj = object_at(value, "config", idx)?;
            let key = required_string(obj, "key", "config", idx)?;
            if obj.contains_key("secret") || obj.contains_key("plaintext") {
                return Err(format!(
                    "config[{idx}] must not contain secret plaintext; use secret_ref"
                ));
            }
            let value = if let Some(secret_ref) = obj.get("secret_ref") {
                secret_ref_storage_value(secret_ref, idx)?
            } else {
                json_to_storage_value(
                    obj.get("value")
                        .ok_or_else(|| format!("config[{idx}].value or secret_ref is required"))?,
                )?
            };
            Ok(ManifestConfig { key, value })
        })
        .collect()
}

fn validate_registry_authorization_plan(
    users: &[ManifestUser],
    policies: &[Policy],
    managed_policies: &[ManagedPolicy],
    attachments: &[PolicyAttachment],
    registry_entries: &[ManifestRegistryEntry],
    managed_config_namespaces: &[ManifestRegistryEntry],
    actor: &str,
) -> Result<(), String> {
    if registry_entries.is_empty()
        && managed_policies.is_empty()
        && managed_config_namespaces.is_empty()
    {
        return Ok(());
    }
    let actor_user = users
        .iter()
        .find(|user| user.tenant.is_none() && user.username == actor)
        .ok_or_else(|| format!("manifest actor `{actor}` must be declared as a platform user"))?;
    let ctx = eval_context(actor_user.tenant.clone(), actor_user.role);
    let policy_by_id: HashMap<&str, &Policy> = policies
        .iter()
        .chain(managed_policies.iter().map(|m| &m.policy))
        .map(|p| (p.id.as_str(), p))
        .collect();
    let actor_policies: Vec<&Policy> = attachments
        .iter()
        .filter(|a| a.user.as_deref() == Some(actor))
        .filter_map(|a| policy_by_id.get(a.policy.as_str()).copied())
        .collect();

    let entry_ids = registry_entries
        .iter()
        .chain(managed_config_namespaces)
        .map(|e| e.id.as_str())
        .chain(managed_policies.iter().map(|m| m.policy.id.as_str()));
    for id in entry_ids {
        let resource = ResourceRef::new(RESOURCE_KIND, id);
        if !matches!(
            evaluate(&actor_policies, ACTION_REGISTER, &resource, &ctx),
            Decision::Allow { .. }
        ) {
            return Err(format!(
                "manifest actor `{actor}` must have an attached policy allowing \
                 {ACTION_REGISTER} on {RESOURCE_KIND}:{id}"
            ));
        }
    }
    Ok(())
}

fn register_entry(
    registry: &ConfigRegistry,
    auth: &AuthStore,
    actor: &UserId,
    ctx: &EvalContext,
    entry: &ManifestRegistryEntry,
    now_ms: u128,
) -> Result<ConfigRegistryEntry, String> {
    registry
        .register(
            auth,
            actor,
            ctx,
            ConfigRegistryDraft {
                id: entry.id.clone(),
                resource_type: entry.resource_type.clone(),
                schema: entry.schema.clone(),
                mutability: entry.mutability,
                sensitivity: entry.sensitivity,
                managed: entry.managed,
                required_action: entry.required_action.clone(),
                required_resource: entry.required_resource.clone(),
                evidence_requirement: entry.evidence,
            },
            now_ms,
        )
        .map_err(|err| format!("register `{}`: {err}", entry.id))
}

pub(crate) fn persist_registry_state(
    runtime: &RedDBRuntime,
    entries: &[ConfigRegistryEntry],
) -> Result<(), String> {
    let json = JsonValue::Array(entries.iter().map(registry_entry_to_json).collect());
    insert_config_value(
        runtime,
        REGISTRY_STATE_KEY,
        Value::Json(
            crate::serde_json::to_vec(&json)
                .map_err(|err| format!("serialize bootstrap registry state: {err}"))?,
        ),
    )
}

fn registry_entry_to_json(entry: &ConfigRegistryEntry) -> JsonValue {
    json_obj! {
        "id": &entry.id,
        "version": entry.version,
        "resource_type": &entry.resource_type,
        "schema": &entry.schema,
        "mutability": mutability_str(entry.mutability),
        "sensitivity": sensitivity_str(entry.sensitivity),
        "managed": entry.managed,
        "required_action": &entry.required_action,
        "required_resource": &entry.required_resource,
        "evidence": evidence_str(entry.evidence_requirement),
        "updated_by": &entry.updated_by,
        "updated_at_ms": entry.updated_at_ms,
    }
}

fn registry_entry_from_json(value: &JsonValue, idx: usize) -> Result<ConfigRegistryEntry, String> {
    let obj = object_at(value, "registry_state", idx)?;
    let req = |k: &str| required_string(obj, k, "registry_state", idx);
    Ok(ConfigRegistryEntry {
        id: req("id")?,
        version: obj
            .get("version")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| format!("registry_state[{idx}].version is required"))?,
        resource_type: req("resource_type")?,
        schema: req("schema")?,
        mutability: parse_mutability(&req("mutability")?)?,
        sensitivity: parse_sensitivity(&req("sensitivity")?)?,
        managed: obj
            .get("managed")
            .and_then(JsonValue::as_bool)
            .ok_or_else(|| format!("registry_state[{idx}].managed is required"))?,
        required_action: req("required_action")?,
        required_resource: req("required_resource")?,
        evidence_requirement: parse_evidence(&req("evidence")?)?,
        updated_by: req("updated_by")?,
        updated_at_ms: obj
            .get("updated_at_ms")
            .and_then(JsonValue::as_u64)
            .map(u128::from)
            .ok_or_else(|| format!("registry_state[{idx}].updated_at_ms is required"))?,
    })
}

/// Write an initial config value only when the key is absent (issue #1232).
fn insert_config_value_if_absent(
    runtime: &RedDBRuntime,
    key: &str,
    value: Value,
) -> Result<(), String> {
    if runtime
        .db()
        .store()
        .try_get_config(key)
        .map_err(|error| error.to_string())?
        .is_some()
    {
        tracing::info!(
            key,
            "bootstrap manifest config key already present; preserving operator value"
        );
        return Ok(());
    }
    insert_config_value(runtime, key, value)
}

fn insert_config_value(runtime: &RedDBRuntime, key: &str, value: Value) -> Result<(), String> {
    let store = runtime.db().store();
    let _ = store.get_or_create_collection("red.config");
    let entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: Arc::from("red.config"),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(HashMap::from([
                ("key".to_string(), Value::text(key.to_string())),
                ("value".to_string(), value),
            ]))),
            schema: None,
        }),
    );
    store
        .insert_auto("red.config", entity)
        .map(|_| ())
        .map_err(|err| format!("persist config `{key}`: {err}"))
}

fn eval_context(tenant: Option<String>, role: Role) -> EvalContext {
    let platform = tenant.is_none();
    EvalContext {
        principal_tenant: tenant.clone(),
        current_tenant: tenant,
        peer_ip: None,
        mfa_present: false,
        now_ms: crate::utils::now_unix_millis() as u128,
        principal_is_admin_role: role == Role::Admin,
        principal_is_platform_scoped: platform,
    }
}

fn array_field<'a>(
    obj: &'a JsonMap<String, JsonValue>,
    name: &str,
) -> Result<&'a [JsonValue], String> {
    match obj.get(name) {
        None => Ok(&[]),
        Some(JsonValue::Array(values)) => Ok(values.as_slice()),
        Some(_) => Err(format!(
            "bootstrap manifest field `{name}` must be an array"
        )),
    }
}

fn object_at<'a>(
    value: &'a JsonValue,
    field: &str,
    idx: usize,
) -> Result<&'a JsonMap<String, JsonValue>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{field}[{idx}] must be an object"))
}

fn required_string(
    obj: &JsonMap<String, JsonValue>,
    key: &str,
    field: &str,
    idx: usize,
) -> Result<String, String> {
    optional_string(obj, key).ok_or_else(|| format!("{field}[{idx}].{key} is required"))
}

fn optional_string(obj: &JsonMap<String, JsonValue>, key: &str) -> Option<String> {
    obj.get(key)
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn optional_enum<T>(
    obj: &JsonMap<String, JsonValue>,
    key: &str,
    parse: fn(&str) -> Result<T, String>,
    default: T,
) -> Result<T, String> {
    Ok(obj
        .get(key)
        .and_then(JsonValue::as_str)
        .map(parse)
        .transpose()?
        .unwrap_or(default))
}

macro_rules! enum_str_codec {
    ($parse:ident, $as_str:ident, $ty:ty, $label:literal, [ $($s:literal => $v:path),+ $(,)? ]) => {
        fn $parse(value: &str) -> Result<$ty, String> {
            match value {
                $($s => Ok($v),)+
                _ => Err(format!("unknown registry {} `{value}`", $label)),
            }
        }
        fn $as_str(value: $ty) -> &'static str {
            match value {
                $($v => $s,)+
            }
        }
    };
}

enum_str_codec!(parse_mutability, mutability_str, Mutability, "mutability", [
    "immutable" => Mutability::Immutable,
    "mutable_via_governance" => Mutability::MutableViaGovernance,
]);
enum_str_codec!(parse_sensitivity, sensitivity_str, Sensitivity, "sensitivity", [
    "public" => Sensitivity::Public,
    "internal" => Sensitivity::Internal,
    "confidential" => Sensitivity::Confidential,
    "secret" => Sensitivity::Secret,
]);
enum_str_codec!(parse_evidence, evidence_str, EvidenceRequirement, "evidence requirement", [
    "none" => EvidenceRequirement::None,
    "metadata" => EvidenceRequirement::Metadata,
    "full" => EvidenceRequirement::Full,
]);

fn json_to_storage_value(value: &JsonValue) -> Result<Value, String> {
    Ok(match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(v) => Value::Boolean(*v),
        JsonValue::Integer(v) => Value::Integer(*v),
        JsonValue::Number(v) if v.fract().abs() < f64::EPSILON && *v >= 0.0 => {
            Value::UnsignedInteger(*v as u64)
        }
        JsonValue::Number(v) if v.fract().abs() < f64::EPSILON => Value::Integer(*v as i64),
        JsonValue::Number(v) => Value::Float(*v),
        JsonValue::Decimal(v) => Value::DecimalText(v.clone()),
        JsonValue::String(v) => Value::text(v.clone()),
        JsonValue::Array(_) | JsonValue::Object(_) => Value::Json(
            crate::serde_json::to_vec(value)
                .map_err(|err| format!("serialize config JSON value: {err}"))?,
        ),
    })
}

fn secret_ref_storage_value(value: &JsonValue, idx: usize) -> Result<Value, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| format!("config[{idx}].secret_ref must be an object"))?;
    let collection = required_string(obj, "collection", "config.secret_ref", idx)?;
    let key = required_string(obj, "key", "config.secret_ref", idx)?;
    let out = json_obj! {
        "type": "secret_ref",
        "store": "vault",
        "collection": collection,
        "key": key,
    };
    Ok(Value::Json(crate::serde_json::to_vec(&out).map_err(
        |err| format!("serialize config[{idx}].secret_ref: {err}"),
    )?))
}

#[cfg(test)]
mod tests {
    use super::{apply_manifest_file, bootstrap_config_from_manifest_file, BootstrapManifest};
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::RedDBRuntime;
    use reddb_types::Value;
    use std::sync::Arc;

    fn manifest_env() -> (
        RedDBRuntime,
        Arc<AuthStore>,
        tempfile::TempDir,
        std::path::PathBuf,
    ) {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        let dir = tempfile::tempdir().expect("create manifest test dir");
        let path = dir.path().join("manifest.json");
        (runtime, auth, dir, path)
    }

    fn write(path: &std::path::Path, body: &str) {
        std::fs::write(path, body).expect("write manifest");
    }

    #[test]
    fn bootstrap_intent_manifest_reads_password_files_and_rejects_inline() {
        let (_rt, _auth, dir, path) = manifest_env();
        let head_pw = dir.path().join("head-secret");
        let cust_pw = dir.path().join("customer-secret");
        write(&head_pw, "head-pass\n");
        write(&cust_pw, "customer-pass\r\n");

        let manifest = ::serde_json::json!({
            "bootstrap": {
                "preset": "cloud",
                "cloud_head_admin": { "username": "head", "password_file": head_pw },
                "customer_admin": { "username": "customer", "password_file": cust_pw },
            }
        });
        write(&path, &::serde_json::to_string(&manifest).expect("json"));

        let cfg = bootstrap_config_from_manifest_file(&path)
            .expect("parse intent")
            .expect("intent present");
        assert_eq!(cfg.preset.as_deref(), Some("cloud"));
        assert_eq!(cfg.cloud_head_admin.as_deref(), Some("head"));
        assert_eq!(cfg.cloud_head_admin_password.as_deref(), Some("head-pass"));
        assert_eq!(cfg.customer_admin.as_deref(), Some("customer"));
        assert_eq!(
            cfg.customer_admin_password.as_deref(),
            Some("customer-pass")
        );
        assert!(cfg.manifest.is_none());

        write(
            &path,
            r#"{"bootstrap":{"preset":"production","admin":{"username":"ops","password":"inline"}}}"#,
        );
        let err = bootstrap_config_from_manifest_file(&path).expect_err("reject inline secret");
        assert!(err.contains("password_file"), "got: {err}");
    }

    #[test]
    fn owner_apply_user_password_file_write_if_absent_and_idempotency() {
        let (rt, auth, _dir, path) = manifest_env();
        let basic = r#"{"users":[{"username":"ops","password":"hunter2","role":"admin"}],"config":[{"key":"app.feature.x","value":"on"}]}"#;
        write(&path, basic);
        assert_eq!(
            apply_manifest_file(&rt, &auth, &rt.config_registry(), &path).expect("apply"),
            "ops"
        );
        assert!(auth.get_user(None, "ops").is_some());
        assert_eq!(
            rt.db().store().get_config("app.feature.x"),
            Some(Value::text("on"))
        );
        let dup = apply_manifest_file(&rt, &auth, &rt.config_registry(), &path).expect_err("dup");
        assert!(dup.contains("already exists"), "got: {dup}");

        // password_file for users[]
        let (rt2, auth2, _dir2, path2) = manifest_env();
        let pw_path = path2.with_extension("secret");
        write(&pw_path, "hunter2\n");
        let manifest = ::serde_json::json!({"users":[{"username":"ops","password_file":pw_path,"role":"admin"}]});
        write(&path2, &::serde_json::to_string(&manifest).expect("json"));
        apply_manifest_file(&rt2, &auth2, &rt2.config_registry(), &path2).expect("apply");
        auth2
            .authenticate("ops", "hunter2")
            .expect("password from mounted file");

        // write-if-absent preserves existing operator value
        let (rt3, auth3, _dir3, path3) = manifest_env();
        super::insert_config_value(&rt3, "app.feature.x", Value::text("operator")).expect("seed");
        write(
            &path3,
            r#"{"users":[{"username":"ops","password":"hunter2","role":"admin"}],"config":[{"key":"app.feature.x","value":"manifest"}]}"#,
        );
        apply_manifest_file(&rt3, &auth3, &rt3.config_registry(), &path3).expect("apply");
        assert_eq!(
            rt3.db().store().get_config("app.feature.x"),
            Some(Value::text("operator"))
        );
    }

    #[test]
    fn cloud_policy_first_bootstrap_protects_cloud_admin_lifecycle() {
        let (rt, auth, _dir, path) = manifest_env();
        write(
            &path,
            r#"{
                "actor":"cloud-admin",
                "users":[
                    {"username":"cloud-admin","password":"head-secret","role":"admin"},
                    {"username":"customer-admin","password":"tenant-secret","role":"admin"}
                ],
                "policies":[
                    {"id":"customer-admin-allow-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]},
                    {"id":"cloud-admin-protection","version":1,"statements":[{"effect":"deny","actions":["user:delete","user:disable","user:password:change","user:role:update"],"resources":["user:cloud-admin"]}]}
                ],
                "attachments":[
                    {"user":"customer-admin","policy":"customer-admin-allow-all"},
                    {"user":"customer-admin","policy":"cloud-admin-protection"}
                ]
            }"#,
        );
        assert_eq!(
            apply_manifest_file(&rt, &auth, &rt.config_registry(), &path).expect("apply"),
            "cloud-admin"
        );
        assert!(auth.get_user(None, "cloud-admin").is_some());
        assert!(auth.get_user(None, "customer-admin").is_some());

        let (customer, cloud_admin, other) = (
            UserId::platform("customer-admin"),
            UserId::platform("cloud-admin"),
            UserId::platform("some-tenant-user"),
        );
        for action in [
            "user:delete",
            "user:disable",
            "user:password:change",
            "user:role:update",
        ] {
            assert!(!auth.check_user_lifecycle_authz(&customer, Role::Admin, action, &cloud_admin));
            assert!(auth.check_user_lifecycle_authz(&customer, Role::Admin, action, &other));
        }
    }

    #[test]
    fn rejects_retired_system_owned_fields() {
        for (body, needle) in [
            (
                r#"{"users":[{"username":"cloud-admin","password":"head","role":"admin"}],"policies":[{"id":"p-sys","version":1,"statements":[{"effect":"allow","actions":["admin:reload"],"resources":["*"],"condition":{"system_owned":true}}]}]}"#,
                "system_owned",
            ),
            (
                r#"{"users":[{"username":"ops","password":"hunter2","role":"admin","system_owned":true}]}"#,
                "users[0].system_owned",
            ),
        ] {
            let err = BootstrapManifest::parse(body)
                .err()
                .expect("manifest must reject retired system_owned");
            assert!(err.contains(needle), "got: {err}");
        }
    }
}
