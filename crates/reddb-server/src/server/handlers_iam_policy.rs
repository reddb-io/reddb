//! IAM policy admin HTTP endpoints.

use super::handlers_auth::resolve_auth_caller;
use super::*;
use std::collections::BTreeMap;

fn no_content_204() -> HttpResponse {
    HttpResponse {
        status: 204,
        content_type: "application/json",
        body: Vec::new().into(),
        extra_headers: Vec::new(),
    }
}

fn count_envelope(key: &str, items: Vec<JsonValue>) -> HttpResponse {
    let JsonValue::Object(mut envelope) = crate::json!({ "count": items.len() }) else {
        unreachable!()
    };
    envelope.insert(key.to_string(), JsonValue::Array(items));
    json_response(200, JsonValue::Object(envelope))
}

fn parse_json_object(body: &[u8]) -> Result<Map<String, JsonValue>, HttpResponse> {
    let parsed = crate::serde_json::from_str::<crate::serde_json::Value>(
        std::str::from_utf8(body).unwrap_or(""),
    )
    .map_err(|e| json_error(400, format!("invalid JSON body: {e}")))?;
    match parsed {
        JsonValue::Object(o) => Ok(o),
        _ => Err(json_error(400, "body must be a JSON object")),
    }
}

impl RedDBServer {
    fn require_iam_auth_store(&self) -> Result<&crate::auth::AuthStore, HttpResponse> {
        self.auth_store
            .as_deref()
            .ok_or_else(|| json_error(503, "auth store not configured"))
    }

    fn iam_audit(&self, action: &str, target: &str, outcome: &str) {
        self.runtime
            .audit_log()
            .record(action, "operator", target, outcome, JsonValue::Null);
    }

    fn mutate_policy_attachment(
        &self,
        headers: &BTreeMap<String, String>,
        principal: crate::auth::store::PrincipalRef,
        target_label: &str,
        policy_id: &str,
        attach: bool,
    ) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let (action, audit_action) = if attach {
            ("policy:attach", "iam/policy.attach")
        } else {
            ("policy:detach", "iam/policy.detach")
        };
        if let Some(response) = self.authorize_policy_mutation(headers, action, policy_id) {
            return response;
        }
        let result = if attach {
            store.attach_policy(principal, policy_id)
        } else {
            store.detach_policy(principal, policy_id)
        };
        match result {
            Ok(()) => {
                self.runtime.invalidate_result_cache();
                self.iam_audit(audit_action, target_label, "ok");
                if attach {
                    json_response(200, crate::json!({ "ok": true }))
                } else {
                    no_content_204()
                }
            }
            Err(e) => json_error(400, e.to_string()),
        }
    }

    pub(super) fn authorize_policy_mutation(
        &self,
        headers: &BTreeMap<String, String>,
        action: &str,
        policy_id: &str,
    ) -> Option<HttpResponse> {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return Some(r),
        };
        if !store.iam_authorization_enabled() {
            return None;
        }
        let Some(caller) = resolve_auth_caller(self, headers) else {
            if store.is_enabled() && store.config().require_auth {
                return Some(json_error(401, "authentication required"));
            }
            return None;
        };
        let resource = crate::auth::policies::ResourceRef::new("policy", policy_id);
        let ctx = store.eval_context_for_principal(&caller.id, caller.role, None);
        if store.check_policy_authz_with_role(&caller.id, action, &resource, &ctx, caller.role) {
            None
        } else {
            Some(json_error(
                403,
                format!("policy denied {action} on policy:{policy_id}"),
            ))
        }
    }

    /// `PUT /admin/policies/:id` — install or replace an IAM policy.
    pub(crate) fn handle_iam_policy_put(
        &self,
        headers: &BTreeMap<String, String>,
        id: &str,
        body: Vec<u8>,
    ) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        if let Some(response) = self.authorize_policy_mutation(headers, "policy:put", id) {
            return response;
        }
        let Ok(text) = std::str::from_utf8(&body) else {
            return json_error(400, "body must be utf-8 JSON");
        };
        let mut policy = match crate::auth::policies::Policy::from_json_str(text) {
            Ok(p) => p,
            Err(e) => return json_error(400, format!("policy parse: {e}")),
        };
        if policy.id != id {
            policy.id = id.to_string();
        }
        if let Err(e) = store.put_policy(policy) {
            return json_error(400, e.to_string());
        }
        self.runtime.invalidate_result_cache();
        self.iam_audit("iam/policy.put", id, "ok");
        json_response(200, crate::json!({ "ok": true, "id": id }))
    }

    /// `GET /admin/policies/:id` — fetch a single policy as JSON.
    pub(crate) fn handle_iam_policy_get(&self, id: &str) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let Some(p) = store.get_policy(id) else {
            return json_error(404, format!("policy `{id}` not found"));
        };
        HttpResponse {
            status: 200,
            content_type: "application/json",
            body: p.to_json_string().into_bytes().into(),
            extra_headers: Vec::new(),
        }
    }

    /// `GET /admin/policies` — list policies (id-sorted summary).
    pub(crate) fn handle_iam_policy_list(&self) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let items: Vec<JsonValue> = store
            .list_policies()
            .iter()
            .map(|p| {
                crate::json!({
                    "id": p.id,
                    "version": p.version as f64,
                    "statements": p.statements.len(),
                    "tenant": p.tenant,
                })
            })
            .collect();
        count_envelope("items", items)
    }

    /// `GET /admin/policies/actions` — list every recognised policy
    /// action verb. Issue #709: HTTP introspection mirror of the
    /// `red.policy.actions` SQL virtual table.
    pub(crate) fn handle_iam_policy_actions(&self) -> HttpResponse {
        use crate::auth::action_catalog::{LifecycleState, ACTIONS};

        let items: Vec<JsonValue> = ACTIONS
            .iter()
            .map(|entry| {
                let (state, replacement, since_version) = match &entry.lifecycle_state {
                    LifecycleState::Active => ("active", None, None),
                    LifecycleState::Deprecated {
                        replacement,
                        since_version,
                    } => ("deprecated", *replacement, Some(*since_version)),
                    LifecycleState::Removed => ("removed", None, None),
                };
                crate::json!({
                    "name": entry.name,
                    "category": entry.category.as_str(),
                    "lifecycle_state": state,
                    "replacement": replacement,
                    "since_version": since_version,
                    "gates_description": entry.gates_description,
                })
            })
            .collect();
        count_envelope("items", items)
    }

    /// `POST /admin/policies/lint` — lint a policy document supplied
    /// in the request body. Returns an envelope `{count, diagnostics:
    /// [...]}` mirroring the SQL `LINT POLICY` result set. Issue #710.
    ///
    /// The body is treated as the policy JSON itself (not an envelope
    /// containing a policy under some key) so the surface composes
    /// with `PUT /admin/policies/:id` — operators can lint exactly the
    /// document they're about to install.
    pub(crate) fn handle_iam_policy_lint(&self, body: Vec<u8>) -> HttpResponse {
        let Ok(text) = std::str::from_utf8(&body) else {
            return json_error(400, "body must be utf-8 JSON");
        };
        let items: Vec<JsonValue> = crate::auth::policy_linter::lint(text)
            .iter()
            .map(|d| d.to_json_value())
            .collect();
        count_envelope("diagnostics", items)
    }

    /// `POST /admin/policies/migrate-mode` — body
    /// `{ "target": "policy_only", "dry_run": true | false }`. Runs the
    /// same pre-flight delta simulator as the SQL `MIGRATE POLICY MODE`
    /// command and mirrors its outcomes exactly. Issue #714.
    pub(crate) fn handle_iam_policy_migrate_mode(&self, body: Vec<u8>) -> HttpResponse {
        use crate::auth::enforcement_mode::PolicyEnforcementMode;
        use crate::auth::migrate_policy_mode::{
            principal_label, simulate_migration_delta, MigratePolicyDelta,
        };
        use crate::auth::policies::ResourceRef;

        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let obj = match parse_json_object(&body) {
            Ok(o) => o,
            Err(r) => return r,
        };
        let Some(target) = obj.get("target").and_then(|v| v.as_str()) else {
            return json_error(400, "missing `target`");
        };
        let dry_run = obj
            .get("dry_run")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let Some(parsed_mode) = PolicyEnforcementMode::parse(target) else {
            return json_error(
                400,
                format!("invalid target `{target}` (expected `policy_only`)"),
            );
        };
        if parsed_mode != PolicyEnforcementMode::PolicyOnly {
            return json_error(
                400,
                format!("target `{target}` is not supported — only `policy_only` may be migrated to via this endpoint"),
            );
        }

        let snapshot = self.runtime.catalog();
        let resources: Vec<ResourceRef> = snapshot
            .collections
            .iter()
            .map(|c| ResourceRef::new("table", c.name.clone()))
            .collect();
        let now_ms = crate::utils::now_unix_millis() as u128;
        let deltas: Vec<MigratePolicyDelta> =
            simulate_migration_delta(store, &resources, now_ms);

        let outcome_str = if dry_run {
            "dry_run"
        } else if deltas.is_empty() {
            "applied"
        } else {
            "refused"
        };
        self.iam_audit("iam/policy.migrate_mode", target, outcome_str);

        let items: Vec<JsonValue> = deltas
            .iter()
            .map(|d| {
                crate::json!({
                    "principal": principal_label(&d.principal),
                    "role": d.role.as_str(),
                    "action": d.action,
                    "resource_kind": d.resource_kind,
                    "resource_name": d.resource_name,
                })
            })
            .collect();
        let JsonValue::Object(mut envelope) = crate::json!({
            "target": target,
            "dry_run": dry_run,
            "outcome": outcome_str,
            "count": items.len(),
        }) else {
            unreachable!()
        };
        envelope.insert("delta".to_string(), JsonValue::Array(items));

        if !dry_run && !deltas.is_empty() {
            // Refuse: 409 Conflict carries the delta so the client
            // can decide whether to attach allow policies and retry.
            return json_response(409, JsonValue::Object(envelope));
        }
        if !dry_run {
            store.set_enforcement_mode(parsed_mode);
        }
        json_response(200, JsonValue::Object(envelope))
    }

    /// `DELETE /admin/policies/:id` — drop a policy.
    pub(crate) fn handle_iam_policy_delete(
        &self,
        headers: &BTreeMap<String, String>,
        id: &str,
    ) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        if let Some(response) = self.authorize_policy_mutation(headers, "policy:drop", id) {
            return response;
        }
        match store.delete_policy(id) {
            Ok(()) => {
                self.runtime.invalidate_result_cache();
                self.iam_audit("iam/policy.drop", id, "ok");
                no_content_204()
            }
            Err(e) => json_error(404, e.to_string()),
        }
    }

    /// `PUT /admin/users/:user/policies/:policy_id`. `:user` may
    /// optionally be tenant-qualified as `tenant.username`.
    pub(crate) fn handle_iam_attach_user(
        &self,
        headers: &BTreeMap<String, String>,
        user: &str,
        policy_id: &str,
    ) -> HttpResponse {
        let uid = decode_user_arg(user);
        let label = format!("user:{uid}::{policy_id}");
        self.mutate_policy_attachment(
            headers,
            crate::auth::store::PrincipalRef::User(uid),
            &label,
            policy_id,
            true,
        )
    }

    /// `DELETE /admin/users/:user/policies/:policy_id`.
    pub(crate) fn handle_iam_detach_user(
        &self,
        headers: &BTreeMap<String, String>,
        user: &str,
        policy_id: &str,
    ) -> HttpResponse {
        let uid = decode_user_arg(user);
        let label = format!("user:{uid}::{policy_id}");
        self.mutate_policy_attachment(
            headers,
            crate::auth::store::PrincipalRef::User(uid),
            &label,
            policy_id,
            false,
        )
    }

    /// `PUT /admin/users/:user/groups/:group`.
    pub(crate) fn handle_iam_add_user_group(&self, user: &str, group: &str) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let uid = decode_user_arg(user);
        match store.add_user_to_group(&uid, group) {
            Ok(()) => {
                self.runtime.invalidate_result_cache();
                self.iam_audit("iam/group.add", &format!("user:{uid}::group:{group}"), "ok");
                json_response(200, crate::json!({ "ok": true }))
            }
            Err(e) => json_error(400, e.to_string()),
        }
    }

    /// `DELETE /admin/users/:user/groups/:group`.
    pub(crate) fn handle_iam_remove_user_group(&self, user: &str, group: &str) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let uid = decode_user_arg(user);
        match store.remove_user_from_group(&uid, group) {
            Ok(()) => {
                self.runtime.invalidate_result_cache();
                self.iam_audit(
                    "iam/group.remove",
                    &format!("user:{uid}::group:{group}"),
                    "ok",
                );
                no_content_204()
            }
            Err(e) => json_error(400, e.to_string()),
        }
    }

    /// `PUT /admin/groups/:group/policies/:policy_id`.
    pub(crate) fn handle_iam_attach_group(
        &self,
        headers: &BTreeMap<String, String>,
        group: &str,
        policy_id: &str,
    ) -> HttpResponse {
        let label = format!("group:{group}::{policy_id}");
        self.mutate_policy_attachment(
            headers,
            crate::auth::store::PrincipalRef::Group(group.to_string()),
            &label,
            policy_id,
            true,
        )
    }

    /// `DELETE /admin/groups/:group/policies/:policy_id`.
    pub(crate) fn handle_iam_detach_group(
        &self,
        headers: &BTreeMap<String, String>,
        group: &str,
        policy_id: &str,
    ) -> HttpResponse {
        let label = format!("group:{group}::{policy_id}");
        self.mutate_policy_attachment(
            headers,
            crate::auth::store::PrincipalRef::Group(group.to_string()),
            &label,
            policy_id,
            false,
        )
    }

    /// `GET /admin/users/:user/effective-permissions[?resource=kind:name]`.
    pub(crate) fn handle_iam_effective_permissions(
        &self,
        user: &str,
        query: &std::collections::BTreeMap<String, String>,
    ) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let uid = decode_user_arg(user);
        let pols = store.effective_policies(&uid);

        // Build a JSON array of policy summaries scoped to the user.
        // The optional `resource` query string parameter is parsed but
        // currently only echoed back — fine-grained matching falls
        // through to `simulate`.
        let items: Vec<JsonValue> = pols
            .iter()
            .map(|p| crate::json!({ "id": p.id, "statements": p.statements.len() }))
            .collect();
        let JsonValue::Object(mut envelope) = crate::json!({
            "user": uid.to_string(),
            "count": items.len(),
        }) else {
            unreachable!()
        };
        if let Some(r) = query.get("resource") {
            envelope.insert("resource".to_string(), JsonValue::String(r.clone()));
        }
        envelope.insert("policies".to_string(), JsonValue::Array(items));
        json_response(200, JsonValue::Object(envelope))
    }

    /// `POST /admin/policies/simulate` —
    /// body: `{principal, action, resource: {kind, name, tenant?}, ctx?}`.
    pub(crate) fn handle_iam_simulate(&self, body: Vec<u8>) -> HttpResponse {
        let store = match self.require_iam_auth_store() {
            Ok(s) => s,
            Err(r) => return r,
        };
        let obj = match parse_json_object(&body) {
            Ok(o) => o,
            Err(r) => return r,
        };
        let Some(principal) = obj
            .get("principal")
            .and_then(|v| v.as_str())
            .map(decode_user_arg)
        else {
            return json_error(400, "missing `principal`");
        };
        let Some(action) = obj.get("action").and_then(|v| v.as_str()) else {
            return json_error(400, "missing `action`");
        };
        let resource = match obj.get("resource") {
            Some(JsonValue::Object(r)) => {
                let kind = r.get("kind").and_then(|v| v.as_str()).unwrap_or("");
                let name = r.get("name").and_then(|v| v.as_str()).unwrap_or("");
                if kind.is_empty() || name.is_empty() {
                    return json_error(400, "resource needs kind+name");
                }
                let mut rr = crate::auth::policies::ResourceRef::new(kind, name);
                if let Some(t) = r.get("tenant").and_then(|v| v.as_str()) {
                    rr = rr.with_tenant(t.to_string());
                }
                rr
            }
            Some(JsonValue::String(s)) => match s.split_once(':') {
                Some((k, n)) => crate::auth::policies::ResourceRef::new(k, n),
                None => return json_error(400, "resource string must be `kind:name`"),
            },
            _ => return json_error(400, "missing `resource`"),
        };
        let mut sim_ctx = crate::auth::store::SimCtx::default();
        if let Some(c) = obj.get("ctx").and_then(|v| v.as_object()) {
            if let Some(t) = c.get("current_tenant").and_then(|v| v.as_str()) {
                sim_ctx.current_tenant = Some(t.to_string());
            }
            if let Some(true) = c.get("mfa").and_then(|v| v.as_bool()) {
                sim_ctx.mfa_present = true;
            }
            if let Some(ip) = c
                .get("source_ip")
                .or_else(|| c.get("peer_ip"))
                .and_then(|v| v.as_str())
            {
                if let Ok(addr) = ip.parse() {
                    sim_ctx.peer_ip = Some(addr);
                }
            }
            if let Some(ms) = c.get("now_ms").and_then(|v| v.as_u64()) {
                sim_ctx.now_ms = Some(ms as u128);
            }
        }
        let outcome = store.simulate(&principal, action, &resource, sim_ctx);
        let (decision_str, matched_pid, matched_sid) =
            crate::runtime::impl_core::decision_to_strings(&outcome.decision);

        self.iam_audit("iam/policy.simulate", &principal.to_string(), &decision_str);

        let trail: Vec<JsonValue> = outcome
            .trail
            .into_iter()
            .map(|t| {
                let effect = match t.effect {
                    crate::auth::policies::Effect::Allow => "allow",
                    crate::auth::policies::Effect::Deny => "deny",
                };
                crate::json!({
                    "policy_id": t.policy_id,
                    "sid": t.sid,
                    "matched": t.matched,
                    "effect": effect,
                    "why_skipped": t.why_skipped.as_ref().map(|s| s.to_string()),
                })
            })
            .collect();
        let JsonValue::Object(mut envelope) = crate::json!({
            "decision": decision_str,
            "matched_policy_id": matched_pid,
            "matched_sid": matched_sid,
            "reason": outcome.reason,
        }) else {
            unreachable!()
        };
        envelope.insert("trail".to_string(), JsonValue::Array(trail));
        json_response(200, JsonValue::Object(envelope))
    }
}

fn decode_user_arg(raw: &str) -> crate::auth::UserId {
    // Accepts `username` (platform tenant), `tenant.username` or
    // `tenant/username` to align with the SQL path / display form.
    if let Some((tenant, name)) = raw.split_once('/').or_else(|| raw.split_once('.')) {
        return crate::auth::UserId::scoped(tenant.to_string(), name.to_string());
    }
    crate::auth::UserId::platform(raw.to_string())
}
