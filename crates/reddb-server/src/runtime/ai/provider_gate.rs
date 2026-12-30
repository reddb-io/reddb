use crate::ai::AiProvider;
use crate::auth::policies::{self as iam_policies, Decision, Policy, ResourceRef};
use crate::auth::UserId;
use crate::runtime::authz::policy_columns::runtime_iam_context;
use crate::runtime::execution_context::caller_account;
use crate::runtime::RedDBRuntime;
use crate::{RedDBError, RedDBResult};

pub fn enforce(runtime: &RedDBRuntime, provider: &AiProvider) -> RedDBResult<()> {
    let Some(auth_store) = runtime.inner.auth_store.read().clone() else {
        return Ok(());
    };
    if !auth_store.iam_authorization_enabled() {
        return Ok(());
    }
    let Some((username, role)) = crate::runtime::impl_core::current_auth_identity() else {
        return Ok(());
    };
    let principal = caller_account(&username);
    let token = provider.token().to_string();
    let action = format!("ai:provider:{token}");
    let tenant = principal.tenant.as_deref();
    let mut resource = ResourceRef::new("ai-provider", token.clone());
    resource.tenant = principal.tenant.clone();
    let ctx = runtime_iam_context(role, &principal, tenant);
    let policies = auth_store.effective_policies(&principal);
    let refs: Vec<&Policy> = policies.iter().map(|p| p.as_ref()).collect();
    let (outcome, matched_policy_id, matched_sid) =
        match iam_policies::evaluate(&refs, &action, &resource, &ctx) {
            Decision::Deny {
                matched_policy_id,
                matched_sid,
            } => ("deny", matched_policy_id, matched_sid),
            Decision::Allow {
                matched_policy_id,
                matched_sid,
            } => ("allow", matched_policy_id, matched_sid),
            Decision::DefaultDeny | Decision::AdminBypass => return Ok(()),
        };
    record_gate_audit(
        runtime,
        &principal,
        &action,
        &resource,
        outcome,
        Some(matched_policy_id.as_str()),
        matched_sid.as_deref(),
    );
    if outcome == "deny" {
        return Err(RedDBError::Query(format!(
            "policy: principal '{}' is not allowed to use AI provider '{}'",
            principal.username, token
        )));
    }
    Ok(())
}

fn record_gate_audit(
    runtime: &RedDBRuntime,
    principal: &UserId,
    action: &str,
    resource: &ResourceRef,
    outcome: &str,
    matched_policy_id: Option<&str>,
    matched_sid: Option<&str>,
) {
    if !crate::runtime::execution_context::first_in_statement(format!(
        "{action} {outcome} {principal}"
    )) {
        return;
    }
    let mut detail = crate::json::Map::new();
    detail.insert(
        "action".to_string(),
        crate::json::Value::String(action.to_string()),
    );
    detail.insert(
        "resource".to_string(),
        crate::json::Value::String(format!("{}:{}", resource.kind, resource.name)),
    );
    if let Some(id) = matched_policy_id {
        detail.insert(
            "matched_policy_id".to_string(),
            crate::json::Value::String(id.to_string()),
        );
    }
    if let Some(sid) = matched_sid {
        detail.insert(
            "matched_sid".to_string(),
            crate::json::Value::String(sid.to_string()),
        );
    }
    let principal_label = match principal.tenant.as_deref() {
        Some(t) => format!("{t}/{}", principal.username),
        None => principal.username.clone(),
    };
    runtime.audit_log().record(
        "ai.provider.gate",
        &principal_label,
        &format!("{}:{}", resource.kind, resource.name),
        outcome,
        crate::json::Value::Object(detail),
    );
}
