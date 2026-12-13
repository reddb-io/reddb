//! Governance / IAM / control-plane `red.*` snapshot builders.
//!
//! Serves `red.registry`, `red.registry_history`, `red.managed_policies`,
//! `red.control_events`, `red.users`, `red.api_keys`,
//! `red.control_capabilities`, `red.policy.actions`, and `red.policies`.

use super::helpers::*;
use super::*;

pub(super) fn governance_registry_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::GovernanceRegistry.columns());
    runtime
        .config_registry()
        .list_active()
        .into_iter()
        .map(|entry| record(&schema, governance_registry_fields(entry)))
        .collect()
}

pub(super) fn governance_registry_history_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::GovernanceRegistryHistory.columns());
    let registry = runtime.config_registry();
    let mut rows = Vec::new();
    for active in registry.list_active() {
        for hist in registry.history(&active.id) {
            let mut fields = governance_registry_fields(hist.entry);
            fields.extend([
                Value::text(hist.superseded_by),
                timestamp_ms_value(hist.superseded_at_ms),
                Value::text(hist.change_reason),
            ]);
            rows.push(record(&schema, fields));
        }
    }
    rows
}

pub(super) fn managed_policies_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::ManagedPolicies.columns());
    runtime
        .config_registry()
        .list_active()
        .into_iter()
        .filter(|entry| entry.managed && entry.resource_type == "policy")
        .map(|entry| {
            let policy_id = entry
                .required_resource
                .strip_prefix("policy:")
                .unwrap_or(&entry.id)
                .to_string();
            record(
                &schema,
                vec![
                    Value::text(policy_id),
                    Value::text(entry.id),
                    Value::UnsignedInteger(entry.version),
                    Value::text(entry.schema),
                    Value::text(entry.required_action),
                    Value::text(entry.required_resource),
                    Value::text(registry_evidence_requirement(entry.evidence_requirement)),
                    Value::text(entry.updated_by),
                    timestamp_ms_value(entry.updated_at_ms),
                ],
            )
        })
        .collect()
}

pub(super) fn users_snapshot(runtime: &RedDBRuntime, tenant: Option<&str>) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::Users.columns());
    let Some(auth_store) = runtime.inner.auth_store.read().clone() else {
        return Vec::new();
    };
    auth_store
        .list_users_scoped(tenant.map(Some))
        .into_iter()
        .map(|user| {
            record(
                &schema,
                vec![
                    Value::text(user.username),
                    opt_text(user.tenant_id),
                    Value::text(user.role.as_str()),
                    Value::Boolean(user.enabled),
                    timestamp_ms_value(user.created_at),
                    timestamp_ms_value(user.updated_at),
                    Value::UnsignedInteger(user.api_keys.len() as u64),
                ],
            )
        })
        .collect()
}

pub(super) fn api_keys_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::ApiKeys.columns());
    let Some(auth_store) = runtime.inner.auth_store.read().clone() else {
        return Vec::new();
    };
    let mut rows = Vec::new();
    for user in auth_store.list_users_scoped(tenant.map(Some)) {
        let owner = match user.tenant_id.as_deref() {
            Some(tenant) => format!("{tenant}/{}", user.username),
            None => user.username.clone(),
        };
        for key in user.api_keys {
            rows.push(record(
                &schema,
                vec![
                    Value::text(owner.clone()),
                    opt_text(user.tenant_id.as_deref()),
                    Value::text(key.name),
                    Value::text(key.role.as_str()),
                    timestamp_ms_value(key.created_at),
                    Value::text(api_key_fingerprint(&key.key)),
                ],
            ));
        }
    }
    rows
}

pub(super) fn control_capabilities_snapshot() -> Vec<UnifiedRecord> {
    use crate::auth::action_catalog::{ActionCategory, ACTIONS};

    let schema = schema_arc(VirtualTableKind::ControlCapabilities.columns());
    ACTIONS
        .iter()
        .filter(|entry| {
            entry.name != "*"
                && matches!(
                    entry.category,
                    ActionCategory::Policy
                        | ActionCategory::Admin
                        | ActionCategory::Config
                        | ActionCategory::Vault
                        | ActionCategory::Other
                        | ActionCategory::Wildcard
                )
        })
        .map(|entry| {
            let action = entry.name;
            let resource_kind = control_capability_resource_kind(action);
            record(
                &schema,
                vec![
                    Value::text(action),
                    Value::text(resource_kind),
                    Value::text(control_capability_scope(action)),
                    Value::text(format!("{action} on {resource_kind} resources")),
                ],
            )
        })
        .collect()
}

pub(super) fn policy_actions_snapshot() -> Vec<UnifiedRecord> {
    use crate::auth::action_catalog::{LifecycleState, ACTIONS};

    let schema = schema_arc(VirtualTableKind::PolicyActions.columns());
    ACTIONS
        .iter()
        .map(|entry| {
            let (state_name, replacement, since_version) = match &entry.lifecycle_state {
                LifecycleState::Active => ("active", Value::Null, Value::Null),
                LifecycleState::Deprecated {
                    replacement,
                    since_version,
                } => (
                    "deprecated",
                    opt_text(*replacement),
                    Value::text(*since_version),
                ),
                LifecycleState::Removed => ("removed", Value::Null, Value::Null),
            };
            record(
                &schema,
                vec![
                    Value::text(entry.name),
                    Value::text(entry.category.as_str()),
                    Value::text(state_name),
                    replacement,
                    since_version,
                    Value::text(entry.gates_description),
                ],
            )
        })
        .collect()
}

fn governance_registry_fields(entry: crate::auth::registry::ConfigRegistryEntry) -> Vec<Value> {
    vec![
        Value::text(entry.id),
        Value::UnsignedInteger(entry.version),
        Value::text(entry.resource_type),
        Value::text(entry.schema),
        Value::text(registry_mutability(entry.mutability)),
        Value::text(registry_sensitivity(entry.sensitivity)),
        Value::Boolean(entry.managed),
        Value::text(entry.required_action),
        Value::text(entry.required_resource),
        Value::text(registry_evidence_requirement(entry.evidence_requirement)),
        Value::text(entry.updated_by),
        timestamp_ms_value(entry.updated_at_ms),
    ]
}

fn registry_mutability(value: crate::auth::registry::Mutability) -> &'static str {
    match value {
        crate::auth::registry::Mutability::Immutable => "immutable",
        crate::auth::registry::Mutability::MutableViaGovernance => "mutable_via_governance",
    }
}

fn registry_sensitivity(value: crate::auth::registry::Sensitivity) -> &'static str {
    match value {
        crate::auth::registry::Sensitivity::Public => "public",
        crate::auth::registry::Sensitivity::Internal => "internal",
        crate::auth::registry::Sensitivity::Confidential => "confidential",
        crate::auth::registry::Sensitivity::Secret => "secret",
    }
}

fn registry_evidence_requirement(
    value: crate::auth::registry::EvidenceRequirement,
) -> &'static str {
    match value {
        crate::auth::registry::EvidenceRequirement::None => "none",
        crate::auth::registry::EvidenceRequirement::Metadata => "metadata",
        crate::auth::registry::EvidenceRequirement::Full => "full",
    }
}

fn api_key_fingerprint(key: &str) -> String {
    format!("blake3:{}", blake3::hash(key.as_bytes()).to_hex())
}

fn control_capability_resource_kind(action: &str) -> &str {
    if action.starts_with("red.registry:") {
        "registry"
    } else if let Some((prefix, _)) = action.split_once(':') {
        prefix
    } else {
        "system"
    }
}

fn control_capability_scope(action: &str) -> &'static str {
    if action.starts_with("admin:") || action.starts_with("red.registry:") {
        "platform"
    } else {
        "tenant"
    }
}

pub(super) fn policies_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::Policies.columns());
    let mut records = Vec::new();

    let enabled = runtime.inner.rls_enabled_tables.read().clone();
    let rls_policies = runtime.inner.rls_policies.read();
    let mut rls_entries: Vec<_> = rls_policies.iter().collect();
    rls_entries.sort_by(|(l, _), (r, _)| l.0.cmp(&r.0).then_with(|| l.1.cmp(&r.1)));
    for ((collection, _), policy) in rls_entries {
        if !collection_is_visible(collection, visible_collections) {
            continue;
        }
        records.push(policy_record(
            &schema,
            policy.name.clone(),
            Some(collection.clone()),
            "rls",
            "allow",
            vec![match policy.action {
                Some(PolicyAction::Select) => "select",
                Some(PolicyAction::Insert) => "insert",
                Some(PolicyAction::Update) => "update",
                Some(PolicyAction::Delete) => "delete",
                None => "*",
            }
            .to_string()],
            vec![policy.role.as_deref().unwrap_or("*").to_string()],
            Value::text(render_filter_for_catalog(&policy.using)),
            Value::Boolean(enabled.contains(collection)),
        ));
    }
    drop(rls_policies);

    if let Some(auth_store) = runtime.inner.auth_store.read().clone() {
        for policy in auth_store.list_policies() {
            if tenant.is_some_and(|active| {
                policy
                    .tenant
                    .as_deref()
                    .is_some_and(|owner| owner != active)
            }) {
                continue;
            }
            for (statement_index, statement) in policy.statements.iter().enumerate() {
                let collection_names = iam_statement_collections(statement);
                if collection_names.is_empty() {
                    records.push(iam_policy_record(
                        &schema,
                        &policy,
                        statement_index,
                        statement,
                        None,
                    ));
                    continue;
                }
                for collection in collection_names {
                    if collection_is_visible(&collection, visible_collections) {
                        records.push(iam_policy_record(
                            &schema,
                            &policy,
                            statement_index,
                            statement,
                            Some(collection),
                        ));
                    }
                }
            }
        }
    }

    records
}

#[allow(clippy::too_many_arguments)]
fn policy_record(
    schema: &Arc<Vec<Arc<str>>>,
    name: String,
    collection: Option<String>,
    kind: &'static str,
    effect: &'static str,
    actions: Vec<String>,
    principals: Vec<String>,
    predicate: Value,
    enabled: Value,
) -> UnifiedRecord {
    record(
        schema,
        vec![
            Value::text(name),
            opt_text(collection),
            Value::text(kind),
            Value::text(effect),
            text_array(actions),
            text_array(principals),
            predicate,
            enabled,
        ],
    )
}

fn iam_policy_record(
    schema: &Arc<Vec<Arc<str>>>,
    policy: &Policy,
    statement_index: usize,
    statement: &Statement,
    collection: Option<String>,
) -> UnifiedRecord {
    let name = statement
        .sid
        .as_ref()
        .map(|sid| format!("{}:{sid}", policy.id))
        .unwrap_or_else(|| {
            if policy.statements.len() > 1 {
                format!("{}#{}", policy.id, statement_index)
            } else {
                policy.id.clone()
            }
        });
    let actions = statement
        .actions
        .iter()
        .map(|action| match action {
            ActionPattern::Exact(value) => value.clone(),
            ActionPattern::Wildcard => "*".to_string(),
            ActionPattern::Prefix(prefix) => format!("{prefix}:*"),
        })
        .collect();
    let effect = match statement.effect {
        Effect::Allow => "allow",
        Effect::Deny => "deny",
    };
    policy_record(
        schema,
        name,
        collection,
        "iam",
        effect,
        actions,
        Vec::new(),
        Value::Null,
        Value::Boolean(true),
    )
}

fn iam_statement_collections(statement: &Statement) -> Vec<String> {
    let mut out: Vec<String> = statement
        .resources
        .iter()
        .filter_map(|resource| match resource {
            ResourcePattern::Exact { kind, name }
                if kind.eq_ignore_ascii_case("table")
                    || kind.eq_ignore_ascii_case("collection") =>
            {
                Some(name.clone())
            }
            _ => None,
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

pub(crate) fn render_filter_for_catalog(filter: &Filter) -> String {
    match filter {
        Filter::Compare { field, op, value } => format!(
            "{} {op} {}",
            render_field_for_catalog(field),
            reddb_rql::renderer::render_value_sql(value)
        ),
        Filter::CompareFields { left, op, right } => format!(
            "{} {op} {}",
            render_field_for_catalog(left),
            render_field_for_catalog(right)
        ),
        Filter::CompareExpr { lhs, op, rhs } => format!(
            "{} {op} {}",
            render_expr_for_catalog(lhs),
            render_expr_for_catalog(rhs)
        ),
        Filter::And(l, r) => format!(
            "({}) AND ({})",
            render_filter_for_catalog(l),
            render_filter_for_catalog(r)
        ),
        Filter::Or(l, r) => format!(
            "({}) OR ({})",
            render_filter_for_catalog(l),
            render_filter_for_catalog(r)
        ),
        Filter::Not(inner) => format!("NOT ({})", render_filter_for_catalog(inner)),
        Filter::IsNull(field) => format!("{} IS NULL", render_field_for_catalog(field)),
        Filter::IsNotNull(field) => format!("{} IS NOT NULL", render_field_for_catalog(field)),
        Filter::In { field, values } => format!(
            "{} IN ({})",
            render_field_for_catalog(field),
            values
                .iter()
                .map(reddb_rql::renderer::render_value_sql)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Filter::Between { field, low, high } => format!(
            "{} BETWEEN {} AND {}",
            render_field_for_catalog(field),
            reddb_rql::renderer::render_value_sql(low),
            reddb_rql::renderer::render_value_sql(high)
        ),
        Filter::Like { field, pattern } => {
            format!("{} LIKE '{pattern}'", render_field_for_catalog(field))
        }
        Filter::StartsWith { field, prefix } => {
            format!("{} STARTS WITH '{prefix}'", render_field_for_catalog(field))
        }
        Filter::EndsWith { field, suffix } => {
            format!("{} ENDS WITH '{suffix}'", render_field_for_catalog(field))
        }
        Filter::Contains { field, substring } => {
            format!("{} CONTAINS '{substring}'", render_field_for_catalog(field))
        }
    }
}

fn render_expr_for_catalog(expr: &Expr) -> String {
    let join_exprs = |exprs: &[Expr]| {
        exprs
            .iter()
            .map(render_expr_for_catalog)
            .collect::<Vec<_>>()
            .join(", ")
    };
    match expr {
        Expr::Literal { value, .. } => reddb_rql::renderer::render_value_sql(value),
        Expr::Column { field, .. } => render_field_for_catalog(field),
        Expr::Parameter { index, .. } => format!("${index}"),
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            format!(
                "{} {op:?} {}",
                render_expr_for_catalog(lhs),
                render_expr_for_catalog(rhs)
            )
        }
        Expr::UnaryOp { op, operand, .. } => match op {
            UnaryOp::Not => format!("NOT {}", render_expr_for_catalog(operand)),
            UnaryOp::Neg => format!("-{}", render_expr_for_catalog(operand)),
        },
        Expr::Cast { inner, target, .. } => {
            format!("CAST({} AS {target:?})", render_expr_for_catalog(inner))
        }
        Expr::FunctionCall { name, args, .. } => format!("{name}({})", join_exprs(args)),
        Expr::Case { .. } => format!("{expr:?}"),
        Expr::IsNull {
            operand, negated, ..
        } => format!(
            "{} IS {}NULL",
            render_expr_for_catalog(operand),
            if *negated { "NOT " } else { "" }
        ),
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => format!(
            "{} {}IN ({})",
            render_expr_for_catalog(target),
            if *negated { "NOT " } else { "" },
            join_exprs(values)
        ),
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => format!(
            "{} {}BETWEEN {} AND {}",
            render_expr_for_catalog(target),
            if *negated { "NOT " } else { "" },
            render_expr_for_catalog(low),
            render_expr_for_catalog(high)
        ),
        Expr::Subquery { .. } => "(SELECT ...)".to_string(),
        Expr::WindowFunctionCall { name, args, .. } => {
            format!("{name}({}) OVER (...)", join_exprs(args))
        }
    }
}

fn render_field_for_catalog(field: &FieldRef) -> String {
    match field {
        FieldRef::TableColumn { table, column } if table.is_empty() => column.clone(),
        FieldRef::TableColumn { table, column } => format!("{table}.{column}"),
        FieldRef::NodeProperty { alias, property } | FieldRef::EdgeProperty { alias, property } => {
            format!("{alias}.{property}")
        }
        FieldRef::NodeId { alias } => format!("{alias}.id"),
    }
}
