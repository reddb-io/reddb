//! IAM / GRANT / user / policy statement-execution family extracted
//! from `impl_core` (issue #1623, PRD #1619). Behaviour-preserving
//! move: these methods consume the policy-column helpers that live in
//! [`super::policy_columns`]. The central dispatch in
//! [`super::super::impl_core`] calls the (unchanged) `pub(crate)` methods.
use super::super::execution_context::{
    caller_account, current_auth_identity, current_auth_principal, current_tenant,
};
use super::super::*;
use super::policy_columns::*;
use crate::auth::account_changes::AccountChange;

impl RedDBRuntime {
    pub(crate) fn execute_grant_statement(
        &self,
        query: &str,
        stmt: &reddb_rql::ast::GrantStmt,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        use crate::auth::UserId;
        use reddb_rql::ast::{GrantObjectKind, GrantPrincipalRef};

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        // Granter identity + role.
        let (gname, grole) = current_auth_identity().ok_or_else(|| {
            RedDBError::Query("GRANT requires an authenticated principal".to_string())
        })?;
        let tenant = current_tenant();
        let granter = caller_account(&gname);
        let granter_role = grole;

        // Build the action set.
        let mut actions: Vec<Action> = Vec::new();
        if stmt.all {
            actions.push(Action::All);
        } else {
            for kw in &stmt.actions {
                let a = Action::from_keyword(kw).ok_or_else(|| {
                    RedDBError::Query(format!("unknown privilege keyword `{}`", kw))
                })?;
                actions.push(a);
            }
        }

        // Only `UNMASK` is decided per column. Any other privilege would be
        // granted for the whole table, more than the statement asks for.
        if stmt.columns.is_some() && actions.iter().any(|action| *action != Action::Unmask) {
            return Err(RedDBError::Query(
                "GRANT with a column list is only supported for UNMASK; grant the table and deny columns with a policy on `column:<table>.<column>`".to_string(),
            ));
        }

        // Audit emit (printed; structured emission is Agent #4's lane).
        let _answers = self.forget_answers_after();
        let applied = auth_store
            .as_one_change(|| {
                let mut applied = 0usize;
                for obj in &stmt.objects {
                    let resource = match stmt.object_kind {
                        GrantObjectKind::Table => Resource::Table {
                            schema: obj.schema.clone(),
                            table: obj.name.clone(),
                        },
                        GrantObjectKind::Schema => Resource::Schema(obj.name.clone()),
                        GrantObjectKind::Database => Resource::Database,
                        GrantObjectKind::Function => Resource::Function {
                            schema: obj.schema.clone(),
                            name: obj.name.clone(),
                        },
                    };
                    for principal in &stmt.principals {
                        let p = match principal {
                            GrantPrincipalRef::Public => GrantPrincipal::Public,
                            GrantPrincipalRef::Group(g) => GrantPrincipal::Group(g.clone()),
                            GrantPrincipalRef::User { tenant, name } => {
                                GrantPrincipal::User(UserId::from_parts(tenant.as_deref(), name))
                            }
                        };
                        // The grant lives in the session's tenant. `AuthStore::grant`
                        // checks the recipient and what the granter may pass on.
                        auth_store.grant_with_columns(
                            &granter,
                            granter_role,
                            p.clone(),
                            resource.clone(),
                            actions.clone(),
                            stmt.with_grant_option,
                            tenant.clone(),
                            stmt.columns.clone(),
                        )?;

                        // IAM policy translation: every GRANT also lands as a
                        // synthetic `_grant_<id>` policy attached to the
                        // principal so the new evaluator sees it.
                        if let Some(policy) =
                            grant_to_iam_policy(&p, &resource, &actions, tenant.as_deref())
                        {
                            let pid = policy.id.clone();
                            auth_store.put_policy_internal(policy)?;
                            let attachment = match &p {
                                GrantPrincipal::User(uid) => {
                                    crate::auth::store::PrincipalRef::User(uid.clone())
                                }
                                GrantPrincipal::Group(group) => {
                                    crate::auth::store::PrincipalRef::Group(group.clone())
                                }
                                GrantPrincipal::Public => crate::auth::store::PrincipalRef::Group(
                                    crate::auth::store::PUBLIC_IAM_GROUP.to_string(),
                                ),
                            };
                            auth_store.attach_policy(attachment, &pid)?;
                        }
                        applied += 1;
                    }
                }
                Ok(applied)
            })
            .map_err(|e| RedDBError::Query(e.to_string()));

        let applied = applied?;
        tracing::info!(
            target: "audit",
            principal = %granter,
            action = "grant",
            targets = applied,
            "GRANT applied"
        );
        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("GRANT applied to {} target(s)", applied),
            "grant",
        ))
    }

    /// Translate the parsed [`RevokeStmt`] into AuthStore mutations.
    pub(crate) fn execute_revoke_statement(
        &self,
        query: &str,
        stmt: &reddb_rql::ast::RevokeStmt,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        use crate::auth::UserId;
        use reddb_rql::ast::{GrantObjectKind, GrantPrincipalRef};

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        let (gname, grole) = current_auth_identity().ok_or_else(|| {
            RedDBError::Query("REVOKE requires an authenticated principal".to_string())
        })?;
        let granter = caller_account(&gname);
        let granter_role = grole;
        // Whose grants to PUBLIC it takes back. Those of every tenant if it
        // works for none.
        let tenant = current_tenant();
        let scope = granter.tenant.as_deref().or(tenant.as_deref());

        let actions: Vec<Action> = if stmt.all {
            vec![Action::All]
        } else {
            let mut parsed = Vec::with_capacity(stmt.actions.len());
            for kw in &stmt.actions {
                let a = Action::from_keyword(kw).ok_or_else(|| {
                    RedDBError::Query(format!("unknown privilege keyword `{}`", kw))
                })?;
                parsed.push(a);
            }
            parsed
        };

        let _answers = self.forget_answers_after();
        let total_removed = auth_store
            .as_one_change(|| {
                let mut total_removed = 0usize;
                for obj in &stmt.objects {
                    let resource = match stmt.object_kind {
                        GrantObjectKind::Table => Resource::Table {
                            schema: obj.schema.clone(),
                            table: obj.name.clone(),
                        },
                        GrantObjectKind::Schema => Resource::Schema(obj.name.clone()),
                        GrantObjectKind::Database => Resource::Database,
                        GrantObjectKind::Function => Resource::Function {
                            schema: obj.schema.clone(),
                            name: obj.name.clone(),
                        },
                    };
                    for principal in &stmt.principals {
                        let p = match principal {
                            GrantPrincipalRef::Public => GrantPrincipal::Public,
                            GrantPrincipalRef::Group(g) => GrantPrincipal::Group(g.clone()),
                            GrantPrincipalRef::User { tenant, name } => {
                                GrantPrincipal::User(UserId::from_parts(tenant.as_deref(), name))
                            }
                        };
                        let mut removed = auth_store.revoke_with_columns(
                            &granter,
                            granter_role,
                            &p,
                            &resource,
                            &actions,
                            stmt.columns.as_deref(),
                            scope,
                        )?;
                        // `Action::Unmask` never synthesizes an IAM policy (see `grant_to_iam_policy`),
                        // so revoking `UNMASK` must not touch a wildcard `GRANT ALL` IAM policy.
                        let iam_actions: Vec<Action> = actions
                            .iter()
                            .copied()
                            .filter(|a| *a != Action::Unmask)
                            .collect();
                        if !iam_actions.is_empty() {
                            let policies = auth_store.revoke_synthetic_grant_policies(
                                &p,
                                &resource,
                                &iam_actions,
                                scope,
                            )?;
                            // An older REVOKE can have left the policy behind.
                            removed = removed.max(policies);
                        }
                        total_removed += removed;
                    }
                }
                auth_store.delete_unattached_grant_policies(scope)?;
                Ok(total_removed)
            })
            .map_err(|e| RedDBError::Query(e.to_string()));

        let total_removed = total_removed?;
        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("REVOKE removed {} grant(s)", total_removed),
            "revoke",
        ))
    }

    /// Translate the parsed [`CreateUserStmt`] into an AuthStore user.
    pub(crate) fn execute_create_user_statement(
        &self,
        query: &str,
        stmt: &reddb_rql::ast::CreateUserStmt,
    ) -> RedDBResult<RuntimeQueryResult> {
        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        let (_, grole) = current_auth_identity().ok_or_else(|| {
            RedDBError::Query("CREATE USER requires an authenticated principal".to_string())
        })?;
        if grole != crate::auth::Role::Admin {
            return Err(RedDBError::Query(
                "CREATE USER requires Admin role".to_string(),
            ));
        }

        let role = crate::auth::Role::from_str(&stmt.role)
            .ok_or_else(|| RedDBError::Query(format!("invalid role `{}`", stmt.role)))?;
        let actor = current_auth_principal().ok_or_else(|| {
            RedDBError::Query("CREATE USER requires a credential principal".to_string())
        })?;
        let target = crate::auth::UserId::from_parts(stmt.tenant.as_deref(), &stmt.username);
        auth_store
            .authorize_account_change(&actor, grole, AccountChange::Create(role), &target)
            .map_err(|message| {
                RedDBError::Query(format!("CREATE USER denied by IAM policy: {message}"))
            })?;
        let _answers = self.forget_answers_after();
        let user = auth_store
            .create_user_in_tenant(stmt.tenant.as_deref(), &stmt.username, &stmt.password, role)
            .map_err(|e| RedDBError::Query(e.to_string()))?;

        let target = crate::auth::UserId::from_parts(user.tenant_id.as_deref(), &user.username);
        tracing::info!(
            target: "audit",
            principal = %target,
            role = %role,
            action = "create_user",
            "CREATE USER applied"
        );

        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("CREATE USER {} applied", target),
            "create_user",
        ))
    }

    /// Translate the parsed [`AlterUserStmt`] into AuthStore mutations.
    pub(crate) fn execute_alter_user_statement(
        &self,
        query: &str,
        stmt: &reddb_rql::ast::AlterUserStmt,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::privileges::UserAttributes;
        use crate::auth::UserId;
        use reddb_rql::ast::AlterUserAttribute;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        let (_, grole) = current_auth_identity().ok_or_else(|| {
            RedDBError::Query("ALTER USER requires an authenticated principal".to_string())
        })?;
        if grole != crate::auth::Role::Admin {
            return Err(RedDBError::Query(
                "ALTER USER requires Admin role".to_string(),
            ));
        }

        let target = UserId::from_parts(stmt.tenant.as_deref(), &stmt.username);
        let actor = current_auth_principal().ok_or_else(|| {
            RedDBError::Query("ALTER USER requires a credential principal".to_string())
        })?;
        // Apply attributes incrementally — each one reads the current
        // record, mutates the relevant field, writes back.
        let mut attrs = auth_store.user_attributes(&target);
        for attr in &stmt.attributes {
            let change = match attr {
                AlterUserAttribute::Disable => AccountChange::Disable,
                AlterUserAttribute::Password(_) => AccountChange::Password,
                AlterUserAttribute::Enable => AccountChange::Enable,
                // A later end brings an account back like `ENABLE`.
                AlterUserAttribute::ValidUntil(end)
                    if attrs.valid_until.is_some_and(|now| {
                        parse_timestamp_to_ms(end).is_some_and(|end| end > now)
                    }) =>
                {
                    AccountChange::Enable
                }
                AlterUserAttribute::AddGroup(group) => AccountChange::JoinGroup(group),
                AlterUserAttribute::DropGroup(group) => AccountChange::LeaveGroup(group),
                AlterUserAttribute::ValidUntil(_)
                | AlterUserAttribute::ConnectionLimit(_)
                | AlterUserAttribute::SetSearchPath(_) => AccountChange::Settings,
            };
            auth_store
                .authorize_account_change(&actor, grole, change, &target)
                .map_err(|message| {
                    RedDBError::Query(format!("ALTER USER denied by IAM policy: {message}"))
                })?;
        }

        let mut enable_change: Option<bool> = None;
        let mut new_password_change: Option<String> = None;

        for a in &stmt.attributes {
            match a {
                AlterUserAttribute::ValidUntil(ts) => {
                    // Parse ISO-ish timestamp → ms since epoch. Fall
                    // back to integer-ms parsing for callers that pass
                    // `'1234567890123'`.
                    let ms = parse_timestamp_to_ms(ts).ok_or_else(|| {
                        RedDBError::Query(format!("invalid VALID UNTIL timestamp `{ts}`"))
                    })?;
                    attrs.valid_until = Some(ms);
                }
                AlterUserAttribute::ConnectionLimit(n) => {
                    if *n < 0 {
                        return Err(RedDBError::Query(
                            "CONNECTION LIMIT must be non-negative".to_string(),
                        ));
                    }
                    attrs.connection_limit = Some(*n as u32);
                }
                AlterUserAttribute::SetSearchPath(p) => {
                    attrs.search_path = Some(p.clone());
                }
                AlterUserAttribute::AddGroup(g) => {
                    if !attrs.groups.iter().any(|existing| existing == g) {
                        attrs.groups.push(g.clone());
                        attrs.groups.sort();
                    }
                }
                AlterUserAttribute::DropGroup(g) => {
                    attrs.groups.retain(|existing| existing != g);
                }
                AlterUserAttribute::Enable => enable_change = Some(true),
                AlterUserAttribute::Disable => enable_change = Some(false),
                AlterUserAttribute::Password(new_password) => {
                    new_password_change = Some(new_password.clone());
                }
            }
        }

        // Each part is a change of its own, so the first ones stay when a later
        // one fails.
        let _answers = self.forget_answers_after();
        auth_store
            .set_user_attributes(&target, attrs)
            .map_err(|e| RedDBError::Query(e.to_string()))?;
        if let Some(en) = enable_change {
            auth_store
                .set_user_enabled(&target, en)
                .map_err(|e| RedDBError::Query(e.to_string()))?;
        }
        if let Some(new_password) = &new_password_change {
            auth_store
                .set_password_by_admin(&target, new_password)
                .map_err(|e| RedDBError::Query(e.to_string()))?;
        }
        // Persistent sessions and refresh tokens share the registry cleared by
        // the account mutation. An explicitly in-memory authority keeps its own.
        #[cfg(not(target_family = "wasm"))]
        if (enable_change == Some(false) || new_password_change.is_some())
            && auth_store.credential_registry.read().is_none()
        {
            if let Some(authority) = self.browser_token_authority() {
                authority
                    .revoke_all_for(&target.username, target.tenant.as_deref())
                    .map_err(|err| RedDBError::Query(err.to_string()))?;
            }
        }
        tracing::info!(
            target: "audit",
            principal = %target,
            action = "alter_user",
            "ALTER USER applied"
        );

        let echoed_query = if new_password_change.is_some() {
            format!("ALTER USER {} PASSWORD '***'", target)
        } else {
            query.to_string()
        };
        Ok(RuntimeQueryResult::ok_message(
            echoed_query,
            &format!("ALTER USER {} applied", target),
            "alter_user",
        ))
    }

    // -----------------------------------------------------------------
    // IAM policy executors
    // -----------------------------------------------------------------

    pub(crate) fn execute_create_iam_policy(
        &self,
        query: &str,
        id: &str,
        json: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::policies::Policy;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        // Parse + validate. The kernel rejects oversize / bad shape /
        // bad action keywords. If the supplied id differs from the JSON
        // id, override it with the SQL-provided id (the JSON id is
        // optional context — the SQL DDL form is authoritative).
        let mut policy = Policy::from_json_str(json)
            .map_err(|e| RedDBError::Query(format!("policy parse: {e}")))?;
        if policy.id != id {
            policy.id = id.to_string();
        }
        let pid = policy.id.clone();
        let tenant = current_tenant();
        if let Some(tenant) = &tenant {
            if auth_store
                .get_policy(&pid)
                .is_some_and(|existing| existing.tenant.as_ref() != Some(tenant))
            {
                return Err(RedDBError::Query(
                    "cannot overwrite a policy owned by another tenant or the platform".into(),
                ));
            }
            policy.tenant = Some(tenant.clone());
        }
        let (actor_name, actor_role) = current_auth_identity()
            .unwrap_or_else(|| ("anonymous".to_string(), crate::auth::Role::Read));
        let actor = caller_account(&actor_name);
        let eval_ctx = runtime_iam_context(actor_role, &actor, tenant.as_deref());
        let event_ctx = self.policy_mutation_control_ctx(&actor, tenant.as_deref());
        let _answers = self.forget_answers_after();
        let ledger = self.inner.control_event_ledger.read();
        let control = crate::auth::store::PolicyMutationControl {
            ctx: &event_ctx,
            ledger: ledger.as_ref(),
            config: self.inner.control_event_config,
            registry: Some(self.inner.config_registry.as_ref()),
            actor: &actor,
            eval_ctx: &eval_ctx,
        };
        auth_store
            .put_policy_with_control_events(policy, &control)
            .map_err(|e| RedDBError::Query(e.to_string()))?;

        let principal = actor_name;
        tracing::info!(
            target: "audit",
            principal = %principal,
            action = "iam:policy.put",
            matched_policy_id = %pid,
            "CREATE POLICY applied"
        );
        self.inner.audit_log.record(
            "iam/policy.put",
            &principal,
            &pid,
            "ok",
            crate::json::Value::Null,
        );

        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("policy `{pid}` stored"),
            "create_iam_policy",
        ))
    }

    pub(crate) fn execute_drop_iam_policy(
        &self,
        query: &str,
        id: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;
        let tenant = current_tenant();
        if let Some(tenant) = &tenant {
            if auth_store
                .get_policy(id)
                .is_some_and(|policy| policy.tenant.as_ref() != Some(tenant))
            {
                return Err(RedDBError::Query(
                    "cannot drop a policy owned by another tenant or the platform".into(),
                ));
            }
        }
        let (actor_name, actor_role) = current_auth_identity()
            .unwrap_or_else(|| ("anonymous".to_string(), crate::auth::Role::Read));
        let actor = caller_account(&actor_name);
        let eval_ctx = runtime_iam_context(actor_role, &actor, tenant.as_deref());
        let event_ctx = self.policy_mutation_control_ctx(&actor, tenant.as_deref());
        let _answers = self.forget_answers_after();
        let ledger = self.inner.control_event_ledger.read();
        let control = crate::auth::store::PolicyMutationControl {
            ctx: &event_ctx,
            ledger: ledger.as_ref(),
            config: self.inner.control_event_config,
            registry: Some(self.inner.config_registry.as_ref()),
            actor: &actor,
            eval_ctx: &eval_ctx,
        };
        auth_store
            .delete_policy_with_control_events(id, &control)
            .map_err(|e| RedDBError::Query(e.to_string()))?;

        let principal = actor_name;
        tracing::info!(
            target: "audit",
            principal = %principal,
            action = "iam:policy.drop",
            matched_policy_id = %id,
            "DROP POLICY applied"
        );
        self.inner.audit_log.record(
            "iam/policy.drop",
            &principal,
            id,
            "ok",
            crate::json::Value::Null,
        );

        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("policy `{id}` dropped"),
            "drop_iam_policy",
        ))
    }

    pub(crate) fn execute_attach_policy(
        &self,
        query: &str,
        policy_id: &str,
        principal: &reddb_rql::ast::PolicyPrincipalRef,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;
        use reddb_rql::ast::PolicyPrincipalRef;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;
        let p = match principal {
            PolicyPrincipalRef::User(u) => PrincipalRef::User(UserId::from_parts(
                u.tenant.as_deref().or(current_tenant().as_deref()),
                &u.username,
            )),
            PolicyPrincipalRef::Group(g) => PrincipalRef::Group(g.clone()),
        };
        let tenant = current_tenant();
        if let (Some(actor_tenant), PrincipalRef::User(user)) = (&tenant, &p) {
            if user.tenant.as_ref() != Some(actor_tenant) {
                return Err(RedDBError::Query(
                    "tenant policy administrators cannot attach or detach policies across tenants"
                        .into(),
                ));
            }
        }
        if let Some(tenant) = &tenant {
            if auth_store
                .get_policy(policy_id)
                .is_some_and(|policy| policy.tenant.as_ref() != Some(tenant))
            {
                return Err(RedDBError::Query(
                    "tenant administrators can attach or detach only tenant-owned policies".into(),
                ));
            }
        }
        let pretty_target = principal_label(principal);
        let (actor_name, actor_role) = current_auth_identity()
            .unwrap_or_else(|| ("anonymous".to_string(), crate::auth::Role::Read));
        let actor = caller_account(&actor_name);
        let eval_ctx = runtime_iam_context(actor_role, &actor, tenant.as_deref());
        let event_ctx = self.policy_mutation_control_ctx(&actor, tenant.as_deref());
        let _answers = self.forget_answers_after();
        let ledger = self.inner.control_event_ledger.read();
        let control = crate::auth::store::PolicyMutationControl {
            ctx: &event_ctx,
            ledger: ledger.as_ref(),
            config: self.inner.control_event_config,
            registry: Some(self.inner.config_registry.as_ref()),
            actor: &actor,
            eval_ctx: &eval_ctx,
        };
        auth_store
            .attach_policy_with_control_events(p, policy_id, &control)
            .map_err(|e| RedDBError::Query(e.to_string()))?;

        let principal_str = actor_name;
        tracing::info!(
            target: "audit",
            principal = %principal_str,
            action = "iam:policy.attach",
            matched_policy_id = %policy_id,
            target = %pretty_target,
            "ATTACH POLICY applied"
        );
        self.inner.audit_log.record(
            "iam/policy.attach",
            &principal_str,
            &pretty_target,
            "ok",
            crate::json::Value::Null,
        );

        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("policy `{policy_id}` attached to {pretty_target}"),
            "attach_policy",
        ))
    }

    pub(crate) fn execute_detach_policy(
        &self,
        query: &str,
        policy_id: &str,
        principal: &reddb_rql::ast::PolicyPrincipalRef,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;
        use reddb_rql::ast::PolicyPrincipalRef;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;
        let p = match principal {
            PolicyPrincipalRef::User(u) => PrincipalRef::User(UserId::from_parts(
                u.tenant.as_deref().or(current_tenant().as_deref()),
                &u.username,
            )),
            PolicyPrincipalRef::Group(g) => PrincipalRef::Group(g.clone()),
        };
        let tenant = current_tenant();
        if let (Some(actor_tenant), PrincipalRef::User(user)) = (&tenant, &p) {
            if user.tenant.as_ref() != Some(actor_tenant) {
                return Err(RedDBError::Query(
                    "tenant policy administrators cannot attach or detach policies across tenants"
                        .into(),
                ));
            }
        }
        if let Some(tenant) = &tenant {
            if auth_store
                .get_policy(policy_id)
                .is_some_and(|policy| policy.tenant.as_ref() != Some(tenant))
            {
                return Err(RedDBError::Query(
                    "tenant administrators can attach or detach only tenant-owned policies".into(),
                ));
            }
        }
        let pretty_target = principal_label(principal);
        let (actor_name, actor_role) = current_auth_identity()
            .unwrap_or_else(|| ("anonymous".to_string(), crate::auth::Role::Read));
        let actor = caller_account(&actor_name);
        let eval_ctx = runtime_iam_context(actor_role, &actor, tenant.as_deref());
        let event_ctx = self.policy_mutation_control_ctx(&actor, tenant.as_deref());
        let _answers = self.forget_answers_after();
        let ledger = self.inner.control_event_ledger.read();
        let control = crate::auth::store::PolicyMutationControl {
            ctx: &event_ctx,
            ledger: ledger.as_ref(),
            config: self.inner.control_event_config,
            registry: Some(self.inner.config_registry.as_ref()),
            actor: &actor,
            eval_ctx: &eval_ctx,
        };
        auth_store
            .detach_policy_with_control_events(p, policy_id, &control)
            .map_err(|e| RedDBError::Query(e.to_string()))?;

        let principal_str = actor_name;
        tracing::info!(
            target: "audit",
            principal = %principal_str,
            action = "iam:policy.detach",
            matched_policy_id = %policy_id,
            target = %pretty_target,
            "DETACH POLICY applied"
        );
        self.inner.audit_log.record(
            "iam/policy.detach",
            &principal_str,
            &pretty_target,
            "ok",
            crate::json::Value::Null,
        );

        Ok(RuntimeQueryResult::ok_message(
            query.to_string(),
            &format!("policy `{policy_id}` detached from {pretty_target}"),
            "detach_policy",
        ))
    }

    pub(crate) fn execute_show_policies(
        &self,
        query: &str,
        filter: Option<&reddb_rql::ast::PolicyPrincipalRef>,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::UserId;
        use crate::storage::query::unified::UnifiedRecord;
        use reddb_rql::ast::PolicyPrincipalRef;
        use reddb_types::Value as SchemaValue;
        use std::sync::Arc;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        let pols: Arc<[Arc<crate::auth::policies::Policy>]> = match filter {
            None => auth_store.list_policies().into(),
            Some(PolicyPrincipalRef::User(u)) => {
                let id = UserId::from_parts(
                    u.tenant.as_deref().or(current_tenant().as_deref()),
                    &u.username,
                );
                auth_store.effective_policies(&id)
            }
            Some(PolicyPrincipalRef::Group(g)) => auth_store.group_policies(g).into(),
        };

        let mut records = Vec::with_capacity(pols.len() + 1);

        // Header row (#712 / S5A): synthetic record at index 0 that
        // reports the active PolicyEnforcementMode and the hard-cutover
        // version, so an operator running SHOW POLICIES can see the
        // current posture without a separate command.
        let mode = auth_store.enforcement_mode();
        let mut header = UnifiedRecord::default();
        header.set_arc(
            Arc::from("id"),
            SchemaValue::text("<enforcement_mode>".to_string()),
        );
        header.set_arc(Arc::from("statements"), SchemaValue::Integer(0));
        header.set_arc(Arc::from("tenant"), SchemaValue::Null);
        let header_json = format!(
            r#"{{"enforcement_mode":"{}","policy_only_hard_version":"{}"}}"#,
            mode.as_str(),
            crate::auth::enforcement_mode::POLICY_ONLY_HARD_VERSION
        );
        header.set_arc(Arc::from("json"), SchemaValue::text(header_json));
        records.push(header);

        for p in pols.iter() {
            let mut rec = UnifiedRecord::default();
            rec.set_arc(Arc::from("id"), SchemaValue::text(p.id.clone()));
            rec.set_arc(
                Arc::from("statements"),
                SchemaValue::Integer(p.statements.len() as i64),
            );
            rec.set_arc(
                Arc::from("tenant"),
                p.tenant
                    .as_deref()
                    .map(|t| SchemaValue::text(t.to_string()))
                    .unwrap_or(SchemaValue::Null),
            );
            rec.set_arc(Arc::from("json"), SchemaValue::text(p.to_json_string()));
            records.push(rec);
        }
        let mut result = crate::storage::query::unified::UnifiedResult::empty();
        result.records = records;
        Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "show_policies",
            engine: "iam-policies",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    pub(crate) fn execute_show_effective_permissions(
        &self,
        query: &str,
        user: &reddb_rql::ast::PolicyUserRef,
        resource: Option<&reddb_rql::ast::PolicyResourceRef>,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::UserId;
        use crate::storage::query::unified::UnifiedRecord;
        use reddb_types::Value as SchemaValue;
        use std::sync::Arc;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;
        let id = UserId::from_parts(
            user.tenant.as_deref().or(current_tenant().as_deref()),
            &user.username,
        );
        let pols = auth_store.effective_policies(&id);

        // Show one row per (policy, statement) tuple, plus any
        // resource-level filter passed by the caller.
        let mut records = Vec::new();
        for p in pols.iter() {
            for (idx, st) in p.statements.iter().enumerate() {
                if let Some(_r) = resource {
                    // Naive filter: render statement targets to strings
                    // and skip if no match. Conservative default = include
                    // (the simulator handles fine-grained matching).
                }
                let mut rec = UnifiedRecord::default();
                rec.set_arc(Arc::from("policy_id"), SchemaValue::text(p.id.clone()));
                rec.set_arc(
                    Arc::from("statement_index"),
                    SchemaValue::Integer(idx as i64),
                );
                rec.set_arc(
                    Arc::from("sid"),
                    st.sid
                        .as_deref()
                        .map(|s| SchemaValue::text(s.to_string()))
                        .unwrap_or(SchemaValue::Null),
                );
                rec.set_arc(
                    Arc::from("effect"),
                    SchemaValue::text(match st.effect {
                        crate::auth::policies::Effect::Allow => "allow",
                        crate::auth::policies::Effect::Deny => "deny",
                    }),
                );
                rec.set_arc(
                    Arc::from("actions"),
                    SchemaValue::Integer(st.actions.len() as i64),
                );
                rec.set_arc(
                    Arc::from("resources"),
                    SchemaValue::Integer(st.resources.len() as i64),
                );
                records.push(rec);
            }
        }
        let mut result = crate::storage::query::unified::UnifiedResult::empty();
        result.records = records;
        Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "show_effective_permissions",
            engine: "iam-policies",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    pub(crate) fn execute_lint_policy(
        &self,
        query: &str,
        source: &reddb_rql::ast::LintPolicySource,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::policy_linter::lint;
        use crate::storage::query::unified::UnifiedRecord;
        use reddb_rql::ast::LintPolicySource;
        use reddb_types::Value as SchemaValue;
        use std::sync::Arc;

        // Resolve the policy text. `JSON` source lints the literal
        // verbatim; `Id` source fetches the stored document so
        // operators can lint a policy by name without rebuilding the
        // JSON from `SHOW POLICY`.
        let policy_text = match source {
            LintPolicySource::Json(text) => text.clone(),
            LintPolicySource::Id(id) => {
                let auth_store =
                    self.inner.auth_store.read().clone().ok_or_else(|| {
                        RedDBError::Query("auth store not configured".to_string())
                    })?;
                let policy = auth_store
                    .get_policy(id)
                    .ok_or_else(|| RedDBError::Query(format!("policy `{id}` not found")))?;
                policy.to_json_string()
            }
        };
        let diagnostics = lint(&policy_text);

        let principal_str = current_auth_identity()
            .map(|(u, _)| u)
            .unwrap_or_else(|| "anonymous".into());
        tracing::info!(
            target: "audit",
            principal = %principal_str,
            action = "iam:policy.lint",
            diagnostic_count = diagnostics.len(),
            "LINT POLICY issued"
        );
        self.inner.audit_log.record(
            "iam/policy.lint",
            &principal_str,
            match source {
                LintPolicySource::Id(id) => id.as_str(),
                LintPolicySource::Json(_) => "<json>",
            },
            "ok",
            crate::json::Value::Null,
        );

        // One row per diagnostic. Column order matches the HTTP
        // surface's JSON keys so the two contracts line up.
        const COLUMNS: [&str; 5] = ["severity", "code", "message", "suggested_fix", "location"];
        let schema = Arc::new(
            COLUMNS
                .iter()
                .map(|name| Arc::<str>::from(*name))
                .collect::<Vec<_>>(),
        );
        let records: Vec<UnifiedRecord> = diagnostics
            .iter()
            .map(|d| {
                UnifiedRecord::with_schema(
                    Arc::clone(&schema),
                    vec![
                        SchemaValue::text(d.severity.as_str()),
                        SchemaValue::text(d.code.as_str()),
                        SchemaValue::text(d.message.clone()),
                        d.suggested_fix
                            .as_deref()
                            .map(SchemaValue::text)
                            .unwrap_or(SchemaValue::Null),
                        d.location
                            .as_deref()
                            .map(SchemaValue::text)
                            .unwrap_or(SchemaValue::Null),
                    ],
                )
            })
            .collect();
        let mut result = crate::storage::query::unified::UnifiedResult::with_columns(
            COLUMNS.iter().map(|c| c.to_string()).collect(),
        );
        result.records = records;
        Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "lint_policy",
            engine: "iam-policies",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    /// `MIGRATE POLICY MODE TO '<target>' [DRY RUN]` — flip the install
    /// from `legacy_rbac` to `policy_only` after the pre-flight delta
    /// simulator confirms no non-admin principal would lose access.
    /// Issue #714.
    pub(crate) fn execute_migrate_policy_mode(
        &self,
        query: &str,
        target: &str,
        dry_run: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::enforcement_mode::PolicyEnforcementMode;
        use crate::auth::migrate_policy_mode::{
            principal_label, simulate_migration_delta, MigratePolicyDelta,
        };
        use crate::auth::policies::ResourceRef;
        use crate::storage::query::unified::UnifiedRecord;
        use reddb_types::Value as SchemaValue;
        use std::sync::Arc;

        // Only `policy_only` is a meaningful destination for this
        // command — flipping back to `legacy_rbac` is supported via
        // direct config writes (it doesn't need a pre-flight). We
        // reject everything else with the same allowlist `parse` uses.
        let parsed = PolicyEnforcementMode::parse(target).ok_or_else(|| {
            RedDBError::Query(format!(
                "MIGRATE POLICY MODE: invalid target `{target}` (expected `policy_only`)"
            ))
        })?;
        if parsed != PolicyEnforcementMode::PolicyOnly {
            return Err(RedDBError::Query(format!(
                "MIGRATE POLICY MODE: target `{target}` is not supported — only `policy_only` may be migrated to via this command"
            )));
        }

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;

        // Resource enumeration: every existing collection probed as
        // `table:<name>`. This is the realistic resource surface for
        // the legacy_rbac fallback (the role floors gate per-table
        // actions). Wildcard / column-scoped resources are still
        // covered by the policy evaluator because evaluate() resolves
        // resource patterns relative to the concrete resources we
        // probe here.
        let snapshot = self.inner.db.snapshot().catalog_model_snapshot();
        let resources: Vec<ResourceRef> = snapshot
            .collections
            .iter()
            .map(|c| ResourceRef::new("table", c.name.clone()))
            .collect();

        let now_ms = crate::utils::now_unix_millis() as u128;
        let deltas: Vec<MigratePolicyDelta> =
            simulate_migration_delta(auth_store.as_ref(), &resources, now_ms);

        let principal_str = current_auth_identity()
            .map(|(u, _)| u)
            .unwrap_or_else(|| "anonymous".into());

        // Audit every issuance. The outcome line differentiates
        // dry-run, refused, and applied — operators can grep for these
        // strings in the audit log.
        let outcome_str = if dry_run {
            "dry_run"
        } else if deltas.is_empty() {
            "applied"
        } else {
            "refused"
        };
        tracing::info!(
            target: "audit",
            principal = %principal_str,
            action = "iam:policy.migrate_mode",
            target = %target,
            dry_run,
            delta_count = deltas.len(),
            outcome = outcome_str,
            "MIGRATE POLICY MODE issued"
        );
        self.inner.audit_log.record(
            "iam/policy.migrate_mode",
            &principal_str,
            target,
            outcome_str,
            crate::json::Value::Null,
        );

        // Refuse the non-dry-run path when any principal would lose
        // access. The error string carries a compact summary plus the
        // delta count so operators can re-run with DRY RUN to inspect.
        if !dry_run && !deltas.is_empty() {
            let summary = deltas
                .iter()
                .take(5)
                .map(|d| {
                    format!(
                        "{}:{}/{}:{}",
                        principal_label(&d.principal),
                        d.action,
                        d.resource_kind,
                        d.resource_name
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            let more = if deltas.len() > 5 {
                format!(" (and {} more)", deltas.len() - 5)
            } else {
                String::new()
            };
            return Err(RedDBError::Query(format!(
                "MIGRATE POLICY MODE refused: {n} principal/action/resource pair(s) would lose access under `policy_only`. Run `MIGRATE POLICY MODE TO '{target}' DRY RUN` to inspect. Sample: {summary}{more}",
                n = deltas.len(),
            )));
        }

        // Mutate the live enforcement mode only on the non-dry-run
        // path with an empty delta. It is also saved, so the new mode
        // survives restart.
        if !dry_run {
            let _answers = self.forget_answers_after();
            auth_store
                .try_set_enforcement_mode(parsed)
                .map_err(|error| RedDBError::Query(error.to_string()))?;
        }

        const COLUMNS: [&str; 5] = [
            "principal",
            "role",
            "action",
            "resource_kind",
            "resource_name",
        ];
        let schema = Arc::new(
            COLUMNS
                .iter()
                .map(|name| Arc::<str>::from(*name))
                .collect::<Vec<_>>(),
        );
        let records: Vec<UnifiedRecord> = deltas
            .iter()
            .map(|d| {
                UnifiedRecord::with_schema(
                    Arc::clone(&schema),
                    vec![
                        SchemaValue::text(principal_label(&d.principal)),
                        SchemaValue::text(d.role.as_str()),
                        SchemaValue::text(d.action.clone()),
                        SchemaValue::text(d.resource_kind.clone()),
                        SchemaValue::text(d.resource_name.clone()),
                    ],
                )
            })
            .collect();
        let mut result = crate::storage::query::unified::UnifiedResult::with_columns(
            COLUMNS.iter().map(|c| c.to_string()).collect(),
        );
        result.records = records;
        Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "migrate_policy_mode",
            engine: "iam-policies",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }

    pub(crate) fn execute_simulate_policy(
        &self,
        query: &str,
        user: &reddb_rql::ast::PolicyUserRef,
        action: &str,
        resource: &reddb_rql::ast::PolicyResourceRef,
    ) -> RedDBResult<RuntimeQueryResult> {
        use crate::auth::policies::ResourceRef;
        use crate::auth::store::SimCtx;
        use crate::auth::UserId;
        use crate::storage::query::unified::UnifiedRecord;
        use reddb_types::Value as SchemaValue;
        use std::sync::Arc;

        let auth_store = self
            .inner
            .auth_store
            .read()
            .clone()
            .ok_or_else(|| RedDBError::Query("auth store not configured".to_string()))?;
        let id = UserId::from_parts(
            user.tenant.as_deref().or(current_tenant().as_deref()),
            &user.username,
        );
        let r = ResourceRef::new(resource.kind.clone(), resource.name.clone());
        let outcome = auth_store.simulate(&id, action, &r, SimCtx::default());

        let principal_str = current_auth_identity()
            .map(|(u, _)| u)
            .unwrap_or_else(|| "anonymous".into());
        let (decision_str, matched_pid, matched_sid) = decision_to_strings(&outcome.decision);
        tracing::info!(
            target: "audit",
            principal = %principal_str,
            action = "iam:policy.simulate",
            decision = %decision_str,
            matched_policy_id = ?matched_pid,
            matched_sid = ?matched_sid,
            "SIMULATE issued"
        );
        self.inner.audit_log.record(
            "iam/policy.simulate",
            &principal_str,
            &id.to_string(),
            "ok",
            crate::json::Value::Null,
        );

        let mut rec = UnifiedRecord::default();
        rec.set_arc(Arc::from("decision"), SchemaValue::text(decision_str));
        rec.set_arc(
            Arc::from("matched_policy_id"),
            matched_pid
                .map(SchemaValue::text)
                .unwrap_or(SchemaValue::Null),
        );
        rec.set_arc(
            Arc::from("matched_sid"),
            matched_sid
                .map(SchemaValue::text)
                .unwrap_or(SchemaValue::Null),
        );
        rec.set_arc(Arc::from("reason"), SchemaValue::text(outcome.reason));
        rec.set_arc(
            Arc::from("trail_len"),
            SchemaValue::Integer(outcome.trail.len() as i64),
        );
        let mut result = crate::storage::query::unified::UnifiedResult::empty();
        result.records = vec![rec];
        Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "simulate_policy",
            engine: "iam-policies",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    }
}

fn parse_timestamp_to_ms(s: &str) -> Option<u128> {
    // Bare integer ms.
    if let Ok(n) = s.parse::<u128>() {
        return Some(n);
    }
    // Fallback: ISO-8601 like 2030-01-02 03:04:05 — accept the date
    // portion only (midnight UTC). Full RFC3339 parsing is a stretch
    // goal; the common case is `'2030-01-01'`.
    if let Some(date) = s.split_whitespace().next() {
        let parts: Vec<&str> = date.split('-').collect();
        if parts.len() == 3 {
            let (y, m, d) = (parts[0], parts[1], parts[2]);
            if let (Ok(y), Ok(m), Ok(d)) = (y.parse::<i64>(), m.parse::<u32>(), d.parse::<u32>()) {
                // Days since 1970-01-01 — simple Julian arithmetic
                // suitable for years 1970-2100. Good enough for test
                // fixtures; precise parsing lands when we wire chrono.
                let days_in = days_from_civil(y, m, d);
                return Some((days_in as u128) * 86_400_000u128);
            }
        }
    }
    None
}

/// Days from Unix epoch using H. Hinnant's civil-from-days algorithm.
/// Robust for the entire Gregorian range; used by `parse_timestamp_to_ms`.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64; // [0, 399]
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) as u64 + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe as i64 - 719468
}

#[cfg(test)]
mod b178_tests {
    use super::super::super::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use super::*;
    use crate::auth::enforcement_mode::PolicyEnforcementMode;
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};

    /// (credential, session tenant)
    type Caller = (UserId, Option<&'static str>);

    fn user(raw: &str) -> UserId {
        match raw.split_once('.') {
            Some((tenant, name)) => UserId::scoped(tenant, name),
            None => UserId::platform(raw),
        }
    }

    fn tenant_admin() -> Caller {
        (user("acme.boss"), Some("acme"))
    }

    fn run(
        rt: &RedDBRuntime,
        (id, tenant): Caller,
        role: Role,
        sql: &str,
    ) -> Result<usize, String> {
        let bundle = SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some((id.username.clone(), role)),
            auth_principal: Some(id),
            tenant: tenant.map(str::to_string),
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        };
        with_snapshot_bundle(&bundle, || rt.execute_query(sql))
            .map(|result| result.result.records.len())
            .map_err(|error| error.to_string())
    }

    fn put(store: &AuthStore, id: &str, statements: &str) {
        let policy = format!(r#"{{"id":"{id}","version":1,"statements":[{statements}]}}"#);
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("install policy");
    }

    fn attach(store: &AuthStore, id: &str, to: &str, statements: &str) {
        put(store, id, statements);
        store
            .attach_policy(PrincipalRef::User(user(to)), id)
            .expect("attach policy");
    }

    fn setup(boss_policy: &str) -> (RedDBRuntime, Arc<AuthStore>) {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE b178_own (id INTEGER)",
            "INSERT INTO b178_own (id) VALUES (1)",
            "CREATE TABLE b178_other (id INTEGER)",
            "INSERT INTO b178_other (id) VALUES (1)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (raw, role) in [
            ("root", Role::Admin),
            ("plat", Role::Write),
            ("acme.boss", Role::Admin),
            ("acme.ann", Role::Write),
            ("globex.gus", Role::Write),
        ] {
            let id = user(raw);
            store
                .create_user_in_tenant(id.tenant.as_deref(), &id.username, "pw", role)
                .expect("user");
        }
        attach(
            &store,
            "root_all",
            "root",
            r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
        );
        if !boss_policy.is_empty() {
            attach(&store, "boss", "acme.boss", boss_policy);
        }
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        rt.set_auth_store(Arc::clone(&store));
        (rt, store)
    }

    fn reads(rt: &RedDBRuntime, raw: &'static str, table: &str) -> bool {
        let tenant = raw.split_once('.').map(|(tenant, _)| tenant);
        let role = if raw.ends_with("boss") {
            Role::Admin
        } else {
            Role::Write
        };
        run(
            rt,
            (user(raw), tenant),
            role,
            &format!("SELECT id FROM {table}"),
        )
        .is_ok()
    }

    /// The number is looked at and not only the answer: the event that the
    /// statement writes makes every answer old by itself, and would hide that the
    /// statement forgets to.
    #[test]
    fn b1034_a_failed_change_of_a_user_leaves_no_old_answers() {
        let (rt, store) = setup("");
        put(
            &store,
            "readers",
            r#"{"effect":"allow","actions":["select"],"resources":["table:b178_own"]}"#,
        );
        store
            .attach_policy(PrincipalRef::Group("readers".into()), "readers")
            .expect("attach");
        let root = || (user("root"), None);
        run(
            &rt,
            root(),
            Role::Admin,
            "ALTER USER plat ADD GROUP readers",
        )
        .expect("join");
        for _ in 0..3 {
            assert!(reads(&rt, "plat", "b178_own"));
        }
        // The first part stays although the second one fails.
        let before = rt.ddl_epoch();
        let sql = "ALTER USER plat DROP GROUP readers PASSWORD ''";
        run(&rt, root(), Role::Admin, sql).expect_err("no empty password");
        assert!(rt.ddl_epoch() > before, "the kept answers go");
        assert!(store.user_attributes(&user("plat")).groups.is_empty());
        assert!(!reads(&rt, "plat", "b178_own"), "an old answer");
    }

    /// The first `GRANT UNMASK` used to end the role's rights of every user
    /// who had no grant of their own.
    #[test]
    fn b393_a_first_unmask_grant_changes_nobody_elses_rights() {
        use crate::storage::engine::pager::{Pager, PagerConfig};

        const USERS: [(&str, Role); 3] = [
            ("ann", Role::Write),
            ("ben", Role::Write),
            ("cat", Role::Read),
        ];

        let directory = tempfile::tempdir().expect("directory");
        let pager = Arc::new(
            Pager::open(directory.path().join("users.rdb"), PagerConfig::default()).expect("pager"),
        );
        let open = || {
            let config = AuthConfig {
                enabled: true,
                require_auth: true,
                ..AuthConfig::default()
            };
            AuthStore::with_vault_passphrase(config, Arc::clone(&pager), "phrase").expect("vault")
        };

        let rt = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE b393_people (id INTEGER, email TEXT MASKED WITH EMAIL)",
            "INSERT INTO b393_people (id, email) VALUES (1, 'one@example.com')",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let store = Arc::new(open());
        for (name, role) in USERS {
            store.create_user(name, "pw", role).expect("user");
        }
        rt.set_auth_store(Arc::clone(&store));

        let check = |when: &str| {
            for (name, role) in USERS {
                let run = |sql: &str| run(&rt, (user(name), None), role, sql);
                let seen = run("SELECT id, email FROM b393_people");
                assert_eq!(seen, Ok(1), "{when}: {name}");
                for sql in [
                    "INSERT INTO b393_people (id, email) VALUES (2, 'two@example.com')",
                    "UPDATE b393_people SET email = 'new@example.com' WHERE id = 2",
                    "DELETE FROM b393_people WHERE id = 2",
                ] {
                    let done = run(sql);
                    assert_eq!(
                        done.is_ok(),
                        role == Role::Write,
                        "{when}: {name}: {sql}: {done:?}"
                    );
                }
            }
        };
        check("before");
        for sql in [
            "GRANT UNMASK (email) ON TABLE b393_people TO ann",
            "GRANT UNMASK ON TABLE b393_people TO ann",
        ] {
            run(&rt, (user("root"), None), Role::Admin, sql).expect(sql);
            check(sql);
        }

        let reopened = Arc::new(open());
        rt.set_auth_store(Arc::clone(&reopened));
        check("after a restart");
        let unmasks = |name: &str, role| {
            reopened.can_unmask_column(&user(name), role, "b393_people", "email")
        };
        assert!(unmasks("ann", Role::Write));
        assert!(!unmasks("ben", Role::Write) && !unmasks("cat", Role::Read));
    }

    /// A column list used to be stored and then ignored: the grant opened the
    /// whole table.
    #[test]
    fn b180_a_grant_with_a_column_list_never_opens_the_whole_table() {
        let (rt, store) = setup("");
        let root = || (user("root"), None);
        for sql in [
            "GRANT SELECT (id) ON TABLE b178_other TO acme.ann",
            "GRANT INSERT (id) ON TABLE b178_other TO acme.ann",
            "GRANT UPDATE (id) ON TABLE b178_other TO acme.ann",
            "GRANT SELECT (id), UNMASK (id) ON TABLE b178_other TO acme.ann",
            "GRANT UNMASK (id), SELECT (id) ON TABLE b178_other TO acme.ann",
            "GRANT SELECT (id) ON TABLE b178_other TO PUBLIC",
        ] {
            let error = run(&rt, root(), Role::Admin, sql).expect_err(sql);
            assert!(
                error.contains("column") || error.contains("Parse error"),
                "{sql}: {error}"
            );
            assert!(!reads(&rt, "acme.ann", "b178_other"), "{sql}");
        }
        run(
            &rt,
            root(),
            Role::Admin,
            "GRANT UNMASK (id) ON TABLE b178_other TO plat",
        )
        .expect("UNMASK is per column");
        assert!(store.can_unmask_column(&user("plat"), Role::Write, "b178_other", "id"));
        assert!(!store.can_unmask_column(&user("plat"), Role::Write, "b178_other", "note"));
        assert!(!reads(&rt, "plat", "b178_other"));
    }

    #[test]
    fn b178_tenant_admin_cannot_grant_what_it_does_not_hold() {
        let (rt, _) = setup("");
        for sql in [
            "GRANT SELECT ON TABLE b178_other TO acme.boss",
            "GRANT ALL ON TABLE b178_other TO acme.boss",
            "GRANT ALL ON SCHEMA public TO acme.boss",
            "GRANT ALL ON DATABASE main TO acme.boss",
            "GRANT SELECT ON DATABASE main TO acme.ann",
            "GRANT SELECT ON TABLE b178_other TO PUBLIC",
            "GRANT UNMASK ON TABLE b178_other TO acme.ann",
        ] {
            let error = run(&rt, tenant_admin(), Role::Admin, sql).expect_err(sql);
            assert!(error.contains("GRANT denied"), "{sql}: {error}");
        }
        assert!(!reads(&rt, "acme.boss", "b178_other"));
        assert!(!reads(&rt, "acme.ann", "b178_other"));
    }

    #[test]
    fn b178_tenant_admin_passes_on_what_it_holds_inside_its_tenant() {
        let own = r#"{"effect":"allow","actions":["select","insert"],"resources":["table:b178_own"],"condition":{"tenant_match":true}}"#;
        let (rt, _) = setup(own);
        for (sql, allowed) in [
            ("GRANT SELECT ON TABLE b178_own TO plat", false),
            ("GRANT SELECT ON TABLE b178_own TO globex.gus", false),
            ("GRANT DELETE ON TABLE b178_own TO acme.ann", false),
            ("GRANT SELECT, DELETE ON TABLE b178_own TO acme.ann", false),
            ("GRANT ALL ON TABLE b178_own TO acme.ann", false),
            ("GRANT SELECT ON TABLE b178_other TO acme.ann", false),
            ("GRANT SELECT ON DATABASE main TO acme.ann", false),
        ] {
            let outcome = run(&rt, tenant_admin(), Role::Admin, sql);
            assert_eq!(outcome.is_ok(), allowed, "{sql}: {outcome:?}");
            assert!(!reads(&rt, "acme.ann", "b178_own"), "{sql}");
        }
        run(
            &rt,
            tenant_admin(),
            Role::Admin,
            "GRANT SELECT ON TABLE b178_own TO acme.ann",
        )
        .expect("a held privilege");
        assert!(reads(&rt, "acme.ann", "b178_own"));
        for other in ["plat", "globex.gus"] {
            assert!(!reads(&rt, other, "b178_own"), "{other}");
        }
    }

    #[test]
    fn b178_grants_do_not_outlive_or_bypass_the_granters_policies() {
        let all = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        let (rt, store) = setup(all);
        let grant = |rt: &RedDBRuntime, what: &str| {
            let sql = format!("GRANT {what} TO acme.ann");
            run(rt, tenant_admin(), Role::Admin, &sql).is_ok()
        };
        for condition in [
            r#""expires_at":"2099-01-01T00:00:00Z""#,
            r#""valid_from":"2001-01-01T00:00:00Z""#,
            r#""source_ip":["127.0.0.0/8"]"#,
            r#""mfa":true"#,
            r#""time_window":{"from":"00:00","to":"23:59","tz":"UTC"}"#,
        ] {
            put(
                &store,
                "boss",
                &format!(
                    r#"{{"effect":"allow","actions":["*"],"resources":["*"],"condition":{{{condition}}}}}"#
                ),
            );
            assert!(!grant(&rt, "SELECT ON TABLE b178_own"), "{condition}");
        }
        for (resource, own, other, database) in [
            ("table:b178_other", true, false, false),
            ("collection:b178_other", true, false, false),
            ("table:b178_oth*", true, false, false),
            ("table:tenant/acme/b178_other", true, false, false),
            ("table:tenant/*/b178_other", false, false, false),
            ("table:tenant/globex/b178_other", true, true, true),
            ("column:b178_other.id", true, false, false),
            ("column:*.email", false, false, false),
            ("kv:b178_other.k", true, false, false),
            ("user:*", true, true, true),
            ("*", false, false, false),
        ] {
            put(
                &store,
                "boss",
                &format!(
                    r#"{all},{{"effect":"deny","actions":["select"],"resources":["{resource}"]}}"#
                ),
            );
            assert_eq!(grant(&rt, "SELECT ON TABLE b178_own"), own, "{resource}");
            assert_eq!(
                grant(&rt, "SELECT ON TABLE b178_other"),
                other,
                "{resource}"
            );
            assert_eq!(
                grant(&rt, "SELECT ON DATABASE main"),
                database,
                "{resource}"
            );
            // An unrelated verb is still theirs to grant.
            assert!(grant(&rt, "INSERT ON TABLE b178_other"), "{resource}");
        }
        for (resource, table, schema, database) in [
            ("table:*", true, true, true),
            ("table:public.*", false, true, false),
            ("table:public.b*", false, false, false),
            ("table:b178_*", true, false, false),
            ("collection:*", false, false, false),
            ("table:tenant/acme/*", true, true, true),
            ("table:tenant/globex/*", false, false, false),
        ] {
            put(
                &store,
                "boss",
                &format!(r#"{{"effect":"allow","actions":["select"],"resources":["{resource}"]}}"#),
            );
            assert_eq!(grant(&rt, "SELECT ON TABLE b178_own"), table, "{resource}");
            assert_eq!(grant(&rt, "SELECT ON SCHEMA public"), schema, "{resource}");
            assert_eq!(
                grant(&rt, "SELECT ON DATABASE main"),
                database,
                "{resource}"
            );
        }
    }

    #[test]
    fn a_grant_on_a_view_follows_a_denial_under_either_name() {
        let all = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        let (rt, store) = setup(all);
        let grant = |what: &str| {
            let sql = format!("GRANT SELECT ON {what} TO acme.ann");
            run(&rt, tenant_admin(), Role::Admin, &sql).is_ok()
        };
        for (resource, users, schema) in [
            ("table:red.users", false, false),
            ("table:__red_schema_users", false, false),
            ("table:red.*", false, false),
            ("table:__red_schema_*", false, false),
            ("column:red.users.role", false, false),
            ("column:__red_schema_users.role", false, false),
            ("table:red.queues", true, false),
            ("table:b178_other", true, true),
        ] {
            let denial = format!(
                r#"{all},{{"effect":"deny","actions":["select"],"resources":["{resource}"]}}"#
            );
            put(&store, "boss", &denial);
            for name in ["red.users", "RED.USERS", "__red_schema_users"] {
                let what = format!("TABLE {name}");
                assert_eq!(grant(&what), users, "{resource}: {name}");
            }
            assert_eq!(grant("SCHEMA red"), schema, "{resource}");
        }
        for (resource, users) in [
            ("table:red.users", true),
            ("table:__red_schema_users", true),
            ("table:red.queues", false),
        ] {
            let own =
                format!(r#"{{"effect":"allow","actions":["select"],"resources":["{resource}"]}}"#);
            put(&store, "boss", &own);
            assert_eq!(grant("TABLE red.users"), users, "{resource}");
            assert!(!grant("SCHEMA red"), "{resource}");
        }
    }

    #[test]
    fn b178_public_grants_are_revoked_by_their_own_tenant() {
        let (rt, _) = setup(r#"{"effect":"allow","actions":["select"],"resources":["table:*"]}"#);
        let root = || (user("root"), None);
        run(
            &rt,
            root(),
            Role::Admin,
            "GRANT SELECT ON TABLE b178_own TO PUBLIC",
        )
        .expect("platform grant");
        assert!(reads(&rt, "plat", "b178_own"));
        run(
            &rt,
            tenant_admin(),
            Role::Admin,
            "REVOKE SELECT ON TABLE b178_own FROM PUBLIC",
        )
        .expect("nothing of theirs to revoke");
        assert!(reads(&rt, "plat", "b178_own"), "the platform grant stays");

        run(
            &rt,
            tenant_admin(),
            Role::Admin,
            "GRANT SELECT ON TABLE b178_other TO PUBLIC",
        )
        .expect("tenant grant");
        assert!(reads(&rt, "acme.ann", "b178_other"));
        for other in ["plat", "globex.gus"] {
            assert!(!reads(&rt, other, "b178_other"), "{other}");
        }
        run(
            &rt,
            tenant_admin(),
            Role::Admin,
            "REVOKE SELECT ON TABLE b178_other FROM PUBLIC",
        )
        .expect("revoke their own");
        assert!(!reads(&rt, "acme.ann", "b178_other"));

        run(
            &rt,
            root(),
            Role::Admin,
            "REVOKE SELECT ON TABLE b178_own FROM PUBLIC",
        )
        .expect("platform revoke");
        assert!(!reads(&rt, "plat", "b178_own"));
    }

    #[test]
    fn b178_platform_admins_keep_granting_anywhere() {
        let (rt, _) = setup("");
        for (session, sql, reader) in [
            (None, "GRANT SELECT ON TABLE b178_own TO plat", "plat"),
            (
                Some("acme"),
                "GRANT SELECT ON TABLE b178_own TO acme.ann",
                "acme.ann",
            ),
        ] {
            assert!(!reads(&rt, reader, "b178_own"), "{reader}");
            run(&rt, (user("root"), session), Role::Admin, sql).expect(sql);
            assert!(reads(&rt, reader, "b178_own"), "{reader}");
        }
    }
}
