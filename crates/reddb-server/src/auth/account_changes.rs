//! Who may change an account. HTTP, gRPC, MCP and SQL all ask
//! [`AuthStore::authorize_account_change`].
//!
//! A key, a new password or a group gives rights away as much as
//! `ATTACH POLICY` does. So nobody gives rights this way that they couldn't
//! attach directly.

use std::sync::Arc;

use super::action_catalog::ACTIONS;
use super::enforcement_mode::{legacy_rbac_decision, PolicyEnforcementMode};
use super::policies::{ActionPattern, Effect, Policy, ResourcePattern, ResourceRef};
use super::{AuthStore, Role, UserId};

/// One change to an account.
#[derive(Debug, Clone, Copy)]
pub(crate) enum AccountChange<'a> {
    Create(Role),
    Delete,
    Disable,
    /// Settings that open nothing, such as a connection limit.
    Settings,
    /// The account works again: `ENABLE`, or a later `VALID UNTIL`.
    Enable,
    /// A new password from somebody who doesn't know the old one.
    Password,
    /// The old password already opens the account.
    PasswordWithOldOne,
    CreateKey,
    RevokeKey,
    JoinGroup(&'a str),
    LeaveGroup(&'a str),
}

impl AccountChange<'_> {
    /// The policy action. A key opens the account like a password, so a policy
    /// that protects the password of an account protects its keys too.
    fn action(self) -> &'static str {
        match self {
            Self::Create(_) => "user:create",
            Self::Delete => "user:delete",
            Self::Disable => "user:disable",
            Self::Settings | Self::Enable | Self::JoinGroup(_) | Self::LeaveGroup(_) => {
                "user:update"
            }
            Self::Password | Self::PasswordWithOldOne | Self::CreateKey | Self::RevokeKey => {
                "user:password:change"
            }
        }
    }
}

/// Whether policies limit an administrator. A `GRANT` only adds a right.
/// Whoever may detach or drop their own last policy has no limits afterwards.
pub(super) fn limits_an_administrator(own: &[Arc<Policy>]) -> bool {
    own.iter().any(|policy| !policy.id.starts_with("_grant_"))
}

fn has(policy: &Policy, effect: Effect) -> bool {
    policy.statements.iter().any(|rule| rule.effect == effect)
}

/// Whether `policy` allows everything, always.
fn allows_everything(policy: &Policy) -> bool {
    policy.statements.iter().any(|rule| {
        rule.effect == Effect::Allow
            && rule.condition.is_none()
            && rule.actions.contains(&ActionPattern::Wildcard)
            && rule.resources.contains(&ResourcePattern::Wildcard)
    })
}

/// Whether `role` alone opens `action` when no policy names it.
fn opened_by_role(mode: PolicyEnforcementMode, role: Role, action: &str) -> bool {
    match mode {
        PolicyEnforcementMode::LegacyRbac => legacy_rbac_decision(role, action),
        // See `check_user_lifecycle_authz`.
        PolicyEnforcementMode::PolicyOnly => role.can_admin() && action.starts_with("user:"),
    }
}

/// Whether `ban` closes something that `role` alone opens.
fn closes_for_role(ban: &Policy, mode: PolicyEnforcementMode, role: Role) -> bool {
    ban.statements
        .iter()
        .filter(|rule| rule.effect == Effect::Deny)
        .flat_map(|rule| &rule.actions)
        .any(|pattern| match pattern {
            ActionPattern::Wildcard => ACTIONS
                .iter()
                .any(|known| opened_by_role(mode, role, known.name)),
            ActionPattern::Exact(action) => opened_by_role(mode, role, action),
            ActionPattern::Prefix(group) => ACTIONS.iter().any(|known| {
                known
                    .name
                    .strip_prefix(group.as_str())
                    .is_some_and(|rest| rest.starts_with(':'))
                    && opened_by_role(mode, role, known.name)
            }),
        })
}

impl AuthStore {
    /// Whether `actor` may make `change` to `target`. The error is the text for
    /// the caller.
    pub(crate) fn authorize_account_change(
        &self,
        actor: &UserId,
        actor_role: Role,
        change: AccountChange<'_>,
        target: &UserId,
    ) -> Result<(), String> {
        let action = change.action();
        if !self.check_user_lifecycle_authz(actor, actor_role, action, target) {
            return Err(format!("policy denied {action} on user:{target}"));
        }
        // Until the first policy, the role decides everything.
        if !self.iam_authorization_enabled() {
            return Ok(());
        }
        match change {
            AccountChange::Delete
            | AccountChange::Disable
            | AccountChange::Settings
            | AccountChange::PasswordWithOldOne
            | AccountChange::RevokeKey => Ok(()),
            AccountChange::Create(role) => self.may_open_account(actor, actor_role, target, role),
            AccountChange::Enable | AccountChange::Password | AccountChange::CreateKey => {
                // The change itself reports an unknown name.
                let role = self
                    .get_user(target.tenant.as_deref(), &target.username)
                    .map_or(Role::Read, |user| user.role);
                self.may_open_account(actor, actor_role, target, role)
            }
            AccountChange::JoinGroup(group) => {
                self.may_change_group(actor, actor_role, group, "policy:attach")
            }
            AccountChange::LeaveGroup(group) => {
                self.may_change_group(actor, actor_role, group, "policy:detach")
            }
        }
    }

    /// Whether `actor` may put and attach any policy, or no policy limits it:
    /// an administrator without a tenant and without policies.
    pub(super) fn may_give_everything(&self, actor: &UserId, role: Role) -> bool {
        (actor.tenant.is_none()
            && role == Role::Admin
            && !limits_an_administrator(&self.own_policies(actor)))
            || (self.may_manage(actor, role, "policy:put", None)
                && self.may_manage(actor, role, "policy:attach", None))
    }

    /// The check of `ATTACH POLICY` and `DETACH POLICY`. `None` stands for any
    /// policy.
    fn may_manage(
        &self,
        actor: &UserId,
        role: Role,
        action: &str,
        policy: Option<&Policy>,
    ) -> bool {
        let mut resource =
            ResourceRef::new("policy", policy.map_or("*", |policy| policy.id.as_str()));
        if let Some(tenant) = &actor.tenant {
            // An administrator of a tenant changes only the policies it owns.
            if policy.is_some_and(|policy| policy.tenant.as_ref() != Some(tenant)) {
                return false;
            }
            resource = resource.with_tenant(tenant.clone());
        }
        let ctx = self.eval_context_for_principal(actor, role, actor.tenant.clone());
        self.check_policy_authz_with_role(actor, action, &resource, &ctx, role)
    }

    fn may_change_group(
        &self,
        actor: &UserId,
        role: Role,
        group: &str,
        action: &str,
    ) -> Result<(), String> {
        if actor.tenant.is_some() {
            return Err("groups belong to the whole server; only an administrator without a tenant can change who is in them".to_string());
        }
        if role == Role::Admin && !limits_an_administrator(&self.own_policies(actor)) {
            return Ok(());
        }
        let policies = self.group_policies(group);
        if let Some(policy) = policies
            .iter()
            .find(|policy| !self.may_manage(actor, role, action, Some(policy)))
        {
            return Err(format!(
                "policy denied {action} on policy:{}, which group `{group}` holds",
                policy.id
            ));
        }
        // Somebody can attach a policy to the group later.
        if policies.is_empty()
            && action == "policy:attach"
            && !self.may_manage(actor, role, action, None)
        {
            return Err(format!(
                "policy denied {action} on policy:*; group `{group}` has no policies yet, but can get any"
            ));
        }
        Ok(())
    }

    /// Whether `actor` may use the rights of `target`, or already has them.
    /// Both belong to the same tenant, or `actor` to none.
    fn may_open_account(
        &self,
        actor: &UserId,
        actor_role: Role,
        target: &UserId,
        target_role: Role,
    ) -> Result<(), String> {
        let mine = self.own_policies(actor);
        // An administrator without policies has no limits, a tenant's one
        // inside the tenant.
        if actor_role == Role::Admin && !limits_an_administrator(&mine) {
            return Ok(());
        }
        let theirs = self.own_policies(target);
        let bans = mine
            .iter()
            .filter(|policy| has(policy, Effect::Deny))
            .filter(|policy| !theirs.iter().any(|other| other.id == policy.id))
            .collect::<Vec<_>>();
        let mode = self.enforcement_mode();
        // In this mode the role allows what no policy denies.
        if mode == PolicyEnforcementMode::LegacyRbac && actor_role == Role::Admin && bans.is_empty()
        {
            return Ok(());
        }
        // Whoever may remove a ban isn't held by it.
        let holds = |ban: &Policy| !self.may_manage(actor, actor_role, "policy:detach", Some(ban));
        let everything = if actor.tenant.is_none() {
            self.may_manage(actor, actor_role, "policy:attach", None)
        } else {
            // A tenant can't attach the policies of the platform, so here the
            // administrator has to hold everything already.
            mine.iter().any(|policy| allows_everything(policy))
                && !bans.iter().any(|ban| holds(ban))
        };
        // This account has no limits either, or can do more by its role.
        let unlimited = target_role == Role::Admin && !limits_an_administrator(&theirs);
        if (unlimited || target_role > actor_role) && !everything {
            return Err(format!(
                "policy denied policy:attach on policy:*; user:{target} has fewer limits than user:{actor}"
            ));
        }
        if everything && actor.tenant.is_some() {
            return Ok(());
        }
        for policy in theirs.iter().filter(|policy| has(policy, Effect::Allow)) {
            let shared = bans.is_empty() && mine.iter().any(|own| own.id == policy.id);
            if !shared && !self.may_manage(actor, actor_role, "policy:attach", Some(policy)) {
                return Err(format!(
                    "policy denied policy:attach on policy:{}, which user:{target} holds",
                    policy.id
                ));
            }
        }
        let ban = bans
            .iter()
            .find(|ban| closes_for_role(ban, mode, target_role) && holds(ban));
        if let Some(ban) = ban.filter(|_| !everything) {
            return Err(format!(
                "policy denied policy:attach on policy:*; policy:{} limits user:{actor} and not user:{target}",
                ban.id
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::store::PrincipalRef;
    use super::super::AuthConfig;
    use super::*;

    const BOSS: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
    const NARROW: &str = r#"{"effect":"allow","actions":["select"],"resources":["table:plain"]}"#;
    const BAN: &str = r#"{"effect":"deny","actions":["select"],"resources":["table:secret"]}"#;
    const NO_RIGHTS_WORK: &str =
        r#"{"effect":"deny","actions":["policy:*"],"resources":["policy:*"]}"#;

    /// `boss` belongs to everybody who may do everything. `narrow`, `helper` and
    /// `banned` are administrators with limits, `free` and `free2` have none.
    fn people(mode: PolicyEnforcementMode) -> AuthStore {
        let store = AuthStore::new(AuthConfig {
            enabled: true,
            ..AuthConfig::default()
        });
        store.set_enforcement_mode(mode);
        for (id, rules) in [
            ("p_boss", BOSS.to_string()),
            ("p_narrow", NARROW.to_string()),
            ("p_ban", BAN.to_string()),
            ("p_no_rights_work", NO_RIGHTS_WORK.to_string()),
            (
                "p_attach_narrow",
                format!(
                    r#"{NARROW},{{"effect":"allow","actions":["policy:attach","policy:detach"],"resources":["policy:p_narrow"]}}"#
                ),
            ),
            (
                "p_no_users",
                format!(r#"{BOSS},{{"effect":"deny","actions":["user:*"],"resources":["*"]}}"#),
            ),
        ] {
            let json = format!(r#"{{"id":"{id}","version":1,"statements":[{rules}]}}"#);
            store
                .put_policy(Policy::from_json_str(&json).expect("policy"))
                .expect("put");
        }
        let users: [(Option<&str>, &str, Role, &[&str]); 15] = [
            (None, "boss", Role::Admin, &["p_boss"]),
            (
                None,
                "narrow",
                Role::Admin,
                &["p_narrow", "p_no_rights_work"],
            ),
            (None, "helper", Role::Admin, &["p_attach_narrow"]),
            (
                None,
                "banned",
                Role::Admin,
                &["p_boss", "p_ban", "p_no_rights_work"],
            ),
            (None, "no_users", Role::Admin, &["p_no_users"]),
            (None, "free", Role::Admin, &[]),
            (None, "free2", Role::Admin, &[]),
            (None, "reader", Role::Write, &["p_narrow"]),
            (None, "rich", Role::Write, &["p_boss"]),
            (None, "nobody", Role::Write, &[]),
            (Some("acme"), "lead", Role::Admin, &[]),
            (Some("acme"), "lead2", Role::Admin, &[]),
            (Some("acme"), "worker", Role::Write, &[]),
            (Some("acme"), "rich", Role::Write, &["p_boss"]),
            (Some("other"), "worker", Role::Write, &[]),
        ];
        for (tenant, name, role, policies) in users {
            store
                .create_user_in_tenant(tenant, name, "password", role)
                .expect("user");
            for policy in policies {
                let user = PrincipalRef::User(UserId::from_parts(tenant, name));
                store.attach_policy(user, policy).expect("attach");
            }
        }
        for (group, policy) in [
            ("bosses", "p_boss"),
            ("readers", "p_narrow"),
            ("bans", "p_ban"),
        ] {
            store
                .attach_policy(PrincipalRef::Group(group.into()), policy)
                .expect("attach to a group");
        }
        store
    }

    fn may(store: &AuthStore, actor: &str, change: AccountChange<'_>, target: &str) -> bool {
        let id = |name: &str| match name.split_once('/') {
            Some((tenant, name)) => UserId::scoped(tenant, name),
            None => UserId::platform(name),
        };
        store
            .authorize_account_change(&id(actor), Role::Admin, change, &id(target))
            .is_ok()
    }

    const OPENING: [AccountChange<'static>; 3] = [
        AccountChange::Password,
        AccountChange::CreateKey,
        AccountChange::Enable,
    ];

    #[test]
    fn nobody_opens_an_account_with_more_rights() {
        let store = people(PolicyEnforcementMode::PolicyOnly);
        for change in OPENING {
            for (actor, target, expected) in [
                ("narrow", "rich", false),
                ("narrow", "boss", false),
                // Without limits, so with everything.
                ("narrow", "free", false),
                // The same policy as the actor, and nothing more.
                ("narrow", "nobody", true),
                ("helper", "reader", true),
                ("helper", "rich", false),
                // The same policy, but not the ban.
                ("banned", "rich", false),
                ("banned", "nobody", true),
                ("boss", "rich", true),
                ("boss", "free", true),
                ("free", "rich", true),
                ("free", "boss", true),
                ("narrow", "narrow", true),
                ("banned", "banned", true),
            ] {
                assert_eq!(
                    may(&store, actor, change, target),
                    expected,
                    "{actor}, {change:?}, {target}"
                );
            }
        }
    }

    #[test]
    fn a_ban_on_accounts_holds_for_keys() {
        let store = people(PolicyEnforcementMode::PolicyOnly);
        for change in [
            AccountChange::CreateKey,
            AccountChange::RevokeKey,
            AccountChange::Password,
            AccountChange::PasswordWithOldOne,
            AccountChange::Enable,
            AccountChange::Create(Role::Read),
            AccountChange::JoinGroup("readers"),
            AccountChange::LeaveGroup("bans"),
        ] {
            assert!(!may(&store, "no_users", change, "nobody"), "{change:?}");
        }
        // Taking a key away gives no rights.
        assert!(may(&store, "narrow", AccountChange::RevokeKey, "rich"));
    }

    #[test]
    fn only_who_may_attach_any_policy_creates_an_administrator_without_limits() {
        let store = people(PolicyEnforcementMode::PolicyOnly);
        for (actor, expected) in [
            ("narrow", false),
            ("helper", false),
            ("banned", false),
            ("boss", true),
            ("free", true),
        ] {
            let made = AccountChange::Create(Role::Admin);
            assert_eq!(may(&store, actor, made, "new"), expected, "{actor}");
            for role in [Role::Read, Role::Write] {
                assert!(may(&store, actor, AccountChange::Create(role), "new"));
            }
        }
        // The name can hold a policy before the account exists.
        let waiting = PrincipalRef::User(UserId::platform("waiting"));
        store.attach_policy(waiting, "p_boss").expect("attach");
        assert!(!may(
            &store,
            "narrow",
            AccountChange::Create(Role::Read),
            "waiting"
        ));
        assert!(may(
            &store,
            "boss",
            AccountChange::Create(Role::Read),
            "waiting"
        ));
    }

    #[test]
    fn groups_ask_like_attach_and_detach() {
        let store = people(PolicyEnforcementMode::PolicyOnly);
        let (join, leave) = (AccountChange::JoinGroup, AccountChange::LeaveGroup);
        for (actor, change, expected) in [
            ("narrow", join("bosses"), false),
            ("narrow", join("readers"), false),
            ("narrow", join("empty"), false),
            ("narrow", leave("bans"), false),
            ("narrow", leave("empty"), true),
            ("helper", join("readers"), true),
            ("helper", leave("readers"), true),
            ("helper", join("bosses"), false),
            ("helper", join("empty"), false),
            ("helper", leave("bans"), false),
            ("boss", join("bosses"), true),
            ("boss", join("empty"), true),
            ("boss", leave("bans"), true),
            ("free", join("bosses"), true),
            ("free", leave("bans"), true),
            ("acme/lead", join("readers"), false),
        ] {
            assert_eq!(
                may(&store, actor, change, actor),
                expected,
                "{actor}, {change:?}"
            );
        }
    }

    #[test]
    fn an_administrator_of_a_tenant_stays_in_it() {
        for mode in [
            PolicyEnforcementMode::PolicyOnly,
            PolicyEnforcementMode::LegacyRbac,
        ] {
            let store = people(mode);
            for change in OPENING {
                assert!(may(&store, "acme/lead", change, "acme/worker"));
                assert!(may(&store, "acme/lead", change, "acme/lead2"));
                assert!(!may(&store, "acme/lead", change, "other/worker"));
                assert!(!may(&store, "acme/lead", change, "nobody"));
            }
            let create = AccountChange::Create(Role::Admin);
            assert!(may(&store, "acme/lead", create, "acme/new"));
            assert!(!may(&store, "acme/lead", create, "new"));
            assert!(may(
                &store,
                "acme/lead",
                AccountChange::Password,
                "acme/rich"
            ));
        }
    }

    /// Without policies, an administrator of a tenant is free inside it. So
    /// that account is worth more than one with limits, from both sides.
    #[test]
    fn who_has_limits_gets_no_administrator_of_a_tenant_without_limits() {
        for mode in [
            PolicyEnforcementMode::PolicyOnly,
            PolicyEnforcementMode::LegacyRbac,
        ] {
            let store = people(mode);
            for (name, policies) in [
                ("limited", &["p_narrow"][..]),
                ("boss", &["p_boss"]),
                ("banned", &["p_boss", "p_ban"]),
            ] {
                store
                    .create_user_in_tenant(Some("acme"), name, "password", Role::Admin)
                    .expect("user");
                for policy in policies {
                    let user = PrincipalRef::User(UserId::scoped("acme", name));
                    store.attach_policy(user, policy).expect("attach");
                }
            }
            for (actor, expected) in [
                ("free", true),
                ("boss", true),
                ("narrow", false),
                ("banned", false),
                ("acme/lead", true),
                ("acme/boss", true),
                // In the older mode an allow limits nobody.
                ("acme/limited", mode == PolicyEnforcementMode::LegacyRbac),
                ("acme/banned", false),
            ] {
                let create = AccountChange::Create(Role::Admin);
                assert_eq!(
                    may(&store, actor, create, "acme/new"),
                    expected,
                    "{mode:?}, {actor}"
                );
                for change in OPENING {
                    assert_eq!(
                        may(&store, actor, change, "acme/lead2"),
                        expected,
                        "{mode:?}, {actor}, {change:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_ban_counts_where_the_role_opens_the_rest() {
        let store = people(PolicyEnforcementMode::LegacyRbac);
        for change in OPENING {
            // `narrow` is banned only from changing policies, which `write`
            // can't do anyway.
            assert!(may(&store, "narrow", change, "nobody"), "{change:?}");
            assert!(!may(&store, "narrow", change, "free"), "{change:?}");
            assert!(!may(&store, "banned", change, "nobody"), "{change:?}");
            assert!(may(&store, "helper", change, "rich"), "{change:?}");
            assert!(may(&store, "free", change, "boss"), "{change:?}");
        }
    }

    /// The role `admin` opens `user:*` in both modes.
    #[test]
    fn a_ban_on_one_account_is_not_avoided_through_another_administrator() {
        for mode in [
            PolicyEnforcementMode::PolicyOnly,
            PolicyEnforcementMode::LegacyRbac,
        ] {
            let store = people(mode);
            for (tenant, rules) in [
                (
                    None,
                    format!(
                        r#"{{"effect":"deny","actions":["user:delete"],"resources":["user:boss"]}},{NO_RIGHTS_WORK}"#
                    ),
                ),
                // The policy belongs to the platform, so `acme` can't remove it.
                (
                    Some("acme"),
                    r#"{"effect":"deny","actions":["user:delete"],"resources":["user:*"]}"#.into(),
                ),
            ] {
                let id = format!("p_keep_{}", tenant.unwrap_or("boss"));
                let json = format!(r#"{{"id":"{id}","version":1,"statements":[{rules}]}}"#);
                store
                    .put_policy(Policy::from_json_str(&json).expect("policy"))
                    .expect("put");
                for name in ["kept_from", "only_bans"] {
                    store
                        .create_user_in_tenant(tenant, name, "password", Role::Admin)
                        .expect("user");
                }
                let attach = |name: &str, policy: &str| {
                    let user = PrincipalRef::User(UserId::from_parts(tenant, name));
                    store.attach_policy(user, policy).expect("attach");
                };
                attach("kept_from", &id);
                attach("only_bans", "p_no_rights_work");
                let full = |name: &str| tenant.map_or(name.to_string(), |t| format!("{t}/{name}"));
                let (actor, other) = (full("kept_from"), full("only_bans"));
                for change in OPENING {
                    assert!(!may(&store, &actor, change, &other), "{mode:?}, {change:?}");
                }
                let made = full("made");
                let create = AccountChange::Create;
                assert!(!may(&store, &actor, create(Role::Admin), &made), "{mode:?}");
                assert!(may(&store, &actor, create(Role::Write), &made), "{mode:?}");
                assert!(may(&store, &actor, AccountChange::Password, &actor));
            }
        }
    }

    #[test]
    fn nobody_opens_an_account_with_a_higher_role() {
        let store = people(PolicyEnforcementMode::PolicyOnly);
        let json = r#"{"id":"p_users","version":1,"statements":[{"effect":"allow","actions":["user:*"],"resources":["*"]}]}"#;
        store
            .put_policy(Policy::from_json_str(json).expect("policy"))
            .expect("put");
        let clerk = PrincipalRef::User(UserId::platform("nobody"));
        store.attach_policy(clerk, "p_users").expect("attach");
        store
            .create_user("only_bans", "password", Role::Admin)
            .expect("user");
        let limited = PrincipalRef::User(UserId::platform("only_bans"));
        store.attach_policy(limited, "p_ban").expect("attach");
        store
            .create_user("plain", "password", Role::Write)
            .expect("user");
        let try_it = |change, target: &str| {
            store
                .authorize_account_change(
                    &UserId::platform("nobody"),
                    Role::Write,
                    change,
                    &UserId::platform(target),
                )
                .is_ok()
        };
        for change in OPENING {
            assert!(!try_it(change, "only_bans"), "{change:?}");
            assert!(try_it(change, "plain"), "{change:?}");
        }
        assert!(!try_it(AccountChange::Create(Role::Admin), "made"));
        assert!(try_it(AccountChange::Create(Role::Write), "made"));
    }

    #[test]
    fn before_the_first_policy_the_role_decides() {
        let store = AuthStore::new(AuthConfig {
            enabled: true,
            ..AuthConfig::default()
        });
        for (name, role) in [
            ("root", Role::Admin),
            ("second", Role::Admin),
            ("ana", Role::Read),
        ] {
            store.create_user(name, "password", role).expect("user");
        }
        for change in OPENING {
            assert!(may(&store, "second", change, "root"));
        }
        assert!(may(
            &store,
            "second",
            AccountChange::Create(Role::Admin),
            "new"
        ));
        assert!(may(
            &store,
            "second",
            AccountChange::JoinGroup("staff"),
            "ana"
        ));
        let denied = store.authorize_account_change(
            &UserId::platform("ana"),
            Role::Read,
            AccountChange::CreateKey,
            &UserId::platform("root"),
        );
        assert!(denied.is_err());
    }

    #[test]
    fn a_grant_passes_on_only_what_the_administrator_has() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        let store = people(PolicyEnforcementMode::PolicyOnly);
        for (granter, table, expected) in [
            ("narrow", "secret", false),
            ("narrow", "plain", true),
            ("banned", "secret", false),
            ("banned", "plain", true),
            ("boss", "secret", true),
            ("free", "secret", true),
        ] {
            let granted = store.grant(
                &UserId::platform(granter),
                Role::Admin,
                GrantPrincipal::User(UserId::platform(granter)),
                Resource::table_from_name(table),
                vec![Action::Select],
                false,
                None,
            );
            assert_eq!(granted.is_ok(), expected, "{granter}, {table}: {granted:?}");
        }
    }
}
