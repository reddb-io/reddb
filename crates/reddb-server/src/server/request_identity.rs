use crate::auth::{Role, UserId};
use crate::runtime::execution_context::{
    clear_current_auth_identity, clear_current_tenant, current_auth_identity,
    current_auth_principal, current_tenant, set_anonymous_request, set_current_auth_principal,
    set_current_tenant,
};

pub(crate) struct RequestIdentityGuard {
    previous_identity: Option<(String, Role)>,
    previous_principal: Option<UserId>,
    previous_tenant: Option<String>,
    previous_anonymous: bool,
}

impl RequestIdentityGuard {
    pub(crate) fn install_request(caller: Option<(UserId, Role)>, auth_enabled: bool) -> Self {
        let anonymous = caller.is_none() && auth_enabled;
        let guard = Self::install(caller);
        set_anonymous_request(anonymous);
        guard
    }

    pub(crate) fn install(caller: Option<(UserId, Role)>) -> Self {
        let previous_anonymous = set_anonymous_request(false);
        let previous_identity = current_auth_identity();
        let previous_principal = current_auth_principal();
        let previous_tenant = current_tenant();
        match caller {
            Some((id, role)) => {
                match &id.tenant {
                    Some(tenant) => set_current_tenant(tenant.clone()),
                    None => clear_current_tenant(),
                }
                set_current_auth_principal(id, role);
            }
            None => {
                clear_current_auth_identity();
                clear_current_tenant();
            }
        }
        Self {
            previous_identity,
            previous_principal,
            previous_tenant,
            previous_anonymous,
        }
    }
}

impl Drop for RequestIdentityGuard {
    fn drop(&mut self) {
        set_anonymous_request(self.previous_anonymous);
        match (
            self.previous_principal.take(),
            self.previous_identity.take(),
        ) {
            (Some(principal), Some((_, role))) => set_current_auth_principal(principal, role),
            _ => clear_current_auth_identity(),
        }
        match self.previous_tenant.take() {
            Some(tenant) => set_current_tenant(tenant),
            None => clear_current_tenant(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_installs_identity_and_tenant_then_restores() {
        clear_current_auth_identity();
        clear_current_tenant();
        {
            let _guard = RequestIdentityGuard::install(Some((
                UserId::from_parts(Some("acme"), "alice"),
                Role::Write,
            )));
            assert_eq!(
                current_auth_identity(),
                Some(("alice".to_string(), Role::Write))
            );
            assert_eq!(current_tenant().as_deref(), Some("acme"));
        }
        assert_eq!(current_auth_identity(), None);
        assert_eq!(current_tenant(), None);
    }

    #[test]
    fn anonymous_request_clears_leaked_tenant_and_identity() {
        crate::runtime::execution_context::set_current_auth_identity(
            "leaked".to_string(),
            Role::Admin,
        );
        set_current_tenant("leaked-tenant".to_string());
        {
            let _guard = RequestIdentityGuard::install(None);
            assert_eq!(current_auth_identity(), None);
            assert_eq!(current_tenant(), None);
        }
        assert_eq!(
            current_auth_identity(),
            Some(("leaked".to_string(), Role::Admin))
        );
        clear_current_auth_identity();
        clear_current_tenant();
    }
}
