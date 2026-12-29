use super::*;

impl RedDBServer {
    pub(crate) fn handle_capabilities(&self) -> HttpResponse {
        use crate::api::Capability;
        use crate::presentation::capabilities_json::{
            system_capabilities_json, CapabilityState, SystemCapabilitiesInputs,
        };

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let db = self.runtime.db();
        let opts = db.options();
        let build = [
            Capability::Table,
            Capability::Graph,
            Capability::Vector,
            Capability::FullText,
            Capability::Security,
            Capability::Encryption,
        ]
        .into_iter()
        .map(|c| (c.as_str().to_string(), opts.has_capability(c)))
        .collect();

        let simd_level = Some(
            crate::storage::engine::simd_distance::simd_level()
                .as_str()
                .to_string(),
        );

        let ai_providers = [
            crate::ai::AiProvider::OpenAi,
            crate::ai::AiProvider::Anthropic,
            crate::ai::AiProvider::Groq,
            crate::ai::AiProvider::OpenRouter,
            crate::ai::AiProvider::Together,
            crate::ai::AiProvider::Venice,
            crate::ai::AiProvider::Ollama,
            crate::ai::AiProvider::DeepSeek,
            crate::ai::AiProvider::MiniMax,
            crate::ai::AiProvider::HuggingFace,
            crate::ai::AiProvider::Local,
        ]
        .iter()
        .map(|p| p.token().to_string())
        .collect();
        let mut ai_model_names: Vec<String> = self
            .collect_ai_model_entries()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        ai_model_names.sort();

        let auth_enabled = self.runtime.oauth_validator().is_some()
            || self
                .auth_store
                .as_ref()
                .map(|s| s.is_enabled())
                .unwrap_or(false);
        let on = |b: bool| {
            if b {
                CapabilityState::Supported
            } else {
                CapabilityState::Disabled
            }
        };
        let oauth_configured = self.runtime.oauth_validator().is_some()
            || self
                .auth_store
                .as_ref()
                .map(|s| s.config().oauth.enabled)
                .unwrap_or(false);
        let mtls_configured = self
            .auth_store
            .as_ref()
            .map(|s| s.config().cert.enabled)
            .unwrap_or(false);
        let admin_token_configured = super::routing::read_admin_token().is_some();
        let auth_methods = vec![
            ("password".to_string(), on(auth_enabled)),
            ("bearer".to_string(), on(auth_enabled)),
            ("oauth_jwt".to_string(), on(oauth_configured)),
            ("mtls".to_string(), on(mtls_configured)),
            ("admin_token".to_string(), on(admin_token_configured)),
        ];

        let replication_role = match self.runtime.write_gate().role() {
            crate::replication::ReplicationRole::Standalone => "standalone",
            crate::replication::ReplicationRole::Primary => "primary",
            crate::replication::ReplicationRole::Replica { .. } => "replica",
        }
        .to_string();
        let commit_policy = self.runtime.commit_policy().label().to_string();
        let read_only = self.runtime.write_gate().is_read_only();

        let transports_active = self
            .options
            .transport_readiness
            .active
            .iter()
            .map(|l| l.transport.clone())
            .collect();
        let transports_failed = self
            .options
            .transport_readiness
            .failed
            .iter()
            .map(|l| (l.transport.clone(), l.reason.clone()))
            .collect();

        let preview_features = Vec::new();

        let inputs = SystemCapabilitiesInputs {
            snapshot_at_unix_ms: now_ms,
            version: env!("CARGO_PKG_VERSION").to_string(),
            build,
            simd_level,
            ai_model_names,
            ai_providers,
            auth_enabled,
            auth_methods,
            replication_role,
            commit_policy,
            read_only,
            transports_active,
            transports_failed,
            preview_features,
        };

        json_response(200, system_capabilities_json(&inputs))
    }

    pub(crate) fn handle_auth_capabilities(
        &self,
        headers: &std::collections::BTreeMap<String, String>,
    ) -> HttpResponse {
        use crate::presentation::capabilities_json::{
            principal_capabilities_json, PrincipalCapabilitiesInputs,
        };

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let auth_enabled = self.runtime.oauth_validator().is_some()
            || self
                .auth_store
                .as_ref()
                .is_some_and(|store| store.is_enabled());
        let read_only = self.runtime.write_gate().is_read_only();

        let mut authenticated = false;
        let mut tenant: Option<String> = None;
        let mut role: Option<crate::auth::Role> = None;
        let mut principal = super::routing::principal_for(headers);

        if auth_enabled {
            if let Some(caller) = super::handlers_auth::resolve_auth_caller(self, headers) {
                authenticated = true;
                tenant = caller.id.tenant.clone();
                role = Some(caller.role);
                principal = caller.id.to_string();
            }
        }

        let (can_read, can_write, can_admin) = if !auth_enabled {
            (true, true, true)
        } else if let Some(r) = role {
            (r.can_read(), r.can_write(), r.can_admin())
        } else {
            let require_auth = self.runtime.oauth_validator().is_some()
                || self
                    .auth_store
                    .as_ref()
                    .map(|s| s.config().require_auth)
                    .unwrap_or(true);
            (!require_auth, false, false)
        };

        let inputs = PrincipalCapabilitiesInputs {
            snapshot_at_unix_ms: now_ms,
            auth_enabled,
            authenticated,
            principal,
            tenant,
            role: role.map(|r| r.as_str().to_string()),
            read_only,
            can_read,
            can_write,
            can_admin,
        };

        json_response(200, principal_capabilities_json(&inputs))
    }
}
