use super::*;
use crate::application::serverless_payload::{DeploymentProfileToken, ServerlessWarmupScopeToken};
use crate::storage::unified::devx::PhysicalAuthorityStatus;

pub(crate) fn parse_serverless_readiness_requirements(
    payload: &JsonValue,
) -> Result<Vec<String>, String> {
    crate::application::serverless_payload::parse_serverless_readiness_requirements(payload)
}

pub(crate) fn parse_serverless_reclaim_operations(
    payload: &JsonValue,
) -> Result<Vec<String>, String> {
    crate::application::serverless_payload::parse_serverless_reclaim_operations(payload)
}

pub(crate) fn parse_serverless_warmup_scopes(
    payload: &JsonValue,
) -> Result<Vec<ServerlessWarmupScope>, String> {
    crate::application::serverless_payload::parse_serverless_warmup_scopes(payload).map(|scopes| {
        scopes
            .into_iter()
            .map(|scope| match scope {
                ServerlessWarmupScopeToken::Indexes => ServerlessWarmupScope::Indexes,
                ServerlessWarmupScopeToken::GraphProjections => {
                    ServerlessWarmupScope::GraphProjections
                }
                ServerlessWarmupScopeToken::AnalyticsJobs => ServerlessWarmupScope::AnalyticsJobs,
                ServerlessWarmupScopeToken::NativeArtifacts => {
                    ServerlessWarmupScope::NativeArtifacts
                }
            })
            .collect()
    })
}

pub(crate) fn serverless_readiness_summary_to_json(
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    health: &crate::health::HealthReport,
    authority: &PhysicalAuthorityStatus,
) -> JsonValue {
    crate::presentation::serverless_json::serverless_readiness_summary_json(
        query_ready,
        write_ready,
        repair_ready,
        health,
        authority,
        crate::presentation::ops_json::health_json,
        crate::presentation::ops_json::physical_authority_status_json,
    )
}

pub(crate) fn deployment_profile_from_token(value: &str) -> Option<DeploymentProfile> {
    crate::application::serverless_payload::deployment_profile_from_token(value).map(|profile| {
        match profile {
            DeploymentProfileToken::Embedded => DeploymentProfile::Embedded,
            DeploymentProfileToken::Server => DeploymentProfile::Server,
            DeploymentProfileToken::Serverless => DeploymentProfile::Serverless,
        }
    })
}
