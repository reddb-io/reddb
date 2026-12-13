use crate::application::json_input::{json_string_or_array, normalize_ascii_token};
use crate::json::Value as JsonValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServerlessWarmupScopeToken {
    Indexes,
    GraphProjections,
    AnalyticsJobs,
    NativeArtifacts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeploymentProfileToken {
    Embedded,
    Server,
    Serverless,
}

const ALL_WARMUP_SCOPES: [ServerlessWarmupScopeToken; 4] = [
    ServerlessWarmupScopeToken::Indexes,
    ServerlessWarmupScopeToken::GraphProjections,
    ServerlessWarmupScopeToken::AnalyticsJobs,
    ServerlessWarmupScopeToken::NativeArtifacts,
];

fn all_reclaim_operations() -> Vec<String> {
    ["maintenance", "retention", "checkpoint"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

pub(crate) fn parse_serverless_readiness_requirements(
    payload: &JsonValue,
) -> Result<Vec<String>, String> {
    let requirements = json_string_or_array(
        payload
            .get("require")
            .or_else(|| payload.get("require_readiness")),
        "require",
    )?
    .unwrap_or_default();

    if requirements.is_empty() {
        return Ok(requirements);
    }

    let mut normalized = Vec::new();
    for requirement in requirements {
        match normalize_ascii_token(&requirement).as_str() {
            "all" => normalized.extend(["query", "write", "repair"].map(str::to_string)),
            "query" => normalized.push("query".to_string()),
            "write" => normalized.push("write".to_string()),
            "repair" => normalized.push("repair".to_string()),
            _ => return Err(format!("invalid readiness requirement '{requirement}'")),
        }
    }

    normalized.sort();
    normalized.dedup();
    Ok(normalized)
}

pub(crate) fn parse_serverless_reclaim_operations(
    payload: &JsonValue,
) -> Result<Vec<String>, String> {
    let operations = match json_string_or_array(payload.get("operations"), "operations")? {
        None => all_reclaim_operations(),
        Some(ops) => ops,
    };

    if operations.is_empty() {
        return Ok(operations);
    }

    let mut normalized = Vec::new();
    for operation in operations {
        let token = normalize_ascii_token(&operation);
        if token.is_empty() {
            return Err("invalid reclaim operation".to_string());
        }
        match token.as_str() {
            "all" => return Ok(all_reclaim_operations()),
            "maintenance" | "maintain" | "maintenance_run" | "runmaintenance" => {
                normalized.push("maintenance".to_string());
            }
            "retention" | "retentionpolicy" => normalized.push("retention".to_string()),
            "checkpoint" => normalized.push("checkpoint".to_string()),
            _ => return Err(format!("invalid reclaim operation '{operation}'")),
        }
    }

    normalized.sort();
    normalized.dedup();
    Ok(normalized)
}

pub(crate) fn parse_serverless_warmup_scopes(
    payload: &JsonValue,
) -> Result<Vec<ServerlessWarmupScopeToken>, String> {
    let scopes = json_string_or_array(
        payload.get("scopes").or_else(|| payload.get("scope")),
        "scopes",
    )?
    .unwrap_or_default();

    if scopes.is_empty() {
        return Ok(ALL_WARMUP_SCOPES.to_vec());
    }

    let mut normalized = Vec::new();
    let mut includes_all = false;
    for scope in scopes {
        let token = normalize_ascii_token(&scope);
        if token.is_empty() {
            return Err("invalid serverless scope".to_string());
        }
        let parsed = match token.as_str() {
            "index" | "indexes" => Some(ServerlessWarmupScopeToken::Indexes),
            "graph" | "graphprojection" | "graphprojections" | "projection" | "projections" => {
                Some(ServerlessWarmupScopeToken::GraphProjections)
            }
            "analytics" | "analyticsjob" | "analyticsjobs" | "job" | "jobs" => {
                Some(ServerlessWarmupScopeToken::AnalyticsJobs)
            }
            "native" | "nativeartifacts" | "artifacts" | "artifact" => {
                Some(ServerlessWarmupScopeToken::NativeArtifacts)
            }
            "all" => {
                includes_all = true;
                None
            }
            _ => return Err(format!("invalid warmup scope '{scope}'")),
        };
        if let Some(item) = parsed {
            if !normalized.contains(&item) {
                normalized.push(item);
            }
        }
    }

    Ok(if includes_all {
        ALL_WARMUP_SCOPES.to_vec()
    } else {
        normalized
    })
}

pub(crate) fn deployment_profile_from_token(value: &str) -> Option<DeploymentProfileToken> {
    match normalize_ascii_token(value).as_str() {
        "embedded" => Some(DeploymentProfileToken::Embedded),
        "server" | "serverful" => Some(DeploymentProfileToken::Server),
        "serverless" => Some(DeploymentProfileToken::Serverless),
        _ => None,
    }
}

pub(crate) fn missing_serverless_readiness(
    required: &[String],
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
) -> Vec<String> {
    required
        .iter()
        .filter(|requirement| {
            matches!(
                (requirement.as_str(), query_ready, write_ready, repair_ready),
                ("query", false, _, _) | ("write", _, false, _) | ("repair", _, _, false)
            )
        })
        .cloned()
        .collect()
}

pub(crate) fn missing_serverless_warmup_preconditions(
    dry_run: bool,
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
) -> Vec<String> {
    let mut missing = Vec::new();
    if !query_ready {
        missing.push("query".to_string());
    }
    if !dry_run {
        if !write_ready {
            missing.push("write".to_string());
        }
        if !repair_ready {
            missing.push("repair".to_string());
        }
    }
    missing
}
