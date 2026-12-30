use crate::json::{Map, Value as JsonValue};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeploymentProfileView {
    Embedded,
    Server,
    Serverless,
}

pub(crate) fn deployment_profile_json(profile: DeploymentProfileView) -> JsonValue {
    let name = deployment_profile_name(profile);
    let (label, description, allowed, forbidden, opaque, mandatory, warmup, recommended) =
        deployment_profile_contract(profile);

    crate::json!({
        "name": name.to_string(),
        "label": label.to_string(),
        "description": description.to_string(),
        "allowed_endpoints": string_array_json(allowed),
        "forbidden_endpoints": string_array_json(forbidden),
        "host_opaque_endpoints": string_array_json(opaque),
        "mandatory_bootstrap_apis": string_array_json(mandatory),
        "mandatory_warmup_scopes": string_array_json(warmup),
        "recommended_before_traffic": string_array_json(recommended),
    })
}

pub(crate) fn deployment_profiles_catalog_json(
    profiles: &[DeploymentProfileView],
    note: &str,
) -> JsonValue {
    crate::json!({
        "profiles": JsonValue::Array(
            profiles
                .iter()
                .copied()
                .map(deployment_profile_json)
                .collect(),
        ),
        "note": note.to_string(),
    })
}

fn deployment_profile_name(profile: DeploymentProfileView) -> &'static str {
    match profile {
        DeploymentProfileView::Embedded => "embedded",
        DeploymentProfileView::Server => "server",
        DeploymentProfileView::Serverless => "serverless",
    }
}

fn string_array_json(values: &[&str]) -> JsonValue {
    JsonValue::Array(
        values
            .iter()
            .map(|value| JsonValue::String((*value).to_string()))
            .collect(),
    )
}

fn deployment_profile_contract(
    profile: DeploymentProfileView,
) -> (
    &'static str,
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
    &'static [&'static str],
    &'static [&'static str],
    &'static [&'static str],
    &'static [&'static str],
) {
    match profile {
        DeploymentProfileView::Embedded => (
            "In-process with direct control",
            "Single-process lifecycle, long-lived runtime without host orchestration.",
            &[
                "/health",
                "/ready",
                "/ready/query",
                "/ready/write",
                "/ready/repair",
                "/query",
                "/search",
                "/text/search",
                "/multimodal/search",
                "/hybrid/search",
                "/similar/<collection>",
                "/scan?collection",
                "/rows/<collection>",
                "/nodes/<collection>",
                "/edges/<collection>",
                "/vectors/<collection>",
                "/rows/<collection>/bulk",
                "/indexes",
                "/indexes/rebuild",
                "/index/<name>/enable|disable|warmup|building|ready|fail|stale",
                "/physical/native-vector-artifacts/warmup",
                "/maintenance",
                "/tick",
                "/retention/apply",
                "/checkpoint",
            ],
            &[
                "/serverless/attach",
                "/serverless/warmup",
                "/serverless/reclaim",
            ],
            &["/checkpoint", "/maintenance", "/retention/apply"],
            &["/checkpoint"],
            &[],
            &["/maintenance"],
        ),
        DeploymentProfileView::Server => (
            "Always-on network service",
            "Long-lived service receiving traffic directly.",
            &[
                "/health",
                "/ready",
                "/ready/query",
                "/ready/write",
                "/ready/repair",
                "/catalog",
                "/catalog/readiness",
                "/query",
                "/search",
                "/text/search",
                "/multimodal/search",
                "/hybrid/search",
                "/rows/<collection>",
                "/nodes/<collection>",
                "/edges/<collection>",
                "/vectors/<collection>",
                "/indexes",
                "/graph/jobs",
                "/graph/projections",
                "/maintenance",
                "/tick",
                "/retention/apply",
                "/checkpoint",
            ],
            &[],
            &[
                "/serverless/attach",
                "/serverless/warmup",
                "/serverless/reclaim",
            ],
            &["/checkpoint", "/maintenance", "/retention/apply"],
            &["/ready"],
            &["/catalog/readiness"],
        ),
        DeploymentProfileView::Serverless => (
            "Ephemeral host attached to durable state",
            "Attach, optional warmup, and reclaim operations are coordinated with control plane.",
            &[
                "/health",
                "/ready",
                "/ready/query",
                "/ready/write",
                "/ready/repair",
                "/catalog",
                "/catalog/readiness",
                "/serverless/attach",
                "/serverless/warmup",
                "/serverless/reclaim",
                "/tick",
                "/query",
                "/search",
                "/text/search",
                "/multimodal/search",
                "/hybrid/search",
                "/similar/<collection>",
                "/rows/<collection>",
                "/nodes/<collection>",
                "/edges/<collection>",
                "/vectors/<collection>",
            ],
            &[],
            &[
                "/checkpoint",
                "/maintenance",
                "/retention/apply",
                "/physical/native-state/repair",
                "/physical/metadata/rebuild",
            ],
            &[
                "/serverless/attach",
                "/serverless/warmup",
                "/serverless/reclaim",
            ],
            &[
                "indexes",
                "graph_projections",
                "analytics_jobs",
                "native_artifacts",
            ],
            &["/catalog/readiness", "/serverless/attach"],
        ),
    }
}
