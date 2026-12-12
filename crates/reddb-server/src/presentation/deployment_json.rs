use super::{json_array, json_obj};
use crate::json::Value as JsonValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeploymentProfileView {
    Embedded,
    Server,
    Serverless,
}

pub(crate) fn deployment_profile_json(profile: DeploymentProfileView) -> JsonValue {
    let (label, description, allowed, forbidden, opaque, mandatory, warmup, recommended) =
        deployment_profile_contract(profile);
    json_obj! {
        "name": deployment_profile_name(profile),
        "label": label,
        "description": description,
        "allowed_endpoints": allowed,
        "forbidden_endpoints": forbidden,
        "host_opaque_endpoints": opaque,
        "mandatory_bootstrap_apis": mandatory,
        "mandatory_warmup_scopes": warmup,
        "recommended_before_traffic": recommended,
    }
}

pub(crate) fn deployment_profiles_catalog_json(
    profiles: &[DeploymentProfileView],
    note: &str,
) -> JsonValue {
    json_obj! {
        "profiles": json_array(profiles, |profile| deployment_profile_json(*profile)),
        "note": note,
    }
}

fn deployment_profile_name(profile: DeploymentProfileView) -> &'static str {
    match profile {
        DeploymentProfileView::Embedded => "embedded",
        DeploymentProfileView::Server => "server",
        DeploymentProfileView::Serverless => "serverless",
    }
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
