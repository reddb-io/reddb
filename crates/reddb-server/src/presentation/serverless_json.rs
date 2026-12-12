use super::{json_array, json_obj};
use crate::application::ServerlessWarmupPlan;
use crate::health::HealthReport;
use crate::json::Value as JsonValue;
use crate::storage::unified::devx::PhysicalAuthorityStatus;

pub(crate) fn serverless_readiness_summary_json<F, G>(
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    health: &HealthReport,
    authority: &PhysicalAuthorityStatus,
    health_to_json: F,
    authority_to_json: G,
) -> JsonValue
where
    F: Fn(&HealthReport) -> JsonValue,
    G: Fn(&PhysicalAuthorityStatus) -> JsonValue,
{
    json_obj! {
        "query_ready": query_ready,
        "write_ready": write_ready,
        "repair_ready": repair_ready,
        "health": health_to_json(health),
        "authority": authority_to_json(authority),
    }
}

pub(crate) fn serverless_warmup_plan_json(plan: &ServerlessWarmupPlan) -> JsonValue {
    json_obj! {
        "indexes": &plan.indexes,
        "graph_projections": &plan.graph_projections,
        "analytics_jobs": json_array(&plan.analytics_jobs, |job| json_obj! {
            "kind": &job.kind,
            "projection": &job.projection,
        }),
        "includes_native_artifacts": plan.includes_native_artifacts,
    }
}

pub(crate) fn serverless_attach_json(
    required: &[String],
    missing: &[String],
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    readiness: JsonValue,
) -> JsonValue {
    let error = (!missing.is_empty())
        .then(|| format!("required readiness state not met: {}", missing.join(", ")));
    json_obj! {
        "ready": missing.is_empty(),
        "query_ready": query_ready,
        "write_ready": write_ready,
        "repair_ready": repair_ready,
        "required": required,
        "missing": missing,
        "readiness": readiness,
        ?"error": error,
    }
}
