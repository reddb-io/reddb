use crate::application::ServerlessWarmupPlan;
use crate::health::HealthReport;
use crate::json::{Map, Value as JsonValue};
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
    crate::json!({
        "query_ready": query_ready,
        "write_ready": write_ready,
        "repair_ready": repair_ready,
        "health": health_to_json(health),
        "authority": authority_to_json(authority),
    })
}

pub(crate) fn serverless_warmup_plan_json(plan: &ServerlessWarmupPlan) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "indexes".to_string(),
        JsonValue::Array(
            plan.indexes
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
    );
    object.insert(
        "graph_projections".to_string(),
        JsonValue::Array(
            plan.graph_projections
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
    );
    object.insert(
        "analytics_jobs".to_string(),
        JsonValue::Array(
            plan.analytics_jobs
                .iter()
                .map(|job| {
                    crate::json!({
                        "kind": job.kind.clone(),
                        "projection": job.projection
                            .as_ref()
                            .map(|projection| JsonValue::String(projection.clone()))
                            .unwrap_or(JsonValue::Null),
                    })
                })
                .collect(),
        ),
    );
    object.insert(
        "includes_native_artifacts".to_string(),
        JsonValue::Bool(plan.includes_native_artifacts),
    );
    JsonValue::Object(object)
}

pub(crate) fn serverless_attach_json(
    required: &[String],
    missing: &[String],
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    readiness: JsonValue,
) -> JsonValue {
    let mut object = crate::json_map!({
        "ready": missing.is_empty(),
        "query_ready": query_ready,
        "write_ready": write_ready,
        "repair_ready": repair_ready,
        "required": JsonValue::Array(required.iter().cloned().map(JsonValue::String).collect()),
        "missing": JsonValue::Array(missing.iter().cloned().map(JsonValue::String).collect()),
        "readiness": readiness,
    });
    if !missing.is_empty() {
        object.insert(
            "error".to_string(),
            JsonValue::String(format!(
                "required readiness state not met: {}",
                missing.join(", ")
            )),
        );
    }
    JsonValue::Object(object)
}
