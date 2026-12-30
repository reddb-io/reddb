use crate::json::{Map, Value as JsonValue};
use crate::runtime::RuntimeQueryExplain;
use crate::storage::query::planner::CanonicalLogicalNode;

fn estimate_json(estimate: f64) -> JsonValue {
    if estimate.is_nan() {
        return JsonValue::Null;
    }
    JsonValue::Number(estimate)
}

pub(crate) fn query_explain_json(
    result: &RuntimeQueryExplain,
    mode: &str,
    capability: Option<&str>,
    include_ok: bool,
    universal_mode: bool,
) -> JsonValue {
    let mut object = Map::new();

    if include_ok {
        object.insert("ok".to_string(), JsonValue::Bool(true));
    }

    object.insert("query".to_string(), JsonValue::String(result.query.clone()));
    object.insert("mode".to_string(), JsonValue::String(mode.to_string()));

    if let Some(capability) = capability {
        object.insert(
            "capability".to_string(),
            JsonValue::String(capability.to_string()),
        );
    }

    object.insert(
        "statement".to_string(),
        JsonValue::String(result.statement.to_string()),
    );
    object.insert(
        "is_universal".to_string(),
        JsonValue::Bool(result.is_universal),
    );

    object.insert(
        "cost".to_string(),
        crate::json!({
            "cpu": estimate_json(result.plan_cost.cpu),
            "io": estimate_json(result.plan_cost.io),
            "network": estimate_json(result.plan_cost.network),
            "memory": estimate_json(result.plan_cost.memory),
            "total": estimate_json(result.plan_cost.total),
        }),
    );
    object.insert(
        "estimated_rows".to_string(),
        estimate_json(result.estimated_rows),
    );
    object.insert(
        "estimated_selectivity".to_string(),
        estimate_json(result.estimated_selectivity),
    );
    object.insert(
        "estimated_confidence".to_string(),
        estimate_json(result.estimated_confidence),
    );
    object.insert(
        "passes_applied".to_string(),
        JsonValue::Array(
            result
                .passes_applied
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
    );
    object.insert(
        "universal_mode".to_string(),
        JsonValue::Bool(universal_mode),
    );
    object.insert(
        "logical_plan".to_string(),
        logical_plan_json(&result.logical_plan.root),
    );
    JsonValue::Object(object)
}

pub(crate) fn logical_plan_json(node: &CanonicalLogicalNode) -> JsonValue {
    crate::json!({
        "operator": node.operator.clone(),
        "source": node.source
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        "details": JsonValue::Object(
            node.details
                .iter()
                .map(|(key, value)| (key.clone(), JsonValue::String(value.clone())))
                .collect(),
        ),
        "estimated_rows": estimate_json(node.estimated_rows),
        "estimated_selectivity": estimate_json(node.estimated_selectivity),
        "estimated_confidence": estimate_json(node.estimated_confidence),
        "operator_cost": estimate_json(node.operator_cost),
        "children": JsonValue::Array(node.children.iter().map(logical_plan_json).collect()),
    })
}

pub(crate) fn logical_plan_uses_universal_mode(node: &CanonicalLogicalNode) -> bool {
    node.operator == "entity_scan"
        || node
            .details
            .get("universal")
            .is_some_and(|value| value == "true")
        || node.children.iter().any(logical_plan_uses_universal_mode)
}
