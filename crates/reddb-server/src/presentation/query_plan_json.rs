use super::{json_array, json_obj, string_map_json};
use crate::json::Value as JsonValue;
use crate::runtime::RuntimeQueryExplain;
use crate::storage::query::planner::CanonicalLogicalNode;

pub(crate) fn query_explain_json(
    result: &RuntimeQueryExplain,
    mode: &str,
    capability: Option<&str>,
    include_ok: bool,
    universal_mode: bool,
) -> JsonValue {
    json_obj! {
        if include_ok => "ok": true,
        "query": &result.query,
        "mode": mode,
        ?"capability": capability,
        "statement": result.statement.to_string(),
        "is_universal": result.is_universal,
        "cost": json_obj! {
            "cpu": result.plan_cost.cpu,
            "io": result.plan_cost.io,
            "network": result.plan_cost.network,
            "memory": result.plan_cost.memory,
            "total": result.plan_cost.total,
        },
        "estimated_rows": result.estimated_rows,
        "estimated_selectivity": result.estimated_selectivity,
        "estimated_confidence": result.estimated_confidence,
        "passes_applied": &result.passes_applied,
        "universal_mode": universal_mode,
        "logical_plan": logical_plan_json(&result.logical_plan.root),
    }
}

pub(crate) fn logical_plan_json(node: &CanonicalLogicalNode) -> JsonValue {
    json_obj! {
        "operator": &node.operator,
        "source": &node.source,
        "details": string_map_json(&node.details),
        "estimated_rows": node.estimated_rows,
        "estimated_selectivity": node.estimated_selectivity,
        "estimated_confidence": node.estimated_confidence,
        "operator_cost": node.operator_cost,
        "children": json_array(&node.children, logical_plan_json),
    }
}

pub(crate) fn logical_plan_uses_universal_mode(node: &CanonicalLogicalNode) -> bool {
    node.operator == "entity_scan"
        || node
            .details
            .get("universal")
            .is_some_and(|value| value == "true")
        || node.children.iter().any(logical_plan_uses_universal_mode)
}
