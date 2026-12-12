//! AI-policy JSON codecs for the physical metadata document contract.

use super::json_helpers::*;
use super::types::*;
use crate::RdbFileResult;
use serde_json::Value;

pub(super) fn ai_policy_json_value(policy: &PhysicalAiPolicy) -> Value {
    json_obj!(
        "embed" => policy.embed.as_ref().map(ai_embed_policy_json_value),
        "moderate" => policy.moderate.as_ref().map(ai_moderate_policy_json_value),
        "vision" => policy.vision.as_ref().map(ai_vision_policy_json_value),
    )
}

fn ai_embed_policy_json_value(policy: &PhysicalAiEmbedPolicy) -> Value {
    json_obj!(
        "fields" => policy.fields.as_slice(),
        "provider" => policy.provider.as_str(),
        "model" => policy.model.as_str(),
    )
}

fn ai_moderate_policy_json_value(policy: &PhysicalAiModeratePolicy) -> Value {
    json_obj!(
        "fields" => policy.fields.as_slice(),
        "provider" => policy.provider.as_str(),
        "model" => policy.model.as_str(),
        "sync_gate" => policy.sync_gate,
        "degraded_mode" => policy.degraded_mode.as_str(),
        "reject_action" => policy.reject_action.as_str(),
        "hard_delete_on_reject" => policy.hard_delete_on_reject,
    )
}

fn ai_vision_policy_json_value(policy: &PhysicalAiVisionPolicy) -> Value {
    json_obj!(
        "image_field" => policy.image_field.as_str(),
        "output_kinds" => policy.output_kinds.as_slice(),
        "provider" => policy.provider.as_str(),
        "model" => policy.model.as_str(),
    )
}

pub(super) fn ai_policy_from_json_value(value: &Value) -> RdbFileResult<PhysicalAiPolicy> {
    let object = expect_object(value, "physical ai policy")?;
    Ok(PhysicalAiPolicy {
        embed: opt_non_null(object, "embed", ai_embed_policy_from_json_value)?,
        moderate: opt_non_null(object, "moderate", ai_moderate_policy_from_json_value)?,
        vision: opt_non_null(object, "vision", ai_vision_policy_from_json_value)?,
    })
}

fn ai_embed_policy_from_json_value(value: &Value) -> RdbFileResult<PhysicalAiEmbedPolicy> {
    let object = expect_object(value, "physical ai embed policy")?;
    Ok(PhysicalAiEmbedPolicy {
        fields: string_array_from_json(object.get("fields")),
        provider: json_string_required(object, "provider")?,
        model: json_string_required(object, "model")?,
    })
}

fn ai_moderate_policy_from_json_value(value: &Value) -> RdbFileResult<PhysicalAiModeratePolicy> {
    let object = expect_object(value, "physical ai moderate policy")?;
    Ok(PhysicalAiModeratePolicy {
        fields: string_array_from_json(object.get("fields")),
        provider: json_string_required(object, "provider")?,
        model: json_string_required(object, "model")?,
        sync_gate: opt_bool(object, "sync_gate", false),
        degraded_mode: opt_str_or(object, "degraded_mode", "open"),
        reject_action: opt_str_or(object, "reject_action", "reject"),
        hard_delete_on_reject: opt_bool(object, "hard_delete_on_reject", false),
    })
}

fn ai_vision_policy_from_json_value(value: &Value) -> RdbFileResult<PhysicalAiVisionPolicy> {
    let object = expect_object(value, "physical ai vision policy")?;
    Ok(PhysicalAiVisionPolicy {
        image_field: json_string_required(object, "image_field")?,
        output_kinds: string_array_from_json(object.get("output_kinds")),
        provider: json_string_required(object, "provider")?,
        model: json_string_required(object, "model")?,
    })
}
