#[cfg(feature = "ai")]
use crate::runtime::ai::ask_response_envelope::AskResult;
#[cfg(feature = "ai")]
use crate::runtime::ai::ask_response_envelope::Citation;
#[cfg(feature = "ai")]
use crate::runtime::ai::ask_response_envelope::Mode;
#[cfg(feature = "ai")]
use crate::runtime::ai::ask_response_envelope::SourceRow;
#[cfg(feature = "ai")]
use crate::runtime::ai::ask_response_envelope::{Validation, ValidationError, ValidationWarning};
use reddb_types::encoding::hex;

use crate::json::{Map, Value as JsonValue};
use crate::runtime::RuntimeQueryResult;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use reddb_types::encoding::base64_encode;
use reddb_types::Value;

pub(crate) fn tagged_summary(result: &RuntimeQueryResult) -> JsonValue {
    #[cfg(feature = "ai")]
    if result.statement == "ask" {
        if let Some(ask) = ask_json(&result.result.records) {
            return ask;
        }
    }
    let mut envelope = crate::json_map!({
        "statement": result.statement_type.to_string(),
        "affected": result.affected_rows as f64,
    });
    let columns = UnifiedRecord::names_of_all(&result.result.records)
        .into_iter()
        .map(JsonValue::String)
        .collect();
    envelope.insert("columns".to_string(), JsonValue::Array(columns));
    envelope.insert(
        "rows".to_string(),
        JsonValue::Array(result.result.records.iter().map(tagged_record).collect()),
    );
    JsonValue::Object(envelope)
}

pub(crate) fn tagged_table(result: &RuntimeQueryResult) -> JsonValue {
    let columns = &result.result.columns;
    let rows = result
        .result
        .records
        .iter()
        .map(|record| {
            JsonValue::Array(
                columns
                    .iter()
                    .map(|name| record.get(name).map_or(JsonValue::Null, tagged_value))
                    .collect(),
            )
        })
        .collect();
    JsonValue::Object(
        [
            (
                "columns".into(),
                JsonValue::Array(
                    columns
                        .iter()
                        .map(|name| JsonValue::String(name.to_string()))
                        .collect(),
                ),
            ),
            ("rows".into(), JsonValue::Array(rows)),
            (
                "affected".into(),
                tagged_value(&Value::UnsignedInteger(result.affected_rows)),
            ),
            (
                "statement".into(),
                JsonValue::String(result.statement_type.to_string()),
            ),
        ]
        .into_iter()
        .collect(),
    )
}

pub(crate) fn tagged_record(record: &UnifiedRecord) -> JsonValue {
    let mut entries: Vec<(&str, &Value)> =
        record.iter_fields().map(|(k, v)| (k.as_ref(), v)).collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));
    let mut map = Map::new();
    for (key, value) in entries {
        map.insert(key.to_string(), tagged_value(value));
    }
    JsonValue::Object(map)
}

pub(crate) fn tagged_value(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Integer(n) => exact_i64_to_json(*n),
        Value::UnsignedInteger(n) => exact_u64_to_json(*n),
        Value::Float(n) if n.is_finite() => JsonValue::Number(*n),
        Value::Float(n) => {
            let token = if n.is_nan() {
                "NaN"
            } else if n.is_sign_positive() {
                "Infinity"
            } else {
                "-Infinity"
            };
            single_key_object("$float", JsonValue::String(token.to_string()))
        }
        Value::BigInt(n) => exact_i64_to_json(*n),
        Value::TimestampMs(n) | Value::Duration(n) => exact_i64_to_json(*n),
        Value::Decimal(n) => exact_decimal_to_json(Value::Decimal(*n).display_string()),
        Value::DecimalText(n) => exact_decimal_to_json(n.clone()),
        Value::Timestamp(n) => single_key_object("$ts", JsonValue::String(n.to_string())),
        Value::Password(_) | Value::Secret(_) => JsonValue::String("***".into()),
        Value::Text(s) => JsonValue::String(s.to_string()),
        Value::Blob(bytes) => single_key_object("$bytes", JsonValue::String(base64_encode(bytes))),
        Value::Json(bytes) => super::entity_json::storage_json_bytes_to_json(bytes),
        Value::Uuid(bytes) => single_key_object("$uuid", JsonValue::String(format_uuid(bytes))),
        Value::Email(s) | Value::Url(s) | Value::NodeRef(s) | Value::EdgeRef(s) => {
            JsonValue::String(s.clone())
        }
        other => JsonValue::String(format!("{other}")),
    }
}

pub(crate) fn single_key_object(key: &str, value: JsonValue) -> JsonValue {
    JsonValue::Object([(key.to_string(), value)].into_iter().collect())
}

const MAX_JSON_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

fn exact_i64_to_json(value: i64) -> JsonValue {
    if (-MAX_JSON_SAFE_INTEGER..=MAX_JSON_SAFE_INTEGER).contains(&value) {
        JsonValue::Integer(value)
    } else {
        single_key_object("$int", JsonValue::String(value.to_string()))
    }
}

fn exact_u64_to_json(value: u64) -> JsonValue {
    if value <= MAX_JSON_SAFE_INTEGER as u64 {
        JsonValue::Integer(value as i64)
    } else {
        single_key_object("$uint", JsonValue::String(value.to_string()))
    }
}

fn exact_decimal_to_json(value: String) -> JsonValue {
    single_key_object("$decimal", JsonValue::String(value))
}

pub(super) fn format_uuid(bytes: &[u8; 16]) -> String {
    let hex = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

#[cfg(feature = "ai")]
pub(crate) fn ask_result_from_unified_result(result: &UnifiedResult) -> Option<AskResult> {
    ask_result_from_records(&result.records)
}

#[cfg(feature = "ai")]
fn ask_result_from_records(records: &[UnifiedRecord]) -> Option<AskResult> {
    let row = records.first()?;
    let answer = text_field(row, "answer")?;
    let sources = json_field(row, "sources_flat").unwrap_or(JsonValue::Array(Vec::new()));
    let citations = json_field(row, "citations").unwrap_or(JsonValue::Array(Vec::new()));
    let validation = json_field(row, "validation").unwrap_or(JsonValue::Object(Map::new()));
    Some(AskResult {
        answer,
        reasoning: json_field(row, "reasoning").unwrap_or(JsonValue::Null),
        exploratory_queries: json_field(row, "exploratory_queries")
            .unwrap_or(JsonValue::Array(Vec::new())),
        final_query: text_field(row, "final_query"),
        final_query_params: json_field(row, "final_query_params")
            .unwrap_or(JsonValue::Array(Vec::new())),
        sources_flat: ask_sources(&sources),
        citations: ask_citations(&citations),
        validation: ask_validation(&validation),
        cache_hit: bool_field(row, "cache_hit").unwrap_or(false),
        provider: text_field(row, "provider").unwrap_or_default(),
        model: text_field(row, "model").unwrap_or_default(),
        prompt_tokens: u32_field(row, "prompt_tokens").unwrap_or(0),
        completion_tokens: u32_field(row, "completion_tokens").unwrap_or(0),
        cost_usd: f64_field(row, "cost_usd").unwrap_or(0.0),
        effective_mode: match text_field(row, "mode").as_deref() {
            Some("lenient") => Mode::Lenient,
            _ => Mode::Strict,
        },
        retry_count: u32_field(row, "retry_count").unwrap_or(0),
    })
}

pub(crate) fn ask_answer_tokens_from_unified_result(result: &UnifiedResult) -> Option<Vec<String>> {
    let value = json_field(result.records.first()?, "answer_tokens")?;
    let tokens = value
        .as_array()?
        .iter()
        .filter_map(|token| token.as_str().map(ToString::to_string))
        .collect::<Vec<_>>();
    (!tokens.is_empty()).then_some(tokens)
}

const ASK_OUTCOME_FIELDS: [&str; 9] = [
    "advisory",
    "budget_usd",
    "budget_used_usd",
    "candidate",
    "candidate_type",
    "executed",
    "intent",
    "refused",
    "suggestion",
];

#[cfg(feature = "ai")]
pub(super) fn ask_json(records: &[UnifiedRecord]) -> Option<JsonValue> {
    let ask = ask_result_from_records(records)?;
    let mut envelope = crate::runtime::ai::ask_response_envelope::build(&ask);
    if let JsonValue::Object(fields) = &mut envelope {
        if let Some(token) = text_field(&records[0], "continuation") {
            fields.insert("continuation".into(), JsonValue::String(token));
        }
        for name in ASK_OUTCOME_FIELDS {
            if let Some(value) = field(&records[0], name) {
                fields.insert(
                    name.into(),
                    super::entity_json::storage_value_to_json(value),
                );
            }
        }
    }
    Some(envelope)
}

#[cfg(feature = "ai")]
pub(super) fn empty_ask_json() -> JsonValue {
    crate::runtime::ai::ask_response_envelope::build(&AskResult::default())
}

fn field<'a>(record: &'a UnifiedRecord, name: &str) -> Option<&'a Value> {
    record
        .iter_fields()
        .find_map(|(key, value)| (key.as_ref() == name).then_some(value))
}

fn text_field(record: &UnifiedRecord, name: &str) -> Option<String> {
    match field(record, name)? {
        Value::Text(value) => Some(value.to_string()),
        Value::Email(value) | Value::Url(value) | Value::NodeRef(value) | Value::EdgeRef(value) => {
            Some(value.clone())
        }
        value => Some(value.to_string()),
    }
}

fn bool_field(record: &UnifiedRecord, name: &str) -> Option<bool> {
    match field(record, name)? {
        Value::Boolean(value) => Some(*value),
        _ => None,
    }
}

fn u32_field(record: &UnifiedRecord, name: &str) -> Option<u32> {
    match field(record, name)? {
        Value::Integer(value)
        | Value::BigInt(value)
        | Value::TimestampMs(value)
        | Value::Timestamp(value)
        | Value::Duration(value)
        | Value::Decimal(value) => (*value >= 0).then_some((*value).min(u32::MAX as i64) as u32),
        Value::UnsignedInteger(value) => Some((*value).min(u32::MAX as u64) as u32),
        Value::Float(value) => (*value >= 0.0).then_some((*value).min(u32::MAX as f64) as u32),
        _ => None,
    }
}

fn f64_field(record: &UnifiedRecord, name: &str) -> Option<f64> {
    match field(record, name)? {
        Value::Integer(value)
        | Value::BigInt(value)
        | Value::TimestampMs(value)
        | Value::Timestamp(value)
        | Value::Duration(value)
        | Value::Decimal(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::Float(value) => Some(*value),
        _ => None,
    }
}

fn json_field(record: &UnifiedRecord, name: &str) -> Option<JsonValue> {
    match field(record, name)? {
        Value::Json(bytes) => crate::document_body::decode_container_to_json(bytes)
            .or_else(|| crate::json::from_slice(bytes).ok()),
        Value::Text(text) => crate::json::from_str(text).ok(),
        _ => None,
    }
}

#[cfg(feature = "ai")]
fn ask_sources(value: &JsonValue) -> Vec<SourceRow> {
    value
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(|source| {
            Some(SourceRow {
                urn: source.get("urn")?.as_str()?.to_string(),
                payload: source
                    .get("payload")
                    .and_then(JsonValue::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| source.to_string_compact()),
            })
        })
        .collect()
}

#[cfg(feature = "ai")]
fn ask_citations(value: &JsonValue) -> Vec<Citation> {
    value
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(|citation| {
            Some(Citation {
                marker: citation.get("marker")?.as_u64()?.min(u32::MAX as u64) as u32,
                urn: citation.get("urn")?.as_str()?.to_string(),
            })
        })
        .collect()
}

#[cfg(feature = "ai")]
fn ask_validation(value: &JsonValue) -> Validation {
    Validation {
        ok: value.get("ok").and_then(JsonValue::as_bool).unwrap_or(true),
        warnings: validation_items(value, "warnings")
            .into_iter()
            .map(|(kind, detail)| ValidationWarning { kind, detail })
            .collect(),
        errors: validation_items(value, "errors")
            .into_iter()
            .map(|(kind, detail)| ValidationError { kind, detail })
            .collect(),
    }
}

fn validation_items(value: &JsonValue, name: &str) -> Vec<(String, String)> {
    value
        .get(name)
        .and_then(JsonValue::as_array)
        .unwrap_or(&[])
        .iter()
        .filter_map(|item| {
            Some((
                item.get("kind")?.as_str()?.to_string(),
                item.get("detail")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string(),
            ))
        })
        .collect()
}
