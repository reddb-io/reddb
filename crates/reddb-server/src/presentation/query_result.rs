//! One renderer per target encoding for a `RuntimeQueryResult`.
//!
//! The transports do not share a single reply shape — each shape is a
//! documented driver contract — so presentation owns one renderer per
//! *target encoding* and every transport delegates to exactly one of
//! them:
//!
//! | target encoding    | renderer                              | consumer                               |
//! |--------------------|---------------------------------------|----------------------------------------|
//! | canonical envelope | [`json`], [`envelope_frame`]          | HTTP, RedWire `QueryWithParams` (0x28) |
//! | gRPC reply         | [`proto_reply`]                       | `grpc::scan_json::query_reply`         |
//! | tagged JSON-RPC    | [`tagged_summary`], [`tagged_record`] | stdio drivers                          |
//! | RedWire summary    | [`summary_frame`]                     | RedWire `Query` (0x01)                 |
//!
//! The tagged JSON-RPC encoding is lossless: values JSON cannot carry
//! exactly are wrapped in a single-key envelope (`{"$ts":…}`,
//! `{"$bytes":…}`, `{"$uuid":…}`, `{"$float":"NaN"}`, `{"$int":…}`,
//! `{"$uint":…}`, `{"$decimal":…}`) that every driver decodes. The gRPC
//! reply flattens to plain JSON scalars instead. Neither may drift into
//! the other.

use reddb_types::encoding::hex;
use std::fmt::Write;

#[cfg(not(target_family = "wasm"))]
use crate::grpc::proto::QueryReply;
use crate::json::{Map, Value as JsonValue};
use crate::runtime::RuntimeQueryResult;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use reddb_types::encoding::base64_encode;
use reddb_types::Value;
use reddb_wire::redwire::operations::encode_query_result_summary_payload;
use reddb_wire::redwire::{
    build_dispatch_reply_frame, build_error_frame_lossy, Frame, MessageKind,
};

// ---------------------------------------------------------------------------
// Target: canonical JSON envelope
// ---------------------------------------------------------------------------

pub(crate) fn json(
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> JsonValue {
    super::query_result_json::runtime_query_json(result, entity_types, capabilities)
}

/// RedWire `QueryWithParams` (0x28) carries the full canonical envelope.
pub(crate) fn envelope_frame(
    correlation_id: u64,
    outcome: Result<&RuntimeQueryResult, String>,
) -> Frame {
    match outcome {
        Ok(result) => {
            let mut body = String::with_capacity(256 + result.result.records.len() * 64);
            super::query_result_json::write_runtime_query_json(result, &None, &None, &mut body)
                .expect("writing JSON to String cannot fail");
            build_dispatch_reply_frame(correlation_id, MessageKind::Result, body.into_bytes())
        }
        Err(message) => build_error_frame_lossy(correlation_id, &message),
    }
}

// ---------------------------------------------------------------------------
// Target: RedWire summary payload
// ---------------------------------------------------------------------------

/// RedWire `Query` (0x01) answers with the pinned summary payload —
/// statement type plus affected rows — not the full result envelope.
/// `QueryWithParams` (0x28) is the frame that carries records back;
/// clients pick the frame by the reply shape they want. `affected` is
/// always present, including when it is 0.
pub(crate) fn summary_frame(
    correlation_id: u64,
    outcome: Result<&RuntimeQueryResult, String>,
) -> Frame {
    match outcome {
        Ok(result) => build_dispatch_reply_frame(
            correlation_id,
            MessageKind::Result,
            encode_query_result_summary_payload(result.statement_type, result.affected_rows),
        ),
        Err(message) => build_error_frame_lossy(correlation_id, &message),
    }
}

// ---------------------------------------------------------------------------
// Target: gRPC `QueryReply`
// ---------------------------------------------------------------------------

/// Takes the result by value so the pre-serialized JSON fast path can
/// move the string instead of cloning it on every scan reply.
#[cfg(not(target_family = "wasm"))]
pub(crate) fn proto_reply(
    result: RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> QueryReply {
    proto_reply_view(std::borrow::Cow::Owned(result), entity_types, capabilities)
}

#[cfg(not(target_family = "wasm"))]
pub(crate) fn owned_proto_reply(
    result: crate::runtime::OwnedQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> QueryReply {
    result.render(|value| proto_reply_view(value, entity_types, capabilities))
}

#[cfg(not(target_family = "wasm"))]
fn proto_reply_view(
    value: std::borrow::Cow<'_, RuntimeQueryResult>,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> QueryReply {
    use std::borrow::Cow;
    let mode = super::query_result_json::query_mode_name(value.mode).to_string();
    let statement = value.statement;
    let engine = value.engine;
    let affected_rows = value.affected_rows;

    // `ASK ... PLAN` has no answer and renders as an ordinary record.
    let ask = if statement == "ask" {
        ask_json(&value.result.records)
            .or_else(|| value.result.records.is_empty().then(empty_ask_json))
    } else {
        None
    };
    if let Some(ask) = ask {
        let result_json = ask.to_string_compact();
        let columns = match value {
            Cow::Owned(value) => value.result.columns,
            Cow::Borrowed(value) => value.result.columns.clone(),
        };
        return QueryReply {
            ok: true,
            mode,
            statement: statement.to_string(),
            engine: engine.to_string(),
            columns,
            record_count: 1,
            result_json,
            affected_rows,
        };
    }

    // Unleased owned results preserve the string-move fast path. Admitted or
    // shared results stay borrowed; their encoded output needs its own owner.
    if value.result.pre_serialized_json.is_some() {
        let count = value.result.stats.rows_scanned;
        let (columns, pre_serialized_json) = match value {
            Cow::Owned(value) => (value.result.columns, value.result.pre_serialized_json),
            Cow::Borrowed(value) => (
                value.result.columns.clone(),
                value.result.pre_serialized_json.clone(),
            ),
        };
        return QueryReply {
            ok: true,
            mode,
            statement: statement.to_string(),
            engine: engine.to_string(),
            columns,
            record_count: count,
            result_json: pre_serialized_json.expect("pre-serialized result was checked"),
            affected_rows,
        };
    }

    let result = &value.result;
    let records =
        super::query_view::filter_query_records(&result.records, entity_types, capabilities);
    QueryReply {
        ok: true,
        mode,
        statement: statement.to_string(),
        engine: engine.to_string(),
        columns: result.columns.clone(),
        record_count: records.len() as u64,
        result_json: flat_result_json_string(result, &records, entity_types, capabilities),
        affected_rows,
    }
}

/// Writes the gRPC `result_json` straight into a string buffer: no
/// intermediate `JsonValue` tree, and `record.iter_fields()` order is
/// preserved (the canonical `Map` is a `BTreeMap` and would re-sort).
#[allow(deprecated)]
fn flat_result_json_string(
    result: &UnifiedResult,
    records: &[UnifiedRecord],
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> String {
    let selection_scope = if entity_types.is_none() && capabilities.is_none() {
        "any"
    } else {
        "filtered"
    };

    // Estimate capacity: ~200 bytes per record for typical user data.
    let mut buf = String::with_capacity(128 + records.len() * 200);

    buf.push_str("{\"columns\":[");
    for (i, col) in result.columns.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        write_json_string(&mut buf, col);
    }
    buf.push_str("],\"record_count\":");
    let _ = write!(buf, "{}", records.len());
    buf.push_str(",\"selection\":{\"scope\":\"");
    buf.push_str(selection_scope);
    buf.push_str("\"},\"records\":[");

    for (ri, record) in records.iter().enumerate() {
        if ri > 0 {
            buf.push(',');
        }
        buf.push('{');
        let mut first = true;
        for (key, value) in record.iter_fields() {
            if !first {
                buf.push(',');
            }
            first = false;
            write_json_string(&mut buf, key);
            buf.push(':');
            write_value_json(&mut buf, value);
        }
        buf.push('}');
    }

    buf.push_str("]}");
    buf
}

/// Write a JSON-escaped string (with quotes) to a buffer.
///
/// **Deprecation note (ADR 0010 / issue #177):** the canonical JSON
/// string encoder is `crate::serde_json::Value::escape_string`
/// (used internally by `to_string_compact`). This local fast-path
/// is correct after F-01 hotfix #181 but is not the canonical owner
/// of the serialization boundary; new gRPC reply assembly should
/// route caller-influenced strings through the canonical encoder
/// (or, on the audit boundary, through `AuditFieldEscaper`). Kept
/// here pending a follow-up retirement slice — the gRPC scan path
/// has hot-loop performance characteristics that need a benchmark
/// before retirement.
#[deprecated(
    note = "Use crate::serde_json::Value::to_string_compact for boundary emission; see ADR 0010 / issue #177"
)]
#[inline]
fn write_json_string(buf: &mut String, s: &str) {
    buf.push('"');
    for ch in s.chars() {
        match ch {
            '"' => buf.push_str("\\\""),
            '\\' => buf.push_str("\\\\"),
            '\n' => buf.push_str("\\n"),
            '\r' => buf.push_str("\\r"),
            '\t' => buf.push_str("\\t"),
            c if c < '\x20' => {
                let _ = write!(buf, "\\u{:04x}", c as u32);
            }
            c => buf.push(c),
        }
    }
    buf.push('"');
}

/// Write a storage `Value` as flat JSON to a buffer (no intermediate
/// `JsonValue` on the hot variants). This is the gRPC encoding, not the
/// tagged one.
///
/// Exhaustive over [`Value`] so adding a new storage variant fails compilation
/// instead of silently emitting `null` over gRPC.
#[allow(deprecated)]
#[inline]
fn write_value_json(buf: &mut String, value: &Value) {
    match value {
        Value::Null => buf.push_str("null"),
        Value::Boolean(b) => buf.push_str(if *b { "true" } else { "false" }),
        Value::Integer(n)
        | Value::BigInt(n)
        | Value::Timestamp(n)
        | Value::TimestampMs(n)
        | Value::Duration(n) => {
            let _ = write!(buf, "{n}");
        }
        Value::UnsignedInteger(n) | Value::Phone(n) => {
            let _ = write!(buf, "{n}");
        }
        Value::Date(days) => {
            let _ = write!(buf, "{days}");
        }
        Value::Time(ms) => {
            let _ = write!(buf, "{ms}");
        }
        Value::EnumValue(i) => {
            let _ = write!(buf, "{i}");
        }
        Value::Port(p) => {
            let _ = write!(buf, "{p}");
        }
        Value::PageRef(p) => {
            let _ = write!(buf, "{p}");
        }
        Value::Float(f) => {
            if !f.is_finite() {
                buf.push_str("null");
            } else if f.abs() >= 9_007_199_254_740_992.0 {
                let _ = write!(buf, "{f:e}");
            } else {
                let _ = write!(buf, "{f}");
            }
        }
        Value::Latitude(micro) | Value::Longitude(micro) => {
            let _ = write!(buf, "{}", *micro as f64 / 1_000_000.0);
        }
        Value::Text(s) => write_json_string(buf, s),
        Value::Email(s)
        | Value::Url(s)
        | Value::NodeRef(s)
        | Value::EdgeRef(s)
        | Value::AssetCode(s)
        | Value::TableRef(s)
        | Value::DecimalText(s) => write_json_string(buf, s),
        Value::Decimal(v) => write_json_string(buf, &Value::Decimal(*v).display_string()),
        Value::Uuid(bytes) => write_json_string(buf, &format_uuid(bytes)),
        Value::Blob(bytes) => {
            buf.push('"');
            buf.push_str(&hex::encode(bytes));
            buf.push('"');
        }
        Value::Json(bytes) => {
            // A document body may be the native binary container (PRD-1398);
            // decode it to JSON for the gRPC wire.
            match crate::document_body::decode_container_to_json(bytes)
                .or_else(|| crate::json::from_slice::<JsonValue>(bytes).ok())
            {
                Some(json) => buf.push_str(&json.to_string_compact()),
                None => buf.push_str("null"),
            }
        }
        Value::Array(elems) => {
            buf.push('[');
            for (i, elem) in elems.iter().enumerate() {
                if i > 0 {
                    buf.push(',');
                }
                write_value_json(buf, elem);
            }
            buf.push(']');
        }
        Value::Vector(floats) => {
            buf.push('[');
            for (i, f) in floats.iter().enumerate() {
                if i > 0 {
                    buf.push(',');
                }
                if !f.is_finite() {
                    buf.push_str("null");
                } else if f.abs() >= 9_007_199_254_740_992.0 {
                    let _ = write!(buf, "{f:e}");
                } else {
                    let _ = write!(buf, "{f}");
                }
            }
            buf.push(']');
        }
        Value::Secret(_) | Value::Password(_) => buf.push_str("\"***\""),
        Value::IpAddr(_)
        | Value::MacAddr(_)
        | Value::VectorRef(_, _)
        | Value::RowRef(_, _)
        | Value::Color(_)
        | Value::Semver(_)
        | Value::Cidr(_, _)
        | Value::Ipv4(_)
        | Value::Ipv6(_)
        | Value::Subnet(_, _)
        | Value::GeoPoint(_, _)
        | Value::Country2(_)
        | Value::Country3(_)
        | Value::Lang2(_)
        | Value::Lang5(_)
        | Value::Currency(_)
        | Value::Temperature(_)
        | Value::Money(_)
        | Value::ColorAlpha(_)
        | Value::KeyRef(_)
        | Value::DocRef(_, _)
        | Value::Cron(_) => {
            buf.push_str(&super::entity_json::storage_value_to_json(value).to_string_compact());
        }
    }
}

// ---------------------------------------------------------------------------
// Target: tagged JSON-RPC (stdio)
// ---------------------------------------------------------------------------

/// The stdio JSON-RPC result envelope: `statement`, `affected`, sorted
/// `columns`, and `rows` of tagged records. ASK results replace it with
/// the shared ASK envelope.
pub(crate) fn tagged_summary(result: &RuntimeQueryResult) -> JsonValue {
    if result.statement == "ask" {
        if let Some(ask) = ask_json(&result.result.records) {
            return ask;
        }
    }

    let mut envelope = Map::new();
    envelope.insert(
        "statement".to_string(),
        JsonValue::String(result.statement_type.to_string()),
    );
    envelope.insert(
        "affected".to_string(),
        JsonValue::Number(result.affected_rows as f64),
    );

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

/// Positional rows follow the SQL projection, including for an empty result.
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
    // iter_fields merges the columnar fast-path + HashMap so scan
    // rows (columnar only) contribute their values.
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
        Value::Password(_) | Value::Secret(_) => JsonValue::String("***".to_string()),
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

/// Drivers decode `$uuid` as the dashed 8-4-4-4-12 form.
fn format_uuid(bytes: &[u8; 16]) -> String {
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

// ---------------------------------------------------------------------------
// ASK extraction, shared by every target
// ---------------------------------------------------------------------------

pub(crate) fn ask_result_from_unified_result(
    result: &UnifiedResult,
) -> Option<crate::runtime::ai::ask_response_envelope::AskResult> {
    ask_result_from_records(&result.records)
}

fn ask_result_from_records(
    records: &[UnifiedRecord],
) -> Option<crate::runtime::ai::ask_response_envelope::AskResult> {
    let row = records.first()?;
    let answer = text_field(row, "answer")?;
    let sources = json_field(row, "sources_flat").unwrap_or(JsonValue::Array(Vec::new()));
    let citations = json_field(row, "citations").unwrap_or(JsonValue::Array(Vec::new()));
    let validation = json_field(row, "validation").unwrap_or(JsonValue::Object(Map::new()));
    Some(crate::runtime::ai::ask_response_envelope::AskResult {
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
            Some("lenient") => crate::runtime::ai::ask_response_envelope::Mode::Lenient,
            _ => crate::runtime::ai::ask_response_envelope::Mode::Strict,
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

/// Fields that only some ASK outcomes carry, such as a how-to suggestion or a
/// refused change. They join the shared envelope when the record has them.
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

fn empty_ask_json() -> JsonValue {
    crate::runtime::ai::ask_response_envelope::build(
        &crate::runtime::ai::ask_response_envelope::AskResult::default(),
    )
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

fn ask_sources(value: &JsonValue) -> Vec<crate::runtime::ai::ask_response_envelope::SourceRow> {
    value
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(|source| {
            Some(crate::runtime::ai::ask_response_envelope::SourceRow {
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

fn ask_citations(value: &JsonValue) -> Vec<crate::runtime::ai::ask_response_envelope::Citation> {
    value
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(|citation| {
            Some(crate::runtime::ai::ask_response_envelope::Citation {
                marker: citation.get("marker")?.as_u64()?.min(u32::MAX as u64) as u32,
                urn: citation.get("urn")?.as_str()?.to_string(),
            })
        })
        .collect()
}

fn ask_validation(value: &JsonValue) -> crate::runtime::ai::ask_response_envelope::Validation {
    crate::runtime::ai::ask_response_envelope::Validation {
        ok: value.get("ok").and_then(JsonValue::as_bool).unwrap_or(true),
        warnings: validation_items(value, "warnings")
            .into_iter()
            .map(
                |(kind, detail)| crate::runtime::ai::ask_response_envelope::ValidationWarning {
                    kind,
                    detail,
                },
            )
            .collect(),
        errors: validation_items(value, "errors")
            .into_iter()
            .map(
                |(kind, detail)| crate::runtime::ai::ask_response_envelope::ValidationError {
                    kind,
                    detail,
                },
            )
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{envelope_frame, json, proto_reply, summary_frame, tagged_summary};
    use crate::json::Value as JsonValue;
    use crate::runtime::RuntimeQueryResult;
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use reddb_rql::modes::QueryMode;
    use reddb_types::Value;
    use reddb_wire::redwire::MessageKind;

    const UUID_BYTES: [u8; 16] = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];

    const EXOTIC_COLUMNS: [&str; 7] = ["id", "name", "ts", "blob", "uuid", "ratio", "big"];

    fn result_with(columns: &[&str], values: Vec<Value>) -> UnifiedResult {
        let mut result =
            UnifiedResult::with_columns(columns.iter().map(|name| (*name).to_string()).collect());
        // A schema-backed record so `iter_fields()` yields schema order;
        // `UnifiedRecord::new()` would spill every field into the overflow
        // `HashMap` and make the gRPC byte golden order-dependent.
        let schema: Arc<Vec<Arc<str>>> = Arc::new(columns.iter().map(|n| Arc::from(*n)).collect());
        result.push(UnifiedRecord::with_schema(schema, values));
        result
    }

    fn runtime_result(
        statement: &'static str,
        affected_rows: u64,
        result: UnifiedResult,
    ) -> RuntimeQueryResult {
        RuntimeQueryResult {
            query: "SELECT * FROM people".into(),
            mode: QueryMode::Sql,
            statement,
            engine: "fixture",
            result,
            affected_rows,
            statement_type: statement,
            bookmark: None,
            notice: None,
        }
    }

    /// A row exercising the `Value` variants the tagged encoding must not
    /// lose: `Timestamp`, `Blob`, `Uuid`, non-finite `Float`, and an
    /// integer past the JSON-safe range.
    fn exotic_fixture(statement: &'static str, affected_rows: u64) -> RuntimeQueryResult {
        runtime_result(
            statement,
            affected_rows,
            result_with(
                &EXOTIC_COLUMNS,
                vec![
                    Value::Integer(7),
                    Value::text("Ada \"L\"\n"),
                    Value::Timestamp(1_700_000_000),
                    Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
                    Value::Uuid(UUID_BYTES),
                    Value::Float(f64::NAN),
                    Value::BigInt(9_007_199_254_740_993),
                ],
            ),
        )
    }

    /// Same shape without the non-finite float, for the canonical
    /// envelope: `NaN` is not parseable JSON, so envelope round-trips
    /// use this fixture.
    fn finite_fixture(statement: &'static str, affected_rows: u64) -> RuntimeQueryResult {
        runtime_result(
            statement,
            affected_rows,
            result_with(&["id", "name"], vec![Value::Integer(7), Value::text("Ada")]),
        )
    }

    fn non_finite_fixture() -> RuntimeQueryResult {
        runtime_result(
            "select",
            0,
            result_with(
                &["nan", "positive_infinity", "negative_infinity"],
                vec![
                    Value::Float(f64::NAN),
                    Value::Float(f64::INFINITY),
                    Value::Float(f64::NEG_INFINITY),
                ],
            ),
        )
    }

    fn ask_fixture() -> RuntimeQueryResult {
        let result = result_with(
            &[
                "answer",
                "reasoning",
                "exploratory_queries",
                "final_query",
                "final_query_params",
                "sources_flat",
                "citations",
                "validation",
                "cache_hit",
                "provider",
                "model",
                "prompt_tokens",
                "completion_tokens",
                "cost_usd",
                "mode",
                "retry_count",
            ],
            vec![
                Value::text("Deploy failed [^1]."),
                Value::Json(
                    br#"{"evidence_policy":"final_query_only","summary":"Checked deploy events","steps":[]}"#
                        .to_vec(),
                ),
                Value::Json(
                    br#"[{"params":[],"purpose":"Locate recent failures","sql":"SELECT id FROM deploys WHERE status = 'failed' LIMIT 5"}]"#
                        .to_vec(),
                ),
                Value::text("SELECT id, status FROM deploys WHERE id = $1"),
                Value::Json(br#"[42]"#.to_vec()),
                Value::Json(
                    br#"[{"payload":"{\"status\":\"failed\"}","urn":"urn:reddb:row:d:1"}]"#
                        .to_vec(),
                ),
                Value::Json(br#"[{"marker":1,"urn":"urn:reddb:row:d:1"}]"#.to_vec()),
                Value::Json(
                    br#"{"errors":[{"detail":"missing source","kind":"out_of_range"}],"ok":false,"warnings":[{"detail":"provider fallback","kind":"mode_fallback"}]}"#
                        .to_vec(),
                ),
                Value::Boolean(true),
                Value::text("acme"),
                Value::text("m-1"),
                Value::UnsignedInteger(41),
                Value::UnsignedInteger(17),
                Value::Float(0.125),
                Value::text("lenient"),
                Value::UnsignedInteger(1),
            ],
        );
        RuntimeQueryResult {
            query: "ASK 'why?'".into(),
            mode: QueryMode::Sql,
            statement: "ask",
            engine: "runtime-ai",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }
    }

    /// Byte golden for the tagged JSON-RPC target. These are the exact
    /// bytes the python-asyncio, Java and .NET `ValueCodec` decoders read:
    /// `$ts`, `$bytes` (base64), `$uuid` (dashed), `$float`, `$int`.
    #[test]
    fn tagged_jsonrpc_target_golden_bytes() {
        let rendered = tagged_summary(&exotic_fixture("select", 0)).to_string_compact();
        assert_eq!(
            rendered,
            concat!(
                r#"{"affected":0,"#,
                r#""columns":["big","blob","id","name","ratio","ts","uuid"],"#,
                r#""rows":[{"big":{"$int":"9007199254740993"},"#,
                r#""blob":{"$bytes":"3q2+7w=="},"id":7,"name":"Ada \"L\"\n","#,
                r#""ratio":{"$float":"NaN"},"ts":{"$ts":"1700000000"},"#,
                r#""uuid":{"$uuid":"00112233-4455-6677-8899-aabbccddeeff"}}],"#,
                r#""statement":"select"}"#
            )
        );
    }

    /// A DML statement that affected nothing still reports `affected`.
    #[test]
    fn tagged_jsonrpc_zero_affected_golden_bytes() {
        let mut result = exotic_fixture("delete", 0);
        result.result.records.clear();
        assert_eq!(
            tagged_summary(&result).to_string_compact(),
            r#"{"affected":0,"columns":[],"rows":[],"statement":"delete"}"#
        );
    }

    #[test]
    fn tagged_jsonrpc_ask_target_is_the_shared_envelope() {
        let rendered = tagged_summary(&ask_fixture()).to_string_compact();
        assert!(
            rendered.contains(r#""answer":"Deploy failed [^1].""#),
            "ASK envelope, got {rendered}"
        );
        assert!(
            rendered.contains(r#""citations":[{"marker":1,"urn":"urn:reddb:row:d:1"}]"#),
            "citations survive the tagged target, got {rendered}"
        );
        assert!(
            !rendered.contains(r#""rows""#),
            "ASK must not be row-wrapped, got {rendered}"
        );
    }

    /// HTTP and RedWire QueryWithParams share this canonical envelope.
    /// Non-finite floats use the drivers' lossless tagged representation,
    /// keeping the emitted bytes valid JSON and parseable by our own parser.
    #[test]
    fn canonical_envelope_non_finite_float_golden_round_trips() {
        let result = non_finite_fixture();
        let envelope = json(&result, &None, &None);
        let records = envelope["result"]["records"]
            .as_array()
            .expect("canonical query envelope records must be an array");
        let values = &records[0]["values"];
        assert_eq!(
            values.to_string_compact(),
            concat!(
                r#"{"nan":{"$float":"NaN"},"negative_infinity":{"$float":"-Infinity"},"#,
                r#""positive_infinity":{"$float":"Infinity"}}"#
            )
        );

        let rendered = envelope.to_string_compact();
        let parsed: JsonValue = crate::json::from_slice(rendered.as_bytes())
            .expect("canonical query envelope must parse after encoding");
        assert_eq!(parsed.to_string_compact(), rendered);
        let parsed_records = parsed["result"]["records"]
            .as_array()
            .expect("parsed canonical query envelope records must be an array");
        assert_eq!(&parsed_records[0]["values"], values);

        let frame = envelope_frame(29, Ok(&result));
        assert_eq!(frame.payload, rendered.as_bytes());
        let parsed_frame: JsonValue = crate::json::from_slice(&frame.payload)
            .expect("RedWire canonical query envelope must parse after encoding");
        assert_eq!(parsed_frame, parsed);
    }

    /// gRPC has a distinct plain-JSON contract, which represents all
    /// non-finite floats as null rather than adopting canonical tags.
    #[test]
    fn grpc_non_finite_float_golden_uses_null() {
        let reply = proto_reply(non_finite_fixture(), &None, &None);
        assert_eq!(
            reply.result_json,
            concat!(
                r#"{"columns":["nan","positive_infinity","negative_infinity"],"#,
                r#""record_count":1,"selection":{"scope":"any"},"records":[{"#,
                r#""nan":null,"positive_infinity":null,"negative_infinity":null}]}"#
            )
        );
        let _: JsonValue = crate::json::from_slice(reply.result_json.as_bytes())
            .expect("gRPC result_json must remain parseable JSON");
    }

    /// Byte golden for the gRPC target: top-level key order stays
    /// `columns`, `record_count`, `selection`, `records`; per-record key
    /// order stays `iter_fields()` order rather than sorted; `selection`
    /// stays `{"scope":…}`; values are flat, not tagged.
    #[test]
    fn grpc_result_json_target_golden_bytes() {
        let reply = proto_reply(exotic_fixture("select", 0), &None, &None);
        assert_eq!(
            reply.result_json,
            concat!(
                r#"{"columns":["id","name","ts","blob","uuid","ratio","big"],"#,
                r#""record_count":1,"selection":{"scope":"any"},"#,
                r#""records":[{"id":7,"name":"Ada \"L\"\n","ts":1700000000,"#,
                r#""blob":"deadbeef","uuid":"00112233-4455-6677-8899-aabbccddeeff","#,
                r#""ratio":null,"big":9007199254740993}]}"#
            )
        );
        assert_eq!(reply.mode, "sql");
        assert_eq!(reply.affected_rows, 0);
        assert_eq!(reply.record_count, 1);
    }

    #[test]
    fn grpc_distinguishes_large_whole_floats_from_integer_tokens() {
        let result = result_with(
            &["id", "amount", "samples", "edge"],
            vec![
                Value::BigInt(1_000_000_000_000_000_000),
                Value::Float(1e18),
                Value::Vector(vec![-1e18, 0.5]),
                Value::Array(vec![Value::Float(-9_007_199_254_740_992.0)]),
            ],
        );
        let reply = proto_reply(runtime_result("select", 0, result), &None, &None);
        assert!(reply.result_json.contains(concat!(
            r#""id":1000000000000000000,"amount":1e18,"#,
            r#""samples":[-1e18,0.5],"edge":[-9.007199254740992e15]"#
        )));
    }

    #[test]
    fn grpc_result_json_preserves_bigint_and_extended_scalar_types() {
        let result = result_with(
            &[
                "big", "neg_big", "ts_ms", "date", "time", "dec", "arr", "vec", "secret",
            ],
            vec![
                Value::BigInt(42),
                Value::BigInt(-9_223_372_036_854_775_808),
                Value::TimestampMs(1_700_000_000_123),
                Value::Date(19_723),
                Value::Time(43_200_000),
                Value::Decimal(123_4500),
                Value::Array(vec![Value::BigInt(1), Value::text("two")]),
                Value::Vector(vec![0.5, -1.25]),
                Value::Secret(vec![1, 2, 3]),
            ],
        );
        let runtime_result = RuntimeQueryResult {
            query: "SELECT * FROM extended".into(),
            mode: QueryMode::Sql,
            statement: "select",
            engine: "unified",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        };
        let reply = proto_reply(runtime_result, &None, &None);
        let parsed: JsonValue = crate::json::from_slice(reply.result_json.as_bytes())
            .expect("gRPC result_json must be valid JSON");
        let records = parsed["records"]
            .as_array()
            .expect("gRPC result_json records must be an array");
        let row = &records[0];
        assert_eq!(row["big"], JsonValue::Integer(42));
        assert!(
            reply
                .result_json
                .contains(r#""neg_big":-9223372036854775808"#),
            "got {}",
            reply.result_json
        );
        assert_eq!(row["ts_ms"], JsonValue::Integer(1_700_000_000_123));
        assert_eq!(row["date"], JsonValue::Integer(19_723));
        assert_eq!(row["time"], JsonValue::Integer(43_200_000));
        assert_eq!(row["dec"], JsonValue::String("123.4500".to_string()));
        assert_eq!(
            row["arr"],
            JsonValue::Array(vec![
                JsonValue::Integer(1),
                JsonValue::String("two".to_string()),
            ])
        );
        assert_eq!(
            row["vec"],
            JsonValue::Array(vec![JsonValue::Number(0.5), JsonValue::Number(-1.25)])
        );
        assert_eq!(row["secret"], JsonValue::String("***".to_string()));
    }

    #[test]
    fn grpc_result_json_filtered_selection_keeps_scope_only_shape() {
        let reply = proto_reply(
            exotic_fixture("select", 0),
            &Some(vec!["row".to_string()]),
            &None,
        );
        assert!(
            reply
                .result_json
                .contains(r#""selection":{"scope":"filtered"},"#),
            "got {}",
            reply.result_json
        );
    }

    #[test]
    fn grpc_ask_target_renders_the_shared_envelope() {
        let reply = proto_reply(ask_fixture(), &None, &None);
        assert_eq!(reply.record_count, 1);
        assert!(
            reply
                .result_json
                .contains(r#""answer":"Deploy failed [^1].""#),
            "got {}",
            reply.result_json
        );
        assert!(
            !reply.result_json.contains(r#""records""#),
            "ASK must not be row-wrapped, got {}",
            reply.result_json
        );
    }

    #[test]
    fn ask_grounding_envelope_is_identical_over_http_grpc_and_stdio() {
        let expected = concat!(
            r#"{"answer":"Deploy failed [^1].","cache_hit":true,"#,
            r#""citations":[{"marker":1,"urn":"urn:reddb:row:d:1"}],"#,
            r#""completion_tokens":17,"cost_usd":0.125,"#,
            r#""exploratory_queries":[{"params":[],"purpose":"Locate recent failures","sql":"SELECT id FROM deploys WHERE status = 'failed' LIMIT 5"}],"#,
            r#""final_query":"SELECT id, status FROM deploys WHERE id = $1","final_query_params":[42],"#,
            r#""mode":"lenient","model":"m-1","prompt_tokens":41,"provider":"acme","#,
            r#""reasoning":{"evidence_policy":"final_query_only","steps":[],"summary":"Checked deploy events"},"retry_count":1,"#,
            r#""sources_flat":[{"payload":"{\"status\":\"failed\"}","urn":"urn:reddb:row:d:1"}],"#,
            r#""validation":{"errors":[{"detail":"missing source","kind":"out_of_range"}],"#,
            r#""ok":false,"warnings":[{"detail":"provider fallback","kind":"mode_fallback"}]}}"#,
        );

        let http = json(&ask_fixture(), &None, &None);
        let http_record = http
            .get("result")
            .and_then(|result| result.get("records"))
            .and_then(JsonValue::as_array)
            .and_then(|records| records.first())
            .expect("HTTP ASK result has one grounding record")
            .to_string_compact();
        let grpc = proto_reply(ask_fixture(), &None, &None).result_json;
        let stdio = tagged_summary(&ask_fixture()).to_string_compact();

        assert_eq!(http_record, expected);
        assert_eq!(grpc, expected);
        assert_eq!(stdio, expected);
    }

    fn ask_result(columns: &[&str], values: Vec<Value>) -> RuntimeQueryResult {
        RuntimeQueryResult {
            result: result_with(columns, values),
            ..ask_fixture()
        }
    }

    fn http_ask_record(result: &RuntimeQueryResult) -> JsonValue {
        let http = json(result, &None, &None);
        let mut streamed = String::new();
        crate::presentation::query_result_json::write_runtime_query_json(
            result,
            &None,
            &None,
            &mut streamed,
        )
        .unwrap();
        assert_eq!(streamed, http.to_string_compact());
        http.get("result")
            .and_then(|result| result.get("records"))
            .and_then(JsonValue::as_array)
            .and_then(|records| records.first())
            .expect("one ASK record")
            .clone()
    }

    #[test]
    fn ask_budget_is_present_only_on_metered_answers() {
        let mut result = ask_fixture();
        assert!(http_ask_record(&result).get("budget_usd").is_none());
        let row = &mut result.result.records[0];
        row.set("budget_usd", Value::Float(0.01));
        row.set("budget_used_usd", Value::Float(0.002));
        let answer = http_ask_record(&result);
        assert_eq!(answer["budget_usd"].as_f64(), Some(0.01));
        assert_eq!(answer["budget_used_usd"].as_f64(), Some(0.002));
    }

    #[test]
    fn ask_how_to_suggestion_reaches_every_json_transport() {
        let how_to = ask_result(
            &["answer", "intent", "suggestion", "advisory", "executed"],
            vec![
                Value::text("Add a column."),
                Value::text("how_to"),
                Value::Json(
                    br#"[{"mutating":true,"rql":"ALTER TABLE t ADD COLUMN phone TEXT"}]"#.to_vec(),
                ),
                Value::Boolean(true),
                Value::Boolean(false),
            ],
        );
        let http = http_ask_record(&how_to).to_string_compact();
        for expected in [
            r#""intent":"how_to""#,
            r#""suggestion":[{"mutating":true,"rql":"ALTER TABLE t ADD COLUMN phone TEXT"}]"#,
            r#""executed":false"#,
        ] {
            assert!(http.contains(expected), "missing {expected}: {http}");
        }
        assert_eq!(tagged_summary(&how_to).to_string_compact(), http);
        assert_eq!(proto_reply(how_to, &None, &None).result_json, http);
    }

    #[test]
    fn ask_plan_without_an_answer_renders_as_a_record() {
        let plan = || {
            ask_result(
                &["plan_only", "intent", "candidate_query"],
                vec![
                    Value::Boolean(true),
                    Value::text("factual"),
                    Value::text("SELECT 1"),
                ],
            )
        };
        let http = http_ask_record(&plan()).to_string_compact();
        assert!(http.contains(r#""candidate_query":"SELECT 1""#), "{http}");
        let grpc = proto_reply(plan(), &None, &None).result_json;
        assert!(grpc.contains(r#""candidate_query":"SELECT 1""#), "{grpc}");
    }

    #[test]
    fn ask_grounding_envelope_has_one_presentation_assembly_site() {
        let presentation = include_str!("query_result.rs");
        let postgres = include_str!("../wire/postgres/server.rs");
        let assembly = concat!("AskResult ", "{");

        assert_eq!(presentation.matches(assembly).count(), 1);
        assert!(!postgres.contains(assembly));
    }

    /// B-655: a row that is read by its ID has the same JSON as in a scan. The
    /// body of a document was in it in its stored, binary form, and values of
    /// types such as `BIGINT` were `null`.
    #[test]
    fn grpc_answers_a_read_by_row_id_like_a_scan() {
        let runtime =
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        for sql in [
            "CREATE DOCUMENT docs",
            r#"INSERT INTO docs DOCUMENT VALUES ({"name": "a", "deep": {"n": [1, 2.5]}})"#,
            "CREATE TABLE t (id INT, big BIGINT, day DATE, code UUID, note TEXT)",
            "INSERT INTO t (id, big, day, code, note) VALUES (1, 9007199254740993, '1970-01-31', '6f9619ff-8b86-d011-b42d-00cf4fc964ff', 'a')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let records = |sql: &str| {
            let result = runtime.execute_query(sql).expect(sql);
            let reply = proto_reply(result, &None, &None);
            assert_eq!(reply.record_count, 1, "{sql}");
            let json: crate::json::Value = crate::json::from_str(&reply.result_json)
                .unwrap_or_else(|error| panic!("{sql}: {error}: {}", reply.result_json));
            json.get("records").cloned().expect("records")
        };
        for table in ["docs", "t"] {
            let rid = runtime.scan_collection(table, None, 1).expect("scan").items[0]
                .logical_id()
                .raw();
            let scanned = records(&format!("SELECT * FROM {table}"));
            for condition in ["rid", "entity_id", "_entity_id"] {
                let sql = format!("SELECT * FROM {table} WHERE {condition} = {rid}");
                assert_eq!(records(&sql), scanned, "{sql}");
            }
        }
    }

    /// The pre-serialized scan fast path hands its string straight to the
    /// reply — no re-render, no clone of the record tree.
    #[test]
    fn grpc_pre_serialized_scan_fast_path_is_passed_through() {
        let mut result = exotic_fixture("select", 0);
        result.result.pre_serialized_json = Some(r#"{"records":["fast path"]}"#.to_string());
        result.result.stats.rows_scanned = 41;
        let reply = proto_reply(result, &None, &None);
        assert_eq!(reply.result_json, r#"{"records":["fast path"]}"#);
        assert_eq!(reply.record_count, 41);
    }

    /// Byte golden for the RedWire `Query` (0x01) summary payload: the
    /// `{"statement","affected"}` top-level shape driver helpers read.
    #[test]
    fn redwire_summary_target_golden_bytes() {
        let result = exotic_fixture("insert", 3);
        let frame = summary_frame(11, Ok(&result));
        assert_eq!(frame.kind, MessageKind::Result);
        assert_eq!(frame.correlation_id, 11);
        assert_eq!(
            String::from_utf8(frame.payload).unwrap(),
            r#"{"affected":3,"ok":true,"statement":"insert"}"#
        );

        let zero = exotic_fixture("delete", 0);
        assert_eq!(
            String::from_utf8(summary_frame(12, Ok(&zero)).payload).unwrap(),
            r#"{"affected":0,"ok":true,"statement":"delete"}"#,
            "affected must be present when it is 0"
        );
    }

    #[test]
    fn redwire_frames_carry_two_distinct_target_encodings() {
        let result = finite_fixture("select", 0);
        let summary = summary_frame(1, Ok(&result));
        let envelope = envelope_frame(2, Ok(&result));
        assert_ne!(summary.payload, envelope.payload);

        let summary_json: JsonValue = crate::json::from_slice(&summary.payload).unwrap();
        assert!(
            summary_json.get("result").is_none(),
            "Query (0x01) must not carry the full result envelope"
        );
        assert!(summary_json.get("affected").is_some());

        let envelope_json: JsonValue = crate::json::from_slice(&envelope.payload).unwrap();
        assert!(
            envelope_json.get("result").is_some(),
            "QueryWithParams (0x28) carries the full result envelope"
        );
    }

    #[test]
    fn error_outcomes_render_an_error_frame_on_both_query_frames() {
        for frame in [
            summary_frame(23, Err("boom".to_string())),
            envelope_frame(23, Err("boom".to_string())),
        ] {
            assert_eq!(frame.kind, MessageKind::Error);
            assert_eq!(frame.correlation_id, 23);
            assert_eq!(frame.payload, b"boom");
        }
    }

    /// A new `QueryMode` variant fails compilation in `query_mode_name`;
    /// this pins the rendered string per encoding.
    #[test]
    fn every_query_mode_has_one_golden_name_for_every_encoding() {
        let modes = [
            (QueryMode::Sql, "sql"),
            (QueryMode::Gremlin, "gremlin"),
            (QueryMode::Cypher, "cypher"),
            (QueryMode::Sparql, "sparql"),
            (QueryMode::Path, "path"),
            (QueryMode::Natural, "natural"),
            (QueryMode::Unknown, "unknown"),
        ];

        for (mode, expected) in modes {
            let mut result = finite_fixture("select", 0);
            result.mode = mode;
            assert_eq!(json(&result, &None, &None)["mode"].as_str(), Some(expected));

            let frame = envelope_frame(17, Ok(&result));
            let payload: JsonValue = crate::json::from_slice(&frame.payload).unwrap();
            assert_eq!(payload["mode"].as_str(), Some(expected));

            assert_eq!(proto_reply(result, &None, &None).mode, expected);
        }
    }

    /// Every statement type renders through every target, each pinning
    /// the statement name and affected count in its own shape.
    #[test]
    fn every_statement_type_has_a_golden_in_every_encoding() {
        let statements = [
            "select", "insert", "update", "delete", "create", "drop", "alter",
        ];

        for (index, statement) in statements.into_iter().enumerate() {
            let affected = index as u64;
            let result = exotic_fixture(statement, affected);

            assert_eq!(
                String::from_utf8(summary_frame(3, Ok(&result)).payload).unwrap(),
                format!(r#"{{"affected":{affected},"ok":true,"statement":"{statement}"}}"#)
            );

            let tagged = tagged_summary(&result).to_string_compact();
            assert!(
                tagged.starts_with(&format!(r#"{{"affected":{affected},"#))
                    && tagged.ends_with(&format!(r#""statement":"{statement}"}}"#)),
                "tagged summary for {statement}, got {tagged}"
            );

            assert_eq!(
                json(&finite_fixture(statement, affected), &None, &None)["statement"].as_str(),
                Some(statement)
            );

            let proto = proto_reply(result, &None, &None);
            assert_eq!(proto.statement, statement);
            assert_eq!(proto.affected_rows, affected);
        }
    }
}
