//! Lightweight JSON-RPC classification, SQL intent detection, and tagged
//! JSON-RPC result encoding matching `reddb_server::rpc_stdio` byte-for-byte.

use reddb_server::json::{self, Map as JsonMap, Value as JsonValue};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_types::encoding::{base64_encode, hex};
use reddb_types::Value;

const MAX_JSON_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
const MAX_JSON_SAFE_UNSIGNED: u64 = 9_007_199_254_740_991;

/// Returns `true` when `sql` contains an unquoted positional bind placeholder
/// (`$1..$N`, `?`, or `?1..`).
pub(crate) fn sql_has_user_placeholder(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b'?' => return true,
            b'$' if i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() => return true,
            _ => i += 1,
        }
    }
    false
}

/// Extract the leading SQL keyword after skipping whitespace and `--` / `/* */`
/// comments, uppercased into a stack buffer (zero allocations).
pub(crate) fn leading_sql_keyword(sql: &str) -> ([u8; 16], usize) {
    let bytes = sql.as_bytes();
    let mut i = 0;
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        break;
    }
    let mut buf = [0u8; 16];
    let mut len = 0;
    while i < bytes.len() && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        if len < buf.len() {
            buf[len] = bytes[i].to_ascii_uppercase();
            len += 1;
        }
        i += 1;
    }
    (buf, len)
}

/// Returns `true` for SQL statements that open, modify, or end a session-scoped
/// transaction or connection setting (`BEGIN`, `START`, `COMMIT`, `END`,
/// `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE`, `SET`, `USE`, `RESET`).
pub(crate) fn sql_is_session_scoped(sql: &str) -> bool {
    let (buf, len) = leading_sql_keyword(sql);
    matches!(
        &buf[..len],
        b"BEGIN"
            | b"START"
            | b"COMMIT"
            | b"END"
            | b"ROLLBACK"
            | b"ABORT"
            | b"SAVEPOINT"
            | b"RELEASE"
            | b"SET"
            | b"USE"
            | b"RESET"
    )
}

/// Returns `true` only when `sql` is provably read-only (cannot mutate storage).
/// Used conservatively to skip redundant `checkpoint()` on clean read-only close.
pub(crate) fn sql_is_definitely_read_only(sql: &str) -> bool {
    let (buf, len) = leading_sql_keyword(sql);
    match &buf[..len] {
        b"SELECT" | b"SHOW" | b"DESCRIBE" | b"DESC" | b"EXPLAIN" | b"VALUES" => {
            // `EXPLAIN ANALYZE INSERT ...` can mutate; treat EXPLAIN conservatively
            // if it mentions ANALYZE.
            if &buf[..len] == b"EXPLAIN" {
                !sql.to_ascii_uppercase().contains("ANALYZE")
            } else {
                true
            }
        }
        _ => false,
    }
}

/// Returns `true` when `statement_type` on a completed `RuntimeQueryResult`
/// could have mutated persistent storage.
pub(crate) fn statement_type_may_mutate(statement_type: &str) -> bool {
    !matches!(
        statement_type,
        "select"
            | "show"
            | "describe"
            | "explain"
            | "search"
            | "vector_search"
            | "graph_query"
            | "ask"
            | "health"
            | "version"
    )
}

/// Format a JSON-RPC 2.0 success response line.
pub(crate) fn ok_rpc_response(id: &JsonValue, result: JsonValue) -> String {
    let mut envelope = JsonMap::new();
    envelope.insert("jsonrpc".to_string(), JsonValue::String("2.0".to_string()));
    envelope.insert("id".to_string(), id.clone());
    envelope.insert("result".to_string(), result);
    JsonValue::Object(envelope).to_string_compact()
}

/// Format a JSON-RPC 2.0 error response line matching `rpc_stdio::error_response`.
pub(crate) fn error_rpc_response(id: &JsonValue, code: &str, message: &str) -> String {
    let mut err = JsonMap::new();
    err.insert("code".to_string(), JsonValue::String(code.to_string()));
    err.insert(
        "message".to_string(),
        JsonValue::String(message.to_string()),
    );
    let mut envelope = JsonMap::new();
    envelope.insert("jsonrpc".to_string(), JsonValue::String("2.0".to_string()));
    envelope.insert("id".to_string(), id.clone());
    envelope.insert("error".to_string(), JsonValue::Object(err));
    JsonValue::Object(envelope).to_string_compact()
}

/// Format a `RuntimeQueryResult` into the canonical stdio tagged summary JSON
/// object (`statement`, `affected`, sorted `columns`, `rows`).
pub(crate) fn tagged_summary_json(result: &RuntimeQueryResult) -> JsonValue {
    let mut envelope = JsonMap::new();
    envelope.insert(
        "statement".to_string(),
        JsonValue::String(result.statement_type.to_string()),
    );
    envelope.insert(
        "affected".to_string(),
        JsonValue::Number(result.affected_rows as f64),
    );

    let mut columns = Vec::new();
    if let Some(first) = result.result.records.first() {
        let mut keys: Vec<String> = first
            .column_names()
            .into_iter()
            .map(|key| key.to_string())
            .collect();
        keys.sort();
        columns = keys.into_iter().map(JsonValue::String).collect();
    }
    envelope.insert("columns".to_string(), JsonValue::Array(columns));
    envelope.insert(
        "rows".to_string(),
        JsonValue::Array(result.result.records.iter().map(tagged_record).collect()),
    );

    JsonValue::Object(envelope)
}

fn tagged_record(record: &UnifiedRecord) -> JsonValue {
    let mut entries: Vec<(&str, &Value)> =
        record.iter_fields().map(|(k, v)| (k.as_ref(), v)).collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));

    let mut map = JsonMap::new();
    for (key, value) in entries {
        map.insert(key.to_string(), tagged_value(value));
    }
    JsonValue::Object(map)
}

fn tagged_value(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Integer(n) | Value::BigInt(n) | Value::TimestampMs(n) | Value::Duration(n) => {
            exact_i64_to_json(*n)
        }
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
        Value::Decimal(n) => single_key_object(
            "$decimal",
            JsonValue::String(Value::Decimal(*n).display_string()),
        ),
        Value::DecimalText(n) => single_key_object("$decimal", JsonValue::String(n.clone())),
        Value::Timestamp(n) => single_key_object("$ts", JsonValue::String(n.to_string())),
        Value::Password(_) | Value::Secret(_) => JsonValue::String("***".to_string()),
        Value::Text(s) => JsonValue::String(s.to_string()),
        Value::Blob(bytes) => single_key_object("$bytes", JsonValue::String(base64_encode(bytes))),
        Value::Json(bytes) => json::from_slice::<JsonValue>(bytes)
            .unwrap_or_else(|_| JsonValue::String(String::from_utf8_lossy(bytes).into_owned())),
        Value::Uuid(bytes) => single_key_object("$uuid", JsonValue::String(format_uuid(bytes))),
        Value::Email(s) | Value::Url(s) | Value::NodeRef(s) | Value::EdgeRef(s) => {
            JsonValue::String(s.clone())
        }
        other => JsonValue::String(format!("{other}")),
    }
}

fn single_key_object(key: &str, value: JsonValue) -> JsonValue {
    let mut map = JsonMap::new();
    map.insert(key.to_string(), value);
    JsonValue::Object(map)
}

fn exact_i64_to_json(value: i64) -> JsonValue {
    if (-MAX_JSON_SAFE_INTEGER..=MAX_JSON_SAFE_INTEGER).contains(&value) {
        JsonValue::Integer(value)
    } else {
        single_key_object("$int", JsonValue::String(value.to_string()))
    }
}

fn exact_u64_to_json(value: u64) -> JsonValue {
    if value <= MAX_JSON_SAFE_UNSIGNED {
        JsonValue::Integer(i64::try_from(value).expect("within JS safe integer range"))
    } else {
        single_key_object("$uint", JsonValue::String(value.to_string()))
    }
}

fn format_uuid(bytes: &[u8; 16]) -> String {
    let encoded = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &encoded[0..8],
        &encoded[8..12],
        &encoded[12..16],
        &encoded[16..20],
        &encoded[20..32]
    )
}
