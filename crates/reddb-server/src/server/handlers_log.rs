use super::transport::{json_response, HttpResponse};
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};
use crate::log::id::LogId;
use crate::log::store::{LogCollection, LogCollectionConfig, LogEntry, LogRetention};
use crate::runtime::execution_context::CurrentSnapshotGuard;
use crate::runtime::write_gate::WriteKind;
use crate::runtime::RedDBRuntime;
use reddb_types::Value;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) fn handle_log_append(
    runtime: &RedDBRuntime,
    collection: &str,
    body: Vec<u8>,
) -> HttpResponse {
    if crate::runtime::is_system_schema_name(collection) {
        return json_response(403, err("system schema is read-only"));
    }
    if let Err(error) = runtime.check_write(WriteKind::Dml) {
        return runtime_error(&error);
    }
    handle_log_append_with_store(runtime.db().store(), collection, body)
}

fn handle_log_append_with_store(
    store: Arc<crate::storage::unified::store::UnifiedStore>,
    collection: &str,
    body: Vec<u8>,
) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);

    let fields = match &body {
        JsonValue::Object(obj) => {
            let mut map = HashMap::new();
            for (k, v) in obj {
                map.insert(k.clone(), json_to_value(v));
            }
            map
        }
        _ => return json_response(400, err("provide JSON object with log fields")),
    };

    let log = LogCollection::new(store, LogCollectionConfig::new(collection));
    let id = match log.append_checked(fields) {
        Ok(id) => id,
        Err(error) => {
            tracing::error!(%error, "log append failed");
            return json_response(500, err("log append failed"));
        }
    };

    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("id".to_string(), JsonValue::Number(id.raw() as f64));
    out.insert(
        "timestamp_ms".to_string(),
        JsonValue::Number(id.timestamp_ms() as f64),
    );
    json_response(200, JsonValue::Object(out))
}

pub(crate) fn handle_log_query(
    runtime: &RedDBRuntime,
    collection: &str,
    query: &std::collections::BTreeMap<String, String>,
) -> HttpResponse {
    // A read must not create the collection it names.
    if runtime.db().store().get_collection(collection).is_none() {
        return log_entries_response(&[]);
    }
    let (snapshot, _retention) = match runtime.native_read_snapshot() {
        Ok(read) => read,
        Err(error) => return runtime_error(&error),
    };
    let _snapshot = CurrentSnapshotGuard::install(snapshot);
    let log = get_or_create_log(runtime, collection);

    let limit = query
        .get("limit")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(100);

    let entries = if let Some(since) = query.get("since").and_then(|v| v.parse::<u64>().ok()) {
        let from = LogId(since);
        let to = LogId(u64::MAX);
        log.range(from, to, limit)
    } else {
        log.recent(limit)
    };
    log_entries_response(&entries)
}

fn log_entries_response(entries: &[LogEntry]) -> HttpResponse {
    let items: Vec<JsonValue> = entries
        .iter()
        .map(|entry| {
            let mut obj = Map::new();
            obj.insert("id".to_string(), JsonValue::Number(entry.id.raw() as f64));
            obj.insert(
                "timestamp_ms".to_string(),
                JsonValue::Number(entry.id.timestamp_ms() as f64),
            );
            for (k, v) in &entry.fields {
                obj.insert(k.clone(), value_to_json(v));
            }
            JsonValue::Object(obj)
        })
        .collect();

    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("count".to_string(), JsonValue::Number(items.len() as f64));
    out.insert("entries".to_string(), JsonValue::Array(items));
    json_response(200, JsonValue::Object(out))
}

pub(crate) fn handle_log_retention(runtime: &RedDBRuntime, collection: &str) -> HttpResponse {
    if crate::runtime::is_system_schema_name(collection) {
        return json_response(403, err("system schema is read-only"));
    }
    if let Err(error) = runtime.check_write(WriteKind::Dml) {
        return runtime_error(&error);
    }
    let log = get_or_create_log(runtime, collection);
    let deleted = log.apply_retention();

    let mut out = Map::new();
    out.insert("ok".to_string(), JsonValue::Bool(true));
    out.insert("deleted".to_string(), JsonValue::Number(deleted as f64));
    out.insert("remaining".to_string(), JsonValue::Number(log.len() as f64));
    json_response(200, JsonValue::Object(out))
}

fn runtime_error(error: &crate::RedDBError) -> HttpResponse {
    let (status, message) = super::transport::map_runtime_error(error);
    json_response(status, err(&message))
}

fn get_or_create_log(runtime: &RedDBRuntime, collection: &str) -> LogCollection {
    let store = runtime.db().store();
    let config = LogCollectionConfig::new(collection);
    LogCollection::new(store, config)
}

fn json_to_value(v: &JsonValue) -> Value {
    match v {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Boolean(*b),
        JsonValue::Integer(n) => Value::Integer(*n),
        JsonValue::Number(n) => Value::Float(*n),
        JsonValue::Decimal(n) => Value::DecimalText(n.clone()),
        JsonValue::String(s) => Value::text(s.clone()),
        JsonValue::Array(arr) => Value::Array(arr.iter().map(json_to_value).collect()),
        JsonValue::Object(_) => Value::text(format!("{:?}", v)),
    }
}

fn value_to_json(v: &Value) -> JsonValue {
    use crate::json_field::SerializedJsonField;
    match v {
        Value::Null => JsonValue::Null,
        Value::Boolean(b) => JsonValue::Bool(*b),
        Value::Integer(n) => JsonValue::Number(*n as f64),
        Value::UnsignedInteger(n) => JsonValue::Number(*n as f64),
        Value::Float(f) => JsonValue::Number(*f),
        Value::Text(s) => SerializedJsonField::tainted(s),
        // Fallback path: a non-canonical Value type debug-formatted
        // into a string. Round-trip through the JSON guard so any
        // delimiters in the Debug output cannot terminate the field
        // early. ADR 0010 §3 / #178.
        other => {
            let text = format!("{:?}", other);
            SerializedJsonField::tainted(&text)
        }
    }
}

fn err(msg: &str) -> JsonValue {
    let mut obj = Map::<String, JsonValue>::new();
    obj.insert("ok".to_string(), JsonValue::Bool(false));
    // `msg` reaches us from request validation paths that may
    // include user-supplied field names. Route through the
    // JSON-boundary guard. ADR 0010 §3 / #178.
    obj.insert(
        "error".to_string(),
        crate::json_field::SerializedJsonField::tainted(msg),
    );
    JsonValue::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::unified::store::{UnifiedStore, UnifiedStoreConfig};

    #[test]
    fn append_reports_storage_failure() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let config = UnifiedStoreConfig::default().with_embedded_wal_path(directory.path());
        let store = Arc::new(UnifiedStore::with_config(config));

        let response =
            handle_log_append_with_store(store, "logs", br#"{"message":"hello"}"#.to_vec());

        assert_eq!(
            response.status, 500,
            "failed storage must not be acknowledged"
        );
        assert!(String::from_utf8_lossy(&response.body).contains("\"ok\":false"));
    }

    #[test]
    fn append_success_recovers_after_reopen() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("logs.rdb");
        let store = Arc::new(UnifiedStore::open(&path).expect("open store"));

        let response = handle_log_append_with_store(
            Arc::clone(&store),
            "logs",
            br#"{"message":"hello"}"#.to_vec(),
        );
        assert_eq!(response.status, 200);
        drop(store);

        let reopened = Arc::new(UnifiedStore::open(&path).expect("reopen store"));
        let log = LogCollection::new(reopened, LogCollectionConfig::new("logs"));
        let entries = log.recent(10);
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].fields.get("message"),
            Some(&Value::text("hello"))
        );
    }
}
